"""Native Pipecat STT, LLM, and TTS services backed by Speko."""

from __future__ import annotations

import asyncio
import dataclasses
import json
import logging
from collections import Counter
from collections.abc import AsyncGenerator, Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from pipecat.frames.frames import (
    CancelFrame,
    EndFrame,
    ErrorFrame,
    Frame,
    InterimTranscriptionFrame,
    LLMContextFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    StartFrame,
    TranscriptionFrame,
    TTSAudioRawFrame,
    TTSStoppedFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.metrics.metrics import LLMTokenUsage
from pipecat.processors.aggregators.llm_context import LLMContext, is_given
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.llm_service import FunctionCallFromLLM, LLMService
from pipecat.services.settings import (
    NOT_GIVEN,
    LLMSettings,
    STTSettings,
    TTSSettings,
    _NotGiven,
)
from pipecat.services.settings import is_given as is_setting_given
from pipecat.services.stt_service import STTService as PipecatSTTService
from pipecat.services.tts_service import TTSService as PipecatTTSService
from pipecat.transcriptions.language import Language
from pipecat.utils.time import time_now_iso8601
from pipecat.utils.tracing.service_decorators import traced_llm

from ._speech_client import SpeechSession
from ._voice import (
    CredentialSource,
    execution_from_env,
    stt_options_payload,
    tts_options_payload,
)
from .client import (
    CanonicalEvent,
    GatewayClient,
    GatewayError,
    SessionConfig,
)
from .relay import (
    PENALTIES,
    ReasoningEffort,
    RelayError,
    RelayLLMClient,
    validate_penalty,
    validate_reasoning_effort,
)
from .relay_speech import RelaySpeechClient

_INTEGRATION_VERSION = "0.1.0"
# How long an interrupted utterance's input.cancel may take before the
# stream is aborted anyway.
_INTERRUPT_CANCEL_SECONDS = 1.0
_logger = logging.getLogger(__name__)


class SpekoSTTService(PipecatSTTService):
    """Stream Pipecat input audio through a Speko Gateway STT session."""

    def __init__(
        self,
        client: GatewayClient | RelaySpeechClient | None = None,
        *,
        language: str = "en",
        model: str = "auto",
        provider: str = "auto",
        credential_source: CredentialSource = "auto",
        sample_rate: int | None = None,
        num_channels: int = 1,
        diarization: bool | None = None,
        keywords: Sequence[str] | None = None,
        noise_reduction: bool | None = None,
        provider_options: Mapping[str, Mapping[str, Any]] | None = None,
        ready_timeout: float = 15.0,
        session_id: str = "",
        fallback_to_auto_on_no_eligible_route: bool = False,
        auto_reconnect: bool | None = None,
        on_continuation: Callable[[CanonicalEvent], None] | None = None,
        **kwargs: Any,
    ) -> None:
        # auto_reconnect continues a dropped relay STT stream in a new session
        # (speko_gateway._relay_continuation). Not passed (None): only a
        # stream with exact seams (covered_ms) continues; True: every stream.
        # Clients other than RelaySpeechClient ignore it.
        # on_continuation receives its session.reconnecting, continued,
        # restarted and gap events; continuation_counts counts them.
        native_settings = kwargs.pop("settings", None)
        if native_settings is not None:
            if not isinstance(native_settings, STTSettings):
                raise TypeError("settings must be an STTSettings instance")
            if is_setting_given(native_settings.model) and native_settings.model is not None:
                model = native_settings.model
            if is_setting_given(native_settings.language) and native_settings.language is not None:
                language = str(native_settings.language)
        super().__init__(
            sample_rate=sample_rate,
            settings=STTSettings(
                model=model,
                language=language,
                extra=dict(native_settings.extra) if native_settings else {},
            ),
            **kwargs,
        )
        if num_channels < 1:
            raise ValueError("num_channels must be positive")
        self._client = client or GatewayClient.from_env()
        self._owns_client = client is None
        self._language = language
        self._model = model
        self._provider = provider
        self._credential_source = credential_source
        self._num_channels = num_channels
        self._ready_timeout = ready_timeout
        self._platform_session_id = session_id
        self._fallback_to_auto_on_no_eligible_route = (
            fallback_to_auto_on_no_eligible_route
        )
        self._stt_options = stt_options_payload(
            diarization=diarization,
            keywords=keywords,
            noise_reduction=noise_reduction,
            provider_options=provider_options,
        )
        self._auto_reconnect = auto_reconnect
        self._on_continuation = on_continuation
        self.continuation_counts: Counter[str] = Counter()
        self._session: SpeechSession | None = None
        self._receive_task: asyncio.Task[None] | None = None
        self._audio_since_commit = False
        # Text held back after a session.gap until the next commit is
        # answered: it may belong to an utterance whose start was lost.
        self._held: list[Any] | None = None
        # Set once cancellation begins: held text is never pushed after it.
        # (Not FrameProcessor._cancelling, which Pipecat owns.)
        self._stt_cancelling = False

    async def start(self, frame: StartFrame) -> None:
        await super().start(frame)
        try:
            await self._connect()
        except (GatewayError, OSError) as error:
            await self.push_error(
                _gateway_failure("STT", error), exception=error, fatal=True
            )

    async def stop(self, frame: EndFrame) -> None:
        await self._finish(graceful=True)
        await super().stop(frame)

    async def cancel(self, frame: CancelFrame) -> None:
        await self._finish(graceful=False)
        await super().cancel(frame)

    async def cleanup(self) -> None:
        await self._finish(graceful=False)
        if self._owns_client:
            await self._client.aclose()
        await super().cleanup()

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        # The Gateway's explicit audio.commit must precede Pipecat's VAD-stop
        # frame downstream, otherwise a turn aggregator can wait for a final
        # transcript that the provider has not yet been asked to flush.
        if isinstance(frame, VADUserStoppedSpeakingFrame):
            await self._commit_audio()
        if isinstance(frame, CancelFrame):
            # Pipecat waits for its frame processing task to stop before it
            # calls cancel(): stop the reader now, so nothing it is pushing
            # reaches the next processor ahead of the CancelFrame.
            await self._halt_reader()
        await super().process_frame(frame, direction)

    async def run_stt(self, audio: bytes) -> AsyncGenerator[Frame | None, None]:
        if self._session is None:
            yield ErrorFrame(
                error="Speko Gateway STT session is not connected",
                fatal=True,
                processor=self,
            )
            return
        try:
            await self._session.send_audio(audio)
            self._audio_since_commit = True
            yield None
        except (GatewayError, OSError) as error:
            yield ErrorFrame(
                error=_gateway_failure("STT", error),
                fatal=True,
                processor=self,
                exception=error,
            )

    async def _connect(self) -> None:
        if self._session is not None:
            return
        # Held text belongs to the session it came from.
        self._held = None
        self._stt_cancelling = False
        # Native relay readiness is its actual session.ready admission.
        if not isinstance(self._client, RelaySpeechClient):
            await self._client.wait_until_ready(timeout=self._ready_timeout)
        try:
            self._session = await self._open_session(
                provider=self._provider, model=self._model
            )
        except GatewayError as error:
            if not self._can_fallback_to_auto(error):
                raise
            _logger.warning(
                "Speko Gateway rejected the configured STT route %s/%s; "
                "retrying with managed auto routing",
                self._provider,
                self._model,
            )
            self._session = await self._open_session(provider="auto", model="auto")
        self._receive_task = asyncio.create_task(
            self._receive_events(), name="speko.pipecat.stt.receive"
        )

    async def _open_session(self, *, provider: str, model: str) -> SpeechSession:
        request: dict[str, Any] = {
            "provider": provider,
            "language": self._language,
            "model": model,
        }
        if self._platform_session_id:
            request["client_session_id"] = self._platform_session_id
        if self._stt_options:
            request["stt"] = self._stt_options
        # Only a RelaySpeechClient takes the flag.
        reconnect = (
            {"auto_reconnect": self._auto_reconnect}
            if isinstance(self._client, RelaySpeechClient)
            else {}
        )
        return await self._client.open(
            SessionConfig(
                kind="stt",
                execution=execution_from_env(self._credential_source),
                request=request,
                media={
                    "encoding": "pcm_s16le",
                    "sample_rate_hz": self.sample_rate,
                    "channels": self._num_channels,
                },
                integration={
                    "name": "pipecat-python",
                    "version": _INTEGRATION_VERSION,
                    "transport": "pipecat",
                },
            ),
            **reconnect,
        )

    def _can_fallback_to_auto(self, error: GatewayError) -> bool:
        return (
            self._fallback_to_auto_on_no_eligible_route
            and not isinstance(self._client, RelaySpeechClient)
            and execution_from_env(self._credential_source)["credential_source"]
            == "managed"
            and error.code == "no_eligible_route"
            and (self._provider != "auto" or self._model != "auto")
        )

    async def _commit_audio(self) -> None:
        if self._session is not None and self._audio_since_commit:
            commit_id = await self._session.commit_audio()
            self._audio_since_commit = False
            if commit_id is None:
                # No id to match the answer by: the held text cannot be
                # judged, so it goes out as before.
                await self._release_held()

    async def _release_held(self) -> None:
        held, self._held = self._held, None
        if self._stt_cancelling:
            # An answer still queued in the socket arrives during cancel():
            # the held text must not reach the pipeline ahead of CancelFrame.
            return
        for frame in held or ():
            await self.emit_stt_usage_metrics()
            if self._stt_cancelling:
                # Cancellation began while the metrics went out.
                return
            await self.push_frame(frame)

    async def _receive_events(self) -> None:
        assert self._session is not None
        try:
            async for event in self._session.events():
                if event.type == "error":
                    raise _stream_error(event)
                if event.type == "warning":
                    # A non-fatal Gateway notice, such as an ignored provider
                    # option. Log it and keep the stream open.
                    _logger.warning(
                        "Speko Gateway STT warning: %s (ignored_option=%s, "
                        "provider_request_id=%s)",
                        event.data.get("message", ""),
                        event.data.get("ignored_option", ""),
                        event.data.get("provider_request_id", ""),
                    )
                    continue
                if event.type in _CONTINUATION_EVENTS:
                    await self._continuation_event(event)
                    if (
                        event.type == "session.gap"
                        and self._held is None
                        and getattr(self._session, "commit_ids", False)
                    ):
                        # Only an answer matched by its commit id can release
                        # held text; without ids it goes out as it arrives.
                        self._held = []
                    continue
                if event.type == "transcript.final" and event.data.get("commit_failed"):
                    self.continuation_counts["commit_failed"] += 1
                    reason = event.data["commit_failed"]
                    if reason == "audio_fell_out_of_log":
                        # Its audio was lost: end the stream, as LiveKit
                        # fails the turn. The held text lacks the utterance's
                        # start and is never published.
                        self._held = None
                        await self.push_error(
                            f"Speko Gateway STT commit failed ({reason})",
                            fatal=True,
                        )
                        return
                    # The stream is failing or closing: keep reading, so its
                    # own error reaches the pipeline with the exception.
                    await self.push_error(
                        f"Speko Gateway STT commit failed ({reason})",
                        fatal=False,
                    )
                    continue
                frame = _transcription_frame(
                    event,
                    user_id=self._user_id,
                    language=self._language,
                )
                if self._held is not None:
                    if isinstance(frame, TranscriptionFrame):
                        self._held.append(frame)
                    # Interim text of a possibly broken utterance is dropped.
                    if event.type == "transcript.final" and isinstance(
                        event.data.get("commit_id"), str
                    ):
                        # The commit was answered, with or without words of
                        # its own: the utterance is whole.
                        await self._release_held()
                    continue
                if frame is None:
                    continue
                if isinstance(frame, TranscriptionFrame):
                    await self.emit_stt_usage_metrics()
                await self.push_frame(frame)
            # A clean end (a cancel, or the relay closing) before any commit
            # answered the held text: it is never published.
            self._held = None
        except asyncio.CancelledError:
            raise
        except (GatewayError, OSError) as error:
            await self.push_error(
                _gateway_failure("STT", error), exception=error, fatal=True
            )

    async def _continuation_event(self, event: CanonicalEvent) -> None:
        self.continuation_counts[event.type] += 1
        log = _logger.warning if event.type == "session.gap" else _logger.info
        log("Speko Gateway STT %s: %s", event.type, event.data)
        if event.type == "session.reconnecting":
            # Interim text from the dropped session is void.
            await self.push_frame(
                InterimTranscriptionFrame(
                    text="", user_id=self._user_id, timestamp=time_now_iso8601()
                )
            )
        if self._on_continuation is not None:
            self._on_continuation(event)

    async def _wait_for_receiver(
        self, session: SpeechSession, task: asyncio.Task[None]
    ) -> None:
        """Wait for the last transcript, 5 s at a time, renewed while a dropped
        stream is being continued and for one period after it caught up (its
        last finals still arrive then). Reaching a session is bounded by the
        outage budget and catching up by the bounded backlog at 2x."""
        seen = self.continuation_counts["session.reconnecting"]
        # A recovery already under way on entry earns its extra period too.
        was_recovering = getattr(session, "recovering", False) is True
        while True:
            try:
                await asyncio.wait_for(
                    asyncio.shield(task), timeout=_RECEIVE_GRACE_SECONDS
                )
                return
            except (TimeoutError, asyncio.TimeoutError):
                reconnects = self.continuation_counts["session.reconnecting"]
                recovering = getattr(session, "recovering", False) is True
                if not (recovering or was_recovering or reconnects != seen):
                    return
                seen, was_recovering = reconnects, recovering

    async def _halt_reader(self) -> None:
        """Cancellation began: no held text goes out from here, and the
        reader stops at once, so a frame it is pushing (push_frame awaits
        before handing it on) never reaches the next processor ahead of the
        CancelFrame. Held text stays held, so a queued answer joins it and is
        dropped with it."""
        self._stt_cancelling = True
        task = self._receive_task
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def _finish(self, *, graceful: bool) -> None:
        session = self._session
        task = self._receive_task
        if session is None:
            return
        try:
            if graceful:
                if self._audio_since_commit:
                    if await session.commit_audio() is None:
                        await self._release_held()
                    self._audio_since_commit = False
                await session.finish()
                if task is not None:
                    await self._wait_for_receiver(session, task)
            else:
                await self._halt_reader()
                try:
                    await session.cancel()
                except (GatewayError, OSError):
                    pass
        finally:
            self._session = None
            self._receive_task = None
            if task is not None and not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            try:
                await session.aclose()
            except (GatewayError, OSError, RuntimeError):
                pass


@dataclass
class _TTSContextState:
    session: SpeechSession
    task: asyncio.Task[None] | None = None
    finishing: bool = False
    interrupted: bool = False
    closed: bool = False
    utterance_done: asyncio.Event = field(default_factory=asyncio.Event)


class SpekoTTSService(PipecatTTSService):
    """Stream Pipecat text through one Speko Gateway session per bot turn."""

    def __init__(
        self,
        client: GatewayClient | RelaySpeechClient | None = None,
        *,
        voice: str = "",
        language: str = "en",
        model: str = "auto",
        provider: str = "auto",
        credential_source: CredentialSource = "auto",
        sample_rate: int | None = None,
        num_channels: int = 1,
        max_input_characters: int = 100_000,
        ready_timeout: float = 15.0,
        session_id: str = "",
        fallback_to_auto_on_no_eligible_route: bool = False,
        provider_options: Mapping[str, Mapping[str, Any]] | None = None,
        **kwargs: Any,
    ) -> None:
        native_settings = kwargs.pop("settings", None)
        if native_settings is not None:
            if not isinstance(native_settings, TTSSettings):
                raise TypeError("settings must be a TTSSettings instance")
            if (
                is_setting_given(native_settings.model)
                and native_settings.model is not None
            ):
                model = native_settings.model
            if (
                is_setting_given(native_settings.voice)
                and native_settings.voice is not None
            ):
                voice = native_settings.voice
            if (
                is_setting_given(native_settings.language)
                and native_settings.language is not None
            ):
                language = str(native_settings.language)
        kwargs.setdefault("push_start_frame", True)
        kwargs.setdefault("push_stop_frames", False)
        kwargs.setdefault("stop_frame_timeout_s", 15.0)
        super().__init__(
            sample_rate=sample_rate,
            settings=TTSSettings(
                model=model,
                voice=voice,
                language=language,
                extra=dict(native_settings.extra) if native_settings else {},
            ),
            **kwargs,
        )
        if num_channels < 1:
            raise ValueError("num_channels must be positive")
        self._client = client or GatewayClient.from_env()
        self._owns_client = client is None
        self._voice = voice
        self._language = language
        self._model = model
        self._provider = provider
        self._credential_source = credential_source
        self._num_channels = num_channels
        self._max_input_characters = max_input_characters
        self._tts_options = tts_options_payload(provider_options=provider_options)
        self._ready_timeout = ready_timeout
        self._platform_session_id = session_id
        self._fallback_to_auto_on_no_eligible_route = (
            fallback_to_auto_on_no_eligible_route
        )
        self._auto_fallback_active = False
        self._contexts: dict[str, _TTSContextState] = {}
        self._native_failed = False
        self._ready = False

    @property
    def supports_processing_metrics(self) -> bool:
        # Audio arrives on background Gateway receiver tasks after run_tts
        # returns; TTFB and TTFA are the meaningful latency metrics.
        return False

    async def start(self, frame: StartFrame) -> None:
        await super().start(frame)
        await self._ensure_ready()

    async def stop(self, frame: EndFrame) -> None:
        await self._finish_all(interrupted=False)
        await super().stop(frame)

    async def cancel(self, frame: CancelFrame) -> None:
        await self._finish_all(interrupted=True)
        await super().cancel(frame)

    async def cleanup(self) -> None:
        await self._finish_all(interrupted=True)
        if self._owns_client:
            await self._client.aclose()
        await super().cleanup()

    async def run_tts(
        self, text: str, context_id: str
    ) -> AsyncGenerator[Frame | None, None]:
        state: _TTSContextState | None = None
        native_io_at_risk = True
        try:
            state = await self._context(context_id)
            # Waiting on the preceding admitted utterance starts no transport
            # work for this sentence. Normal interruption may cancel that wait.
            native_io_at_risk = False
            # Gateway accepts one committed utterance at a time. Its command
            # acknowledgement only queues synthesis; audio.done releases the
            # stream for the next sentence. Audio keeps flowing on the receiver
            # task while this producer waits.
            await state.utterance_done.wait()
            self._check_native_recovery()
            if state.interrupted or state.closed or state.finishing:
                return
            state.utterance_done.clear()
            native_io_at_risk = True
            await state.session.append_text(text)
            # Commit each Pipecat sentence so synthesis starts while the LLM is
            # still producing the remainder of the response.
            await state.session.commit_text()
            await self.start_tts_usage_metrics(text)
            yield None
        except asyncio.CancelledError:
            if isinstance(self._client, RelaySpeechClient) and native_io_at_risk:
                # Admission or a text write may already have reached the peer.
                # Latch before cleanup yields; waiting alone cannot set it.
                self._native_failed = True
                if state is not None:
                    await self._close_state(context_id, state, interrupted=True)
            raise
        except Exception as error:
            native = isinstance(self._client, RelaySpeechClient)
            if not native and not isinstance(error, (GatewayError, OSError)):
                raise
            if native:
                self._native_failed = True
            reported = (
                error
                if isinstance(error, (GatewayError, OSError))
                else GatewayError("Native TTS stream failed", retryable=False)
            )
            if state is not None:
                await self._close_state(context_id, state, interrupted=True)
            yield ErrorFrame(
                error=_gateway_failure("TTS", reported),
                fatal=True,
                processor=self,
                exception=reported if reported is error else None,
            )
            yield TTSStoppedFrame(context_id=context_id)
            await self.remove_audio_context(context_id)

    async def flush_audio(self, context_id: str | None = None) -> None:
        context_id = context_id or self.get_active_audio_context_id()
        if not context_id:
            return
        state = self._contexts.get(context_id)
        if state is None or state.finishing:
            return
        state.finishing = True
        try:
            await state.session.finish()
        except (GatewayError, OSError):
            if isinstance(self._client, RelaySpeechClient):
                self._native_failed = True
            raise

    async def on_audio_context_interrupted(self, context_id: str) -> None:
        state = self._contexts.get(context_id)
        if state is not None:
            await self._close_state(context_id, state, interrupted=True)

    async def _ensure_ready(self) -> None:
        if not self._ready:
            # Native relay readiness is checked by the first real admission.
            if not isinstance(self._client, RelaySpeechClient):
                await self._client.wait_until_ready(timeout=self._ready_timeout)
            self._ready = True

    async def _context(self, context_id: str) -> _TTSContextState:
        self._check_native_recovery()
        state = self._contexts.get(context_id)
        if state is not None:
            return state
        await self._ensure_ready()
        self._check_native_recovery()
        if self._auto_fallback_active:
            session = await self._open_session(provider="auto", model="auto", voice="")
        else:
            try:
                session = await self._open_session(
                    provider=self._provider, model=self._model, voice=self._voice
                )
            except GatewayError as error:
                if not self._can_fallback_to_auto(error):
                    raise
                _logger.warning(
                    "Speko Gateway rejected the configured TTS route %s/%s; "
                    "retrying with managed auto routing",
                    self._provider,
                    self._model,
                )
                session = await self._open_session(
                    provider="auto", model="auto", voice=""
                )
                self._auto_fallback_active = True
        state = _TTSContextState(session=session)
        state.utterance_done.set()
        self._contexts[context_id] = state
        state.task = asyncio.create_task(
            self._receive_audio(context_id, state),
            name=f"speko.pipecat.tts.receive.{context_id}",
        )
        return state

    def _check_native_recovery(self) -> None:
        if isinstance(self._client, RelaySpeechClient) and self._native_failed:
            raise GatewayError(
                "Native Speko TTS requires a control-plane recovery decision",
                code="recovery_required",
                retryable=False,
            )

    async def _open_session(
        self, *, provider: str, model: str, voice: str
    ) -> SpeechSession:
        request: dict[str, Any] = {
            "provider": provider,
            "language": self._language,
            "model": model,
            "max_input_characters": self._max_input_characters,
        }
        if self._platform_session_id:
            request["client_session_id"] = self._platform_session_id
        if voice:
            request["voice"] = voice
        # Kept on the auto fallback too: the Gateway ignores settings for a
        # provider the route does not reach and checks the rest against it.
        if self._tts_options:
            request["tts"] = self._tts_options
        return await self._client.open(
            SessionConfig(
                kind="tts",
                execution=execution_from_env(self._credential_source),
                request=request,
                media={
                    "encoding": "pcm_s16le",
                    "sample_rate_hz": self.sample_rate,
                    "channels": self._num_channels,
                },
                integration={
                    "name": "pipecat-python",
                    "version": _INTEGRATION_VERSION,
                    "transport": "pipecat",
                },
            )
        )

    def _can_fallback_to_auto(self, error: GatewayError) -> bool:
        return (
            self._fallback_to_auto_on_no_eligible_route
            and not isinstance(self._client, RelaySpeechClient)
            and execution_from_env(self._credential_source)["credential_source"]
            == "managed"
            and error.code == "no_eligible_route"
            and (self._provider != "auto" or self._model != "auto")
        )

    async def _receive_audio(self, context_id: str, state: _TTSContextState) -> None:
        reported_failure = False
        try:
            async for event in state.session.events():
                if event.type == "error":
                    raise _stream_error(event)
                if event.type == "audio.done":
                    state.utterance_done.set()
                if event.type == "audio.frame" and event.audio:
                    await self.append_to_audio_context(
                        context_id,
                        TTSAudioRawFrame(
                            audio=event.audio,
                            sample_rate=self.sample_rate,
                            num_channels=self._num_channels,
                            context_id=context_id,
                        ),
                    )
        except asyncio.CancelledError:
            raise
        except Exception as error:
            native = isinstance(self._client, RelaySpeechClient)
            if not native and not isinstance(error, (GatewayError, OSError)):
                raise
            if native:
                # Latch before any await/context removal; the SDK may already
                # have its next sentence queued for this same turn.
                self._native_failed = True
            reported = (
                error
                if isinstance(error, (GatewayError, OSError))
                else GatewayError("Native TTS receiver failed", retryable=False)
            )
            await self.push_error(
                _gateway_failure("TTS", reported),
                exception=reported if reported is error else None,
                fatal=native,
            )
            reported_failure = True
        finally:
            state.closed = True
            state.utterance_done.set()
            try:
                if not state.interrupted and self.audio_context_available(context_id):
                    await self.append_to_audio_context(
                        context_id, TTSStoppedFrame(context_id=context_id)
                    )
                    await self.remove_audio_context(context_id)
            except Exception:
                if not isinstance(self._client, RelaySpeechClient):
                    raise
                self._native_failed = True
                if not reported_failure:
                    await self.push_error("Speko Gateway TTS cleanup failed", fatal=True)
                    reported_failure = True
            finally:
                # Framework queue failure must not skip physical cleanup.
                try:
                    await state.session.aclose()
                except (GatewayError, OSError, RuntimeError):
                    if isinstance(self._client, RelaySpeechClient):
                        self._native_failed = True
                finally:
                    if self._contexts.get(context_id) is state:
                        self._contexts.pop(context_id, None)

    async def _finish_all(self, *, interrupted: bool) -> None:
        states = list(self._contexts.items())
        if not interrupted:
            for context_id, state in states:
                if not state.finishing:
                    state.finishing = True
                    try:
                        await state.session.finish()
                    except (GatewayError, OSError):
                        if isinstance(self._client, RelaySpeechClient):
                            self._native_failed = True
                        raise
            if states:
                await asyncio.gather(
                    *(state.task for _, state in states if state.task is not None),
                    return_exceptions=True,
                )
            return
        for context_id, state in states:
            await self._close_state(context_id, state, interrupted=True)

    async def _close_state(
        self, context_id: str, state: _TTSContextState, *, interrupted: bool
    ) -> None:
        state.interrupted = interrupted
        state.utterance_done.set()
        try:
            # Bounded: a relay that stops reading must not hold the abort.
            await asyncio.wait_for(state.session.cancel(), _INTERRUPT_CANCEL_SECONDS)
        except (GatewayError, OSError, asyncio.TimeoutError, TimeoutError):
            if isinstance(self._client, RelaySpeechClient):
                self._native_failed = True
        finally:
            # Even when this handler is cancelled, the stream and its audio
            # reader are still shut.
            await self._shut_state(context_id, state, interrupted=interrupted)

    async def _shut_state(
        self, context_id: str, state: _TTSContextState, *, interrupted: bool
    ) -> None:
        try:
            # An interrupted utterance is aborted, not settled: no
            # session.close, no wait for the relay's terminal frame.
            abandon = getattr(state.session, "abandon", None) if interrupted else None
            await (abandon() if abandon is not None else state.session.aclose())
        except (GatewayError, OSError, RuntimeError):
            if isinstance(self._client, RelaySpeechClient):
                self._native_failed = True
        if state.task is not None and not state.task.done():
            state.task.cancel()
            await asyncio.gather(state.task, return_exceptions=True)
        if self._contexts.get(context_id) is state:
            self._contexts.pop(context_id, None)


@dataclass
class SpekoLLMSettings(LLMSettings):
    """Runtime-updatable settings for `SpekoLLMService`.

    Parameters:
        reasoning_effort: The Router's reasoning control, one of "none",
            "minimal", "low", "medium", "high" or "xhigh". None omits the
            field and keeps the provider's default. See `SpekoLLMService`.
        repetition_penalty: The Router's multiplicative repetition penalty,
            greater than 0 and at most 2 (1 is neutral). None omits the field.
            `frequency_penalty` and `presence_penalty` are Pipecat's own
            `LLMSettings` fields. See `SpekoLLMService`.
    """

    reasoning_effort: ReasoningEffort | None | _NotGiven = field(
        default_factory=lambda: NOT_GIVEN
    )
    repetition_penalty: float | None | _NotGiven = field(
        default_factory=lambda: NOT_GIVEN
    )


class SpekoLLMService(LLMService):
    """Stream a Pipecat universal LLM context through Speko Router.

    Router speaks a provider-neutral Responses-style protocol.  Pipecat's
    OpenAI-compatible universal context is normalized here instead of exposing
    provider SDK objects to the worker.

    `reasoning_effort` controls how much the model reasons before answering.
    Use "none" to turn reasoning off. "minimal" asks for the least the routed
    model allows (the Router maps it per provider), and "low" through "xhigh"
    ask for more. The default, None, sends no field and keeps the provider's
    default. Change it mid-conversation like temperature, with
    `LLMUpdateSettingsFrame(delta=SpekoLLMService.Settings(reasoning_effort=...))`.
    While reasoning is enabled (any value but "none") the Router refuses
    `temperature` and `top_p`, so leave both unset then.

    `frequency_penalty`, `presence_penalty` (-2 to 2, neutral 0) and
    `repetition_penalty` (greater than 0 and at most 2, neutral 1) guard
    against a model looping on one phrase. None, the default, sends no field.
    They update at runtime the same way. The Router applies a non-neutral
    penalty only on Together and Baseten: auto routing keeps the request to
    those models, and a model pinned elsewhere is refused.

    "none" is accepted on models that cannot reason, where it changes nothing
    (older Routers refuse it there, e.g. on gpt-4.1). Four models always reason
    and refuse "none", with "minimal" as their floor: Inception mercury-voice,
    gpt-oss-120b on Cerebras and Together, and Together zai-org/GLM-5.3-Flash.
    Every other value, "minimal" included, needs a model that can reason: the
    Router refuses it for a pinned model that cannot, and auto routing considers
    only models that can.
    """

    Settings = SpekoLLMSettings
    _settings: SpekoLLMSettings

    def __init__(
        self,
        client: RelayLLMClient | None = None,
        *,
        provider: str = "auto",
        model: str = "auto",
        objective: str = "balanced",
        max_output_tokens: int = 8_192,
        temperature: float | None = None,
        top_p: float | None = None,
        reasoning_effort: ReasoningEffort | None = None,
        frequency_penalty: float | None = None,
        presence_penalty: float | None = None,
        repetition_penalty: float | None = None,
        system_instruction: str | None = None,
        session_id: str = "",
        **kwargs: Any,
    ) -> None:
        if (provider == "auto") != (model == "auto"):
            raise ValueError("provider and model must both be auto or both be explicit")
        if max_output_tokens <= 0:
            raise ValueError("max_output_tokens must be positive")
        settings = SpekoLLMSettings(
            model=model,
            system_instruction=system_instruction,
            temperature=temperature,
            max_tokens=max_output_tokens,
            top_p=top_p,
            top_k=None,
            frequency_penalty=validate_penalty("frequency_penalty", frequency_penalty),
            presence_penalty=validate_penalty("presence_penalty", presence_penalty),
            seed=None,
            filter_incomplete_user_turns=False,
            user_turn_completion_config=None,
            reasoning_effort=validate_reasoning_effort(reasoning_effort),
            repetition_penalty=validate_penalty(
                "repetition_penalty", repetition_penalty
            ),
            extra={},
        )
        kwargs.setdefault("run_in_parallel", False)
        super().__init__(settings=settings, **kwargs)
        self._client = client or RelayLLMClient.from_env(session_id=session_id)
        self._owns_client = client is None
        self._provider = provider
        self._model = model
        self._objective = objective
        self._max_output_tokens = max_output_tokens
        self._temperature = temperature
        self._top_p = top_p

    def can_generate_metrics(self) -> bool:
        return True

    async def _update_settings(self, delta: LLMSettings) -> dict[str, Any]:
        # Settings deltas mark absent fields with Pipecat's own NOT_GIVEN, which
        # the context module's OpenAI-flavored is_given counts as given.
        if is_setting_given(delta.model):
            model = delta.model
            if not isinstance(model, str) or not model:
                raise ValueError("model must be a non-empty string")
            if (self._provider == "auto") != (model == "auto"):
                raise ValueError(
                    "runtime model updates cannot change between auto and explicit routing"
                )
        delta = _speko_llm_delta(delta)
        if is_setting_given(delta.reasoning_effort):
            validate_reasoning_effort(delta.reasoning_effort)
        for name in PENALTIES:
            value = getattr(delta, name)
            if is_setting_given(value):
                validate_penalty(name, value)
        changed = await super()._update_settings(delta)
        if "model" in changed:
            self._model = self._settings.model
        return changed

    async def cleanup(self) -> None:
        if self._owns_client:
            await self._client.aclose()
        await super().cleanup()

    async def run_inference(
        self,
        context: LLMContext,
        max_tokens: int | None = None,
        system_instruction: str | None = None,
    ) -> str | None:
        request = self._request(
            context,
            max_output_tokens=max_tokens,
            system_instruction=system_instruction,
        )
        text: list[str] = []
        events = self._client.stream_response(request)
        try:
            async for event, payload in events:
                if event == "response.text.delta":
                    text.append(str(payload.get("delta", "")))
        finally:
            await events.aclose()
        return "".join(text) or None

    @traced_llm
    async def _process_context(self, context: LLMContext) -> None:
        await self.start_ttfb_metrics()
        function_calls: list[FunctionCallFromLLM] = []
        first_output = True
        events = self._client.stream_response(self._request(context))
        try:
            async for event, payload in events:
                if event == "response.text.delta":
                    delta = str(payload.get("delta", ""))
                    if delta:
                        if first_output:
                            first_output = False
                            await self.stop_ttfb_metrics()
                        await self._push_llm_text(delta)
                    continue
                if event == "response.item.completed":
                    item = payload.get("item")
                    if not isinstance(item, dict) or item.get("type") != "function_call":
                        continue
                    if first_output:
                        first_output = False
                        await self.stop_ttfb_metrics()
                    arguments = item.get("arguments") or "{}"
                    try:
                        parsed_arguments = json.loads(arguments)
                    except (TypeError, json.JSONDecodeError):
                        await self.push_error("Speko Router returned invalid function arguments")
                        continue
                    if not isinstance(parsed_arguments, dict):
                        await self.push_error("Speko Router returned non-object function arguments")
                        continue
                    function_calls.append(
                        FunctionCallFromLLM(
                            context=context,
                            tool_call_id=str(item.get("call_id", "")),
                            function_name=str(item.get("name", "")),
                            arguments=parsed_arguments,
                        )
                    )
                    continue
                if event == "response.completed":
                    usage = payload.get("usage")
                    if isinstance(usage, dict):
                        await self.start_llm_usage_metrics(_llm_token_usage(usage))
        finally:
            await events.aclose()
            if first_output:
                await self.stop_ttfb_metrics()
        if function_calls:
            await self.run_function_calls(function_calls)

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        await super().process_frame(frame, direction)
        if not isinstance(frame, LLMContextFrame):
            await self.push_frame(frame, direction)
            return
        await self.push_frame(LLMFullResponseStartFrame())
        await self.start_processing_metrics()
        try:
            await self._process_context(frame.context)
        except asyncio.CancelledError:
            raise
        except (RelayError, OSError) as error:
            await self.push_error(
                f"Speko Router LLM failed{_relay_error_suffix(error)}",
                exception=error,
            )
        finally:
            await self.stop_processing_metrics()
            await self.push_frame(LLMFullResponseEndFrame())

    def _request(
        self,
        context: LLMContext,
        *,
        max_output_tokens: int | None = None,
        system_instruction: str | None = None,
    ) -> dict[str, Any]:
        if is_given(context.tool_choice):
            raise ValueError("Speko Router does not support Pipecat tool_choice")
        messages = list(context.get_messages())
        instruction = system_instruction or self._settings.system_instruction
        if instruction:
            messages.insert(0, {"role": "system", "content": instruction})
        request: dict[str, Any] = {
            "routing": (
                {"mode": "auto", "objective": self._objective}
                if self._provider == "auto"
                else {
                    "mode": "explicit",
                    "provider": self._provider,
                    "model": self._settings.model,
                }
            ),
            "input": _relay_input(messages),
            "max_output_tokens": max_output_tokens or self._settings.max_tokens,
        }
        if is_given(context.tools):
            tools = self.get_llm_adapter().from_standard_tools(context.tools)
            request["tools"] = [_relay_tool(tool) for tool in tools]
        if self._settings.temperature is not None:
            request["temperature"] = self._settings.temperature
        if self._settings.top_p is not None:
            request["top_p"] = self._settings.top_p
        reasoning_effort = self._settings.reasoning_effort
        if isinstance(reasoning_effort, str):
            request["reasoning_effort"] = reasoning_effort
        for name in PENALTIES:
            value = getattr(self._settings, name)
            if isinstance(value, (int, float)) and not isinstance(value, bool):
                request[name] = value
        return request


# The SpekoLLMSettings fields Pipecat's own LLMSettings lacks.
_SPEKO_LLM_FIELDS = ("reasoning_effort", "repetition_penalty")


def _speko_llm_delta(delta: LLMSettings) -> SpekoLLMSettings:
    """Return `delta` as a SpekoLLMSettings with Speko's fields out of `extra`.

    A plain `LLMSettings.from_mapping({"reasoning_effort": ...})` files a key
    Pipecat does not know under `extra`, where it would never reach the
    request yet would still show in tracing. Lift each Speko field onto the
    typed field so it is validated and applied like a typed update; a delta
    that sets both, differently, is ambiguous.
    """

    extra = dict(delta.extra)
    lifted = {name: extra.pop(name, NOT_GIVEN) for name in _SPEKO_LLM_FIELDS}
    if isinstance(delta, SpekoLLMSettings) and not any(
        is_setting_given(value) for value in lifted.values()
    ):
        return delta
    merged: dict[str, Any] = {}
    for name in _SPEKO_LLM_FIELDS:
        typed = getattr(delta, name, NOT_GIVEN)
        if (
            is_setting_given(lifted[name])
            and is_setting_given(typed)
            and lifted[name] != typed
        ):
            raise ValueError(
                f"{name} is set twice with different values (field and extra)"
            )
        merged[name] = typed if is_setting_given(typed) else lifted[name]
    values = {
        f.name: getattr(delta, f.name)
        for f in dataclasses.fields(delta)
        if f.name not in ("extra", *_SPEKO_LLM_FIELDS)
    }
    return SpekoLLMSettings(**values, **merged, extra=extra)


# How long a finishing stream waits for its last transcript.
_RECEIVE_GRACE_SECONDS = 5.0
_CONTINUATION_EVENTS = frozenset(
    {
        "session.reconnecting",
        "session.continued",
        "session.restarted",
        "session.gap",
    }
)

# Short aliases mirror the naming style of the existing LiveKit integration.
STT = SpekoSTTService
TTS = SpekoTTSService
LLM = SpekoLLMService


def _transcription_frame(
    event: CanonicalEvent, *, user_id: str, language: str
) -> TranscriptionFrame | InterimTranscriptionFrame | None:
    text = str(event.data.get("text", ""))
    if not text:
        return None
    result = {
        "provider_request_id": str(event.data.get("provider_request_id", "")),
        "extensions": event.extensions,
    }
    detected_language = str(
        event.data.get("language")
        or event.data.get("detected_language")
        or event.extensions.get("language", "")
        or language
    )
    result["language"] = detected_language
    try:
        frame_language: Language | None = Language(detected_language)
    except ValueError:
        frame_language = None
    if event.type == "transcript.delta":
        return InterimTranscriptionFrame(
            text=text,
            user_id=user_id,
            timestamp=time_now_iso8601(),
            language=frame_language,
            result=result,
        )
    if event.type == "transcript.final":
        return TranscriptionFrame(
            text=text,
            user_id=user_id,
            timestamp=time_now_iso8601(),
            language=frame_language,
            result=result,
            finalized=bool(event.data.get("speech_final", False)),
        )
    return None


def _stream_error(event: CanonicalEvent) -> GatewayError:
    retryable = event.data.get("retryable", True)
    return GatewayError(
        "Gateway provider stream failed",
        code=str(event.data.get("code", "")),
        source=str(event.data.get("source", "")),
        retryable=retryable if isinstance(retryable, bool) else True,
    )


def _gateway_failure(kind: str, error: BaseException) -> str:
    if isinstance(error, GatewayError):
        classification = "/".join(
            value for value in (error.source, error.code) if value
        )
        suffix = f" ({classification})" if classification else ""
    else:
        suffix = ""
    return f"Speko Gateway {kind} failed{suffix}"


def _relay_input(messages: Sequence[Any]) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for message in messages:
        if not isinstance(message, dict):
            continue
        role = str(message.get("role", ""))
        if role in ("system", "developer", "user", "assistant"):
            text = _message_text(message.get("content"))
            if text:
                items.append(
                    {
                        "type": "message",
                        "role": "system" if role == "developer" else role,
                        "content": [{"type": "text", "text": text}],
                    }
                )
            if role == "assistant":
                for call in message.get("tool_calls") or []:
                    if not isinstance(call, dict):
                        continue
                    function = call.get("function")
                    if not isinstance(function, dict):
                        continue
                    items.append(
                        {
                            "type": "function_call",
                            "call_id": str(call.get("id", "")),
                            "name": str(function.get("name", "")),
                            "arguments": str(function.get("arguments") or "{}"),
                        }
                    )
        elif role == "tool":
            items.append(
                {
                    "type": "function_result",
                    "call_id": str(message.get("tool_call_id", "")),
                    "result": _message_text(message.get("content")),
                }
            )
    return items


def _message_text(content: Any) -> str:
    if isinstance(content, str):
        return content
    if not isinstance(content, Sequence):
        return ""
    parts: list[str] = []
    for part in content:
        if isinstance(part, str):
            parts.append(part)
        elif isinstance(part, dict) and part.get("type") in ("text", "input_text"):
            parts.append(str(part.get("text", "")))
    return "".join(parts)


def _relay_tool(tool: Any) -> dict[str, Any]:
    if not isinstance(tool, dict) or tool.get("type") != "function":
        raise ValueError("Speko Router supports function tools only")
    function = tool.get("function")
    if not isinstance(function, dict) or not function.get("name"):
        raise ValueError("Speko Router received an invalid function tool")
    return {
        "name": str(function["name"]),
        "description": str(function.get("description", "")),
        "parameters": function.get("parameters") or {"type": "object", "properties": {}},
    }


def _llm_token_usage(usage: Mapping[str, Any]) -> LLMTokenUsage:
    cached = int(usage.get("cached_input_tokens", 0))
    reasoning = int(usage.get("reasoning_tokens", 0))
    prompt = (
        int(usage.get("input_tokens", 0))
        + cached
        + int(usage.get("cache_write_5m_tokens", 0))
        + int(usage.get("cache_write_1h_tokens", 0))
    )
    completion = int(usage.get("output_tokens", 0)) + reasoning
    return LLMTokenUsage(
        prompt_tokens=prompt,
        completion_tokens=completion,
        total_tokens=prompt + completion,
        cache_read_input_tokens=cached,
        reasoning_tokens=reasoning,
    )


def _relay_error_suffix(error: BaseException) -> str:
    if isinstance(error, RelayError) and error.code:
        return f" ({error.code})"
    return ""


__all__ = [
    "LLM",
    "STT",
    "TTS",
    "SpekoLLMService",
    "SpekoSTTService",
    "SpekoTTSService",
]
