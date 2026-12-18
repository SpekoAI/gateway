"""LiveKit Agents STT, TTS, and LLM implementations backed by Speko.

STT and TTS stream through the colocated local Speko Gateway socket. LLM
talks HTTPS to the hosted Speko Router (`router.speko.dev`) — a different
trust boundary: the conversation content travels to the relay.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import inspect
import logging
import uuid
import weakref
from collections.abc import (
    AsyncIterator,
    Awaitable,
    Callable,
    Iterator,
    Mapping,
    Sequence,
)
from contextvars import ContextVar
from typing import Any

import aiohttp
from livekit.agents import (
    DEFAULT_API_CONNECT_OPTIONS,
    NOT_GIVEN,
    Agent,
    AgentSession,
    APIConnectionError,
    APIConnectOptions,
    NotGivenOr,
    get_job_context,
    llm,
    stt,
    tts,
    utils,
    vad,
)
from livekit.agents.llm.tool_context import get_raw_function_info
from livekit.agents.utils import is_given
from livekit.agents.voice import io as voice_io

from ._livekit_bridge import (
    LiveKitSpeechEvent,
    LiveKitSTTBridge,
    LiveKitSTTStream,
    LiveKitTTSBridge,
    LiveKitTTSEvent,
    LiveKitTTSStream,
)
from ._livekit_draining_vad import DrainingVAD
from ._livekit_local_transcript import (
    bind_local_transcript,
    observe_local_wrappers,
    restore_local_transcript,
)
from ._livekit_native_input import (
    NativeInputBinding,
    bind_native_input,
    native_input_timeline,
)
from ._livekit_native_speaker import NativeSpeechData, bind_native_speaker_timing
from ._livekit_native_stt import NativeSpeechStream
from ._livekit_native_transcript import (
    bind_native_transcript,
    restore_native_transcript,
)
from ._livekit_native_tts import NativeTTS, NativeTTSReply
from ._livekit_native_turns import NativeTurnPolicy
from ._livekit_tts_text import NativeTextBuffer, _abbreviation
from ._speech_client import SpeechClient
from ._tts_neutral import neutral_provider_options
from ._voice import CredentialSource, stt_options_payload, tts_options_payload
from .client import CanonicalEvent, GatewayClient, GatewayError
from .probe import report_leg as _report_probe_leg
from .probe import report_marker as _report_probe_marker
from .relay import (
    PENALTIES,
    ReasoningEffort,
    RelayError,
    RelayLLMClient,
    validate_penalty,
    validate_reasoning_effort,
)
from .relay_speech import RelaySpeechClient

__all__ = [
    "LLM",
    "STT",
    "TTS",
    "DrainingVAD",
    "SpeechBoundary",
    "bind_tts_reply",
    "realtime_options",
]

_tts_reply: ContextVar[object | None] = ContextVar("speko.tts.reply", default=None)


@contextlib.contextmanager
def bind_tts_reply(owner: object | None) -> Iterator[None]:
    """Bind the token passed to prepare_replacement while creating a TTS stream."""
    token = _tts_reply.set(owner)
    try:
        yield
    finally:
        _tts_reply.reset(token)


def realtime_options(client: RelaySpeechClient) -> dict[str, Any]:
    """Run LiveKit's own OpenAI, xAI or GPT-Live model through Speko.

    ``openai.realtime.RealtimeModel(model="gpt-realtime-2.1", **realtime_options(c))``,
    ``xai.realtime.RealtimeModel`` or ``openai.realtime.GPTLiveModel``, on
    LiveKit 1.8 or later. GPT-Live needs a client on the native sidecar socket.
    The relay forwards the vendor's native protocol, so the plugin is unchanged.
    Each connection is its own admission; see the README for recycling.
    """
    if not isinstance(client, RelaySpeechClient):
        raise TypeError("realtime_options requires a RelaySpeechClient")
    return {
        "base_url": f"{client._origin}/v1",
        "api_key": client._api_key,
        "http_session": client._session,
        # A failed connection is not reopened as a new paid admission.
        "conn_options": dataclasses.replace(DEFAULT_API_CONNECT_OPTIONS, max_retry=0),
    }


def _speech_connect_options(
    client: SpeechClient, options: APIConnectOptions
) -> APIConnectOptions:
    # Some supported LiveKit releases retry STT regardless of error.retryable;
    # outer chunked synthesis can also replay input. Fence every framework loop.
    return (
        dataclasses.replace(options, max_retry=0)
        if isinstance(client, RelaySpeechClient)
        else options
    )


_logger = logging.getLogger(__name__)


def _report_stream_leg(kind: str, stream: Any) -> None:
    """Attach a Gateway stream's leg identity to the active probe, if any.

    Strictly a no-op without an active probe; the getattr defaults keep it a
    no-op for test fakes that carry no Gateway session identifiers.
    """

    _report_probe_leg(
        kind,
        session_id=str(getattr(stream, "session_id", "") or ""),
        attempt_id=str(getattr(stream, "attempt_id", "") or ""),
    )


def _speech_data(event: LiveKitSpeechEvent, language: str) -> NativeSpeechData:
    data = NativeSpeechData(
        language=event.language or language,
        text=event.text,
        speaker_id=event.speaker_id,
        start_time=event.start_time or 0.0,
        end_time=event.end_time or 0.0,
    )
    data.speaker_segments = tuple(_speech_data(part, language) for part in event.speaker_segments)
    data.canonical_text = event.canonical_text
    data._local_part_text = event.text
    return data


# STTCapabilities fields added after livekit-agents 1.4.5: keyterms and
# chat_context in 1.6.5, manual_flush in 1.8.9.
_NEWER_STT_CAPABILITIES = frozenset({"keyterms", "chat_context", "manual_flush"})

# Providers for which LiveKit may flush the stream at the end of the user's
# turn (livekit-agents >= 1.8.9 `manual_flush`: VAD end of speech, a turn
# detector's end-of-turn verdict, or commit_user_turn). The flush becomes
# audio.commit, which the Soniox adapter sends as Soniox's `finalize`: the final
# then arrives a few hundred milliseconds after the user stops instead of when
# Soniox's own endpointer fires, which can hold a turn for its whole 2 s
# maximum endpoint delay. Other providers and "auto" (route unknown here) keep
# waiting for the provider's endpointer: a commit is a no-op on Deepgram Flux
# (so commit_user_turn would skip the silence LiveKit otherwise pushes), drops
# a sub-50 ms AssemblyAI tail, ends input on Gladia and Gemini, and
# transcribes a buffered batch on Hamsa. Known cost: when commit_user_turn
# flushes audio that holds no new words, Soniox answers with an empty final,
# which this plugin does not forward, so LiveKit waits out its
# transcript_timeout. Without the flush it already waited that long unless a
# final had arrived in the previous 0.5 s. Omi's adapter sends the same
# commit as Omi's `finalize`, which the live probe (2026-11-06) measured at
# about 50 ms server-side; the session stays open after it.
_FLUSH_ON_TURN_END_PROVIDERS = frozenset({"soniox", "omi"})

# Agent text rides the STT socket in pieces well under the Gateway's
# 4096-character bound on one text.append.
_AGENT_TEXT_PIECE = 2048
# Pieces waiting on a slow socket before newer text is dropped. An end of
# turn is never dropped: losing one would join the next agent turn to this.
_AGENT_TEXT_BACKLOG = 256
# How long a finishing stream waits for queued agent text to go out.
_AGENT_TEXT_DRAIN_SECONDS = 1.0
_AGENT_TURN_END = object()
_AGENT_TEXT_STOP = object()
# Markup longer than this is not held back waiting for its close; it goes
# out as text.
_MARKUP_HOLD = 64
# A Markdown link whose ")" has not come within this many characters of its
# "](" is not a link: it goes out as text, as LiveKit's Markdown filter
# leaves it for the TTS.
_LINK_URL_LIMIT = 512


def _stt_capabilities(**declared: Any) -> stt.STTCapabilities:
    """Build STTCapabilities, omitting newer fields the installed release lacks.

    Both newer fields default to False and nothing in a release that predates
    them reads them, so omitting them changes no behavior; keywords still reach
    the Gateway through the STT options payload. Any other unknown field still
    raises, so a typo is not silently dropped.
    """

    known = {field.name for field in dataclasses.fields(stt.STTCapabilities)}
    return stt.STTCapabilities(
        **{
            name: value
            for name, value in declared.items()
            if name in known or name not in _NEWER_STT_CAPABILITIES
        }
    )


class STT(stt.STT):
    """Stream speech through a colocated Speko Gateway."""

    def __init__(
        self,
        client: SpeechClient | None = None,
        *,
        language: str = "en",
        model: str = "auto",
        provider: str = "auto",
        credential_source: CredentialSource = "auto",
        sample_rate: int = 16_000,
        diarization: bool | None = None,
        keywords: Sequence[str] | None = None,
        noise_reduction: bool | None = None,
        provider_options: Mapping[str, Mapping[str, Any]] | None = None,
        turn_vad: vad.VAD | None = None,
        auto_reconnect: bool | None = None,
        on_continuation: Callable[[CanonicalEvent], None] | None = None,
        agent_text: bool | None = None,
        drop_final: Callable[..., bool | Awaitable[bool]] | None = None,
        session_stream: bool = False,
        stt_turns: bool = False,
    ) -> None:
        # session_stream (native relay STT, streaming only): one relay request
        # for the stream's life, opened at the first speech, instead of one per
        # VAD turn. Every frame after it goes to the provider, silence included;
        # a VAD end of speech sends input.commit and the turn forms from that
        # commit's answer. Speaker labels keep one scope for the request. Needs
        # auto_reconnect=False: a dropped request is not replayed.
        # stt_turns (needs session_stream): asks the relay for the provider's
        # own end of turn (speech.ended), for LiveKit's turn_detection="stt".
        # When granted, the stream behaves as LiveKit's Soniox and AssemblyAI
        # plugins: words open START_OF_SPEECH, speech.ended publishes the
        # turn's finals and END_OF_SPEECH, and the framework commits on it
        # without the native commit gate. When not granted, turns end at the
        # VAD as with session_stream alone.
        # drop_final (native relay STT, streaming only): called as
        # drop_final(text, final=True) when each provider final arrives, and
        # applied when its request ends, before the turn is formed. True drops
        # it: it never reaches the turn, the framework or its commit. Any other
        # answer, an exception, or no answer within DROP_FINAL_TIMEOUT_S of the
        # final's arrival keeps it. Called as drop_final(text, final=False) for
        # each interim, it must answer at once (an awaitable keeps it); a
        # dropped interim reaches the framework empty. It runs on the event
        # loop: a synchronous answer must be quick.
        # agent_text also sends the provider what the agent says, so it can
        # read the caller's reply in context (Soniox stt-rt-v6 on a direct
        # provider connection; the Gateway refuses other routes at create).
        # Wire it with agent_text_output().
        if agent_text and isinstance(client, RelaySpeechClient):
            raise ValueError("agent_text needs a colocated Speko Gateway, not the native relay")
        # auto_reconnect continues a dropped relay STT stream in a new session
        # (speko_gateway._relay_continuation). Not passed (None): only a
        # stream with exact seams (covered_ms) continues; True: every stream.
        # Clients other than RelaySpeechClient ignore it.
        # on_continuation receives its session.reconnecting, continued,
        # restarted and gap events.
        if isinstance(client, RelaySpeechClient) and turn_vad is None:
            raise ValueError(
                "Native relay STT requires a local turn_vad for speech boundaries"
            )
        if session_stream and not isinstance(client, RelaySpeechClient):
            raise ValueError("session_stream needs the native relay (RelaySpeechClient)")
        if stt_turns and not session_stream:
            raise ValueError("stt_turns needs session_stream=True")
        if session_stream and auto_reconnect is not False:
            raise ValueError("session_stream needs auto_reconnect=False: a session-long request is never replayed")
        self._session_stream = session_stream
        self._stt_turns = stt_turns
        self._turn_vad = turn_vad if isinstance(client, RelaySpeechClient) else None
        self._native_failed = False
        # Options are declared here and enforced at session create: a provider
        # that cannot honor a canonical ask refuses the session with the option
        # named (`stt_option_unsupported`), so the capabilities declared below
        # are honest for every session that actually opens. With provider
        # "auto", routing may refuse an ask nondeterministically — pin the
        # provider for deterministic behavior.
        self._stt_options = stt_options_payload(
            diarization=diarization,
            keywords=keywords,
            noise_reduction=noise_reduction,
            provider_options=provider_options,
            agent_text=agent_text,
        )
        self._agent_text = bool(agent_text)
        self._agent_text_output: _AgentTextOutput | None = None
        self._agent_text_scope: object | None = None
        super().__init__(
            capabilities=_stt_capabilities(
                streaming=True,
                interim_results=True,
                diarization=bool(diarization),
                aligned_transcript=False,
                offline_recognize=True,
                keyterms=bool(keywords),
                chat_context=False,
                manual_flush=provider.strip().lower() in _FLUSH_ON_TURN_END_PROVIDERS
                and not isinstance(client, RelaySpeechClient),
            )
        )
        self._client = client or GatewayClient.from_env()
        self._owns_client = client is None
        self._language = language
        self._model = model
        self._provider_name = provider
        self._credential_source = credential_source
        self._sample_rate = sample_rate
        self._auto_reconnect = auto_reconnect
        self._on_continuation = on_continuation
        self._drop_final = drop_final
        self._streams: weakref.WeakSet[stt.RecognizeStream] = weakref.WeakSet()
        # The provider's end-of-turn silences last asked for (update_turn_silence).
        self._turn_silence: tuple[int, int] | None = None
        self._bound_agent: Agent | None = None
        self._bound_session: AgentSession | None = None
        self._turn_binding: tuple[Any, Any, Any] | None = None
        self._native_transcript_binding: tuple[Any, Any, Any] | None = None
        self._turn_listener: Any = None
        self._complete_turn: Callable[[str | None], None] | None = None
        self._native_wrappers: dict[int, tuple[Any, Any, Any]] = {}
        self._native_input_binding: NativeInputBinding | None = None
        self._native_deferred_turn: tuple[Any, bool] | None = None
        self._native_turn_rearmed = False
        self._native_reconsider_scheduled = False
        self._native_turn_policy: NativeTurnPolicy | None = None
        self._local_transcript_bindings: weakref.WeakSet[Any] = weakref.WeakSet()
        if not isinstance(self._client, RelaySpeechClient):
            observe_local_wrappers(self)

    def prewarm(self) -> None:
        if not isinstance(self._client, RelaySpeechClient):
            bind_local_transcript(self)

    def agent_text_output(
        self, next_in_chain: voice_io.TextOutput | None = None
    ) -> voice_io.TextOutput:
        """A transcription output that sends the agent's words to this STT.

        Pass it as ``room_io.TextOutputOptions(next_in_chain=...)``: RoomIO's
        transcript synchronizer then releases the words as their audio plays
        and stops at an interruption, so the provider hears what the caller
        heard. It forwards everything to ``next_in_chain`` unchanged.

        Call it in the job entrypoint: the text then reaches only streams
        that this job opens. Within a job every open stream of this STT
        receives it, so use one STT per AgentSession. Needs
        ``STT(agent_text=True)``.
        """
        if not self._agent_text:
            raise ValueError("agent_text_output() needs STT(agent_text=True)")
        if self._agent_text_output is not None:
            raise ValueError("agent_text_output() was already called; use one STT per AgentSession")
        self._agent_text_scope = _job_scope()
        self._agent_text_output = _AgentTextOutput(self, next_in_chain)
        return self._agent_text_output

    def _agent_text_streams(self) -> list[SpeechStream]:
        scope = self._agent_text_scope
        return [
            stream
            for stream in list(self._streams)
            if isinstance(stream, SpeechStream)
            and (scope is None or stream._agent_text_scope is scope)
        ]

    def _push_agent_text(self, text: str) -> None:
        for stream in self._agent_text_streams():
            stream._push_agent_text(text)

    def _end_agent_turn(self) -> None:
        for stream in self._agent_text_streams():
            stream._end_agent_turn()

    def bind_agent(self, agent: Agent) -> None:
        """Locate the owned session through its initial Agent at stream start.

        The binding follows that session across Agent handoffs. Public Agent
        lifecycle hooks remain untouched, including turns that skip a reply.
        """
        if not isinstance(self._client, RelaySpeechClient):
            return
        if self._bound_agent is not None or self._bound_session is not None:
            raise ValueError("Native STT is already bound to an AgentSession")
        self._bound_agent = agent
        self._native_input_binding = bind_native_input(self, agent=agent)

    def bind_session(
        self, session: AgentSession, *, complete_turn: Callable[[str | None], None] | None = None
    ) -> None:
        """Bind native turn ownership before starting the supplied session.

        A complete-turn consumer takes the response slot. The framework commits
        without replying. It notifies the consumer only for exact canonical text
        backed by the active native stream after consuming all its finals and
        inspecting audio through the framework's commit attempt. An accepted
        boundary without that evidence delivers None.

        A stalled audio source, an unstamped recovery backlog or a delayed
        boundary can leave a turn without decision evidence. The consumer
        must scope retirement to its active recipient capture.
        """
        if not isinstance(self._client, RelaySpeechClient):
            if complete_turn is not None:
                raise ValueError("Complete turns require native relay STT")
            return
        if self._bound_agent is not None or self._bound_session is not None:
            raise ValueError("Native STT is already bound to an AgentSession")
        if complete_turn is not None and (
            self._stt_turns or self._session_stream or self._drop_final is not None
        ):
            raise ValueError("Complete turns require local detection and unfiltered terminal-drained requests")
        if complete_turn is not None:
            self._require_private_model(session.llm)
        self._bound_session = session
        self._complete_turn = complete_turn
        self._native_input_binding = bind_native_input(self, session=session)

    @staticmethod
    def _require_private_model(model: Any) -> None:
        if getattr(getattr(model, "capabilities", None), "turn_detection", False):
            raise ValueError("Complete turns require server turn detection disabled before startup")

    def _restore_turn_binding(self) -> None:
        restore_native_transcript(self)
        if self._native_turn_policy is not None:
            self._native_turn_policy.close()
            self._native_turn_policy = None
        self._native_deferred_turn = None
        self._native_turn_rearmed = False
        if self._turn_binding is not None:
            activity, original, completed = self._turn_binding
            if activity.on_end_of_turn is completed:
                activity.on_end_of_turn = original
            if getattr(activity, "_speko_native_stt_turn_owner", None) is self:
                del activity._speko_native_stt_turn_owner
            self._turn_binding = None

    def _owns_native_recognition(self, candidate: Any) -> bool:
        """Resolve SDK wrappers without granting automatic model failover."""
        visited: set[int] = set()

        def owns(model: Any) -> bool:
            if model is self:
                return True
            if id(model) in visited:
                return False
            visited.add(id(model))
            if isinstance(model, stt.MultiSpeakerAdapter):
                # Older supported SDKs expose only _stt; newer ones also
                # provide wrapped_stt. The adapter forwards this same stream.
                if not owns(getattr(model, "wrapped_stt", model._stt)):
                    return False
                if (
                    model._suppress_background
                    or model._primary_format != "{text}"
                    or model._background_format != "{text}"
                ):
                    raise ValueError(
                        "Native STT turn ownership requires a transcript-preserving MultiSpeakerAdapter"
                    )
                self._fence_native_wrapper(model)
                return True
            if isinstance(model, stt.FallbackAdapter):
                models = model._stt_instances
                if not any(owns(child) for child in models):
                    return False
                if len(models) != 1:
                    raise ValueError(
                        "Native STT model fallback requires a control-plane recovery decision"
                    )
                self._fence_native_wrapper(model)
                return True
            return False

        return owns(candidate)

    def _fence_native_wrapper(self, wrapper: Any) -> None:
        if id(wrapper) in self._native_wrappers:
            return
        original = wrapper.stream

        def stream(*args: Any, **kwargs: Any) -> Any:
            # Some wrappers construct their child asynchronously. Fence the
            # wrapper's synchronous entry too, so nested fallback recovery
            # cannot hide an ambiguous native outcome in an SDK retry loop.
            self._check_native_admission()
            result = original(*args, **kwargs)
            if isinstance(wrapper, stt.MultiSpeakerAdapter):
                bind_native_speaker_timing(result, unsupported=lambda: setattr(self, "_native_failed", True))
            return result

        wrapper.stream = stream
        self._native_wrappers[id(wrapper)] = (wrapper, original, stream)

    def _bind_native_activity(self, *, require_owner: bool = False) -> None:
        if self._bound_session is None:
            try:
                assert self._bound_agent is not None
                self._bound_session = self._bound_agent.session
                self._bound_agent = None
            except RuntimeError:
                raise ValueError(
                    "Native STT streaming requires a running AgentSession"
                ) from None
        # current_agent can announce a handoff target before its activity is
        # active. The actual session activity owns recognition and its commits.
        activity = getattr(self._bound_session, "_activity", None)
        if activity is None:
            raise ValueError(
                "Native STT streaming requires a running AgentSession"
            )
        if not self._owns_native_recognition(activity.stt):
            # Another native model may be bound to this same session for a
            # later Agent. Only the active recognition owner can wrap its
            # turn callback; passive listeners must never wrap each other.
            self._restore_turn_binding()
            if require_owner:
                raise ValueError(
                    "Native STT requires the active recognition model or a supported wrapper"
                )
            return
        restore_local_transcript(activity)
        if self._turn_listener is None:
            # A retained pipeline can publish while its SDK consumer is
            # detached and the previous activity is still current. Observe
            # the session's synchronous handoff and transcript-consumption
            # events too, before the receiving activity can commit that final.
            def observe_activity(_event: Any) -> None:
                if getattr(self._bound_session, "_activity", None) is not None:
                    self._bind_native_activity()
                    if self._native_turn_policy is not None:
                        asyncio.get_running_loop().call_soon(self._native_turn_policy.changed.set)
                    self._schedule_native_reconsider()

            self._turn_listener = observe_activity
            self._bound_session.on("conversation_item_added", observe_activity)
            self._bound_session.on("user_input_transcribed", observe_activity)
        previous = getattr(activity, "_speko_native_stt_turn_owner", None)
        if previous is not None and previous is not self:
            # update_options swaps recognition on this same activity before
            # the previous model's session listener gets a chance to run.
            # Restore its callback before capturing our own predecessor.
            previous._restore_turn_binding()
        original = getattr(activity, "on_end_of_turn", None)
        if self._turn_binding is not None:
            bound, _, completed = self._turn_binding
            if bound is activity and original is completed:
                if getattr(activity, "_audio_recognition", None) is not None:
                    bind_native_transcript(self, activity._audio_recognition)
                if self._native_turn_policy is not None:
                    self._native_turn_policy.refresh()
                return
        self._restore_turn_binding()
        original = getattr(activity, "on_end_of_turn", None)
        if not callable(original) or inspect.iscoroutinefunction(original):
            raise ValueError("Unsupported native AgentSession turn interface")

        def activity_accepts() -> bool:
            return (
                getattr(self._bound_session, "_activity", None) is activity
                and self._owns_native_recognition(activity.stt)
                and not activity._scheduling_paused
                and not getattr(activity, "_new_turns_blocked", False)
                and not activity._audio_recognition._closing.is_set()
            )

        exclusive = self._complete_turn is not None
        if exclusive:
            # LiveKit 1.4 exposes these settings on the session and model.
            # Newer releases resolve overrides on the activity.
            preemption = getattr(activity, "preemptive_generation_opts", None)
            preemptive = (
                self._bound_session.options.preemptive_generation
                if preemption is None
                else preemption["enabled"]
            )
            capabilities = getattr(activity.llm, "capabilities", None)
            server_turns = getattr(
                activity, "_rt_turn_detection_enabled", getattr(capabilities, "turn_detection", False)
            )
            if preemptive or server_turns:
                raise ValueError("Complete turns require local turn taking with preemptive replies disabled")

        def committed(info: Any) -> bool:
            if self._native_failed:
                return False
            streams = [stream for stream in self._streams if isinstance(stream, NativeSpeechStream)]
            complete_turn = self._complete_turn
            if any(
                not stream.permits_framework_commit(
                    info.new_transcript, attempt=True, complete=exclusive
                )
                for stream in streams
            ):
                previous = self._native_deferred_turn
                self._native_deferred_turn = (
                    activity,
                    info.skip_reply
                    or exclusive
                    or (previous[1] if previous is not None and previous[0] is activity else False),
                )
                self._native_turn_rearmed = False
                return False
            previous = self._native_deferred_turn
            if not info.skip_reply and (
                exclusive or previous is not None and previous[0] is activity and previous[1]
            ):
                info = dataclasses.replace(info, skip_reply=True)
            canonical = (
                complete_turn is not None
                and activity_accepts()
                and sum(stream.complete_framework_turn(info.new_transcript) for stream in streams) == 1
            )
            accepted = original(info)
            if accepted is True:
                self._native_deferred_turn = None
                self._native_turn_rearmed = False
                for stream in streams:
                    stream.acknowledge_turn(info.new_transcript)
                if complete_turn is not None:
                    transcript = info.new_transcript if canonical else None
                    notify(complete_turn, transcript)
            return accepted

        def notify(observer: Callable[[str | None], None], transcript: str | None) -> None:
            if self._complete_turn is not observer or not activity_accepts():
                return
            try:
                observer(transcript)
            except asyncio.CancelledError:
                return
            except Exception:  # noqa: BLE001 - isolate consumer errors without logging private text
                _logger.warning("Native complete-turn observer failed")

        activity.on_end_of_turn = committed
        activity._speko_native_stt_turn_owner = self
        # A final may still be waiting on the SDK's endpoint timer after
        # STT closes. This private activity must stay silent for its lifetime.
        # Capture only its SDK hook, never the old observer or stream.
        def silent_commit(info: Any) -> bool:
            return original(dataclasses.replace(info, skip_reply=True))

        self._turn_binding = (activity, silent_commit if exclusive else original, committed)
        if getattr(activity, "_audio_recognition", None) is not None:
            bind_native_transcript(self, activity._audio_recognition)
            self._native_turn_policy = NativeTurnPolicy(activity._audio_recognition)

    async def _native_continuation_delay(
        self, transcript: str, gap: float
    ) -> float | None:
        if self._native_turn_policy is None:
            return None
        return await self._native_turn_policy.delay_for(transcript, gap)

    def _schedule_native_reconsider(self) -> None:
        if self._native_failed:
            return
        if self._complete_turn is not None and self._native_deferred_turn is None:
            activity = getattr(self._bound_session, "_activity", None)
            if activity is not None and any(
                isinstance(stream, NativeSpeechStream) and stream.awaiting_next_framework_turn()
                for stream in self._streams
            ):
                self._native_deferred_turn = (activity, True)
        if (
            self._native_deferred_turn is not None
            and not self._native_turn_rearmed
            and not self._native_reconsider_scheduled
        ):
            self._native_reconsider_scheduled = True
            asyncio.get_running_loop().call_soon(self._reconsider_native_turn)

    def _reconsider_native_turn(self) -> None:
        self._native_reconsider_scheduled = False
        deferred = self._native_deferred_turn
        if (
            deferred is None
            or self._native_turn_rearmed
            or getattr(self._bound_session, "_activity", None) is not deferred[0]
        ):
            return
        recognition = deferred[0]._audio_recognition
        if recognition._closing.is_set():
            return
        transcript = recognition._audio_transcript
        if not transcript or any(
            isinstance(stream, NativeSpeechStream)
            and not stream.permits_framework_commit(transcript, complete=self._complete_turn is not None)
            for stream in list(self._streams)
        ):
            return
        if self._native_turn_policy is not None:
            self._native_turn_rearmed = True
            self._native_turn_policy.reconsider(skip_reply=deferred[1])

    @property
    def model(self) -> str:
        return self._model

    @property
    def provider(self) -> str:
        return "speko"

    async def recognize(
        self,
        buffer: Any,
        *,
        language: NotGivenOr[str] = NOT_GIVEN,
        conn_options: APIConnectOptions = DEFAULT_API_CONNECT_OPTIONS,
    ) -> stt.SpeechEvent:
        return await super().recognize(
            buffer,
            language=language,
            conn_options=_speech_connect_options(self._client, conn_options),
        )

    async def _recognize_impl(
        self,
        buffer: Any,
        *,
        language: NotGivenOr[str] = NOT_GIVEN,
        conn_options: APIConnectOptions,
    ) -> stt.SpeechEvent:
        stream = self._stream(
            language=language, conn_options=conn_options, recognize=True
        )
        try:
            frames = buffer if isinstance(buffer, list) else [buffer]
            for frame in frames:
                stream.push_frame(frame)
            stream.end_input()
            final: stt.SpeechEvent | None = None
            segments: list[stt.SpeechData] = []
            canonical_parts: list[str] = []
            async for event in stream:
                if event.type == stt.SpeechEventType.FINAL_TRANSCRIPT:
                    segments.extend(event.alternatives)
                    data = event.alternatives[0]
                    canonical = getattr(data, "canonical_text", None)
                    if canonical is None:
                        canonical = data.text
                    if canonical:
                        canonical_parts.append(canonical)
                    final = event
            if final is None:
                raise APIConnectionError("Speko STT ended without a final transcript")
            if segments:
                if len(segments) > 1:
                    final = stt.SpeechEvent(
                        type=stt.SpeechEventType.FINAL_TRANSCRIPT,
                        request_id=final.request_id,
                        alternatives=[NativeSpeechData(
                            language=segments[-1].language,
                            text="",
                            start_time=segments[0].start_time,
                            end_time=segments[-1].end_time,
                        )],
                    )
                final.alternatives[0].text = " ".join(canonical_parts)
                final.alternatives[0].canonical_text = final.alternatives[0].text
                final.alternatives[0].speaker_segments = tuple(segments) if len(segments) > 1 else ()
            return final
        finally:
            await stream.aclose()

    def stream(
        self,
        *,
        language: NotGivenOr[str] = NOT_GIVEN,
        conn_options: APIConnectOptions = DEFAULT_API_CONNECT_OPTIONS,
        manual_turns: bool = False,
    ) -> stt.RecognizeStream:
        return self._stream(
            language=language,
            conn_options=conn_options,
            recognize=False,
            manual_turns=manual_turns,
        )

    def _stream(
        self,
        *,
        language: NotGivenOr[str],
        conn_options: APIConnectOptions,
        recognize: bool,
        manual_turns: bool = False,
    ) -> stt.RecognizeStream:
        self._check_native_admission()
        if (
            isinstance(self._client, RelaySpeechClient)
            and not recognize
            and not manual_turns
            and self._bound_agent is None
            and self._bound_session is None
        ):
            raise ValueError(
                "Native STT streaming requires bind_agent() or bind_session() before AgentSession starts; explicit event consumers use manual_turns=True"
            )
        conn_options = _speech_connect_options(self._client, conn_options)
        resolved_language = str(language) if is_given(language) else self._language
        bridge = LiveKitSTTBridge(
            self._client,
            language=resolved_language,
            model=self._model,
            provider=self._provider_name,
            credential_source=self._credential_source,
            stt_options=self._stt_options,
            auto_reconnect=self._auto_reconnect,
            on_continuation=self._on_continuation,
            turn_events=self._stt_turns and not recognize,
        )
        if isinstance(self._client, RelaySpeechClient):
            def prepare_native_turn() -> None:
                self._check_native_admission()
                if not recognize and not manual_turns:
                    self._bind_native_activity(require_owner=True)

            if not recognize and not manual_turns:
                self._bind_native_activity(require_owner=True)
            stream = NativeSpeechStream(
                stt_instance=self,
                bridge=bridge,
                language=resolved_language,
                conn_options=conn_options,
                sample_rate=self._sample_rate,
                turn_vad=None if recognize else self._turn_vad,
                mark_failed=lambda: setattr(self, "_native_failed", True),
                report_open=lambda stream: _report_stream_leg("stt", stream),
                check_admission=prepare_native_turn,
                wait_for_turn_commit=not recognize and not manual_turns,
                continuation_delay=self._native_continuation_delay,
                reconsider_turn=self._schedule_native_reconsider,
                drop_final=None if recognize else self._drop_final,
                input_timeline=native_input_timeline(self._native_input_binding) if not recognize and not manual_turns else None,
                session_stream=self._session_stream and not recognize,
                stt_turns=self._stt_turns and not recognize,
                turn_silence=lambda: self._turn_silence,
            )
        else:
            bind_local_transcript(self)
            stream = SpeechStream(
                stt_instance=self,
                bridge=bridge,
                language=resolved_language,
                conn_options=conn_options,
                sample_rate=self._sample_rate,
                agent_text=self._agent_text and not recognize,
            )
        self._streams.add(stream)
        return stream

    async def update_turn_silence(self, min_ms: int, max_ms: int) -> None:
        """Change the silences after which the provider ends the caller's turn
        (AssemblyAI's min_turn_silence and max_turn_silence), on every open
        native relay request and on each one opened later. A relay or route
        that does not offer the update keeps the silences the stream opened
        with: nothing is sent and nothing fails."""
        value = (int(min_ms), int(max_ms))
        self._turn_silence = value
        for stream in list(self._streams):
            if isinstance(stream, NativeSpeechStream):
                await stream._apply_turn_silence()

    def _check_native_admission(self) -> None:
        if isinstance(self._client, RelaySpeechClient) and self._native_failed:
            # LiveKit's outer AgentSession pump can ignore retryable=False.
            # A non-API error stops that recovery loop before another request.
            raise GatewayError(
                "Native Speko STT requires a control-plane recovery decision",
                source="relay",
                code="recovery_required",
                retryable=False,
            )

    async def aclose(self) -> None:
        self._complete_turn = None
        if self._bound_session is not None and self._turn_listener is not None:
            self._bound_session.off("conversation_item_added", self._turn_listener)
            self._bound_session.off("user_input_transcribed", self._turn_listener)
            self._turn_listener = None
        for stream in list(self._streams):
            await stream.aclose()
        self._streams.clear()
        for binding in list(self._local_transcript_bindings):
            binding.release(self)
        self._local_transcript_bindings.clear()
        self._restore_turn_binding()
        for wrapper, original, stream in self._native_wrappers.values():
            if wrapper.stream is stream:
                wrapper.stream = original
        self._native_wrappers.clear()
        if self._native_input_binding is not None:
            self._native_input_binding.release(self)
            self._native_input_binding = None
        self._bound_agent = None
        self._bound_session = None
        if self._owns_client:
            await self._client.aclose()


class SpeechStream(stt.RecognizeStream):
    def __init__(
        self,
        *,
        stt_instance: STT,
        bridge: LiveKitSTTBridge,
        language: str,
        conn_options: APIConnectOptions,
        sample_rate: int,
        agent_text: bool = False,
    ) -> None:
        super().__init__(
            stt=stt_instance,
            conn_options=conn_options,
            sample_rate=sample_rate,
        )
        self._bridge = bridge
        self._language = language
        self._request_id = utils.shortuuid()
        self._local_group: str | None = None
        self._gateway_stream: LiveKitSTTStream | None = None
        self._speaking = False
        self._saw_final_for_turn = False
        self._awaiting_final = False
        # Agent text is accepted only while a Gateway session that asked for
        # it is open; each retry of _run opens its own.
        self._takes_agent_text = agent_text
        self._agent_text_scope = _job_scope() if agent_text else None
        self._agent_text_queue: asyncio.Queue[object] | None = None
        self._agent_text_task: asyncio.Task[None] | None = None
        self._agent_text_dropped = False

    async def _run(self) -> None:
        first_frame = None
        async for item in self._input_ch:
            if isinstance(item, self._FlushSentinel):
                continue
            first_frame = item
            break
        if first_frame is None:
            return

        try:
            self._gateway_stream = await self._bridge.start(first_frame)
            _report_stream_leg("stt", self._gateway_stream)
            await self._gateway_stream.push_frame(first_frame)
            if self._takes_agent_text:
                self._start_agent_text(self._gateway_stream)
            send_task = asyncio.create_task(
                self._send_audio(), name="speko.livekit.stt.send"
            )
            receive_task = asyncio.create_task(
                self._receive_events(), name="speko.livekit.stt.receive"
            )
            tasks = (send_task, receive_task)
            try:
                done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
                for task in done:
                    task.result()
                if receive_task not in done:
                    await asyncio.gather(*tasks)
            finally:
                await utils.aio.cancel_and_wait(*tasks)
        except asyncio.CancelledError:
            raise
        except GatewayError as err:
            classification = "/".join(
                value for value in (err.source, err.code) if value
            )
            suffix = f" ({classification})" if classification else ""
            raise APIConnectionError(
                f"Speko Gateway STT failed{suffix}", retryable=err.retryable
            ) from err
        except OSError as err:
            raise APIConnectionError("Speko Gateway STT transport failed") from err
        finally:
            await self._stop_agent_text(drain=False)
            if self._gateway_stream is not None:
                try:
                    await asyncio.shield(self._gateway_stream.aclose())
                except (GatewayError, OSError):
                    pass

    def _start_agent_text(self, gateway_stream: LiveKitSTTStream) -> None:
        queue: asyncio.Queue[object] = asyncio.Queue()
        self._agent_text_queue = queue
        self._agent_text_task = asyncio.create_task(
            self._send_agent_text(gateway_stream, queue),
            name="speko.livekit.stt.agent_text",
        )

    async def _stop_agent_text(self, *, drain: bool) -> None:
        queue, self._agent_text_queue = self._agent_text_queue, None
        task = self._agent_text_task
        if task is None:
            return
        try:
            if drain and queue is not None and not task.done():
                queue.put_nowait(_AGENT_TEXT_STOP)
                await asyncio.wait({task}, timeout=_AGENT_TEXT_DRAIN_SECONDS)
        finally:
            if self._agent_text_task is task:
                self._agent_text_task = None
            await utils.aio.cancel_and_wait(task)

    def _push_agent_text(self, text: str) -> None:
        queue = self._agent_text_queue
        if queue is None:
            return
        for start in range(0, len(text), _AGENT_TEXT_PIECE):
            if queue.qsize() >= _AGENT_TEXT_BACKLOG:
                if not self._agent_text_dropped:
                    self._agent_text_dropped = True
                    _logger.warning("Speko Gateway STT agent text backlog full; dropping agent text")
                return
            queue.put_nowait(text[start : start + _AGENT_TEXT_PIECE])

    def _end_agent_turn(self) -> None:
        queue = self._agent_text_queue
        if queue is not None:
            queue.put_nowait(_AGENT_TURN_END)

    async def _send_agent_text(
        self, gateway_stream: LiveKitSTTStream, queue: asyncio.Queue[object]
    ) -> None:
        turn_open = False
        held: object | None = None
        while True:
            item = held if held is not None else await queue.get()
            held = None
            try:
                if item is _AGENT_TEXT_STOP:
                    # The session is closing: end a turn still open, so the
                    # provider never holds half of the agent's last turn.
                    if turn_open:
                        await gateway_stream.end_agent_turn()
                    return
                if item is _AGENT_TURN_END:
                    if turn_open:
                        turn_open = False
                        await gateway_stream.end_agent_turn()
                    continue
                if isinstance(item, str):
                    # Words that queued while the socket was busy go out as
                    # one append, so a burst costs the Gateway few messages.
                    text = item
                    while not queue.empty():
                        following = queue.get_nowait()
                        if isinstance(following, str) and len(text) + len(following) <= _AGENT_TEXT_PIECE:
                            text += following
                        else:
                            held = following
                            break
                    await gateway_stream.append_agent_text(text)
                    turn_open = True
            except Exception:
                # Agent text is context for the transcription, never the
                # transcription itself: losing it must not end the stream.
                _logger.warning("Speko Gateway STT agent text stopped", exc_info=True)
                if self._agent_text_queue is queue:
                    self._agent_text_queue = None
                return

    async def _send_audio(self) -> None:
        assert self._gateway_stream is not None
        last_was_flush = False
        async for item in self._input_ch:
            if isinstance(item, self._FlushSentinel):
                if not last_was_flush:
                    await self._gateway_stream.flush()
                last_was_flush = True
            else:
                await self._gateway_stream.push_frame(item)
                last_was_flush = False
        if not last_was_flush:
            await self._gateway_stream.flush()
        # Queued agent text goes out before session.close, never after it.
        await self._stop_agent_text(drain=True)
        await self._gateway_stream.finish()

    async def _receive_events(self) -> None:
        assert self._gateway_stream is not None
        async for event in self._gateway_stream.events():
            self._emit(event)
        if self._speaking:
            self._emit_end()

    def _data(self, event: LiveKitSpeechEvent) -> NativeSpeechData:
        data = _speech_data(event, self._language)
        if event.type == "transcript.final":
            if self._local_group is None:
                self._local_group = uuid.uuid4().hex
            data._local_group = self._local_group
            data._local_after_eos = self._awaiting_final
            data.canonical_text = event.text if event.canonical_text is None else event.canonical_text
            data._local_terminal = bool(data.canonical_text)
            if data.canonical_text:
                self._local_group = None
        return data

    def _emit(self, event: LiveKitSpeechEvent) -> None:
        if event.provider_request_id:
            self._request_id = event.provider_request_id
        if event.type == "speech.started":
            self._awaiting_final = False
            if not self._speaking:
                self._speaking = True
                self._saw_final_for_turn = False
                self._event_ch.send_nowait(
                    stt.SpeechEvent(
                        type=stt.SpeechEventType.START_OF_SPEECH,
                        request_id=self._request_id,
                    )
                )
            return
        if event.type == "speech.ended":
            if self._speaking:
                if not self._saw_final_for_turn:
                    self._awaiting_final = True
                self._emit_end()
            return
        # A final with no recognized text still completes its turn. Leaving it
        # pending steals the next transcript-led turn's START marker.
        if event.type == "transcript.final" and not event.text:
            self._saw_final_for_turn = True
            self._awaiting_final = False
            return
        if event.type not in {"transcript.delta", "transcript.final"} or not event.text:
            return
        is_final = event.type == "transcript.final"
        data = self._data(event)
        if is_final and self._awaiting_final:
            self._awaiting_final = not bool(data.canonical_text)
            self._saw_final_for_turn = True
            self._event_ch.send_nowait(
                stt.SpeechEvent(
                    type=stt.SpeechEventType.FINAL_TRANSCRIPT,
                    request_id=self._request_id,
                    alternatives=[
                        data
                    ],
                )
            )
            return

        self._awaiting_final = False
        if not self._speaking:
            self._speaking = True
            self._saw_final_for_turn = False
            self._event_ch.send_nowait(
                stt.SpeechEvent(
                    type=stt.SpeechEventType.START_OF_SPEECH,
                    request_id=self._request_id,
                )
            )
        if is_final:
            self._saw_final_for_turn = True
        self._event_ch.send_nowait(
            stt.SpeechEvent(
                type=(
                    stt.SpeechEventType.FINAL_TRANSCRIPT
                    if is_final
                    else stt.SpeechEventType.INTERIM_TRANSCRIPT
                ),
                request_id=self._request_id,
                alternatives=[
                    data
                ],
            )
        )

    def _emit_end(self) -> None:
        if not self._speaking:
            return
        self._speaking = False
        self._event_ch.send_nowait(
            stt.SpeechEvent(
                type=stt.SpeechEventType.END_OF_SPEECH,
                request_id=self._request_id,
            )
        )


class _AgentTextOutput(voice_io.TextOutput):
    """Copy the agent's transcript into an STT that takes agent text.

    Each flush ends one agent turn. The copy has markup the TTS reads but
    does not say removed (see _SpokenText); the chain below receives the text
    exactly as it arrived.
    """

    def __init__(self, owner: STT, next_in_chain: voice_io.TextOutput | None) -> None:
        super().__init__(label="SpekoAgentText", next_in_chain=next_in_chain)
        self._owner = owner
        self._spoken = _SpokenText()

    async def capture_text(self, text: str) -> None:
        try:
            clean = self._spoken.push(str(text))
            if clean:
                self._owner._push_agent_text(clean)
        except Exception:
            _logger.debug("Speko agent text capture failed", exc_info=True)
        if self.next_in_chain is not None:
            await self.next_in_chain.capture_text(text)

    def flush(self) -> None:
        try:
            tail = self._spoken.flush()
            if tail:
                self._owner._push_agent_text(tail)
            self._owner._end_agent_turn()
        except Exception:
            _logger.debug("Speko agent text flush failed", exc_info=True)
        if self.next_in_chain is not None:
            self.next_in_chain.flush()


class _SpokenText:
    """Remove what a TTS reads but does not say from streamed agent text.

    That is tags such as ``<break time="1s"/>``, short bracketed cues of
    words only, such as ``[laughs]`` or ``[sighs softly]``, and the URL of a
    Markdown link, whose text is said (LiveKit's Markdown filter reads
    ``[Maple Cafe](https://...)`` as "Maple Cafe"). ``[1234]`` is spoken and
    stays. Markup split across chunks is held until it closes; markup still
    open past its limit, or at the end of the turn, goes out as text, as does
    a ``<`` that cannot open a tag, as in ``3 < 5``.
    """

    def __init__(self) -> None:
        self._held = ""

    def push(self, text: str) -> str:
        buffer, self._held = self._held + text, ""
        out: list[str] = []
        index = 0
        while index < len(buffer):
            start = _markup_start(buffer, index)
            if start < 0:
                out.append(buffer[index:])
                break
            out.append(buffer[index:start])
            consumed, spoken, undecided = _markup_at(buffer, start)
            if undecided:
                self._held = buffer[start:]
                break
            if consumed:
                out.append(spoken)
                index = start + consumed
            else:
                out.append(buffer[start])
                index = start + 1
        return "".join(out)

    def flush(self) -> str:
        held, self._held = self._held, ""
        if held.startswith("[") and held.endswith("]") and _is_cue(held[1:-1]):
            return ""
        return held


def _markup_at(buffer: str, start: int) -> tuple[int, str, bool]:
    """Read the markup opening at ``start``: how many characters it spans
    (0 when it is text), what of it is spoken, and whether the buffer ends
    before that is known. Every search is bounded, so text full of openers
    costs linear time."""
    if buffer[start] == "<":
        end = buffer.find(">", start + 1, start + _MARKUP_HOLD + 1)
        if end >= 0:
            return end + 1 - start, "", False
        return 0, "", len(buffer) - start <= _MARKUP_HOLD
    end = buffer.find("]", start + 1, start + _MARKUP_HOLD + 1)
    if end < 0:
        return 0, "", len(buffer) - start <= _MARKUP_HOLD
    if end == len(buffer) - 1:
        return 0, "", True  # a link or a cue: what follows tells
    if buffer[end + 1] == "(":
        close = buffer.find(")", end + 2, end + 2 + _LINK_URL_LIMIT)
        if close >= 0:
            return close + 1 - start, buffer[start + 1 : end], False
        return 0, "", len(buffer) - end - 2 < _LINK_URL_LIMIT
    if _is_cue(buffer[start + 1 : end]):
        return end + 1 - start, "", False
    return 0, "", False


def _markup_start(buffer: str, index: int) -> int:
    for position in range(index, len(buffer)):
        char = buffer[position]
        if char == "[":
            return position
        if char == "<":
            following = buffer[position + 1 : position + 2]
            if not following or following.isalpha() or following in "/!?":
                return position
    return -1


def _is_cue(inner: str) -> bool:
    """A bracketed span the TTS performs instead of saying: words only."""
    return inner[:1].isalpha() and all(char.isalpha() or char in " -'" for char in inner)


def _job_scope() -> object | None:
    """The LiveKit job this code runs in, or None outside one."""
    try:
        return get_job_context()
    except RuntimeError:
        return None


# LiveKit does not close the TTS when the AgentSession ends, so this bound is
# what releases a finished call's Gateway session. 180 s also stays under the
# default idle timeouts of the NAT gateways on Azure (4 minutes) and AWS (350 s),
# which drop an idle provider connection without telling either end.
_STANDBY_MAX_AGE = 180.0

# Cancelling an open that is under way leaves its Gateway session unattached,
# holding capacity until the Gateway's attach timeout (30 s by default). A
# session closed while it opens waits up to this many seconds, far longer than
# an open takes, so it can open and then close.
_OPEN_GRACE = 10.0


@dataclasses.dataclass(frozen=True)
class _OpenSession:
    stream: LiveKitTTSStream
    events: AsyncIterator[LiveKitTTSEvent]
    next_event: asyncio.Task[LiveKitTTSEvent | None] | None


class _TTSSession:
    """One Gateway TTS session. A standby is one opened with ``options``.

    The Gateway reports the end of an idle session only as an event on its
    socket, so a standby reads one event ahead, and no reply takes a standby
    that is no longer quiet.
    """

    def __init__(
        self, bridge: LiveKitTTSBridge, options: dict[str, Any] | None = None
    ) -> None:
        self.options = options
        self._open = asyncio.create_task(
            _open_session(bridge, read_ahead=options is not None),
            name="speko.livekit.tts.open",
        )
        self._open.add_done_callback(_retrieve)

    @property
    def quiet(self) -> bool:
        """Whether nothing, not even an end or an error, has come back yet."""
        if not self._open.done():
            return True
        if self._open.cancelled() or self._open.exception() is not None:
            return False
        next_event = self._open.result().next_event
        return next_event is None or not next_event.done()

    @property
    def opening(self) -> bool:
        return not self._open.done()

    async def wait_opened(self) -> None:
        await asyncio.wait({self._open})

    async def stream(self) -> LiveKitTTSStream:
        return (await self._open).stream

    async def events(self) -> AsyncIterator[LiveKitTTSEvent]:
        opened = await self._open
        if opened.next_event is not None:
            event = await opened.next_event
            if event is None:
                return
            yield event
        async for event in opened.events:
            yield event

    async def aclose(self) -> None:
        await asyncio.wait({self._open}, timeout=_OPEN_GRACE)
        await utils.aio.cancel_and_wait(self._open)
        if self._open.cancelled() or self._open.exception() is not None:
            return
        opened = self._open.result()
        if opened.next_event is not None:
            await utils.aio.cancel_and_wait(opened.next_event)
        try:
            await opened.stream.aclose()
        except (GatewayError, OSError):
            pass


async def _open_session(bridge: LiveKitTTSBridge, *, read_ahead: bool) -> _OpenSession:
    stream = await bridge.start()
    events = stream.events()
    next_event = None
    if read_ahead:
        next_event = asyncio.create_task(
            _next_event(events), name="speko.livekit.tts.read_ahead"
        )
        next_event.add_done_callback(_retrieve)
    return _OpenSession(stream, events, next_event)


async def _next_event(
    events: AsyncIterator[LiveKitTTSEvent],
) -> LiveKitTTSEvent | None:
    async for event in events:
        return event
    return None


def _retrieve(task: asyncio.Task[Any]) -> None:
    """Consume a task's failure so asyncio does not report it as unhandled.

    A caller that awaits the task still gets the error.
    """
    if not task.cancelled() and task.exception() is not None:
        _logger.debug(
            "Speko Gateway TTS session task failed", exc_info=task.exception()
        )


# A TTS session is admitted for max_input_characters. The Gateway client opens
# one per reply (plus any standby); a relay client keeps one for the whole call
# and rotates it past this many characters. With managed credentials the
# control plane reserves credit for the full limit of every session it admits,
# so a large default holds far more credit than a call spends: at 100,000
# characters a Cartesia or ElevenLabs session needed about $10 of headroom.
# 10,000 characters is roughly ten minutes of speech, and keeps that hold near
# $1.
DEFAULT_TTS_MAX_INPUT_CHARACTERS = 10_000


class TTS(tts.TTS):
    """Synthesize speech through a Speko Gateway or native speech relay.

    ``prewarm()`` and each reply open up to ``standby_sessions`` Gateway
    sessions in standby, so the next reply's first text does not wait for a
    session to open. A standby that no reply takes within three minutes closes.
    With ``standby_sessions=0``, each reply opens its session at its first text.
    The default is one standby for GatewayClient and zero for RelaySpeechClient;
    native speech preopens provider admissions only with explicit opt-in.

    ``speed`` (a multiple of the normal rate) and ``instructions`` (how to
    speak) are provider-neutral: they become the routed provider's own setting,
    clamped to its range, and a provider that takes neither keeps its normal
    voice. They need a concrete ``provider`` and ``model``.
    """

    def __init__(
        self,
        client: SpeechClient | None = None,
        *,
        voice: str = "",
        language: str = "en",
        model: str = "auto",
        provider: str = "auto",
        sample_rate: int = 24_000,
        max_input_characters: int = DEFAULT_TTS_MAX_INPUT_CHARACTERS,
        credential_source: CredentialSource = "auto",
        provider_options: Mapping[str, Mapping[str, Any]] | None = None,
        standby_sessions: int | None = None,
        speed: float | None = None,
        instructions: str = "",
    ) -> None:
        if standby_sessions is not None and standby_sessions < 0:
            raise ValueError("standby_sessions must not be negative")
        if max_input_characters <= 0:
            raise ValueError("max_input_characters must be positive")
        super().__init__(
            capabilities=tts.TTSCapabilities(streaming=True),
            sample_rate=sample_rate,
            num_channels=1,
        )
        self._client = client or GatewayClient.from_env()
        if standby_sessions is None:
            standby_sessions = 0 if isinstance(self._client, RelaySpeechClient) else 1
        self._owns_client = client is None
        # One stream for the whole call, unless standbys were asked for.
        self._native = (
            NativeTTS(self._client)
            if isinstance(self._client, RelaySpeechClient) and not standby_sessions
            else None
        )
        self._voice = voice
        self._language = language
        self._model = model
        self._provider_name = provider
        self._max_input_characters = max_input_characters
        self._credential_source = credential_source
        # Provider-neutral settings, sent as the routed provider's own
        # (_tts_neutral.py); explicit provider_options win key by key.
        self._neutral = neutral_provider_options(
            provider, model, speed=speed, instructions=instructions
        )
        self._tts_options = self._options_payload(provider_options)
        self._streams: weakref.WeakSet[SynthesisStream] = weakref.WeakSet()
        self._standby_sessions = standby_sessions
        self._standbys: dict[_TTSSession, asyncio.TimerHandle] = {}
        self._closing: set[asyncio.Task[None]] = set()
        self._closed = False

    @property
    def model(self) -> str:
        return self._model

    @property
    def provider(self) -> str:
        return "speko"

    def prewarm(self) -> None:
        """Open the standby sessions before the first reply needs one."""
        self._fill_standbys()

    def prepare_replacement(
        self, current: Callable[[], bool], *, owner: object | None = None
    ) -> None:
        """Overlap an interrupted native stream's replacement with a live reply.

        Pass a unique token for this reply and bind it with bind_tts_reply
        when creating the stream. Without a token no preparation starts.
        The owner must still hold the turn and the same speech settings when
        the old stream closes and the replacement arrives. Never sends text.
        """
        self._prepare(current, owner, live_reply=False)

    def prepare_reply(self, current: Callable[[], bool], *, owner: object) -> None:
        """Request a separate admission for an adopted, multi-lane voice reply.

        May prepare the first stream or overlap the terminal report of
        an interrupted or idle stream. Use only when the caller holds the
        turn and the model has its grant or a funded multi-lane call covers
        both routes. Bind the same owner to the reply with bind_tts_reply.
        """
        self._prepare(current, owner, live_reply=True)

    def _prepare(
        self, current: Callable[[], bool], owner: object | None, *, live_reply: bool
    ) -> None:
        if owner is not None and self._native is not None and not self._closed:
            options = self._session_options()
            self._native.prepare_replacement(
                options,
                lambda: options == self._session_options() and current(),
                owner=owner,
                live_reply=live_reply,
            )

    def update_options(
        self,
        *,
        language: NotGivenOr[str] = NOT_GIVEN,
        voice: NotGivenOr[str] = NOT_GIVEN,
        provider_options: NotGivenOr[
            Mapping[str, Mapping[str, Any]] | None
        ] = NOT_GIVEN,
    ) -> None:
        """Change the language, voice or provider settings of the next stream.

        Every LiveKit reply speaks on its own Gateway session, so a multilingual
        agent can follow the caller turn by turn: pass the language the STT
        final reports, and an empty voice lets Speko pick one for it.
        ``provider_options`` replaces the previous settings; None clears them.
        Streams already speaking keep their settings. A change also replaces
        each standby session opened with the old settings.
        """
        if is_given(language):
            self._language = language
        if is_given(voice):
            self._voice = voice
        if is_given(provider_options):
            self._tts_options = self._options_payload(provider_options)
        options = self._session_options()
        if any(session.options != options for session in self._standbys):
            self._fill_standbys()

    def synthesize(
        self,
        text: str,
        *,
        conn_options: APIConnectOptions = DEFAULT_API_CONNECT_OPTIONS,
    ) -> tts.ChunkedStream:
        return self._synthesize_with_stream(
            text, conn_options=_speech_connect_options(self._client, conn_options)
        )

    def stream(
        self,
        *,
        conn_options: APIConnectOptions = DEFAULT_API_CONNECT_OPTIONS,
    ) -> SynthesisStream:
        conn_options = _speech_connect_options(self._client, conn_options)
        options = self._session_options()
        stream = SynthesisStream(
            tts_instance=self,
            bridge=LiveKitTTSBridge(self._client, **options),
            options=options,
            conn_options=conn_options,
        )
        self._streams.add(stream)
        return stream

    async def aclose(self) -> None:
        self._closed = True
        for stream in list(self._streams):
            await stream.aclose()
        self._streams.clear()
        if self._native is not None:
            await self._native.aclose()
        await self._release_standbys()
        if self._owns_client:
            await self._client.aclose()

    def _options_payload(
        self, provider_options: Mapping[str, Mapping[str, Any]] | None
    ) -> dict[str, Any] | None:
        # The caller's options go as given; a neutral setting is added only
        # where no explicit one folds (case, surrounding spaces) to its name,
        # so an explicit setting wins and the caller's own collisions still
        # reach the Gateway's check.
        merged = {
            name: dict(settings) for name, settings in (provider_options or {}).items()
        }
        for provider, settings in self._neutral.items():
            name = next((n for n in merged if n.strip().lower() == provider), provider)
            target = merged.setdefault(name, {})
            folded = {key.strip().lower() for key in target}
            for key, value in settings.items():
                if key not in folded:
                    target[key] = value
        return tts_options_payload(provider_options=merged)

    def _session_options(self) -> dict[str, Any]:
        return {
            "voice": self._voice,
            "language": self._language,
            "model": self._model,
            "provider": self._provider_name,
            "sample_rate": self.sample_rate,
            "num_channels": self.num_channels,
            "max_input_characters": self._max_input_characters,
            "credential_source": self._credential_source,
            "tts_options": self._tts_options,
        }

    def _take_standby(self, options: dict[str, Any]) -> _TTSSession | None:
        session = next(
            (s for s in self._standbys if s.options == options and s.quiet), None
        )
        if session is not None:
            self._standbys.pop(session).cancel()
        return session

    def _fill_standbys(self) -> None:
        options = self._session_options()
        for session in [
            s for s in self._standbys if s.options != options or not s.quiet
        ]:
            self._retire(session)
        while not self._closed and len(self._standbys) < self._standby_sessions:
            session = _TTSSession(LiveKitTTSBridge(self._client, **options), options)
            self._standbys[session] = asyncio.get_running_loop().call_later(
                _STANDBY_MAX_AGE, self._retire, session
            )

    def _retire(self, session: _TTSSession) -> None:
        timer = self._standbys.pop(session, None)
        if timer is not None:
            timer.cancel()
            self._close_soon(session)

    async def _release_standbys(self) -> bool:
        held = bool(self._standbys or self._closing)
        for session in list(self._standbys):
            self._retire(session)
        if self._closing:
            await asyncio.wait(self._closing)
        return held

    def _close_soon(self, session: _TTSSession) -> asyncio.Task[None]:
        task = asyncio.create_task(session.aclose(), name="speko.livekit.tts.close")
        self._closing.add(task)
        task.add_done_callback(self._closing.discard)
        task.add_done_callback(_retrieve)
        return task


class SynthesisStream(tts.SynthesizeStream):
    def __init__(
        self,
        *,
        tts_instance: TTS,
        bridge: LiveKitTTSBridge,
        options: dict[str, Any],
        conn_options: APIConnectOptions,
    ) -> None:
        super().__init__(tts=tts_instance, conn_options=conn_options)
        self._plugin = tts_instance
        self._reply_owner = _tts_reply.get()
        self._bridge = bridge
        self._options = options
        self._session: _TTSSession | None = None
        self._reply: NativeTTSReply | None = None
        self._gateway_stream: LiveKitTTSStream | None = None
        self._native_utterance_done = asyncio.Event()
        self._native_text_finished = False
        self._native_segment_open = False

    async def _run(self, output_emitter: tts.AudioEmitter) -> None:
        # The emitter must be initialized even when no text ever arrives:
        # the base class calls end_input() on it unconditionally after _run
        # returns, and an uninitialized emitter raises there.
        output_emitter.initialize(
            request_id=utils.shortuuid(),
            sample_rate=self._tts.sample_rate,
            num_channels=self._tts.num_channels,
            mime_type="audio/pcm",
            stream=True,
        )
        first_token: str | None = None
        async for item in self._input_ch:
            if isinstance(item, self._FlushSentinel):
                continue
            first_token = item
            break
        if first_token is None:
            return

        self._session = None
        try:
            _report_probe_marker("tts.requested")
            await self._open_for_text(first_token)
            send_task = asyncio.create_task(
                self._send_text(first_token, output_emitter), name="speko.livekit.tts.send"
            )
            receive_task = asyncio.create_task(
                self._receive_audio(output_emitter), name="speko.livekit.tts.receive"
            )
            try:
                done, _ = await asyncio.wait(
                    (send_task, receive_task), return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    task.result()
                if receive_task not in done:
                    await receive_task
            finally:
                await utils.aio.cancel_and_wait(send_task, receive_task)
        except asyncio.CancelledError:
            raise
        except GatewayError as err:
            classification = "/".join(
                value for value in (err.source, err.code) if value
            )
            suffix = f" ({classification})" if classification else ""
            raise APIConnectionError(
                f"Speko Gateway TTS failed{suffix}", retryable=err.retryable
            ) from err
        except OSError as err:
            raise APIConnectionError("Speko Gateway TTS transport failed") from err
        finally:
            if self._reply is not None:
                self._reply.release()
            elif self._session is not None:
                closing = self._plugin._close_soon(self._session)
                if not self._session.opening:
                    await asyncio.shield(closing)

    async def _open_for_text(self, first_token: str) -> None:
        if self._plugin._native is not None:
            self._reply = self._session = await self._plugin._native.acquire(
                self._options, owner=self._reply_owner
            )
            self._attach_stream(self._reply)
            return
        standby = self._plugin._take_standby(self._options)
        if standby is not None:
            self._session = standby
            await standby.wait_opened()
            if standby.quiet:
                self._plugin._fill_standbys()
                self._attach_stream(await standby.stream())
                if not isinstance(self._plugin._client, RelaySpeechClient):
                    await self._gateway_stream.append_text(first_token)
                return
            if isinstance(self._plugin._client, RelaySpeechClient):
                # This reply already selected the physical native admission.
                # Failure before ready cannot authorize a replacement request.
                raise GatewayError(
                    "Native TTS selected standby requires a recovery decision",
                    code="recovery_required",
                    retryable=False,
                )
            self._plugin._close_soon(standby)
        self._session = _TTSSession(self._bridge)
        try:
            stream = await self._session.stream()
        except GatewayError as error:
            # A retryable refusal, such as the Gateway's session limit, can come
            # from a standby that is still opening or closing, so free them and
            # try once more. Other refusals surface at once, credit_exhausted
            # included: a closed standby frees its slot when it closes, but its
            # credit only when the Gateway's batched usage report settles it.
            # Native opens admit bounded provider work; even an error marked
            # retryable cannot prove that the original admission did not commit.
            if isinstance(self._plugin._client, RelaySpeechClient) or not (
                error.retryable and await self._plugin._release_standbys()
            ):
                raise
            self._session = _TTSSession(self._bridge)
            stream = await self._session.stream()
        # The next standby opens only now, so it cannot take the Gateway slot
        # this reply's own open needs.
        self._plugin._fill_standbys()
        self._attach_stream(stream)
        if not isinstance(self._plugin._client, RelaySpeechClient):
            await stream.append_text(first_token)

    def _attach_stream(self, stream: LiveKitTTSStream) -> None:
        self._gateway_stream = stream
        _report_stream_leg("tts", stream)
        self._mark_started()

    async def _send_text(self, first_token: str, output_emitter: tts.AudioEmitter) -> None:
        assert self._gateway_stream is not None
        if not isinstance(self._plugin._client, RelaySpeechClient):
            # The local Gateway accepts streaming append immediately. Preserve
            # its token/flush contract; native speech starts each utterance only
            # on commit and therefore needs sentence commits below.
            pending = True
            async for item in self._input_ch:
                if isinstance(item, self._FlushSentinel):
                    if pending:
                        await self._gateway_stream.commit()
                    pending = False
                else:
                    await self._gateway_stream.append_text(item)
                    pending = True
            if pending:
                await self._gateway_stream.commit()
            await self._gateway_stream.finish()
            return
        text = NativeTextBuffer()
        pieces = utils.aio.Chan()

        def push(token: str) -> None:
            for piece in text.push(token):
                pieces.send_nowait(piece)

        def flush() -> None:
            if remaining := text.flush():
                pieces.send_nowait(remaining)

        async def feed() -> None:
            incoming = None
            try:
                push(first_token)
                incoming = asyncio.create_task(self._input_ch.__anext__())
                while True:
                    # Coalesce ambiguous periods across LLM tokens, keeping
                    # available abbreviation context when the producer pauses.
                    # Keep the read task alive when the lookahead expires;
                    # cancelling a channel read can discard later text.
                    done, _ = await asyncio.wait(
                        [incoming], timeout=0.3 if text.can_flush_idle else None
                    )
                    if not done:
                        if ready := text.flush_idle():
                            pieces.send_nowait(ready)
                        continue
                    try:
                        item = incoming.result()
                    except StopAsyncIteration:
                        break
                    if isinstance(item, self._FlushSentinel):
                        flush()
                        pieces.send_nowait(item)
                    else:
                        push(item)
                    incoming = asyncio.create_task(self._input_ch.__anext__())
            finally:
                if incoming is not None:
                    await utils.aio.cancel_and_wait(incoming)
                flush()
                pieces.close()

        feeding = asyncio.create_task(feed(), name="speko.livekit.tts.text")
        try:
            async for piece in pieces:
                if isinstance(piece, self._FlushSentinel):
                    self._end_native_segment(output_emitter)
                    continue
                await self._gateway_stream.append_text(piece)
                # Preserve separators on the wire without asking a provider
                # to synthesize an otherwise empty whitespace-only context.
                if not piece.strip():
                    continue
                self._native_utterance_done.clear()
                await self._gateway_stream.commit()
                # Native adapters may own a single active provider context.
                # Feed future LLM text concurrently, but do not append the
                # next utterance or close while this one is still generating.
                await self._native_utterance_done.wait()
            await feeding
            self._end_native_segment(output_emitter)
            self._native_text_finished = True
            await self._gateway_stream.finish()
        finally:
            await utils.aio.cancel_and_wait(feeding)

    def _end_native_segment(self, output_emitter: tts.AudioEmitter) -> None:
        if self._native_segment_open:
            output_emitter.end_segment()
            self._native_segment_open = False

    async def _receive_audio(self, output_emitter: tts.AudioEmitter) -> None:
        assert self._session is not None
        # Internal sentence commits share an SDK segment. An explicit input
        # flush ends it only after the current provider utterance has drained.
        segment_open = False
        segment_done = False
        native = isinstance(self._plugin._client, RelaySpeechClient)
        first_audio_reported = False
        async for event in self._session.events():
            if segment_done:
                continue
            if event.type == "audio.started":
                if not (self._native_segment_open if native else segment_open):
                    if native:
                        self._native_segment_open = True
                    else:
                        segment_open = True
                    output_emitter.start_segment(
                        segment_id=event.provider_request_id or utils.shortuuid()
                    )
                continue
            if event.type == "audio.frame" and event.audio is not None:
                if not first_audio_reported:
                    first_audio_reported = True
                    _report_probe_marker("tts.first_audio")
                if not (self._native_segment_open if native else segment_open):
                    if native:
                        self._native_segment_open = True
                    else:
                        segment_open = True
                    output_emitter.start_segment(segment_id=utils.shortuuid())
                output_emitter.push(event.audio)
                continue
            if event.type == "audio.done":
                if native:
                    if self._native_segment_open:
                        output_emitter.flush()
                    self._native_utterance_done.set()
                elif segment_open:
                    segment_open = False
                    segment_done = True
                    output_emitter.end_segment()
        if native and not self._native_text_finished:
            raise GatewayError("Relay speech ended before text completed", retryable=False)
        if native:
            self._end_native_segment(output_emitter)
        elif segment_open:
            output_emitter.end_segment()


class LLM(llm.LLM):
    """Generate responses through the hosted Speko Router.

    `reasoning_effort` controls how much the model reasons before answering.
    Use `"none"` to turn reasoning off. `"minimal"` asks for the least the
    routed model allows (the Router maps it per provider), and `"low"` through
    `"xhigh"` ask for more. The default, None, sends no field and keeps the
    provider's default. While reasoning is enabled (any value but `"none"`)
    the Router refuses `temperature`, so leave temperature unset then.

    `frequency_penalty`, `presence_penalty` (-2 to 2, neutral 0) and
    `repetition_penalty` (greater than 0 and at most 2, neutral 1) guard
    against a model looping on one phrase. None, the default, sends no field.
    The Router applies a non-neutral penalty only on Together and Baseten:
    auto routing keeps the request to those models, and a model pinned
    elsewhere is refused (`capability_unsupported`).

    `"none"` is accepted on models that cannot reason, where it changes nothing
    (older Routers refuse it there, e.g. on `gpt-4.1`). Four models always
    reason and refuse `"none"`, with `"minimal"` as their floor: Inception
    mercury-voice, gpt-oss-120b on Cerebras and Together, and Together
    zai-org/GLM-5.3-Flash. Every other value, `"minimal"` included, needs a
    model that can reason: the Router refuses it for a pinned model that cannot,
    and auto routing considers only models that can.
    """

    def __init__(
        self,
        client: RelayLLMClient | None = None,
        *,
        provider: str = "auto",
        model: str = "auto",
        objective: str = "balanced",
        max_output_tokens: int = 8_192,
        temperature: float | None = None,
        reasoning_effort: ReasoningEffort | None = None,
        frequency_penalty: float | None = None,
        presence_penalty: float | None = None,
        repetition_penalty: float | None = None,
    ) -> None:
        super().__init__()
        if (provider == "auto") != (model == "auto"):
            raise ValueError("provider and model must both be auto or both be explicit")
        reasoning_effort = validate_reasoning_effort(reasoning_effort)
        given = {
            "frequency_penalty": frequency_penalty,
            "presence_penalty": presence_penalty,
            "repetition_penalty": repetition_penalty,
        }
        self._penalties: dict[str, float] = {}
        for name in PENALTIES:
            value = validate_penalty(name, given[name])
            if value is not None:
                self._penalties[name] = value
        self._client = client or RelayLLMClient.from_env()
        self._owns_client = client is None
        self._provider_name = provider
        self._model = model
        self._objective = objective
        self._max_output_tokens = max_output_tokens
        self._temperature = temperature
        self._reasoning_effort = reasoning_effort

    @property
    def model(self) -> str:
        return self._model

    @property
    def provider(self) -> str:
        return "speko"

    def chat(
        self,
        *,
        chat_ctx: llm.ChatContext,
        tools: list[llm.Tool] | None = None,
        conn_options: APIConnectOptions = DEFAULT_API_CONNECT_OPTIONS,
        parallel_tool_calls: NotGivenOr[bool] = NOT_GIVEN,
        tool_choice: NotGivenOr[Any] = NOT_GIVEN,
        extra_kwargs: NotGivenOr[dict[str, Any]] = NOT_GIVEN,
        speech_boundaries: bool = False,
    ) -> RelayLLMStream:
        if isinstance(self._client, RelayLLMClient) and self._client._native_socket:
            conn_options = dataclasses.replace(conn_options, max_retry=0)
        return RelayLLMStream(
            llm_instance=self,
            client=self._client,
            chat_ctx=chat_ctx,
            tools=tools or [],
            conn_options=conn_options,
            speech_boundaries=speech_boundaries,
        )

    def _request_body(
        self, chat_ctx: llm.ChatContext, tools: list[llm.Tool]
    ) -> dict[str, Any]:
        if self._provider_name == "auto":
            routing: dict[str, Any] = {
                "mode": "auto",
                "objective": self._objective,
            }
        else:
            routing = {
                "mode": "explicit",
                "provider": self._provider_name,
                "model": self._model,
            }
        body: dict[str, Any] = {
            "routing": routing,
            "input": _relay_input(chat_ctx),
            "max_output_tokens": self._max_output_tokens,
        }
        if tools:
            body["tools"] = _relay_tools(tools)
        if self._temperature is not None:
            body["temperature"] = self._temperature
        if self._reasoning_effort is not None:
            body["reasoning_effort"] = self._reasoning_effort
        body.update(self._penalties)
        return body

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()
        await super().aclose()


class SpeechBoundary(llm.ChatChunk):
    """A completed opening message. Carries no new text, usage or tool call.

    Opt in with LLM.chat(speech_boundaries=True). Continue reading the stream
    for later items, errors and the response's own terminal usage.
    """


class _OpeningMessage:
    """Match the relay's first assistant item to its deltas. Keep at most
    one short utterance. A different or interleaved shape gets no hint.
    """

    def __init__(self) -> None:
        self.created = False
        self.text: str | None = None
        self.done = False

    @staticmethod
    def _matches(payload: dict[str, Any], text: str) -> bool:
        return payload.get("item") == {
            "type": "message",
            "role": "assistant",
            "content": [{"type": "text", "text": text}],
        }

    def observe(self, event: str, payload: dict[str, Any]) -> bool:
        if not self.created:
            response_id = payload.get("response_id")
            self.created = (
                event == "response.created"
                and isinstance(response_id, str)
                and response_id.startswith("resp_")
                and len(response_id) > len("resp_")
            )
            self.done = not self.created
            return False
        index = payload.get("output_index")
        if type(index) is not int or index != 0:
            self.done = True
            return False
        if self.text is None:
            if event == "response.item.added" and self._matches(payload, ""):
                self.text = ""
            else:
                self.done = True
            return False
        if event == "response.text.delta":
            delta = payload.get("delta")
            if isinstance(delta, str) and delta and len(self.text) + len(delta) <= 240:
                self.text += delta
            else:
                self.done = True
            return False
        self.done = True
        return (
            event == "response.item.completed"
            and self.text.endswith((".", "!", "?"))
            and not (
                self.text.endswith(".") and _abbreviation(self.text, len(self.text) - 1)
            )
            and self._matches(payload, self.text)
        )


class RelayLLMStream(llm.LLMStream):
    def __init__(
        self,
        *,
        llm_instance: LLM,
        client: RelayLLMClient,
        chat_ctx: llm.ChatContext,
        tools: list[llm.Tool],
        conn_options: APIConnectOptions,
        speech_boundaries: bool = False,
    ) -> None:
        self._speech_boundaries = speech_boundaries
        super().__init__(
            llm_instance,
            chat_ctx=chat_ctx,
            tools=tools,
            conn_options=conn_options,
        )
        self._relay_llm = llm_instance
        self._client = client

    async def _run(self) -> None:
        request = self._relay_llm._request_body(self._chat_ctx, self._tools)
        if not request["input"]:
            raise APIConnectionError(
                "Speko Router LLM requires at least one text message in the"
                " chat context",
                retryable=False,
            )
        response_id = utils.shortuuid()
        _report_probe_marker("llm.requested")
        first_token_reported = False
        opening = _OpeningMessage() if self._speech_boundaries else None
        events = self._client.stream_response(request)
        try:
            async for event, payload in events:
                if opening is not None:
                    if opening.observe(event, payload):
                        self._event_ch.send_nowait(SpeechBoundary(id=response_id))
                    if opening.done:
                        opening = None
                if event == "response.created":
                    response_id = str(payload.get("response_id", response_id))
                    continue
                if event == "response.text.delta":
                    delta = str(payload.get("delta", ""))
                    if delta:
                        if not first_token_reported:
                            first_token_reported = True
                            _report_probe_marker("llm.first_token")
                        self._event_ch.send_nowait(
                            llm.ChatChunk(
                                id=response_id,
                                delta=llm.ChoiceDelta(role="assistant", content=delta),
                            )
                        )
                    continue
                if event == "response.item.completed":
                    item = payload.get("item")
                    if isinstance(item, dict) and item.get("type") == "function_call":
                        if not first_token_reported:
                            first_token_reported = True
                            _report_probe_marker("llm.first_token")
                        self._event_ch.send_nowait(
                            llm.ChatChunk(
                                id=response_id,
                                delta=llm.ChoiceDelta(
                                    role="assistant",
                                    tool_calls=[
                                        llm.FunctionToolCall(
                                            name=str(item.get("name", "")),
                                            arguments=str(
                                                item.get("arguments") or "{}"
                                            ),
                                            call_id=str(item.get("call_id", "")),
                                        )
                                    ],
                                ),
                            )
                        )
                    continue
                if event == "response.completed":
                    _report_probe_marker("llm.completed", ok=True)
                    usage = payload.get("usage")
                    if isinstance(usage, dict):
                        self._event_ch.send_nowait(
                            llm.ChatChunk(
                                id=response_id, usage=_completion_usage(usage)
                            )
                        )
        except RelayError as err:
            _report_probe_marker("llm.completed", ok=False)
            suffix = f" ({err.code})" if err.code else ""
            raise APIConnectionError(
                f"Speko Router LLM failed{suffix}", retryable=err.retryable
            ) from err
        except (aiohttp.ClientError, OSError) as err:
            _report_probe_marker("llm.completed", ok=False)
            raise APIConnectionError("Speko Router LLM transport failed") from err
        finally:
            await events.aclose()


def _relay_input(chat_ctx: llm.ChatContext) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for item in chat_ctx.items:
        if item.type == "message":
            role = "system" if item.role == "developer" else item.role
            if role not in ("system", "user", "assistant"):
                continue
            text = item.text_content
            if not text:
                continue
            items.append(
                {
                    "type": "message",
                    "role": role,
                    "content": [{"type": "text", "text": text}],
                }
            )
        elif item.type == "function_call":
            items.append(
                {
                    "type": "function_call",
                    "call_id": item.call_id,
                    "name": item.name,
                    "arguments": item.arguments or "{}",
                }
            )
        elif item.type == "function_call_output":
            entry: dict[str, Any] = {
                "type": "function_result",
                "call_id": item.call_id,
            }
            if item.output:
                entry["result"] = item.output
            items.append(entry)
    return items


def _relay_tools(tools: list[llm.Tool]) -> list[dict[str, Any]]:
    declarations: list[dict[str, Any]] = []
    for tool in tools:
        if llm.is_function_tool(tool):
            schema = llm.utils.build_legacy_openai_schema(tool, internally_tagged=True)
            raw: dict[str, Any] = {
                "name": schema["name"],
                "description": schema.get("description") or "",
                "parameters": schema.get("parameters"),
            }
        elif llm.is_raw_function_tool(tool):
            info = get_raw_function_info(tool)
            raw = {
                "name": info.raw_schema.get("name", info.name),
                "description": info.raw_schema.get("description") or "",
                "parameters": info.raw_schema.get("parameters"),
            }
        else:
            raise ValueError(
                "Speko Router LLM supports function tools only; got "
                f"{type(tool).__name__}"
            )
        declaration: dict[str, Any] = {"name": raw["name"]}
        if raw["description"]:
            declaration["description"] = raw["description"]
        if raw["parameters"] is not None:
            declaration["parameters"] = raw["parameters"]
        declarations.append(declaration)
    return declarations


def _completion_usage(usage: dict[str, Any]) -> llm.CompletionUsage:
    input_tokens = int(usage.get("input_tokens", 0))
    cached = int(usage.get("cached_input_tokens", 0))
    output_tokens = int(usage.get("output_tokens", 0))
    reasoning = int(usage.get("reasoning_tokens", 0))
    prompt_tokens = (
        input_tokens
        + cached
        + int(usage.get("cache_write_5m_tokens", 0))
        + int(usage.get("cache_write_1h_tokens", 0))
    )
    completion_tokens = output_tokens + reasoning
    return llm.CompletionUsage(
        completion_tokens=completion_tokens,
        prompt_tokens=prompt_tokens,
        prompt_cached_tokens=cached,
        total_tokens=prompt_tokens + completion_tokens,
    )
