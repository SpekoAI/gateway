"""Provider-neutral LiveKit audio mapping for Speko Gateway."""

from __future__ import annotations

import logging
import math
from collections import Counter
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, replace
from itertools import pairwise
from typing import Any, Protocol

from ._speech_client import SpeechClient, SpeechSession
from ._voice import CredentialSource, execution_from_env
from .client import (
    CanonicalEvent,
    GatewayError,
    NovaPosition,
    SessionConfig,
)
from .relay_speech import RelaySpeechClient

_INTEGRATION_VERSION = "0.1.0"
_logger = logging.getLogger(__name__)


class AudioFrameLike(Protocol):
    data: Any
    sample_rate: int
    num_channels: int


@dataclass(frozen=True)
class LiveKitSpeechEvent:
    type: str
    text: str = ""
    start_time: float | None = None
    end_time: float | None = None
    provider_request_id: str = ""
    # language is the provider-identified language of a final, "" when the
    # provider identified none (a session pinned to one language).
    language: str = ""
    speaker_id: str | None = None
    speaker_scope: str | None = None
    # A segmented native final carries its complete text on its last part.
    # Empty strings mark earlier parts; None preserves standalone event fakes.
    canonical_text: str | None = None
    speaker_segments: tuple[LiveKitSpeechEvent, ...] = ()
    # The input.commit a relay final answers, "" on a final the provider sent
    # on its own (and on every other event).
    commit_id: str = ""
    # A stable prefix tagged by the physical Nova socket stays part of its commit's final,
    # including each part of an attributed prefix. Other providers also use "interim".
    nova_commit: str | None = None
    nova_prefix: bool = False
    nova_position: NovaPosition | None = None
    nova_alignment_supplied: bool = False
    # Text and timestamps are usable only as a complete ordered alignment.
    word_times: tuple[tuple[int, int, str], ...] = ()
    # One intact canonical segment in a result with no word alignment.
    nova_window: tuple[int, int] | None = None
    # Never fall back to a coarse window that conflicts with finer evidence.
    nova_word_conflict: bool = False


@dataclass(frozen=True)
class LiveKitTTSEvent:
    type: str
    audio: bytes | None = None
    provider_request_id: str = ""


class LiveKitSTTBridge:
    """Map LiveKit audio-frame semantics to the canonical STT stream."""

    def __init__(
        self,
        client: SpeechClient,
        *,
        language: str = "en",
        model: str = "auto",
        provider: str = "auto",
        credential_source: CredentialSource = "auto",
        stt_options: dict[str, Any] | None = None,
        auto_reconnect: bool | None = None,
        on_continuation: Callable[[CanonicalEvent], None] | None = None,
        turn_events: bool = False,
    ) -> None:
        self._client = client
        self._on_continuation = on_continuation
        # Ask the relay for the provider's own end of turn (speech.ended).
        self._turn_events = turn_events
        self._language = language
        self._model = model
        self._provider = provider
        self._credential_source = credential_source
        self._stt_options = stt_options
        self._auto_reconnect = auto_reconnect

    def prepared_nova(self) -> bool:
        """A positive hint may take a funded connection before speech.

        The owner revalidates both request and authority in take_prepared_nova().
        A miss, a pending lookup and an error are never early opens.
        """
        return (
            (self._provider, self._model) == ("deepgram", "nova-3")
            and not self._turn_events
            and self._auto_reconnect is False
            and getattr(self._client, "prepared_nova", False) is True
            and callable(getattr(self._client, "take_prepared_nova", None))
        )

    def _config(self, frame: AudioFrameLike) -> SessionConfig:
        request: dict[str, Any] = {
            "provider": self._provider,
            "language": self._language,
            "model": self._model,
        }
        if self._stt_options:
            request["stt"] = self._stt_options
        if self._turn_events:
            request["turn_events"] = True
        return SessionConfig(
            kind="stt",
            execution=execution_from_env(self._credential_source),
            request=request,
            media={
                "encoding": "pcm_s16le",
                "sample_rate_hz": frame.sample_rate,
                "channels": frame.num_channels,
            },
            integration={
                "name": "livekit-python",
                "version": _INTEGRATION_VERSION,
                "transport": "livekit-webrtc",
            },
        )

    async def take_prepared_nova(self, frame: AudioFrameLike) -> LiveKitSTTStream | None:
        # This call must never fall through to an ordinary open. A readiness
        # hint can be invalidated by a lease deadline or a lost claim.
        take = getattr(self._client, "take_prepared_nova", None)
        if take is None:
            return None
        session = await take(self._config(frame))
        return None if session is None else self._wrap(session)

    async def start(self, frame: AudioFrameLike) -> LiveKitSTTStream:
        # Only a RelaySpeechClient takes the flag; other clients keep their
        # own signature.
        reconnect = (
            {"auto_reconnect": self._auto_reconnect}
            if isinstance(self._client, RelaySpeechClient)
            else {}
        )
        return self._wrap(await self._client.open(self._config(frame), **reconnect))

    def _wrap(self, session: Any) -> LiveKitSTTStream:
        return LiveKitSTTStream(
            session,
            local_speakers=not isinstance(self._client, RelaySpeechClient),
            on_continuation=self._on_continuation,
        )


class LiveKitTTSBridge:
    """Map LiveKit synthesis semantics to the canonical TTS stream."""

    def __init__(
        self,
        client: SpeechClient,
        *,
        voice: str = "",
        language: str = "en",
        model: str = "auto",
        provider: str = "auto",
        sample_rate: int = 24_000,
        num_channels: int = 1,
        max_input_characters: int = 10_000,
        credential_source: CredentialSource = "auto",
        tts_options: dict[str, Any] | None = None,
    ) -> None:
        self._client = client
        self._voice = voice
        self._language = language
        self._model = model
        self._provider = provider
        self._sample_rate = sample_rate
        self._num_channels = num_channels
        self._max_input_characters = max_input_characters
        self._credential_source = credential_source
        self._tts_options = tts_options

    async def start(self) -> LiveKitTTSStream:
        request: dict[str, Any] = {
            "provider": self._provider,
            "model": self._model,
            "language": self._language,
            "max_input_characters": self._max_input_characters,
        }
        if self._voice:
            request["voice"] = self._voice
        if self._tts_options:
            request["tts"] = self._tts_options
        session = await self._client.open(
            SessionConfig(
                kind="tts",
                execution=execution_from_env(self._credential_source),
                request=request,
                media={
                    "encoding": "pcm_s16le",
                    "sample_rate_hz": self._sample_rate,
                    "channels": self._num_channels,
                },
                integration={
                    "name": "livekit-python",
                    "version": _INTEGRATION_VERSION,
                    "transport": "livekit-webrtc",
                },
            )
        )
        return LiveKitTTSStream(session)


class LiveKitTTSStream:
    def __init__(self, session: SpeechSession) -> None:
        self._session = session

    @property
    def release_after_reply(self) -> bool:
        """A prepared voice session shares the reply lane with generation."""
        return self._session.metadata.get("release_after_reply") is True

    @property
    def session_id(self) -> str:
        """Gateway session identifier, exposed for profiler leg attachment."""

        return str(self._session.metadata.get("session_id", ""))

    @property
    def attempt_id(self) -> str:
        """Gateway attempt identifier, exposed for profiler leg attachment."""

        return str(self._session.metadata.get("attempt_id", ""))

    async def append_text(self, text: str) -> None:
        await self._session.append_text(text)

    async def commit(self) -> None:
        await self._session.commit_text()

    async def cancel(self) -> None:
        await self._session.cancel()

    async def finish(self) -> None:
        await self._session.finish()

    async def aclose(self) -> None:
        await self._session.aclose()

    async def abandon(self) -> None:
        """Close with no session.close and no wait (a relay session's
        abandon); a session without one closes as before."""
        abandon = getattr(self._session, "abandon", None)
        await (abandon() if abandon is not None else self._session.aclose())

    async def events(self) -> AsyncIterator[LiveKitTTSEvent]:
        async for event in self._session.events():
            if event.type == "error":
                raise _stream_error(event)
            if event.type == "audio.frame" and event.audio:
                yield LiveKitTTSEvent(type="audio.frame", audio=event.audio)
                continue
            if event.type in {"audio.started", "audio.done"}:
                yield LiveKitTTSEvent(
                    type=event.type,
                    provider_request_id=str(event.data.get("provider_request_id", "")),
                )


def _commit_failed() -> GatewayError:
    return GatewayError(
        "Speko Gateway STT commit failed",
        code="commit_failed",
        source="relay",
        retryable=False,
    )


class LiveKitSTTStream:
    def __init__(
        self,
        session: SpeechSession,
        *,
        local_speakers: bool = False,
        on_continuation: Callable[[CanonicalEvent], None] | None = None,
    ) -> None:
        self._session = session
        self._local_speakers = local_speakers
        self._on_continuation = on_continuation
        # Each session.continued or restarted starts a new provider session,
        # whose speaker labels name other people than the same labels before.
        self._generation = 0
        self.continuation_counts: Counter[str] = Counter()

    @property
    def recovering(self) -> bool:
        """True while a dropped stream is being continued (auto_reconnect)."""
        return getattr(self._session, "recovering", False) is True

    @property
    def request_id(self) -> str:
        return str(self._session.metadata.get("request_id", ""))

    @property
    def commit_ids(self) -> bool:
        """True when the relay echoes each commit's id on the final that answers it."""
        return self._session.metadata.get("commit_ids") is True

    @property
    def scribe_tail_guard(self) -> bool:
        """Only the owner of this uninterrupted, locally committed Scribe request can opt in."""
        route = self._session.metadata.get("route")
        return (
            isinstance(route, dict)
            and (route.get("provider"), route.get("model")) == ("elevenlabs", "scribe_v3_live")
            and self._generation == 0
            and self.commit_ids
            and not self.turn_events
            and getattr(self._session, "scribe_tail_guard", False) is True
        )

    @property
    def drain_short_nova(self) -> bool:
        """The owner admits a fresh request after this short opening."""
        route = self._session.metadata.get("route")
        return (
            isinstance(route, dict)
            and (route.get("provider"), route.get("model")) == ("deepgram", "nova-3")
            and self._generation == 0
            and self.commit_ids
            and not self.turn_events
            and getattr(self._session, "drain_short_nova", False) is True
        )

    @property
    def nova_flush_overlap(self) -> bool:
        """The session owner can permit overlapping Nova finalization with local silence."""
        return self.commit_ids and getattr(self._session, "nova_flush_overlap", False) is True

    @property
    def parallel_nova(self) -> bool:
        return self.nova_flush_overlap and getattr(self._session, "parallel_nova", False) is True

    @property
    def turn_events(self) -> bool:
        """True when the relay granted the provider's own end of turn (speech.ended)."""
        return self._session.metadata.get("turn_events") is True

    @property
    def turn_silence_updates(self) -> bool:
        """True when the relay takes turn-silence updates on this stream."""
        return self._session.metadata.get("turn_silence_updates") is True

    @property
    def lease_expires_at(self) -> str:
        """RFC 3339 UTC lease expiry of a non-extendable slot stream, or ''."""
        value = self._session.metadata.get("lease_expires_at")
        return value if isinstance(value, str) else ""

    @property
    def funded_duration_ms(self) -> int | None:
        """Funded stt_duration ceiling in milliseconds for a slot stream, or None."""
        value = self._session.metadata.get("funded_duration_ms")
        if isinstance(value, int) and not isinstance(value, bool) and value > 0:
            return value
        return None

    async def update_turn_silence(self, min_ms: int, max_ms: int) -> bool:
        """Change the provider's end-of-turn silences on the open stream.
        False, with nothing sent, on a session that does not offer it (a
        local Gateway, a continuing relay stream, or an older relay)."""
        update = getattr(self._session, "update_turn_silence", None)
        if update is None:
            return False
        return bool(await update(min_ms, max_ms))

    @property
    def session_id(self) -> str:
        """Gateway session identifier, exposed for profiler leg attachment."""

        return str(self._session.metadata.get("session_id", ""))

    @property
    def attempt_id(self) -> str:
        """Gateway attempt identifier, exposed for profiler leg attachment."""

        return str(self._session.metadata.get("attempt_id", ""))

    async def push_frame(self, frame: AudioFrameLike) -> None:
        await self._session.send_audio(frame.data)

    async def flush(self) -> None:
        await self._session.commit_audio()

    def use_timed_nova(self) -> None:
        """Only the local stream running NovaTurns can safely take delayed words."""
        enable = getattr(self._session, "use_timed_nova", None)
        if enable is not None and self.parallel_nova:
            enable()

    def check_nova_owner(self) -> None:
        check = getattr(self._session, "check_nova_owner", None)
        if check is not None:
            check()

    def correct_nova(self, commit: str, event: LiveKitSpeechEvent) -> None:
        """Report late words separately. This path never publishes another turn."""
        correct = getattr(self._session, "correct_nova", None)
        if correct is not None:
            correct(commit, event)
        else:
            _logger.info("Nova late final", extra={"words": len(event.word_times)})

    async def flush_quiet(self) -> None:
        """Forward an early Nova flush to an owner that supports the quiet marker."""
        commit = getattr(self._session, "commit_quiet_audio", None)
        if commit is None:
            await self.flush()
        else:
            await commit()

    async def append_agent_text(self, text: str) -> None:
        """Send words the agent is speaking on a session opened with agent_text."""
        await self._session.append_text(text)

    async def end_agent_turn(self) -> None:
        """Close the agent's current turn on a session opened with agent_text."""
        await self._session.commit_text()

    async def finish(self) -> None:
        await self._session.finish()

    async def aclose(self) -> None:
        await self._session.aclose()

    async def abandon(self) -> None:
        """Close with no session.close and no wait (a relay session's
        abandon); a session without one closes as before."""
        abandon = getattr(self._session, "abandon", None)
        await (abandon() if abandon is not None else self._session.aclose())

    async def events(
        self, *, terminal: bool = False
    ) -> AsyncIterator[LiveKitSpeechEvent]:
        """With ``terminal``, the relay's terminal frame is a ``session.closed``
        event: its usage has arrived and no transcript follows, only the
        socket is left to close. A failed commit fails the stream instead."""
        failed_commit = False
        prefix = None
        async for event in self._session.events():
            if event.type == "error":
                raise _stream_error(event)
            if event.type == "warning":
                # A non-fatal Gateway notice, such as an ignored provider option.
                # Log it and keep the stream open.
                _logger.warning(
                    "Speko Gateway STT warning: %s (ignored_option=%s, "
                    "provider_request_id=%s)",
                    event.data.get("message", ""),
                    event.data.get("ignored_option", ""),
                    event.data.get("provider_request_id", ""),
                )
                continue
            if event.type in _CONTINUATION_EVENTS:
                if prefix is not None:
                    raise _commit_failed()
                self._continuation_event(event)
                # The stream sees session.reconnecting (interim text is void)
                # and session.gap (the turn's transcript may miss words).
                yield LiveKitSpeechEvent(type=event.type)
                continue
            if event.type == "transcript.final" and event.data.get("commit_failed"):
                # A commit answered without its transcript. Lost audio fails
                # the turn now rather than finish it with words missing. A
                # stream that is failing raises its own error next, which
                # wins; a clean end still fails the turn below.
                self.continuation_counts["commit_failed"] += 1
                if event.data["commit_failed"] == "audio_fell_out_of_log":
                    raise _commit_failed()
                failed_commit = True
                continue
            if event.type == "transcript.final":
                commit = getattr(event, "nova_commit", None)
                scope = (getattr(event, "speaker_scope", None), commit)
                if prefix is not None and prefix != scope:
                    raise _commit_failed()
                prefix = scope if commit and event.data.get("interim") is True else None
                if prefix is not None and event.data.get("commit_id"):
                    raise _commit_failed()
            elif prefix is not None and event.type == "session.closed":
                raise _commit_failed()
            if terminal and event.type == "session.closed" and not failed_commit:
                yield LiveKitSpeechEvent(type="session.closed")
                continue
            for mapped in _speech_events(event, local_speakers=self._local_speakers):
                yield self._scoped(mapped)
        if failed_commit or prefix is not None:
            raise _commit_failed()

    def _continuation_event(self, event: CanonicalEvent) -> None:
        self.continuation_counts[event.type] += 1
        if event.type in {"session.continued", "session.restarted"}:
            self._generation += 1
        log = _logger.warning if event.type == "session.gap" else _logger.info
        log("Speko Gateway STT %s: %s", event.type, event.data)
        if self._on_continuation is not None:
            self._on_continuation(event)

    def _scoped(self, event: LiveKitSpeechEvent) -> LiveKitSpeechEvent:
        if not self._generation:
            return event

        def scope(speaker: str | None) -> str | None:
            return None if speaker is None else f"{speaker}@{self._generation}"

        return replace(
            event,
            speaker_id=scope(event.speaker_id),
            speaker_segments=tuple(
                replace(part, speaker_id=scope(part.speaker_id))
                for part in event.speaker_segments
            ),
        )


_CONTINUATION_EVENTS = frozenset(
    {
        "session.reconnecting",
        "session.continued",
        "session.restarted",
        "session.gap",
    }
)


def _stream_error(event: CanonicalEvent) -> GatewayError:
    retryable = event.data.get("retryable", True)
    return GatewayError(
        "Gateway provider stream failed",
        code=str(event.data.get("code", "")),
        source=str(event.data.get("source", "")),
        retryable=retryable if isinstance(retryable, bool) else True,
    )


def _word_times(data: dict[str, Any], position: NovaPosition | None) -> tuple[tuple[int, int, str], ...] | None:
    """Empty permits a whole result. None vetoes attribution to any turn."""
    if position is None or "words" not in data or data["words"] == []:
        return ()
    words = data.get("words")
    if not isinstance(words, list) or len(words) > 512 or data.get("translation") or data.get("speaker"):
        return None
    result = []
    lower = position.offset_ms
    for word in words:
        if not isinstance(word, dict) or word.get("speaker"):
            return None
        start, end, text = word.get("start_ms"), word.get("end_ms"), word.get("text")
        if (
            type(start) is not int or type(end) is not int
            or not lower <= start < end <= position.offset_ms + position.sent_ms
            or not isinstance(text, str) or not text or text != text.strip()
        ):
            return None
        result.append((start, end, text))
        lower = end
    if " ".join(word[2] for word in result) != data.get("text"):
        # Formatting can turn several spoken words into one number. Permit
        # the intact canonical segment only if it contains every word. Never
        # split its text or use it as independent proof of quiet padding.
        span = _whole_nova_window(data, position)
        if span and span[0] <= result[0][0] and result[-1][1] <= span[1]:
            return ()
        return None
    return tuple(result)


def _nova_window(data: dict[str, Any], position: NovaPosition | None) -> tuple[int, int] | None:
    if position is None or position.commit_ms is None or "words" in data or data.get("interim"):
        return None
    return _whole_nova_window(data, position)


def _whole_nova_window(data: dict[str, Any], position: NovaPosition) -> tuple[int, int] | None:
    if (
        data.get("translation") or data.get("speaker") or not isinstance(data.get("text"), str)
        or not data["text"].strip()
    ):
        return None
    segments = data.get("segments")
    if not isinstance(segments, list) or len(segments) != 1:
        return None
    segment = segments[0]
    if (
        not isinstance(segment, dict) or segment.get("speaker")
        or segment.get("language") or segment.get("text") != data["text"]
    ):
        return None
    start, end = segment.get("start_ms"), segment.get("end_ms")
    if (
        type(start) is not int or type(end) is not int
        # Record the provider's whole segment on the written PCM clock.
        # Only the detector can certify any excess beyond the commit.
        or not position.offset_ms <= start < end <= position.offset_ms + position.sent_ms
        or data.get("audio_start_ms") != start or data.get("audio_end_ms") != end
    ):
        return None
    return start, end


def _speech_events(
    event: CanonicalEvent, *, local_speakers: bool = False
) -> tuple[LiveKitSpeechEvent, ...]:
    if event.type not in {
        "speech.started",
        "speech.ended",
        "transcript.delta",
        "transcript.final",
    }:
        return ()
    data = event.data
    position = getattr(event, "nova_position", None)
    aligned = _word_times(data, position)
    mapped = LiveKitSpeechEvent(
        type=event.type,
        nova_position=position,
        nova_alignment_supplied=position is not None
        and any(field in data for field in ("words", "segments", "audio_start_ms", "audio_end_ms")),
        word_times=aligned or (),
        nova_word_conflict=aligned is None,
        nova_window=_nova_window(data, position) if event.type == "transcript.final" else None,
        text=str(data.get("text", "")),
        start_time=_milliseconds(data.get("audio_start_ms")),
        end_time=_milliseconds(data.get("audio_end_ms")),
        provider_request_id=str(data.get("provider_request_id", "")),
        language=str(data.get("language", "")),
        speaker_id=_speaker(data.get("speaker"), local_speakers=local_speakers),
        speaker_scope=getattr(event, "speaker_scope", None),
        nova_commit=getattr(event, "nova_commit", None),
        nova_prefix=bool(getattr(event, "nova_commit", None)) and data.get("interim") is True,
        canonical_text=str(data.get("text", ""))
        if event.type == "transcript.final"
        else None,
        commit_id=data["commit_id"]
        if event.type == "transcript.final" and isinstance(data.get("commit_id"), str)
        else "",
    )
    segments = data.get("segments")
    if (
        event.type != "transcript.final"
        or not isinstance(segments, list)
        or not any(
            isinstance(segment, dict) and segment.get("speaker") not in (None, "")
            for segment in segments
        )
    ):
        return (mapped,)
    # Segment text is optional alignment evidence, not the canonical final.
    # Forward and backward alignment agree only on unambiguous ordered spans.
    if any(
        not isinstance(segment, dict) or not isinstance(segment.get("text"), str)
        for segment in segments
    ):
        raise GatewayError("Native speech attribution is invalid", retryable=False)
    attributed = []
    for segment in segments:
        start = _milliseconds(segment.get("start_ms"))
        end = _milliseconds(segment.get("end_ms"))
        if (
            start is None
            or end is None
            or not math.isfinite(start)
            or not math.isfinite(end)
            or not 0 <= start <= end
        ):
            raise GatewayError("Native speech attribution is invalid", retryable=False)
        attributed.append(
            replace(
                mapped,
                text=segment["text"],
                start_time=start,
                end_time=end,
                speaker_id=_speaker(
                    segment.get("speaker"), local_speakers=local_speakers
                )
                or mapped.speaker_id,
            )
        )
    attributed = [part for part in attributed if part.text]
    forward, backward = [], []
    cursor = 0
    for part in attributed:
        start = mapped.text.find(part.text, cursor) if part.text else -1
        if start < 0:
            return (replace(mapped, speaker_id=None),)
        forward.append(start)
        cursor = start + len(part.text)
    cursor = len(mapped.text)
    for part in reversed(attributed):
        start = mapped.text.rfind(part.text, 0, cursor) if part.text else -1
        if start < 0:
            return (replace(mapped, speaker_id=None),)
        backward.append(start)
        cursor = start
    backward.reverse()
    uncertain = [
        (start, latest + len(part.text))
        for part, start, latest in zip(attributed, forward, backward)
        if start != latest
    ]
    parts, cursor = [], 0

    def gap(start: int, end: int) -> None:
        boundaries = sorted({start, end} | {
            max(start, min(end, position))
            for span in uncertain for position in span
        })
        for left, right in pairwise(boundaries):
            if mapped.text[left:right].strip():
                parts.append(replace(
                    mapped,
                    text=mapped.text[left:right],
                    start_time=None,
                    end_time=None,
                    speaker_id=None if any(a < right and left < b for a, b in uncertain) else mapped.speaker_id,
                    canonical_text="",
                ))

    for part, start, latest in zip(attributed, forward, backward):
        if start != latest:
            continue
        gap(cursor, start)
        parts.append(replace(part, canonical_text=""))
        cursor = start + len(part.text)
    gap(cursor, len(mapped.text))
    if not parts:
        return (mapped,)
    parts[-1] = replace(parts[-1], canonical_text=mapped.text)
    return tuple(parts)


def _speaker(value: Any, *, local_speakers: bool = False) -> str | None:
    if value is None or value == "":
        return None
    # The local Gateway's existing Modulate adapter uses JSON integer IDs.
    # Native relay labels remain strings; bool is never a speaker identifier.
    if local_speakers and type(value) is int:
        return str(value)
    if not isinstance(value, str):
        raise GatewayError("Native speech attribution is invalid", retryable=False)
    return value


def _milliseconds(value: Any) -> float | None:
    return float(value) / 1_000 if isinstance(value, (int, float)) else None
