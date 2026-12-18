"""Reconcile timed Nova words without letting the network end a caller's turn."""

from __future__ import annotations

import asyncio
import logging
from collections import deque
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import dataclass, replace

from ._livekit_bridge import LiveKitSpeechEvent
from .client import _NOVA_ENDPOINT_MS, _NOVA_QUIET_MS, GatewayError

_log = logging.getLogger(__name__)
_MAX_EVENTS = 32
_MAX_CHARS = 1 << 16
_QUIET_IDS = ("voice-nova-q128-v1", "voice-nova-timed-q128-v1")


@dataclass(frozen=True)
class _QuietEnd:
    """The previous provider window stopped in digital silence before the seal."""

    next_id: str
    offset_ms: int
    end_ms: int

    @staticmethod
    def from_ack(
        ack: LiveKitSpeechEvent,
        seal: int,
        prefix: Sequence[LiveKitSpeechEvent],
        resumed_quiet_ms: int,
        verified_padding: Callable[[LiveKitSpeechEvent], bool] | None,
    ) -> _QuietEnd | None:
        pos = ack.nova_position
        profile, _, sequence = ack.commit_id.partition(":")
        if (
            pos is None
            or ack.nova_window is None
            or ack.text != ack.canonical_text
            or not sequence.isascii()
            or not sequence.isdecimal()
            or len(sequence) > 20
            or sequence.startswith("0")
            or not 0 < seal - ack.nova_window[1] <= pos.zero_tail_ms
        ):
            return None
        if prefix:
            # The detector may have retained a quiet result and its one
            # provisional follow-up. All the original windows must meet.
            if (
                not _NOVA_QUIET_MS <= resumed_quiet_ms <= _NOVA_ENDPOINT_MS
                or seal - ack.nova_window[1] > resumed_quiet_ms
                or pos.zero_tail_ms > _NOVA_ENDPOINT_MS
                or len(prefix) > 2
                or profile != "voice-nova-timed-v1"
                or int(sequence) <= len(prefix)
            ):
                return None
            profile = "voice-nova-timed-q128-v1"
            following = ack.nova_window
            for index in reversed(range(len(prefix))):
                part = prefix[index]
                prior = part.nova_position
                family = profile if not index else "voice-nova-timed-v1"
                number = int(sequence) - len(prefix) + index
                if (
                    not NovaTurns.positioned(part)
                    or part.type != "transcript.final"
                    or part.commit_id != f"{family}:{number}"
                    or part.speaker_scope != ack.speaker_scope
                    or part.text != part.canonical_text
                    or part.nova_window is None
                    or prior is None
                    or prior.commit_ms is None
                    or prior.offset_ms != pos.offset_ms
                    # A partial result, a gap or two results covering the
                    # same audio cannot vouch for a subsequent turn.
                    or not (
                        0
                        <= prior.offset_ms + prior.commit_ms - part.nova_window[1]
                        <= _NOVA_QUIET_MS
                    )
                    or prior.offset_ms + prior.commit_ms >= following[1]
                    or part.nova_window[1] != following[0]
                ):
                    return None
                following = part.nova_window
        else:
            limit = (
                _NOVA_ENDPOINT_MS
                if profile == "voice-nova-timed-q128-v1"
                else _NOVA_QUIET_MS
            )
            if profile not in _QUIET_IDS or pos.zero_tail_ms > limit:
                return None
            if seal - ack.nova_window[1] > _NOVA_QUIET_MS and (
                verified_padding is None or not verified_padding(ack)
            ):
                return None
        return _QuietEnd(
            f"{profile}:{int(sequence) + 1}", pos.offset_ms, ack.nova_window[1]
        )

    def followed_by(self, event: LiveKitSpeechEvent, seal: int) -> bool:
        pos = event.nova_position
        return (
            event.type == "transcript.final"
            and event.commit_id == self.next_id
            and NovaTurns.positioned(event)
            and pos is not None
            and pos.offset_ms == self.offset_ms
            and event.text == event.canonical_text
            and event.nova_window is not None
            and event.nova_window[0] == self.end_ms
            and event.nova_window[1] > seal
            and pos.commit_ms is not None
            and event.nova_window[1] <= pos.offset_ms + pos.commit_ms
        )


@dataclass
class _Turn:
    scope: str
    commit: str
    end_ms: int
    last_word_ms: int | None
    quiet_end: _QuietEnd | None = None


def _uncertain(
    reason: str,
    event: LiveKitSpeechEvent | None = None,
    seal: int = 0,
    quiet: _QuietEnd | None = None,
) -> GatewayError:
    # The provider's event and exception can contain caller speech. Report only
    # the local decision and bounded timing differences relative to the seal.
    metrics: dict[str, str | int] = {"reason": reason}
    if event is not None:
        metrics["quiet_proof"] = quiet is not None
        metrics["confirmed_commit"] = NovaTurns.positioned(event)
        metrics["aligned_window"] = event.nova_window is not None
        if event.nova_window is not None:
            start, end = event.nova_window
            metrics["window_start_gap_ms"] = max(-10000, min(10000, start - seal))
            metrics["window_end_gap_ms"] = max(-10000, min(10000, end - seal))
            if quiet is not None:
                metrics["adjacent_window"] = quiet.end_ms == start
    _log.warning("Nova turn rejected", extra=metrics)
    return GatewayError("Uncertain Nova transcript ownership", retryable=False)


def _part(event: LiveKitSpeechEvent, first: int, stop: int) -> LiveKitSpeechEvent:
    words = event.word_times[first:stop]
    text = " ".join(word[2] for word in words)
    return replace(
        event,
        text=text,
        canonical_text=text,
        start_time=words[0][0] / 1000,
        end_time=words[-1][1] / 1000,
        word_times=words,
    )


class NovaTurns:
    """One reader and at most one outstanding read, even during the VAD wait.

    A quiet flush is provisional. Only the local endpoint seals it. Older
    audio after that seal can be reported against its own commit but cannot
    become input for a later model request.
    """

    def __init__(
        self,
        source: AsyncIterator[LiveKitSpeechEvent],
        correction: Callable[[str, LiveKitSpeechEvent], None],
    ) -> None:
        self._source = source
        self._correction = correction
        self._read: asyncio.Task[LiveKitSpeechEvent] | None = None
        self._pending: deque[LiveKitSpeechEvent] = deque()
        self._closed: deque[_Turn] = deque(maxlen=64)
        self._discarded_through = 0

    def __aiter__(self) -> NovaTurns:
        return self

    async def __anext__(self) -> LiveKitSpeechEvent:
        while True:
            if self._pending:
                event = self._pending.popleft()
            elif self._read is not None:
                read, self._read = self._read, None
                event = await read
            else:
                event = await anext(self._source)
            event = self._partition(event)
            if event is not None:
                return event

    def _partition(
        self,
        event: LiveKitSpeechEvent,
        open_tail: list[LiveKitSpeechEvent] | None = None,
    ) -> LiveKitSpeechEvent | None:
        if not self._closed or not event.text or event.nova_position is None:
            return event
        current = self._closed[-1]
        if event.speaker_scope != current.scope:
            # The owner has moved to a different physical request. The old
            # reader drains before events from the new one can be delivered.
            return event
        quiet = current.quiet_end
        if event.type == "transcript.final":
            current.quiet_end = None
        if event.nova_word_conflict:
            if event.type == "transcript.delta":
                return None
            raise _uncertain("conflicting_bounds")
        if not event.word_times:
            # Some final windows meet one 32 ms packet before the client
            # seal. The entire overlap must have been bit-exact silence.
            # Keep the seal for all timed words. Never infer a word split.
            if quiet is not None and quiet.followed_by(event, current.end_ms):
                return event
            # No inferred split from an enclosing provider result window.
            # A window that crosses a sealed commit needs complete evidence.
            if (
                event.start_time is not None
                and event.end_time is not None
                and current.end_ms
                <= round(event.start_time * 1000)
                < round(event.end_time * 1000)
                <= event.nova_position.offset_ms + event.nova_position.sent_ms
            ):
                return event
            if event.type == "transcript.delta":
                return None
            raise _uncertain("unproved_interval", event, current.end_ms, quiet)
        if event.word_times[0][0] >= current.end_ms:
            if event.type == "transcript.final" and event.text == event.canonical_text:
                return _part(event, 0, len(event.word_times))
            return event
        if event.type == "transcript.delta":
            # Never promote a stale interim or use it as a correction.
            return None
        if (
            event.type != "transcript.final"
            or event.speaker_id
            or event.speaker_segments
            or event.text != event.canonical_text
            or event.word_times[0][0] < self._discarded_through
        ):
            raise _uncertain("ambiguous_correction")
        cursor = 0
        pieces = []
        for turn in self._closed:
            first = cursor
            while cursor < len(event.word_times):
                start, end, _ = event.word_times[cursor]
                if start >= turn.end_ms:
                    break
                if end > turn.end_ms:
                    raise _uncertain("crossed_turn")
                cursor += 1
            if first < cursor:
                if (
                    turn.last_word_ms is None
                    or event.word_times[first][0] < turn.last_word_ms
                ):
                    raise _uncertain("overlapping_correction")
                part = _part(event, first, cursor)
                pieces.append(
                    (
                        turn,
                        replace(
                            part, commit_id="", nova_commit=None, nova_prefix=False
                        ),
                    )
                )
        for turn, part in pieces:
            turn.last_word_ms = part.word_times[-1][1]
            if turn is current and open_tail is not None:
                open_tail.append(part)
            else:
                self._correction(turn.commit, part)
        if cursor < len(event.word_times):
            return _part(event, cursor, len(event.word_times))
        if event.commit_id or event.nova_prefix:
            # The current wire commit is answered, even if its text was old.
            return replace(
                event,
                text="",
                canonical_text="",
                word_times=(),
                start_time=None,
                end_time=None,
            )
        return None

    @staticmethod
    def positioned(ack: LiveKitSpeechEvent) -> bool:
        """Both a quiet flush and a normal post-resume commit can end a turn."""
        position = getattr(ack, "nova_position", None)
        return (
            position is not None
            and position.commit_ms is not None
            and 0 < position.commit_ms <= position.sent_ms
            and bool(ack.speaker_scope)
            and ack.commit_id.startswith(
                (
                    "voice-nova-q128-v1:",
                    "voice-nova-v1:",
                    "voice-nova-timed-q128-v1:",
                    "voice-nova-timed-v1:",
                )
            )
            and ack.nova_commit == ack.commit_id
            and not ack.nova_prefix
            and not ack.speaker_id
            and not ack.speaker_segments
        )

    async def release(
        self,
        gate: asyncio.Future[bool] | None,
        ack: LiveKitSpeechEvent,
        timeout: float,
        prefix: Sequence[LiveKitSpeechEvent] = (),
        *,
        resumed_quiet_ms: int = 0,
        verified_padding: Callable[[LiveKitSpeechEvent], bool] | None = None,
    ) -> tuple[bool, LiveKitSpeechEvent, list[LiveKitSpeechEvent]]:
        if not self.positioned(ack):
            ended = gate is None or await asyncio.wait_for(gate, timeout)
            return ended, ack, []
        scope = ack.speaker_scope
        position = ack.nova_position
        assert scope and position is not None and position.commit_ms is not None

        # Keep receiving during the original VAD wait only. The next read
        # stays owned by this iterator when the endpoint wins the race.
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        buffered = sum(len(event.text) for event in self._pending)
        while gate is not None and not gate.done():
            if len(self._pending) >= _MAX_EVENTS or buffered >= _MAX_CHARS:
                break
            if self._read is None:
                self._read = asyncio.create_task(
                    anext(self._source), name="speko.nova.final"
                )
            done, _ = await asyncio.wait(
                {self._read, gate},
                timeout=max(0.0, deadline - loop.time()),
                return_when=asyncio.FIRST_COMPLETED,
            )
            if not done:
                raise asyncio.TimeoutError
            if self._read.done():
                read, self._read = self._read, None
                try:
                    event = read.result()
                except StopAsyncIteration:
                    raise _uncertain("stream_ended") from None
                if (
                    event.type not in {"transcript.final", "transcript.delta"}
                    or event.commit_id
                ):
                    raise _uncertain("unexpected_event")
                if event.speaker_scope != scope or event.nova_position is None:
                    raise _uncertain("source_changed")
                self._pending.append(event)
                buffered += len(event.text)
        if gate is not None and not await asyncio.wait_for(
            gate, max(0.0, deadline - loop.time())
        ):
            # Speech resumed. No seal and no reordering of the retained prefix.
            return False, ack, []

        end = position.offset_ms + position.commit_ms
        if self._closed and self._closed[-1].scope != scope:
            self._closed.clear()
            self._discarded_through = 0
        if self._closed and self._closed[-1].end_ms >= end:
            raise _uncertain("repeated_boundary")
        if len(self._closed) == self._closed.maxlen:
            self._discarded_through = self._closed[0].end_ms
        # The result which carried the acknowledgement can itself contain
        # post-commit words. Keep the ID on the acknowledged interval only.
        # Do this only after the VAD has ruled out a resumed utterance.
        queued, self._pending = self._pending, deque()
        # A correlated answer with no alignment still belongs to its commit.
        # Never treat contradictory or malformed alignment as absent. Once
        # sealed, an unaligned answer cannot authorize a late correction.
        if (
            ack.text
            and ack.nova_alignment_supplied
            and not ack.word_times
            and (
                position.sent_ms > position.commit_ms
                or (ack.end_time is not None and round(ack.end_time * 1000) > end)
            )
            and not (
                ack.start_time is not None
                and ack.end_time is not None
                and position.offset_ms
                <= round(ack.start_time * 1000)
                < round(ack.end_time * 1000)
                <= end
            )
            and not (
                gate is not None
                and verified_padding is not None
                and verified_padding(ack)
            )
        ):
            raise _uncertain("unproved_padding", ack, end)
        boundary = len(ack.word_times)
        for i, (start, stop, _) in enumerate(ack.word_times):
            if start >= end:
                boundary = i
                break
            if stop > end:
                raise _uncertain("crossed_commit")
        if boundary < len(ack.word_times):
            fresh = _part(ack, boundary, len(ack.word_times))
            self._pending.append(replace(fresh, commit_id="", nova_commit=None))
            ack = (
                _part(ack, 0, boundary)
                if boundary
                else replace(
                    ack,
                    text="",
                    canonical_text="",
                    word_times=(),
                    start_time=None,
                    end_time=None,
                )
            )
        last = position.offset_ms
        all_timed = True
        for part in (*prefix, ack):
            if not part.text or part.speaker_scope != scope:
                continue
            if part.nova_word_conflict:
                raise _uncertain("conflicting_prefix")
            if not part.word_times:
                # An earlier stable prefix has no independent commit at
                # this seal. A later empty ack cannot move its words back
                # across the seal or certify its excess as quiet padding.
                if (
                    part is not ack
                    and part.end_time is not None
                    and round(part.end_time * 1000) > end
                ):
                    raise _uncertain("prefix_past_commit")
                # Preserve an intact canonical result. A later split cannot
                # establish that it follows an untimed word of that result.
                all_timed = False
                continue
            if part.word_times[-1][1] > end or (part.word_times[0][0] < last):
                raise _uncertain("overlapping_prefix")
            last = part.word_times[-1][1]
        quiet = _QuietEnd.from_ack(
            ack,
            end,
            prefix,
            resumed_quiet_ms,
            verified_padding if gate is not None else None,
        )
        self._closed.append(
            _Turn(scope, ack.commit_id, end, last if all_timed else None, quiet)
        )
        tail: list[LiveKitSpeechEvent] = []
        for event in queued:
            fresh = self._partition(event, tail)
            if fresh is not None:
                self._pending.append(fresh)
        if tail:
            _log.info("Nova retained timed final", extra={"parts": len(tail)})
        return True, ack, tail

    async def aclose(self) -> None:
        if self._read is not None:
            self._read.cancel()
            await asyncio.gather(self._read, return_exceptions=True)
        close = getattr(self._source, "aclose", None)
        if close is not None:
            await close()
