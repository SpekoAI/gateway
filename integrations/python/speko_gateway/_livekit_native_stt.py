"""VAD-ordered native STT with terminal evidence for each physical utterance."""

from __future__ import annotations

import asyncio
import inspect
import logging
import math
import uuid
from bisect import bisect_left, bisect_right
from collections.abc import Awaitable, Callable
from dataclasses import replace
from fractions import Fraction
from typing import Any

from livekit import rtc
from livekit.agents import APIConnectionError, APIConnectOptions, stt, utils, vad

from ._livekit_bridge import LiveKitSpeechEvent, LiveKitSTTBridge, LiveKitSTTStream
from ._livekit_native_input import NativeInputTimeline
from ._livekit_native_speaker import NativeSpeechData
from ._livekit_native_transcript import NativeFinalBatch, NativeTranscript
from ._livekit_nova_input import NovaInput
from ._livekit_nova_turns import NovaTurns
from ._livekit_vad_audio import ProbabilityVAD, VADAudio
from .client import _NOVA_ENDPOINT_MS, _NOVA_QUIET_MS, GatewayError

_log = logging.getLogger(__name__)

# How long `drop_final` may take to answer a final, from when the final arrived; past it the final is kept.
DROP_FINAL_TIMEOUT_S = 0.5


def _final_closes(event: LiveKitSpeechEvent) -> bool:
    """Whether `event` ends its provider final. The bridge splits an attributed final into parts that carry
    text of their own (a space, say) and an empty `canonical_text`; the last part carries the whole text. A
    provider final with no text at all is a final of its own."""
    return event.canonical_text != "" or event.text == ""


class _Decision:
    """`drop_final`'s answer on one provider final, started when the final arrived. Only an answer that came
    within DROP_FINAL_TIMEOUT_S of that moment counts; the app's work is cancelled at that deadline."""

    def __init__(self, verdict: bool | asyncio.Future[Any] | None, started: float) -> None:
        self.verdict, self.started = verdict, started
        self.done_at: float | None = None
        self._expiry: asyncio.TimerHandle | None = None
        if isinstance(verdict, asyncio.Future) and verdict.done():
            # Answered before it was handed over: in time, as of now (a done callback runs only on a later tick).
            self.done_at = asyncio.get_running_loop().time()
        elif isinstance(verdict, asyncio.Future):
            loop = asyncio.get_running_loop()
            verdict.add_done_callback(self._done)
            # The same absolute deadline, however long the predicate's own synchronous part took.
            self._expiry = loop.call_later(max(0.0, started + DROP_FINAL_TIMEOUT_S - loop.time()), verdict.cancel)

    def _done(self, _future: asyncio.Future[Any]) -> None:
        self.done_at = asyncio.get_running_loop().time()

    def drops_now(self) -> bool:
        """Answered True in time, as of now."""
        verdict = self.verdict
        if not isinstance(verdict, asyncio.Future):
            return verdict is True
        if not verdict.done() or verdict.cancelled() or verdict.exception() is not None:
            return False
        if self.done_at is None:
            # Done, but its callback has not run yet (it runs on a later tick): it is answered as of now.
            self.done_at = asyncio.get_running_loop().time()
        return self.done_at <= self.started + DROP_FINAL_TIMEOUT_S and verdict.result() is True

    async def dropped(self) -> bool:
        """The decision: waits out the deadline at most. Raising, cancellation, no answer in time or any
        other answer keeps the final; a late answer is discarded."""
        verdict = self.verdict
        if isinstance(verdict, asyncio.Future) and not verdict.done():
            remaining = self.started + DROP_FINAL_TIMEOUT_S - asyncio.get_running_loop().time()
            if remaining > 0:
                await asyncio.wait({verdict}, timeout=remaining)
            if not verdict.done():
                verdict.cancel()
        if isinstance(verdict, asyncio.Future):
            if verdict.done() and not verdict.cancelled() and verdict.exception() is not None:
                _log.warning(
                    "native stt drop_final kept a final", extra={"error": type(verdict.exception()).__name__}
                )
            elif not self.drops_now() and (self.done_at is None or verdict.cancelled()):
                _log.warning("native stt drop_final kept a final", extra={"error": "timeout"})
        return self.drops_now()

    def cancel(self) -> None:
        if self._expiry is not None:
            self._expiry.cancel()
        if isinstance(self.verdict, asyncio.Future) and not self.verdict.done():
            self.verdict.cancel()


def _judge_final(
    drop_final: Callable[..., bool | Awaitable[bool]], parts: tuple[LiveKitSpeechEvent, ...]
) -> _Decision:
    """Starts `drop_final` on one provider final as it arrives, so the app reads its own state at that
    moment. A final with no words is never judged."""
    started = asyncio.get_running_loop().time()
    # A correlated Nova final can span multiple stable windows, each with its own
    # canonical text on its last attributed part. Empty acknowledgements add no words.
    if any(getattr(part, "nova_commit", None) for part in parts):
        canonical = (part.text if part.canonical_text is None else part.canonical_text for part in parts)
        text = " ".join(chunk for chunk in canonical if chunk)
    else:
        text = parts[-1].canonical_text or " ".join(part.text for part in parts)
    if not text.strip():
        return _Decision(None, started)
    try:
        verdict = drop_final(text, final=True)
        if asyncio.get_running_loop().time() > started + DROP_FINAL_TIMEOUT_S:
            # Its synchronous part alone ran past the deadline: the final is kept, whatever the answer.
            if inspect.iscoroutine(verdict):
                verdict.close()
            elif asyncio.isfuture(verdict):
                # A Task or Future it returned would otherwise run on unowned, past the stream's close.
                verdict.cancel()
            _log.warning("native stt drop_final kept a final", extra={"error": "timeout"})
            return _Decision(None, started)
        if not inspect.isawaitable(verdict):
            return _Decision(verdict is True, started)
        return _Decision(asyncio.ensure_future(verdict), started)
    except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001 -- a failing guard keeps the final
        _log.warning("native stt drop_final kept a final", extra={"error": type(error).__name__})
        return _Decision(None, started)


def _interim_dropped(drop_final: Callable[..., bool | Awaitable[bool]], text: str) -> bool:
    """Whether `drop_final` drops an interim. It must answer at once: an awaitable answer, or an exception,
    keeps the interim."""
    if not text.strip():
        return False
    try:
        verdict = drop_final(text, final=False)
    except (Exception, asyncio.CancelledError) as error:  # noqa: BLE001 -- a failing guard keeps the interim
        _log.warning("native stt drop_final kept an interim", extra={"error": type(error).__name__})
        return False
    if inspect.isawaitable(verdict):
        if inspect.iscoroutine(verdict):
            verdict.close()
        return False
    return verdict is True


class _InputChannel(utils.aio.Chan[Any]):
    def __init__(self, on_audio: Callable[[rtc.AudioFrame], None]) -> None:
        super().__init__()
        self._on_audio = on_audio

    def send_nowait(self, value: Any) -> None:
        super().send_nowait(value)
        if isinstance(value, rtc.AudioFrame):
            self._on_audio(value)


class NativeSpeechStream(stt.RecognizeStream):
    """Only processed VAD audio reaches a turn's separately admitted request.

    INFERENCE_DONE must identify contiguous, unchanged input frames before its
    boundary events. The inference sample rate can differ from the input rate.
    A logical SDK turn may continue through several physical utterances.
    Every request must deliver terminal usage before its complete text can
    participate in framework turn acceptance. The relay's terminal frame is
    that evidence: the turn is emitted there and the socket then closes in
    the background. The next request opens only after that close.
    """

    def __init__(
        self,
        *,
        stt_instance: stt.STT,
        bridge: LiveKitSTTBridge,
        language: str,
        conn_options: APIConnectOptions,
        sample_rate: int,
        turn_vad: vad.VAD | None,
        mark_failed: Callable[[], None],
        report_open: Callable[[LiveKitSTTStream], None],
        check_admission: Callable[[], None],
        wait_for_turn_commit: bool = False,
        input_timeline: NativeInputTimeline | None = None,
        continuation_delay: Callable[[str, float], Awaitable[float | None]] | None = None,
        reconsider_turn: Callable[[], None] = lambda: None,
        drop_final: Callable[..., bool | Awaitable[bool]] | None = None,
        session_stream: bool = False,
        stt_turns: bool = False,
        turn_silence: Callable[[], tuple[int, int] | None] = lambda: None,
    ) -> None:
        super().__init__(
            stt=stt_instance, conn_options=conn_options, sample_rate=sample_rate
        )
        # The turn silences the STT last asked for, applied to each request
        # this stream opens; the request and pair last sent (the request
        # itself, not its id(), which a later request can reuse); and one
        # update at a time, so the open request ends on the latest pair.
        self._turn_silence = turn_silence
        self._turn_silence_sent: tuple[LiveKitSTTStream, tuple[int, int]] | None = None
        self._turn_silence_lock = asyncio.Lock()
        self._bridge = bridge
        self._language = language
        self._sample_rate = sample_rate
        self._close_task: asyncio.Task[None] | None = None
        self._turn_vad = turn_vad
        self._input_timeline = input_timeline
        self._received_duration = Fraction(0)
        self._input_end: Fraction | None = None
        self._input_positions: list[Fraction] = []
        self._input_sources: list[Fraction] = []
        self._input_synthetic: list[bool] = []
        self._mark_failed = mark_failed
        self._report_open = report_open
        self._check_admission = check_admission
        self._drop_final = drop_final
        # This request's provider finals with the drop decisions started when each arrived, and the parts of
        # one still arriving.
        self._judged: list[tuple[tuple[LiveKitSpeechEvent, ...], _Decision]] = []
        self._open_parts: list[LiveKitSpeechEvent] = []
        # The latest interim the framework was shown, and whether it had words: a dropped final clears it.
        self._last_interim: LiveKitSpeechEvent | None = None
        # The predicate dropped every final of the request that just ended: its endpoint is not the turn's.
        self._dropped_all = False
        self._tearing_down = False
        self._queued_samples = Fraction(0)
        self._available_samples = 0
        # The SDK resampler retains a filter tail across input pushes. Only
        # its emitted frames can advance VAD's available-input frontier.
        self._input_ch = _InputChannel(self._audio_available)
        self._input_failure = False
        self._unprocessed = bytearray()
        self._history = bytearray()
        self._last_vad_index = -1
        self._channels: int | None = None
        self._gateway_stream: LiveKitSTTStream | None = None
        self._receiver: asyncio.Task[None] | None = None
        self._nova_input: NovaInput | None = None
        self._nova_endpoint: asyncio.Task[None] | None = None
        self._terminal: asyncio.Future[None] | None = None
        self._closing: asyncio.Task[None] | None = None
        self._vad_stream: vad.VADStream | None = None
        self._vad_audio = VADAudio()
        self._probability_vad: ProbabilityVAD | None = None
        self._vad_tail_timer: asyncio.TimerHandle | None = None
        self._vad_onset_timer: asyncio.TimerHandle | None = None
        self._vad_idle_deadline = 0.0
        self._vad_finished = False
        self._finals: list[LiveKitSpeechEvent] = []
        self._scribe_end: int | None = None
        self._final_chars = 0
        self._request_id = utils.shortuuid()
        self._speaker_scope = ""
        self._finishing = False
        self._input_finished = False
        self._admission_started = False
        self._processed_samples = 0
        self._assigned_until = 0
        self._request_start_sample = 0
        self._wait_for_turn_commit = wait_for_turn_commit
        self._continuation_delay = continuation_delay
        self._reconsider_turn = lambda: (self._observe_commit_gate(), reconsider_turn())
        self._vad_speaking = False
        self._vad_onset_pending = False
        self._last_speech_end: int | None = None
        self._pending_transcript = False
        self._classifying_boundary = False
        self._awaiting_new_turn = False
        self._last_gate: dict[str, bool] = {}
        self._commit_mark: int | None = None
        self._commit_input_end: Fraction | None = None
        self._turn_commit: asyncio.Future[None] | None = None
        self._turn_text = ""
        # Interims of fully dropped requests that an explicit commit may have promoted into the pending turn's
        # text in the framework (README Limit): that text, with one of them in it, is still this turn.
        self._promotable: set[str] = set()
        # This request's interims as the framework saw them, with words.
        self._request_interims: set[str] = set()
        self._canonical_turn: NativeTranscript | None = None
        self._final_batches: dict[str, NativeFinalBatch] = {}
        self._fatal: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        # Session mode: one relay request for the stream's life. A VAD end commits instead of ending the request,
        # and the turn forms from the commit's answer.
        self._session_stream = session_stream
        # With the relay's grant, the provider's own end of turn (speech.ended) ends turns, in the order LiveKit's
        # Soniox and AssemblyAI plugins (1.8.8) use: the receiver alone emits speech events, words open speech,
        # speech.ended publishes the turn's finals and END_OF_SPEECH. The local VAD then only opens the request.
        self._stt_turns = stt_turns
        # Set once the relay grants it, for the stream's life (a close still drains in this mode).
        self._granted_turns = False
        # The outstanding input.commit: `_commit_answer` resolves when the final that answers it (its last part)
        # arrives, `_commit_published` once the receiver has published that turn, in wire order; `_commit_end`
        # is that turn's end.
        self._commit_answer: asyncio.Future[None] | None = None
        self._commit_published: asyncio.Future[None] | None = None
        self._commit_end: int | None = None
        self._quiet_commit_sample: int | None = None
        self._unpadded_samples = 0
        self._resumed_quiet_ms = 0
        # An early Nova commit only finalizes audio. The local detector still decides whether
        # its answer ends this turn or belongs to the prefix of a continuing utterance.
        self._commit_release: asyncio.Future[bool] | None = None
        self._overlap_started = 0.0
        # Whether the framework was told START_OF_SPEECH with no END_OF_SPEECH since: every turn closes one.
        # `_speech_generation` counts the intervals opened. `_publishing`: the receiver is publishing a turn
        # (awaiting drop_final), time that no relay deadline counts.
        self._speech_open = False
        self._speech_generation = 0
        self._publishing = 0
        # Monotonic seconds the receiver spent publishing turns, closed spans, and the open span's start.
        self._published_seconds = 0.0
        self._publish_started: float | None = None

    def push_frame(self, frame: rtc.AudioFrame) -> None:
        # LiveKit can forward a queued room frame while this stream is draining.
        if self._input_ch.closed:
            return
        self._check_not_closed()
        queued = self._queued_samples + Fraction(
            frame.samples_per_channel * self._sample_rate, frame.sample_rate
        )
        over_bound = (
            queued > 30 * self._sample_rate
            if self._turn_vad is not None
            else queued * frame.num_channels * 2 > 128 << 20
        )
        if over_bound:
            # Bound both the SDK input channel and VAD output waiting behind
            # admission/teardown. The task emits one content-free failure.
            self._input_failure = True
            self._input_ch.close()
            return
        if self._input_timeline is not None:
            try:
                occurrence = self._input_timeline.occurrence_of(frame)
                start, synthetic = occurrence.start, occurrence.synthetic
                if not synthetic and self._input_end is not None and start < self._input_end:
                    raise GatewayError("Native STT input moved backwards", retryable=False)
            except GatewayError as error:
                if not self._fatal.done():
                    self._fatal.set_exception(error)
                self._input_ch.close()
                return
            previous = (
                self._input_sources[-1] + (
                    Fraction(0) if self._input_synthetic[-1]
                    else self._received_duration - self._input_positions[-1]
                ) if self._input_sources else None
            )
            if previous != start or self._input_synthetic[-1] != synthetic:
                self._input_positions.append(self._received_duration)
                self._input_sources.append(start)
                self._input_synthetic.append(synthetic)
            if not synthetic:
                self._input_end = start + Fraction(frame.samples_per_channel, frame.sample_rate)
        super().push_frame(frame)
        self._queued_samples = queued
        self._received_duration += Fraction(frame.samples_per_channel, frame.sample_rate)

    def _source_time(self, local: Fraction, *, end: bool = False) -> float:
        if self._input_timeline is None or not self._input_positions:
            return float(local) + getattr(self, "start_time_offset", 0.0)
        return float(self._source_position(local, end=end))

    def _source_position(self, local: Fraction, *, end: bool) -> Fraction:
        # An end belongs to the preceding frame and a start to the next one.
        search = bisect_left if end else bisect_right
        index = max(0, search(self._input_positions, local) - 1)
        return self._input_sources[index] + (
            Fraction(0) if self._input_synthetic[index]
            else local - self._input_positions[index]
        )

    def _frame(self, raw: bytes) -> rtc.AudioFrame:
        assert self._channels is not None
        return rtc.AudioFrame(
            data=raw,
            sample_rate=self._sample_rate,
            num_channels=self._channels,
            samples_per_channel=len(raw) // (2 * self._channels),
        )

    def _audio_available(self, frame: rtc.AudioFrame) -> None:
        self._available_samples += frame.samples_per_channel
        if self._nova_input is not None:
            end = self._processed_samples + self._available_samples
            self._nova_input.timing.capture(end - frame.samples_per_channel, end, asyncio.get_running_loop().time())

    def _audio(self, frames: list[rtc.AudioFrame]) -> bytes:
        if any(
            frame.sample_rate != self._sample_rate
            or frame.num_channels != self._channels
            for frame in frames
        ):
            raise GatewayError(
                "Local speech detector changed the audio format", retryable=False
            )
        return b"".join(bytes(frame.data) for frame in frames)

    def _possible_onset(self, event: vad.VADEvent) -> bool:
        # Silero/local inference publish INFERENCE_DONE before updating their
        # minimum-speech threshold and emitting START_OF_SPEECH. A drained
        # frontier is insufficient when this window is still accumulating an
        # onset. Read the owned stream's actual, updateable threshold.
        options = getattr(self._vad_stream, "_opts", None)
        threshold = getattr(
            self._vad_stream, "activation_threshold",
            getattr(options, "activation_threshold", None),
        )
        if threshold is None:
            threshold = getattr(self._turn_vad, "activation_threshold", None)
        if threshold is None:
            if event.probability:
                raise GatewayError(
                    "Local probability detector must expose its activation threshold",
                    retryable=False,
                )
            return event.raw_accumulated_speech > 0
        if not isinstance(threshold, (float, int)) or not math.isfinite(threshold) or not 0 <= threshold <= 1:
            raise GatewayError("Invalid local speech activation threshold", retryable=False)
        if not math.isfinite(event.probability) or not 0 <= event.probability <= 1:
            raise GatewayError("Invalid local speech probability", retryable=False)
        return event.probability >= threshold

    async def _run(self) -> None:
        tasks: list[asyncio.Task[Any]] = []
        work: asyncio.Future[Any] | None = None
        # The stream failed (a timeout, a protocol or relay error): its relay
        # stream is aborted, not closed cleanly, so a failure surfaces as soon
        # as before instead of after the SDK's clean-close bound.
        failed = False
        try:
            if self._turn_vad is not None:
                self._vad_stream = self._turn_vad.stream()
                self._probability_vad = ProbabilityVAD.for_stream(self._vad_stream, self._sample_rate)
            feed = asyncio.create_task(self._feed(), name="speko.native.stt.input")
            tasks.append(feed)
            if self._vad_stream is not None:
                tasks.append(
                    asyncio.create_task(
                        self._consume_vad(), name="speko.native.stt.vad"
                    )
                )
            work = asyncio.gather(*tasks)
            done, _ = await asyncio.wait(
                [work, self._fatal], return_when=asyncio.FIRST_COMPLETED
            )
            if self._fatal in done:
                self._fatal.result()
            await work
            if self._closing is not None:
                await self._closing
        except asyncio.CancelledError:
            if self._admission_started:
                self._mark_failed()
            raise
        except Exception:  # noqa: BLE001 -- supplied VAD/provider errors may contain content
            failed = True
            self._mark_failed()
            raise APIConnectionError(
                "Native Speko STT requires a control-plane recovery decision",
                retryable=False,
            ) from None
        finally:
            # No guard starts from here on, and those running are cancelled.
            self._tearing_down = True
            self._cancel_decisions()
            self._cancel_vad_tail()
            if self._vad_onset_timer is not None:
                self._vad_onset_timer.cancel()
                self._vad_onset_timer = None
            await utils.aio.cancel_and_wait(*tasks)
            if self._nova_endpoint is not None:
                await utils.aio.cancel_and_wait(self._nova_endpoint)
            if self._nova_input is not None:
                await self._nova_input.aclose()
            if work is not None:
                await asyncio.gather(work, return_exceptions=True)
            if self._closing is not None:
                await utils.aio.cancel_and_wait(self._closing)
            if self._receiver is not None:
                await utils.aio.cancel_and_wait(self._receiver)
            for pending in (self._commit_answer, self._commit_published, self._commit_release):
                if pending is not None and not pending.done():
                    pending.cancel()
            if self._gateway_stream is not None:
                stream = self._gateway_stream
                abandon = getattr(stream, "abandon", None) if failed else None
                await (abandon() if abandon is not None else stream.aclose())
            if self._vad_stream is not None:
                await self._vad_stream.aclose()
            if self._fatal.done() and not self._fatal.cancelled():
                self._fatal.exception()
            else:
                self._fatal.cancel()
            self._unprocessed.clear()
            self._history.clear()
            self._finals.clear()
            if self._turn_commit is not None:
                self._turn_commit.cancel()
            self._turn_text = ""

    async def aclose(self) -> None:
        # A live model swap and STT.aclose can both close the retained stream.
        # Cancel its pump once, then let every closer join the same cleanup.
        if self._close_task is None:
            self._close_task = asyncio.create_task(
                super().aclose(), name="speko.native.stt.close"
            )
        await asyncio.shield(self._close_task)
        if self._granted_turns:
            # A provider turn's FINAL may still be on its way through a wrapper or the agent's stt_node after this
            # stream closes: its batch stays to check it, and goes with the stream.
            return
        for batch in list(self._final_batches.values()):
            batch.release()

    async def _feed(self) -> None:
        async for frame in self._input_ch:
            if self._input_failure:
                raise GatewayError(
                    "Native speech input exceeded its processing bound", retryable=False
                )
            if isinstance(frame, self._FlushSentinel):
                # Native manual_flush is not advertised. end_input closes the
                # whole input below, without resetting a VAD ahead of its work.
                continue
            if self._channels is None:
                self._channels = frame.num_channels
            if frame.num_channels != self._channels:
                raise GatewayError(
                    "Native speech input changed format", retryable=False
                )
            if self._vad_stream is None:
                await self._send_audio(bytes(frame.data))
                self._processed_samples += frame.samples_per_channel
                self._assigned_until = self._processed_samples
                self._queued_samples -= frame.samples_per_channel
                self._available_samples -= frame.samples_per_channel
            else:
                self._push_vad_audio(frame)
                self._arm_vad_tail()
        if self._input_failure:
            raise GatewayError(
                "Native speech input exceeded its processing bound", retryable=False
            )
        self._cancel_vad_tail()
        # The SDK's flush drops its partial window. Complete its real input
        # before placing that explicit end marker behind the inference work.
        self._pad_vad_tail(final=True)
        self._input_finished = True
        if self._vad_stream is not None:
            self._vad_stream.end_input()
        elif self._gateway_stream is not None:
            await self._finish_turn(close=True)

    def _push_vad_audio(self, frame: rtc.AudioFrame, *, padding: bool = False) -> None:
        raw = frame.data.cast("B")
        self._unprocessed.extend(raw)
        self._vad_audio.push(len(raw), padding=padding)
        if not padding and self._probability_vad is not None:
            interval = self._probability_vad.interval
            # Captured packet samples have already arrived; packet duration
            # must not add latency to a pending partial inference window.
            delay = 2 * interval
            self._vad_idle_deadline = asyncio.get_running_loop().time() + delay
        assert self._vad_stream is not None
        if self._nova_input is not None:
            self._nova_input.capture(self._unprocessed, padded=bool(self._vad_audio.padding_pending))
        self._vad_stream.push_frame(frame)

    def _cancel_vad_tail(self) -> None:
        if self._vad_tail_timer is not None:
            self._vad_tail_timer.cancel()
            self._vad_tail_timer = None

    def _arm_vad_tail(self) -> None:
        self._cancel_vad_tail()
        detector = self._probability_vad
        if detector is None or self._input_finished or not self._vad_audio.real_pending:
            return

        def drain() -> None:
            self._vad_tail_timer = None
            self._drain_vad_tail()

        loop = asyncio.get_running_loop()
        self._vad_tail_timer = loop.call_later(max(0, self._vad_idle_deadline - loop.time()), drain)

    def _drain_vad_tail(self) -> None:
        try:
            self._pad_vad_tail()
        except Exception:  # noqa: BLE001 -- detector errors can contain content
            if not self._fatal.done():
                self._fatal.set_exception(GatewayError("Local speech inference could not drain input", retryable=False))

    def _bound_vad_onset(self, *, progress: bool) -> None:
        if self._provider_turns():
            # The provider's words and speech.ended bound the turns: an unresolved local onset decides nothing.
            if self._vad_onset_timer is not None:
                self._vad_onset_timer.cancel()
                self._vad_onset_timer = None
            return
        if progress and self._vad_onset_timer is not None:
            self._vad_onset_timer.cancel()
            self._vad_onset_timer = None
        if not self._vad_onset_pending:
            if self._vad_onset_timer is not None:
                self._vad_onset_timer.cancel()
                self._vad_onset_timer = None
            return
        if self._vad_onset_timer is not None:
            return

        def unresolved() -> None:
            self._vad_onset_timer = None
            if self._vad_onset_pending and not self._fatal.done():
                self._fatal.set_exception(GatewayError(
                    "Local speech onset requires a control-plane recovery decision",
                    retryable=False,
                ))

        self._vad_onset_timer = asyncio.get_running_loop().call_later(1.0, unresolved)

    def _pad_vad_tail(self, *, final: bool = False) -> None:
        detector, audio = self._probability_vad, self._vad_audio
        if detector is None or self._input_finished or not audio.real_pending:
            return
        size = detector.window_samples * 2 * self._channels
        # One bounded inference window completes a partial input window,
        # including the detector resampler's filter tail. Never add repeated
        # empty windows, and bound outstanding padding independently of PCM.
        if not final and (audio.last_padded == audio.real_fed or audio.padding_pending >= size):
            return
        audio.last_padded = audio.real_fed
        self._push_vad_audio(self._frame(bytes(size)), padding=True)

    def _remember_audio(self, real: bytes) -> None:
        self._history.extend(real)
        del self._history[: -30 * self._sample_rate * 2 * self._channels]

    async def _consume_vad(self) -> None:
        assert self._vad_stream is not None
        self._unpadded_samples = 0
        async for event in self._vad_stream:
            if event.samples_index < self._last_vad_index:
                raise GatewayError(
                    "Local speech detector moved backwards", retryable=False
                )
            if event.type == vad.VADEventType.INFERENCE_DONE:
                raw = self._audio(event.frames)
                if (
                    not raw
                    or self._unprocessed[: len(raw)] != raw
                    or event.samples_index <= self._last_vad_index
                ):
                    raise GatewayError(
                        "Local speech detector did not acknowledge ordered input",
                        retryable=False,
                    )
                # Keep delivering classified quiet windows while the provider
                # answers the sealed turn. A possible onset must see the prior
                # publication before either the detector or the sender advances.
                endpoint = self._nova_endpoint
                if endpoint is not None and (
                    endpoint.done()
                    or self._probability_vad is None
                    or not self._probability_vad.quiet_window(event)
                ):
                    await endpoint
                    self._nova_endpoint = None
                del self._unprocessed[: len(raw)]
                real = self._vad_audio.acknowledge(raw)
                samples = len(real) // (2 * self._channels)
                # Never mark silence inferred from a window containing detector padding.
                self._unpadded_samples = self._unpadded_samples + samples if len(real) == len(raw) else 0
                self._queued_samples -= samples
                self._available_samples -= samples
                self._remember_audio(real)
                self._last_vad_index = event.samples_index
                self._processed_samples += samples
                boundary = None
                if self._probability_vad is not None:
                    boundary = self._probability_vad.observe(event, samples=samples, end=self._processed_samples, history=self._history, channels=self._channels)
                    self._vad_speaking = self._probability_vad.speaking
                    self._vad_onset_pending = self._probability_vad.onset_pending
                else:
                    self._vad_speaking = event.speaking
                    self._vad_onset_pending = not event.speaking and self._possible_onset(event)
                self._bound_vad_onset(progress=samples > 0)
                if self._nova_input is not None:
                    self._nova_input.acknowledge(real)
                    self._assigned_until = self._processed_samples
                elif self._gateway_stream is not None and real:
                    await self._send_audio(real)
                    self._assigned_until = self._processed_samples
                elif (
                    self._gateway_stream is None
                    and self._session_stream and not self._stt_turns
                    and self._probability_vad is not None
                    and not self._vad_speaking and not self._vad_onset_pending
                    and boundary is None and real and real == raw
                    and self._channels == 1 and self._sample_rate == 16_000
                    and not self._input_finished
                    and self._real_source(samples)
                    and self._bridge.prepared_nova()
                ):
                    # Only a completed reservation can start a stream in silence.
                    # Do not replay the pre-greeting history or start a second request.
                    await self._open(real, prepared_start=self._processed_samples - samples)
                    if self._gateway_stream is not None:
                        self._assigned_until = self._processed_samples
                if boundary is not None:
                    if boundary.type is vad.VADEventType.START_OF_SPEECH:
                        await self._vad_start(boundary)
                    else:
                        await self._vad_end(boundary)
                elif samples and self._vad_speaking and self._probability_vad is not None:
                    await self._overlap_nova(self._probability_vad.silence_samples)
                if self._nova_input is not None:
                    # Only grant the next window once any commit for this one has
                    # been sent. Capture may already have the next frame in hand.
                    await self._nova_input.allow(
                        self._conn_options.timeout, prefetch=self._nova_endpoint is None
                    )
                    self._nova_input.capture(self._unprocessed, padded=bool(self._vad_audio.padding_pending))
                self._reconsider_turn()
                self._arm_vad_tail()
            elif self._probability_vad is None:
                if event.type == vad.VADEventType.START_OF_SPEECH:
                    await self._vad_start(event)
                elif event.type == vad.VADEventType.END_OF_SPEECH:
                    await self._vad_end(event)
        if not self._input_finished:
            raise GatewayError(
                "Local speech detector ended before input", retryable=False
            )
        if self._nova_endpoint is not None:
            await self._nova_endpoint
            self._nova_endpoint = None
        if self._gateway_stream is not None:
            # A short final inference window may remain when input closes.
            # No later utterance can arrive beyond this explicit input fence.
            if self._unprocessed:
                real = self._vad_audio.acknowledge(bytes(self._unprocessed))
                # Keep the final PCM proof aligned with the processed clock
                # even if the detector never classified its partial window.
                self._remember_audio(real)
                if self._nova_input is not None:
                    self._nova_input.acknowledge(real)
                elif real:
                    await self._send_audio(real)
                samples = len(real) // (2 * self._channels)
                self._processed_samples += samples
                self._queued_samples -= samples
                self._available_samples -= samples
                self._assigned_until = self._processed_samples
                self._unprocessed.clear()
            elif self._nova_input is not None:
                self._nova_input.acknowledge(b"")
            if self._nova_input is not None:
                await asyncio.wait_for(self._nova_input.drain(), self._conn_options.timeout)
            await self._finish_turn(close=True)
        self._vad_finished = self._probability_vad is not None and not self._vad_audio.real_pending
        self._reconsider_turn()
        if self._turn_commit is not None:
            await asyncio.wait_for(
                asyncio.shield(self._turn_commit), self._conn_options.timeout
            )

    async def _vad_start(self, event: vad.VADEvent) -> None:
        self._scribe_end = None
        raw = self._audio(event.frames)
        # In session mode the request outlives the turn: this speech's audio, prefix included, already went to it.
        session_open = self._session_stream and self._gateway_stream is not None
        if (
            (self._gateway_stream is not None and not session_open)
            or not raw
            or not self._history.endswith(raw)
            or event.samples_index != self._last_vad_index
        ):
            raise GatewayError(
                "Local speech boundary did not match processed input",
                retryable=False,
            )
        if not session_open:
            stride = 2 * self._channels
            prefix_start = self._processed_samples - len(raw) // stride
            request_start = max(prefix_start, self._assigned_until)
            raw = raw[(request_start - prefix_start) * stride :]
            if not raw:
                raise GatewayError(
                    "Local speech boundary reused completed audio", retryable=False
                )
            self._request_start_sample = request_start
        if (
            not math.isfinite(event.speech_duration)
            or event.speech_duration < 0
        ):
            raise GatewayError(
                "Local speech detector changed its timeline", retryable=False
            )
        if self._turn_commit is not None and not self._turn_commit.done() and not self._provider_turns():
            onset = self._processed_samples - round(
                event.speech_duration * self._sample_rate
            )
            gap = (
                max(0, (onset - self._last_speech_end) / self._sample_rate)
                if self._last_speech_end is not None
                else 0
            )
            self._classifying_boundary = True
            try:
                delay = (
                    await asyncio.wait_for(
                        self._continuation_delay(self._turn_text, gap),
                        self._conn_options.timeout,
                    )
                    if self._continuation_delay is not None
                    else None
                )
            finally:
                self._classifying_boundary = False
            if delay is None or gap >= delay:
                self._awaiting_new_turn = True
                self._reconsider_turn()
                await asyncio.wait_for(
                    asyncio.shield(self._turn_commit),
                    self._conn_options.timeout,
                )
        if self._turn_commit is not None and self._turn_commit.done():
            self._turn_commit = None
            self._turn_text = ""
            self._promotable = set()
            self._canonical_turn = None
        self._awaiting_new_turn = False
        self._pending_transcript = True
        self._commit_mark = None
        self._commit_input_end = None
        self._vad_speaking = True
        self._vad_onset_pending = False
        if not self._stt_turns or (session_open and not self._provider_turns()):
            # Without the provider's turns the VAD opens speech. A stt_turns stream's first request opens it in
            # _open, once session.ready shows whether the route granted them.
            self._open_speech()
        if not session_open:
            await self._send_audio(raw)
        self._assigned_until = self._processed_samples

    async def _vad_end(self, event: vad.VADEvent) -> None:
        self._vad_speaking = False
        self._vad_onset_pending = False
        if event.samples_index != self._last_vad_index:
            raise GatewayError(
                "Local speech boundary overtook processed input",
                retryable=False,
            )
        if self._provider_turns():
            # The provider's speech.ended ends the turn (_provider_turn_end); a local end commits nothing.
            self._reconsider_turn()
            return
        if self._gateway_stream is not None:
            if (
                not math.isfinite(event.silence_duration)
                or event.silence_duration < 0
            ):
                raise GatewayError(
                    "Local speech detector changed its timeline",
                    retryable=False,
                )
            speech_end = self._processed_samples - round(
                event.silence_duration * self._sample_rate
            )
            if speech_end < self._request_start_sample:
                raise GatewayError(
                    "Local speech detector changed its timeline",
                    retryable=False,
                )
            previous_end, self._last_speech_end = self._last_speech_end, speech_end

            # Finalize can leave the last word pending until another question.
            # Only drain the first utterance of a fresh request. Its four
            # seconds include the VAD prefix and captured trailing silence.
            # No speculative flush, pending commit or timed writer can straddle it.
            drain = (
                self._session_stream
                and (previous_end is None or previous_end <= self._request_start_sample)
                and not self._stt_turns
                and self._nova_input is None
                and self._commit_release is None
                and self._commit_answer is None
                and self._channels == 1
                and self._sample_rate == 16_000
                and 0 < self._processed_samples - self._request_start_sample <= 64_000
                and getattr(self._gateway_stream, "drain_short_nova", False) is True
            )

            async def finish() -> None:
                await self._finish_turn(speech_end, drain=drain)
                if self._dropped_all:
                    # None of this request joined the previous turn.
                    self._last_speech_end = previous_end

            if (
                self._nova_input is not None
                and self._commit_release is not None
                and not self._commit_release.done()
                and self._commit_end == speech_end
                and self._commit_answer is not None
                and not self._commit_answer.done()
            ):
                # The quiet flush is already on the wire and this VAD end
                # confirms its boundary. No new admission, commit or reader.
                self._commit_release.set_result(True)
                self._nova_endpoint = asyncio.create_task(finish(), name="speko.nova.endpoint")
                self._nova_endpoint.add_done_callback(self._endpoint_done)
            else:
                await finish()

    def _endpoint_done(self, task: asyncio.Task[None]) -> None:
        # A timeout must surface even if no further input arrives.
        if not task.cancelled() and task.exception() is None:
            return
        if not self._tearing_down and not self._fatal.done():
            self._fatal.set_exception(
                GatewayError("Native speech endpoint failed", retryable=False)
            )

    async def _send_audio(self, raw: bytes) -> None:
        assert self._channels is not None
        stride = 2 * self._channels
        limit = (2 << 20) // stride * stride
        for offset in range(0, len(raw), limit):
            chunk = raw[offset : offset + limit]
            if self._gateway_stream is None:
                await self._open(chunk)
            else:
                await self._gateway_stream.push_frame(self._frame(chunk))

    async def _open(self, raw: bytes, *, prepared_start: int | None = None) -> None:
        self._check_admission()
        if self._closing is not None:
            # One request at a time holds the session's STT slot: the
            # previous stream closes before the next one opens.
            await self._closing
        prepared = None
        if prepared_start is not None:
            prepared = await self._bridge.take_prepared_nova(self._frame(raw))
            if prepared is None:
                return
            self._request_start_sample = prepared_start
        # Provider labels belong to this physical request. A provider request
        # ID may be reused; generate an independent full-width namespace.
        self._scribe_end = None
        self._speaker_scope = uuid.uuid4().hex
        self._finishing = False
        self._finals = []
        self._cancel_decisions()
        self._judged, self._open_parts, self._dropped_all = [], [], False
        self._last_interim = None
        self._request_interims = set()
        self._final_chars = 0
        # Cancellation after configure may already have spent admission even
        # when ready has not returned a stream object to this caller.
        self._admission_started = True
        self._gateway_stream = prepared if prepared is not None else await self._bridge.start(self._frame(raw))
        self._report_open(self._gateway_stream)
        await self._apply_turn_silence()
        if self._stt_turns and getattr(self._gateway_stream, "turn_events", False) is True:
            # The framework commits on the provider's END_OF_SPEECH, as with LiveKit's own plugins (_gate_open).
            # Each provider turn is one FINAL whose batch checks its text; turns are never chained (_emit_turn).
            self._granted_turns = True
        elif self._stt_turns:
            # Not granted for this route: the VAD's onset opens speech, as in session mode, before any interim.
            self._open_speech()
        self._request_id = self._gateway_stream.request_id or utils.shortuuid()
        self._terminal = asyncio.get_running_loop().create_future()
        self._receiver = asyncio.create_task(
            self._receive(self._gateway_stream), name="speko.native.stt.events"
        )
        await self._gateway_stream.push_frame(self._frame(raw))
        if (
            self._probability_vad is not None
            and self._session_stream and not self._stt_turns
            and self._channels == 1 and self._sample_rate == 16_000
            and self._probability_vad.window_samples == 512
            and getattr(self._gateway_stream, "parallel_nova", False) is True
        ):
            self._gateway_stream.use_timed_nova()
            self._nova_input = NovaInput(self._send_audio, self._fatal, 2 * self._probability_vad.window_samples)

    async def _receive(self, stream: LiveKitSTTStream) -> None:
        def correction(commit: str, event: LiveKitSpeechEvent) -> None:
            self._check_admission()
            stream.correct_nova(commit, event)

        events = NovaTurns(stream.events(terminal=True).__aiter__(), correction)
        try:
            async for event in events:
                if event.type == "transcript.final":
                    self._final_chars += len(event.text)
                    if self._final_chars > 1 << 20:
                        raise GatewayError(
                            "Native speech transcript exceeded its bound",
                            retryable=False,
                        )
                    self._finals.append(event)
                    if self._drop_final is not None:
                        commit = getattr(event, "nova_commit", None)
                        if (
                            self._open_parts and getattr(self._open_parts[0], "nova_commit", None)
                            and self._open_parts[-1].speaker_scope != event.speaker_scope
                        ):
                            self._judge(tuple(self._open_parts))
                            self._open_parts = []
                        self._open_parts.append(event)
                        # The early commit is provisional until the VAD ends. On a resume,
                        # keep its words with the tail. Otherwise _kept_finals filters
                        # them at publication. Ordinary finals are judged as they arrive.
                        provisional = (
                            self._commit_release is not None and commit
                            or events.positioned(event)
                            or getattr(self._open_parts[0], "nova_commit", None) and not commit
                        )
                        if _final_closes(event) and not getattr(event, "nova_prefix", False) and not provisional:
                            self._judge(tuple(self._open_parts))
                            self._open_parts = []
                    if (
                        self._drop_final is None
                        and event.text.strip()
                        and self._provider_turns()
                        and stream is self._gateway_stream
                    ):
                        # Words open speech, as the plugins' first transcript does. With a filter, its verdict
                        # may come later: speech opens when the turn publishes kept words (_emit_turn).
                        self._open_speech()
                    answer = self._commit_answer
                    if (
                        event.commit_id
                        and answer is not None
                        and not answer.done()
                        and _final_closes(event)
                        and stream is self._gateway_stream
                    ):
                        # Receipt answers the commit. Nova audio time, including a regular
                        # commit after a resumed utterance, determines which words to publish.
                        published = self._commit_published
                        answer.set_result(None)
                        # Keep wire order. A resumed caller retains the filtered prefix for
                        # the next commit, without publishing a separate LiveKit turn.
                        release = self._commit_release
                        if release is not None or events.positioned(event):
                            ended, sealed, tail = await events.release(
                                release, event, self._conn_options.timeout, self._finals[:-1],
                                resumed_quiet_ms=self._resumed_quiet_ms,
                                verified_padding=self._verified_padding,
                            )
                            if not ended:
                                if published is not None and not published.done():
                                    published.set_result(None)
                                continue
                            self._check_admission()
                            stream.check_nova_owner()
                            if sealed is not event:
                                self._finals[-1] = sealed
                                if self._drop_final is not None:
                                    self._open_parts[-1] = sealed
                            if tail:
                                self._final_chars += sum(len(part.text) for part in tail)
                                if self._final_chars > 1 << 20:
                                    raise GatewayError("Native speech transcript exceeded its bound", retryable=False)
                                self._finals.extend(tail)
                                if self._drop_final is not None:
                                    self._open_parts.extend(tail)
                        self._publish_enter()
                        try:
                            await self._emit_turn(self._commit_end, continues=True)
                        finally:
                            self._publish_exit()
                        if published is not None and not published.done():
                            published.set_result(None)
                elif event.type == "speech.ended":
                    if self._provider_turns() and stream is self._gateway_stream:
                        # In wire order: the finals before it are this turn's. drop_final is awaited here, so
                        # later frames wait, as in the plugins' single receive loop.
                        self._publish_enter()
                        try:
                            await self._provider_turn_end(event)
                        finally:
                            self._publish_exit()
                elif event.type == "session.closed":
                    self._terminal.set_result(None)
                elif event.type == "transcript.delta":
                    # Not while the stream tears down: no guard starts once its session is closing.
                    if (
                        self._drop_final is not None
                        and not self._tearing_down
                        and _interim_dropped(self._drop_final, event.text)
                    ):
                        # Never seen by the framework, so it cannot be promoted to a turn; an empty interim
                        # clears what an earlier one showed.
                        event = replace(event, text="")
                    # Only kept words open speech: an interim the filter drops is the agent's own echo.
                    if event.text.strip() and self._provider_turns() and stream is self._gateway_stream:
                        self._open_speech()
                    self._last_interim = event
                    if event.text.strip():
                        self._request_interims.add(" ".join(event.text.split()))
                    self._emit(event, stt.SpeechEventType.INTERIM_TRANSCRIPT)
                elif event.type == "session.reconnecting":
                    # The dropped session's interim text is void: clear it.
                    self._emit(event, stt.SpeechEventType.INTERIM_TRANSCRIPT)
            if not self._finishing:
                raise GatewayError(
                    "Native speech ended before its input boundary", retryable=False
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            # After a finishing turn's terminal frame this is a failed socket
            # close, which _close logs: the turn is complete.
            if not (self._finishing and self._terminal.done()) and not self._fatal.done():
                self._fatal.set_exception(
                    GatewayError("Native speech execution failed", retryable=False)
                )
            raise
        finally:
            await events.aclose()

    def _emit(self, event: LiveKitSpeechEvent, kind: stt.SpeechEventType, batch: NativeFinalBatch | None = None, index: int = 0, capture_end: int | None = None) -> None:
        offset = Fraction(self._request_start_sample, self._sample_rate)
        whole = (
            event.speaker_id is not None
            and event.start_time is None and event.end_time is None
            and event.canonical_text in (None, event.text)
        )
        start, end = event.start_time, event.end_time
        if whole and capture_end is not None and capture_end > self._request_start_sample:
            # A single whole-final label covers this physical request. These
            # are captured request bounds, never invented provider word times.
            start, end = 0.0, (capture_end - self._request_start_sample) / self._sample_rate
        scope = event.speaker_scope or self._speaker_scope

        def speaker(part: LiveKitSpeechEvent) -> str | None:
            if part.speaker_id is None:
                return None
            return f"{part.speaker_scope or self._speaker_scope}:{part.speaker_id}"

        data = NativeSpeechData(
            language=event.language or self._language,
            text=event.text,
            speaker_id=speaker(event),
            start_time=self._source_time(offset + Fraction(str(start)))
            if start is not None
            else 0.0,
            end_time=self._source_time(offset + Fraction(str(end)), end=True)
            if end is not None
            else 0.0,
        )
        data.canonical_text = event.canonical_text
        data.provider_speaker_id = event.speaker_id
        data._native_speaker_scope = scope
        data.speaker_segments = tuple(
            stt.SpeechData(language=part.language or self._language, text=part.text, speaker_id=speaker(part))
            for part in event.speaker_segments
        )
        data.timing_source = "captured_request" if whole and start is not None else "provider" if start is not None and end is not None else None
        data._native_timing_unavailable = whole and start is None
        if start is not None and end is not None:
            data._native_input_times = (
                float(offset) + start,
                float(offset) + end,
            )
        if batch is not None:
            data._native_final = (batch.token, index)
        self._event_ch.send_nowait(
            stt.SpeechEvent(
                type=kind,
                request_id=self._request_id,
                alternatives=[data],
            )
        )

    def acknowledge_turn(self, transcript: str) -> None:
        """The owned activity accepted this complete framework user turn."""
        if (
            self._turn_commit is not None
            and not self._turn_commit.done()
            and self._is_turn(transcript)
        ):
            self._turn_commit.set_result(None)
            self._commit_mark = None
            self._commit_input_end = None
            self._promotable = set()

    def awaiting_next_framework_turn(self) -> bool:
        return self._awaiting_new_turn and self._live_framework_turn()

    def _live_framework_turn(self) -> bool:
        return (
            self._wait_for_turn_commit
            and not self._provider_turns()
            and not self._task.done()
            and self._turn_commit is not None
            and not self._turn_commit.done()
        )

    def _complete_input_frontier(self) -> bool:
        return (
            self._commit_input_end is not None
            and self._input_end is not None
            and self._input_end >= self._commit_input_end
            and self._source_position(Fraction(self._processed_samples, self._sample_rate), end=True)
            >= self._commit_input_end
            and not self._awaiting_new_turn
            and not self._pending_transcript
            and not self._classifying_boundary
            and not self._vad_speaking
            and not self._vad_onset_pending
            and not self._final_batches
        )

    def complete_framework_turn(self, transcript: str) -> bool:
        """The active stream has the canonical text for the complete recipient turn."""
        return (
            self._live_framework_turn()
            and self._complete_input_frontier()
            and bool(self._turn_text)
            and " ".join(transcript.split()) == self._turn_text
        )

    def _is_turn(self, transcript: str) -> bool:
        """`transcript` is the pending turn: its text, or its text with one promoted interim of a dropped
        request where the framework put it."""
        said = " ".join(transcript.split())
        if said == self._turn_text:
            return True
        for interim in self._promotable:
            at = said.find(interim)
            while at >= 0:
                if " ".join((said[:at] + " " + said[at + len(interim):]).split()) == self._turn_text:
                    return True
                at = said.find(interim, at + 1)
        return False

    def _observe_commit_gate(self) -> None:
        # The stream's own state changes (inference done, turn finished, new speech) reach here before any
        # SDK commit attempt, so the log shows when the gate's stream-side conditions really opened.
        if self._wait_for_turn_commit:
            self._log_gate("stream", self._gate_open(self._turn_text))

    def _gate_open(self, transcript: str) -> bool:
        text_match = not self._turn_text or self._is_turn(transcript)
        # Live frames never let the input go idle, so the count of audio the detector has not analysed is
        # exactly zero only when frame and window boundaries line up (about every 6 s on a room track). The
        # commit needs the audio that existed when the framework tried to commit to be analysed, not audio
        # that arrived after, so resumed speech in it is still classified first.
        analysed = self._available_samples == 0 or (
            self._commit_mark is not None and self._processed_samples >= self._commit_mark
        )
        idle = not self._vad_speaking and not self._vad_onset_pending and analysed
        # With the provider's turns the gate does not wait for the local VAD.
        return not self._wait_for_turn_commit or self._provider_turns() or self._task.done() or (
            not self._pending_transcript
            and not self._classifying_boundary
            and (self._awaiting_new_turn or self._vad_finished or idle)
            and text_match
        )

    def _log_gate(self, source: str, permitted: bool) -> None:
        if self._last_gate.get(source) == permitted:
            return
        self._last_gate[source] = permitted
        # Only flips are logged: state names and counts, never the transcript. `stream` is the stream's own
        # view, `sdk` is what the framework's commit attempt saw (it also compares the transcript).
        _log.info(
            "native stt commit gate source=%s permitted=%s available=%d pending=%s classifying=%s "
            "awaiting_new=%s vad_finished=%s speaking=%s onset=%s",
            source, permitted, self._available_samples, self._pending_transcript, self._classifying_boundary,
            self._awaiting_new_turn, self._vad_finished, self._vad_speaking, self._vad_onset_pending,
        )

    def permits_framework_commit(
        self, transcript: str, *, attempt: bool = False, complete: bool = False
    ) -> bool:
        if attempt and self._commit_mark is None:
            # The framework's endpointing delay is over and it is committing: the audio received so far must be
            # analysed first; later audio does not hold this commit. The mark stays for the framework's retries
            # of the same turn (each is another attempt) and clears when speech resumes or the turn commits.
            self._commit_mark = self._processed_samples + self._available_samples
            if complete and self._input_timeline is not None:
                self._commit_input_end = self._input_timeline.position
        permitted = self._gate_open(transcript) and (
            not complete
            or not self._live_framework_turn()
            or self._awaiting_new_turn
            or self._complete_input_frontier()
        )
        self._log_gate("sdk", permitted)
        return permitted

    async def _wait_for_receiver(
        self,
        stream: LiveKitSTTStream,
        receiver: asyncio.Task[None],
        terminal: asyncio.Future[None] | None = None,
    ) -> None:
        """Wait for the turn's finals within conn_options.timeout, renewed while
        a dropped stream is being continued and for one period after it caught
        up (its last finals still arrive then). Reaching a session is bounded
        by the outage budget and catching up by the bounded backlog at 2x.
        With ``terminal``, the relay's terminal frame ends the wait and the
        socket closes after it."""
        counts = getattr(stream, "continuation_counts", None)
        seen = counts["session.reconnecting"] if counts is not None else 0
        # A recovery already under way on entry earns its extra period too.
        was_recovering = getattr(stream, "recovering", False) is True
        waited = {receiver} if terminal is None else {receiver, terminal}
        loop = asyncio.get_running_loop()
        # Time the receiver spends publishing a turn waits on drop_final's own deadline, not on the relay: it
        # extends this period by exactly that much.
        period_start, credit_start = loop.time(), self._publish_credit()
        while True:
            deadline = period_start + self._conn_options.timeout + (self._publish_credit() - credit_start)
            done, _ = await asyncio.wait(
                waited,
                timeout=max(0.05 if self._publishing else 0.0, deadline - loop.time()),
                return_when=asyncio.FIRST_COMPLETED,
            )
            if terminal is not None and terminal.done():
                return
            if receiver in done:
                receiver.result()
                return
            if self._publishing or loop.time() < period_start + self._conn_options.timeout + (
                self._publish_credit() - credit_start
            ):
                continue
            reconnects = counts["session.reconnecting"] if counts is not None else 0
            recovering = getattr(stream, "recovering", False) is True
            if not (recovering or was_recovering or reconnects != seen):
                raise asyncio.TimeoutError
            seen, was_recovering = reconnects, recovering
            period_start, credit_start = loop.time(), self._publish_credit()

    def _open_speech(self) -> None:
        if not self._speech_open:
            self._speech_open = True
            self._speech_generation += 1
            self._event_ch.send_nowait(stt.SpeechEvent(type=stt.SpeechEventType.START_OF_SPEECH))

    def _publish_credit(self) -> float:
        """Seconds the receiver has spent publishing turns so far, the open span included."""
        started = self._publish_started
        return self._published_seconds + (
            asyncio.get_running_loop().time() - started if started is not None else 0.0
        )

    def _publish_enter(self) -> None:
        if self._publishing == 0:
            self._publish_started = asyncio.get_running_loop().time()
        self._publishing += 1

    def _publish_exit(self) -> None:
        self._publishing -= 1
        if self._publishing == 0 and self._publish_started is not None:
            self._published_seconds += asyncio.get_running_loop().time() - self._publish_started
            self._publish_started = None

    async def _apply_turn_silence(self) -> None:
        """Send the STT's latest turn silences on the open request, once per
        value. Updates run one at a time and each reads the latest pair under
        the lock, so overlapping calls leave the request on the last one asked
        for. A relay that does not offer the update sends nothing; a request
        that is ending keeps what it had, and the next one applies them at
        open."""
        async with self._turn_silence_lock:
            value, stream = self._turn_silence(), self._gateway_stream
            if value is None or stream is None:
                return
            sent = self._turn_silence_sent
            if sent is not None and sent[0] is stream and sent[1] == value:
                return
            # Unknown until the send returns: a send cut off after its frame
            # went out (cancelled while the socket drains) may have changed the
            # request, so the next call sends again whatever it asks for.
            self._turn_silence_sent = None
            try:
                if await stream.update_turn_silence(*value):
                    self._turn_silence_sent = (stream, value)
            except GatewayError as error:
                _log.debug("speko.native.stt turn silence not sent: %s", error)

    def _provider_turns(self) -> bool:
        """The provider's own end of turn ends turns: asked for (stt_turns) and granted by the relay."""
        return self._granted_turns

    async def _provider_turn_end(self, event: LiveKitSpeechEvent) -> None:
        """The relay's speech.ended: the finals since the last turn form one, then END_OF_SPEECH at the
        provider's audio_end_ms. With no finals and no speech open, nothing (the plugins send nothing either)."""
        if not (self._finals or self._open_parts or self._speech_open):
            return
        end = event.end_time
        if end is not None and math.isfinite(end) and end >= 0:
            # The provider's time is on the request's timeline; never past the audio actually sent.
            speech_end = min(self._request_start_sample + round(end * self._sample_rate), self._processed_samples)
            await self._emit_turn(speech_end, continues=True)
        else:
            # Without the provider's time, END_OF_SPEECH carries none.
            await self._emit_turn(None, continues=True, timed=False)
        self._reconsider_turn()

    def _nova_source_quiet(self) -> bool:
        return self._real_source(self._sample_rate * _NOVA_QUIET_MS // 1000)

    def _real_source(self, samples: int) -> bool:
        # Legacy LiveKit can inject flush PCM outside the detector padding
        # ledger. Require the whole suffix to fit one real source run. Newer
        # pipelines and manual streams can supply only the input PCM.
        if self._input_timeline is None:
            return True
        end = Fraction(self._processed_samples, self._sample_rate)
        run = bisect_left(self._input_positions, end) - 1
        return (
            run >= 0
            and not self._input_synthetic[run]
            and self._input_positions[run] <= end - Fraction(samples, self._sample_rate)
            and end <= self._received_duration
        )

    def _verified_padding(self, event: LiveKitSpeechEvent) -> bool:
        """Check a whole Nova segment against captured zeros either side of a seal.

        A wall-clock delay cannot prove silence. The provider, writer and
        confirmed VAD endpoint must agree on one real span of audio. Leave
        the seal and word times unchanged.
        """
        pos, window = event.nova_position, event.nova_window
        first = self._quiet_commit_sample
        if (
            first is None or self._nova_input is None or window is None
            or pos is None or pos.offset_ms or pos.commit_ms is None
            or event.text != event.canonical_text
            or not event.commit_id.startswith(("voice-nova-q128-v1:", "voice-nova-timed-q128-v1:"))
            or not window[0] < pos.commit_ms <= pos.sent_ms
            or window[1] > pos.sent_ms
            or first != self._request_start_sample + pos.commit_ms * 16
        ):
            return False
        # The parallel sender is mono 16 kHz. Count only acknowledged VAD
        # windows, even if the writer is already one window ahead.
        available = self._processed_samples - first
        delta_ms = window[1] - pos.commit_ms
        if delta_ms < 0:
            # A shorter answer can stop before the marked 128 ms. Check
            # the *same* zeros as the timed writer, including that excess.
            if not event.commit_id.startswith("voice-nova-timed-q128-v1:"):
                return False
            if not _NOVA_QUIET_MS < -delta_ms <= pos.zero_tail_ms <= _NOVA_ENDPOINT_MS:
                return False
        elif not 0 < delta_ms <= _NOVA_QUIET_MS or delta_ms * 16 > available:
            return False
        needed = abs(delta_ms) * 16
        continuous = available + max(_NOVA_QUIET_MS, -delta_ms) * 16
        start = len(self._history) - (available + max(0, -delta_ms) * 16) * 2
        return (
            available >= 0
            and continuous <= self._unpadded_samples
            and start >= 0 and self._real_source(continuous)
            and not any(self._history[start:start + needed * 2])
        )

    def _retained_nova_prefix(self) -> bool:
        """Only a fully retained, timed quiet result can move its follow-up earlier."""
        published = self._commit_published
        if (
            self._nova_input is None
            or self._quiet_commit_sample is None
            or published is None
            or not published.done()
            or published.cancelled()
            or len(self._finals) != 1
        ):
            return False
        first = self._finals[0]
        pos = first.nova_position
        if pos is None or pos.offset_ms or pos.commit_ms is None:
            return False
        end = pos.commit_ms
        if first.word_times:
            covered = first.word_times[-1][1] <= end
        else:
            window = first.nova_window
            covered = window is not None and 0 <= end - window[1] <= _NOVA_QUIET_MS
        return (
            covered
            and NovaTurns.positioned(first)
            and first.commit_id.startswith("voice-nova-timed-q128-v1:")
            and first.text == first.canonical_text
            and not first.nova_word_conflict
            and bool(first.text.strip())
            and self._quiet_commit_sample == self._request_start_sample + end * 16
        )

    async def _overlap_nova(self, silence: int) -> None:
        """A quiet commit and at most one provisional follow-up. Neither ends speech."""
        previous = self._commit_release
        if previous is not None and not previous.done():
            if not silence:
                previous.set_result(False)
            return
        stream = self._gateway_stream
        required = self._sample_rate * _NOVA_QUIET_MS
        if (
            silence * 1000 < required
            or not self._session_stream
            or self._stt_turns
            or self._channels != 1
            or getattr(
                getattr(self._vad_stream, "_opts", None), "min_silence_duration", None
            )
            != 0.25
            or stream is None
            or getattr(stream, "turn_events", False) is True
            or getattr(stream, "nova_flush_overlap", False) is not True
        ):
            return
        quiet = self._unpadded_samples * 1000 >= required and self._nova_source_quiet()
        if previous is not None:
            # Never stall capture for this optimization. The first response
            # and the decision to retain it must already be complete. Use
            # an ordinary follow-up, just as at the final VAD boundary.
            receiver = self._receiver
            if (
                not quiet
                or previous.cancelled()
                or previous.result()
                or receiver is None
                or receiver.done()
                or not self._retained_nova_prefix()
            ):
                return
            await self._finish_overlap(receiver)
        loop = asyncio.get_running_loop()
        self._commit_release = loop.create_future()
        self._overlap_started = loop.time()
        await self._begin_commit(
            stream,
            self._processed_samples - silence,
            quiet=quiet and previous is None,
            resumed=previous is not None,
        )

    async def _begin_commit(
        self, stream: LiveKitSTTStream, speech_end: int | None, *, quiet: bool = False,
        resumed: bool = False,
    ) -> None:
        if getattr(stream, "commit_ids", False) is not True:
            raise GatewayError("Native session STT needs the relay's commit ids", retryable=False)
        loop = asyncio.get_running_loop()
        timing = None
        if self._nova_input is not None:
            started = loop.time()
            timing = self._nova_input.timing.mark(
                speech_end=speech_end,
                processed=self._processed_samples,
                available=self._available_samples,
                rate=self._sample_rate,
                real=speech_end is not None and self._real_source(self._processed_samples - speech_end + 1),
                now=started,
            )
            await asyncio.wait_for(self._nova_input.drain(), self._conn_options.timeout)
            flushing = loop.time()
        self._commit_answer, self._commit_published = loop.create_future(), loop.create_future()
        self._commit_end = speech_end
        self._quiet_commit_sample = self._processed_samples if quiet else None
        # Keep the follow-up an ordinary commit. This local source check
        # can only qualify an exact-zero interval verified by the writer.
        self._resumed_quiet_ms = 0
        if resumed and self._nova_input is not None and speech_end is not None:
            available = min(self._unpadded_samples, self._processed_samples - speech_end)
            quiet_ms = min(_NOVA_ENDPOINT_MS, available // 16)
            if quiet_ms >= _NOVA_QUIET_MS and self._real_source(quiet_ms * 16):
                self._resumed_quiet_ms = quiet_ms
        if self._commit_release is not None:
            flush = getattr(stream, "flush_quiet", stream.flush) if quiet else stream.flush
            await asyncio.wait_for(flush(), self._conn_options.timeout)
        else:
            await stream.flush()
        if timing is not None:
            _log.info(
                "native stt Nova input",
                extra={
                    **timing,
                    "drain_ms": round((flushing - started) * 1000),
                    "flush_ms": round((loop.time() - flushing) * 1000),
                    "overlap": self._commit_release is not None,
                    "marked_quiet": quiet,
                },
            )

    async def _await_commit(self, receiver: asyncio.Task[None]) -> None:
        """Wait for the receiver to retain the prefix or publish the completed turn."""
        answer, published = self._commit_answer, self._commit_published
        assert answer is not None and published is not None
        try:
            done, _ = await asyncio.wait(
                {answer, receiver}, timeout=self._conn_options.timeout, return_when=asyncio.FIRST_COMPLETED
            )
            if answer in done:
                # Publication waits only on the app's drop_final, whose own deadline bounds it.
                done, _ = await asyncio.wait({published, receiver}, return_when=asyncio.FIRST_COMPLETED)
                if published in done:
                    return
        finally:
            self._commit_answer = self._commit_published = None
            for future in (answer, published):
                if not future.done():
                    future.cancel()
        if receiver in done:
            receiver.result()
            raise GatewayError(
                "Native speech ended before its input boundary", retryable=False
            )
        raise asyncio.TimeoutError

    async def _finish_overlap(self, receiver: asyncio.Task[None]) -> bool:
        release = self._commit_release
        assert release is not None and release.done()
        ready = self._commit_answer is not None and self._commit_answer.done()
        elapsed = asyncio.get_running_loop().time() - self._overlap_started
        await self._await_commit(receiver)
        self._commit_release = None
        _log.info(
            "native stt Nova flush",
            extra={
                "overlap_ms": round(elapsed * 1000),
                "answer_ready": ready,
                "used": release.result(),
            },
        )
        return release.result()

    async def _finish_turn(
        self, speech_end: int | None = None, *, close: bool = False, drain: bool = False
    ) -> None:
        assert self._gateway_stream is not None and self._receiver is not None
        stream, receiver = self._gateway_stream, self._receiver
        resumed = False
        if self._commit_release is not None:
            # Only silence followed the flush if the final VAD endpoint is unchanged.
            release = self._commit_release
            if not release.done():
                release.set_result(not close and speech_end == self._commit_end)
            if await self._finish_overlap(receiver):
                self._reconsider_turn()
                return
            resumed = True
        if self._session_stream and not close and not drain:
            # The request stays open for the next turn.
            await self._begin_commit(stream, speech_end, resumed=resumed)
            await self._await_commit(receiver)
            self._reconsider_turn()
            return
        self._finishing = True
        # CloseStream already drains Nova. Do not also request a Finalize
        # over the same opening audio. Wait for the terminal usage frame.
        if not drain:
            await stream.flush()
        await stream.finish()
        await self._wait_for_receiver(stream, receiver, self._terminal)
        if not (
            self._session_stream
            and not self._speech_open
            and not any(event.text.strip() for event in self._finals)
        ):
            # A session request that heard nothing since its last turn (its closing commit answered empty) ends
            # without another.
            # A granted stream's close has no provider endpoint: its END carries no time.
            await self._emit_turn(speech_end, continues=False, timed=not (self._provider_turns() and speech_end is None))
        self._gateway_stream = None
        self._receiver = None
        # The request has ended at the relay: a cancel while its socket closes
        # leaves nothing to fence.
        self._admission_started = False
        self._closing = asyncio.create_task(
            self._close(stream, receiver), name="speko.native.stt.close_request"
        )
        self._reconsider_turn()

    def _silent_scribe_tail(self) -> bool:
        """A closing flush can repeat the last word after an answered Scribe commit."""
        if (
            self._scribe_end is None
            or self._speech_open
            or self._vad_speaking
            or self._vad_onset_pending
            or self._channels != 1
            or self._sample_rate != 16_000
            or len(self._finals) != 1
            or getattr(self._gateway_stream, "scribe_tail_guard", False) is not True
        ):
            return False
        event = self._finals[0]
        if event.speaker_id or event.canonical_text not in (None, event.text):
            return False
        word = event.text.strip().rstrip(".!?,…").casefold()
        prior = self._turn_text.rsplit(" ", 1)[-1].rstrip(".!?,…").casefold()
        if not word.isalpha() or word != prior:
            return False
        # Require the entire post-commit PCM interval. Allow decoder noise up to
        # -60 dBFS peak. A single louder sample preserves even a sub-VAD repeat.
        n = self._processed_samples - self._scribe_end
        if not 0 < n <= min(len(self._history) // 2, self._sample_rate * 8):
            return False
        return all(-32 <= v <= 32 for v in memoryview(self._history).cast("h")[-n:])

    async def _emit_turn(self, speech_end: int | None, *, continues: bool, timed: bool = True) -> None:
        """Publish the finals gathered since the last turn as one, then END_OF_SPEECH at `speech_end`.
        `continues`: the relay request stays open after this turn (session mode). `timed`: False leaves
        END_OF_SPEECH without an end time."""
        # Whether one final covers the request, from all its finals: a dropped sibling's audio is not the
        # survivor's. A session request covers many turns, so its finals never take the request's bounds.
        single = not self._session_stream and len(self._finals) == 1
        # The speech interval this turn belongs to, before drop_final may wait: the VAD can open a new one meanwhile.
        open_before, generation_before = self._speech_open, self._speech_generation
        if continues:
            self._dropped_all = False
        if self._drop_final is not None and self._finals:
            # Before the turn exists: a dropped final never enters it. A per-turn request is settled here, so
            # a cancel while the app's decisions are awaited has nothing to fence; a session request is not.
            if not continues:
                self._admission_started = False
            self._finals = await self._kept_finals()
            if self._nova_input is not None and self._gateway_stream is not None:
                self._gateway_stream.check_nova_owner()
        if self._session_stream and (self._provider_turns() or any(event.text.strip() for event in self._finals)):
            # A commit's empty answer only correlates the turn (with the provider's turns it is never one); left last, it would hide the words before it from
            # the canonical reconciliation that reads the batch's last member.
            self._finals = [event for event in self._finals if event.text or event.canonical_text]
        if self._provider_turns() and self._finals:
            # One FINAL per provider turn with the turn's canonical text, as LiveKit's Soniox plugin sends: no
            # parts for the framework to join with spaces, so nothing needs restoring after it. Its batch still
            # checks the text the framework is handed.
            canonical = [event.text if event.canonical_text is None else event.canonical_text for event in self._finals]
            joined = " ".join(text for text in canonical if text)
            speakers = {(event.speaker_scope, event.speaker_id) for event in self._finals}
            segments = tuple(self._finals) if any(speaker for _, speaker in speakers) else ()
            first, last = self._finals[0], self._finals[-1]
            self._finals = [replace(
                first, text=joined, canonical_text=joined, end_time=last.end_time, speaker_segments=segments,
                speaker_id=first.speaker_id if len(speakers) == 1 else None,
            )] if joined else []
        owns_open = open_before and self._speech_generation == generation_before
        if self._session_stream and not owns_open and not any(event.text.strip() for event in self._finals):
            # No words (an empty answer, or every final dropped) and no speech interval of this turn's open: nothing
            # to tell the framework. No END_OF_SPEECH without its START, and none for an interval opened since.
            if continues:
                self._finals = []
                self._final_chars = 0
                self._last_interim = None
                self._request_interims = set()
            return
        # The VAD opened a new interval while this turn's words were filtered: they join it, and its END is its own.
        reopened = (
            self._session_stream
            and not open_before
            and self._speech_generation != generation_before
        )
        if not continues and not reopened and self._silent_scribe_tail():
            # The physical request has already delivered session.closed and usage.
            # No new speech interval or user turn for a duplicate terminal word.
            _log.info("Scribe closed over silence after a repeated final word")
            return
        if self._session_stream and self._finals and not reopened:
            # Words for a speech interval the framework already saw close open a new one.
            self._open_speech()
        if self._wait_for_turn_commit:
            # Some SDK versions retain this stream across Agent handoffs.
            # Bind the actual current activity again before publishing finals,
            # including a handoff while the physical request was in flight.
            self._check_admission()
        previous = self._canonical_turn if self._turn_commit is not None and not self._turn_commit.done() else None
        canonical = [event.text if event.canonical_text is None else event.canonical_text for event in self._finals]
        text = " ".join(text for text in canonical if text)
        self._canonical_turn = previous if previous is not None and not text else NativeTranscript(previous, text)
        canonical_text = self._canonical_turn.render()
        if len(canonical_text) > 1 << 20:
            raise GatewayError("Native speech transcript exceeded its bound", retryable=False)
        self._turn_text = " ".join(canonical_text.split())
        if (
            continues
            and owns_open
            and self._turn_text
            and speech_end is not None
            and getattr(self._gateway_stream, "scribe_tail_guard", False) is True
        ):
            self._scribe_end = self._processed_samples
        # A provider turn is the framework's turn on its own: nothing waits for its acceptance, and the next one
        # is never chained to it.
        if (
            self._wait_for_turn_commit and not self._provider_turns() and self._turn_text
            and (self._turn_commit is None or self._turn_commit.done())
        ):
            self._turn_commit = asyncio.get_running_loop().create_future()
            self._promotable = set()
        if self._dropped_all and self._turn_commit is not None and not self._turn_commit.done():
            # An explicit commit may have promoted one of its interims into the pending turn.
            self._promotable |= self._request_interims
        if not reopened:
            # A reopened interval's own speech is still pending.
            self._pending_transcript = False
        batch = NativeFinalBatch(self, self._canonical_turn, tuple(event.text for event in self._finals)) if self._wait_for_turn_commit and self._finals else None
        for index, event in enumerate(self._finals):
            capture_end = (self._processed_samples if speech_end is None else speech_end) if single and len(self._finals) == 1 else None
            self._emit(event, stt.SpeechEventType.FINAL_TRANSCRIPT, batch, index, capture_end)
        if not reopened:
            self._event_ch.send_nowait(
                stt.SpeechEvent(
                    type=stt.SpeechEventType.END_OF_SPEECH,
                    request_id=self._request_id,
                    alternatives=[
                        stt.SpeechData(
                            language=self._language,
                            text="",
                            end_time=self._source_time(Fraction(
                                self._processed_samples
                                if speech_end is None
                                else speech_end,
                                self._sample_rate,
                            ), end=True) if timed else 0.0,
                        )
                    ],
                )
            )
            self._speech_open = False
        if not continues:
            # Only at the request's end: until then a later final may still carry a time in audio already sent.
            keep = max(0, bisect_right(self._input_positions, Fraction(self._assigned_until, self._sample_rate)) - 1)
            if keep:
                del self._input_positions[:keep]
                del self._input_sources[:keep]
                del self._input_synthetic[:keep]
        if continues:
            # The next turn starts from nothing; the request, its speaker scope and its timeline go on.
            self._finals = []
            self._final_chars = 0
            self._last_interim = None
            self._request_interims = set()

    def _judge(self, parts: tuple[LiveKitSpeechEvent, ...]) -> None:
        assert self._drop_final is not None
        if self._tearing_down:
            decision = _Decision(None, asyncio.get_running_loop().time())
        else:
            decision = _judge_final(self._drop_final, parts)
        self._judged.append((parts, decision))
        # The interim this final supersedes: a later one belongs to newer words.
        superseded = self._last_interim
        if decision.drops_now():
            self._clear_interim(superseded)
        elif isinstance(decision.verdict, asyncio.Future):
            request = self._request_id
            decision.verdict.add_done_callback(
                lambda _f: self._clear_interim(superseded)
                if decision.drops_now() and self._request_id == request
                else None
            )

    def _clear_interim(self, superseded: LiveKitSpeechEvent | None) -> None:
        """A dropped final's words may still be the framework's interim, which it can promote to a turn on an
        explicit commit: cleared in event order, as soon as the final is known dropped, unless a newer
        interim has replaced it."""
        shown = self._last_interim
        if shown is superseded and shown is not None and shown.text.strip() and self._gateway_stream is not None:
            self._last_interim = replace(shown, text="")
            self._emit(self._last_interim, stt.SpeechEventType.INTERIM_TRANSCRIPT)

    def _cancel_decisions(self) -> None:
        for _, decision in self._judged:
            decision.cancel()

    async def _kept_finals(self) -> list[LiveKitSpeechEvent]:
        """The request's finals the app's predicate did not drop, a whole provider final at a time."""
        assert self._drop_final is not None
        if self._open_parts:
            self._judge(tuple(self._open_parts))
            self._open_parts = []
        groups: list[tuple[LiveKitSpeechEvent, ...]] = []
        dropped = False
        try:
            for parts, decision in self._judged:
                if await decision.dropped():
                    dropped = True
                else:
                    groups.append(parts)
        finally:
            self._cancel_decisions()
            self._judged = []
        if dropped:
            # A standalone empty final only signals that a final came; after a dropped final, one left last
            # would hide the kept words from the transcript projection, which reads the last final. Whole
            # provider finals only: a kept final keeps the part that carries its canonical text.
            while len(groups) > 1 and all(part.text == "" for part in groups[-1]):
                if not any(part.text.strip() for group in groups[:-1] for part in group):
                    break
                groups.pop()
            self._clear_interim(self._last_interim)
        kept = [part for group in groups for part in group]
        # Nothing with words was kept: the turn and its endpoint stay as they were.
        self._dropped_all = dropped and not any(event.text.strip() for event in kept)
        return kept

    async def _close(
        self, stream: LiveKitSTTStream, receiver: asyncio.Task[None]
    ) -> None:
        """Close the socket of a request whose turn was emitted at the relay's
        terminal frame. A failed close is logged, never raised."""
        try:
            try:
                await asyncio.wait_for(receiver, self._conn_options.timeout)
            finally:
                await stream.aclose()
        except asyncio.TimeoutError:
            _log.warning(
                "Speko Gateway STT stream %s did not close within %g s",
                stream.request_id,
                self._conn_options.timeout,
            )
        except Exception:  # noqa: BLE001 -- relay errors may contain content
            _log.debug("Speko Gateway STT stream did not close cleanly")
