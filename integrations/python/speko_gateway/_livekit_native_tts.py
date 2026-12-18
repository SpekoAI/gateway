"""One long-lived native TTS stream shared by every reply of a LiveKit ``TTS``.

The relay protocol already takes many utterances per stream: each
``input.commit`` is one utterance and only ``session.close`` ends the stream.
A reply used to open its own admitted stream; this keeps one open, lazily, and
lends it to one reply at a time.

- By default, open on first text. Reuse it for later replies while the options
  are unchanged.
- The relay renews the stream's lease itself. A stream the relay or the
  provider ended, or that failed while idle, is dropped and the next reply
  opens a new one. Nothing is ever replayed: a reply that meets a dead stream
  fails like any other dropped request.
- An idle stream closes after ``_IDLE_CLOSE`` seconds and the next reply
  reopens it. The relay's own progress timer (30 s) is armed by the first
  commit and nothing disarms it, so it ends a stream that is idle that long
  with ``request_timeout``; the close has to come first. A reply that holds
  the stream stops the bound only when it sends text.
- Past ``max_input_characters`` the stream rotates between utterances.
- A reply that is interrupted closes the stream: ``input.cancel`` for its
  utterance, then a graceful ``session.close`` (the edge reports the stream's
  usage only to a closed stream). The relay does not say when the provider has
  finished cancelling, so only uninterrupted replies share a stream.
- By default a replacement waits for the old slot to be released. An
  opted-in live reply may ask for its own admission once the interrupted
  or idle stream has sent its closing controls. The old reader still drains
  its terminal report.
- Whitespace alone is held until text follows it: sent alone it would open a
  provider utterance that nothing commits, and a close would wait on it.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from contextvars import Context, copy_context
from dataclasses import dataclass
from functools import partial
from typing import Any

import aiohttp

from ._livekit_bridge import LiveKitTTSBridge, LiveKitTTSEvent, LiveKitTTSStream
from .client import GatewayError

_logger = logging.getLogger(__name__)

# Well under the relay's 30 s provider-inactivity timeout, which ends a stream
# that has had a commit and then no provider event for that long. A stream the
# relay kills is a failed request (and a provider-health signal), not a close.
_IDLE_CLOSE = 15.0
# The whole of a closing stream's cancel, ``session.close`` and wait for the
# relay's terminal frame. The agent worker bounds call teardown at 5 s, so this
# stays well under it: a slow close must end here, not be cut off outside.
_CLOSE_GRACE = 2.0

_CLOSE_ERRORS = (GatewayError, OSError, asyncio.TimeoutError, aiohttp.ClientError)
_END = object()


def _retrieve(task: asyncio.Task[Any]) -> None:
    if not task.cancelled() and task.exception() is not None:
        _logger.debug("Speko Gateway TTS stream task failed", exc_info=task.exception())


class _Conn:
    """One admitted stream and the one task that reads its events."""

    def __init__(
        self, stream: LiveKitTTSStream, options: dict[str, Any], progress: asyncio.Event
    ) -> None:
        self._progress = progress
        self.stream, self.options = stream, options
        self.characters = 0
        # Text was appended and the audio of its utterance is not done.
        self.busy = False
        self.idle_retirement = False
        self.close_sent = False
        self.cancel_and_close_sent = False
        self.dead = False
        self.sink: asyncio.Queue[Any] | None = None
        self.idle_timer: asyncio.TimerHandle | None = None
        self.reader = asyncio.create_task(
            self._read(stream.events()), name="speko.livekit.tts.read"
        )
        self.reader.add_done_callback(_retrieve)

    async def _read(self, events: AsyncIterator[LiveKitTTSEvent]) -> None:
        try:
            async for event in events:
                if event.type == "audio.done":
                    self.busy = False
                if self.sink is not None:
                    self.sink.put_nowait(event)
            outcome: Any = GatewayError(
                "Relay speech ended before text completed", retryable=False
            )
        except asyncio.CancelledError:
            raise
        except Exception as error:  # noqa: BLE001 -- the reply gets the stream's failure
            outcome = error
        self.dead = True
        if self.sink is not None:
            self.sink.put_nowait(outcome)

    async def _end(self, *, cancel: bool) -> None:
        if cancel:
            await self.stream.cancel()
        await self.stream.finish()
        self.close_sent = True
        self.cancel_and_close_sent = cancel
        self._progress.set()
        await asyncio.shield(self.reader)

    async def close(self, *, cancel: bool = False) -> None:
        """Cancel the utterance in flight if asked, then close and await the terminal frame."""
        if self.idle_timer is not None:
            self.idle_timer.cancel()
        clean = False
        if not self.dead:
            try:
                await asyncio.wait_for(self._end(cancel=cancel), _CLOSE_GRACE)
                clean = True
            except asyncio.TimeoutError:
                # The abrupt close below ends the stream without its usage report.
                _logger.warning(
                    "Speko Gateway TTS stream %s did not close within %g s; "
                    "its usage receipt is lost",
                    self.stream.session_id,
                    _CLOSE_GRACE,
                )
            except _CLOSE_ERRORS:
                _logger.debug("Speko Gateway TTS stream did not close cleanly")
        # Past the grace (or on a dead stream) abort: a second clean close
        # would wait its own bound on top of the grace.
        close = (
            self.stream.aclose
            if clean
            else getattr(self.stream, "abandon", self.stream.aclose)
        )
        try:
            await close()
        except _CLOSE_ERRORS:
            _logger.debug("Speko Gateway TTS stream did not close cleanly")
        self.reader.cancel()
        await asyncio.gather(self.reader, return_exceptions=True)


class NativeTTSReply:
    """What one reply sees of the shared stream; it speaks like a ``LiveKitTTSStream``."""

    def __init__(self, shared: NativeTTS, conn: _Conn) -> None:
        self._shared, self._conn = shared, conn
        self._queue: asyncio.Queue[Any] = asyncio.Queue()
        conn.sink = self._queue
        self._space = ""
        self._released = False

    @property
    def session_id(self) -> str:
        return self._conn.stream.session_id

    @property
    def attempt_id(self) -> str:
        return self._conn.stream.attempt_id

    async def append_text(self, text: str) -> None:
        if not text.strip():
            self._space += text
            return
        text, self._space = self._space + text, ""
        conn = self._conn
        if conn.idle_timer is not None:
            conn.idle_timer.cancel()
            conn.idle_timer = None
        limit = int(conn.options.get("max_input_characters") or 0)
        # The idle bound closed it while this reply had sent nothing, or it is full.
        if conn is not self._shared._conn or (
            limit
            and conn.characters + len(text) > limit
            and conn.characters
            and not conn.busy
        ):
            conn = self._conn = await self._shared._rotate(conn, self._queue)
        conn.busy = True
        conn.characters += len(text)
        await conn.stream.append_text(text)

    async def commit(self) -> None:
        await self._conn.stream.commit()

    async def finish(self) -> None:
        """End this reply's events. The stream stays open for the next one."""
        self._queue.put_nowait(_END)

    async def events(self) -> AsyncIterator[LiveKitTTSEvent]:
        while True:
            item = await self._queue.get()
            if item is _END:
                return
            if isinstance(item, BaseException):
                raise item
            yield item

    def release(self) -> None:
        if not self._released:
            self._released = True
            self._shared._release(self._conn)


@dataclass
class _Preparation:
    options: dict[str, Any]
    current: Callable[[], bool]
    owner: object
    context: Context
    live_reply: bool


@dataclass
class _FailedPreparation:
    owner: object
    current: Callable[[], bool]
    error: Exception


class NativeTTS:
    def __init__(self, client: Any) -> None:
        self._client = client
        self._lock = asyncio.Lock()
        self._conn: _Conn | None = None
        self._closing: dict[asyncio.Task[None], _Conn] = {}
        self._closed = False
        self._progress = asyncio.Event()
        self._paired = False
        self._interrupted = False
        self._preparing: asyncio.Task[None] | None = None
        self._pending: _Preparation | None = None
        self._opening_owner: object | None = None
        self._failures: list[_FailedPreparation] = []

    def prepare_replacement(
        self,
        options: dict[str, Any],
        current: Callable[[], bool],
        *,
        owner: object,
        live_reply: bool = False,
    ) -> None:
        """Prepare an admitted stream without sending any text."""
        # A cancelled reply still owns the lock until its send and receive
        # tasks have stopped. Only its release can say if it was interrupted.
        if self._closed or self._paired or owner is self._opening_owner:
            return
        if self._conn is not None:
            if self._conn.sink is None:
                return  # already have an idle stream
        elif not self._interrupted and not live_reply:
            return
        # A token identifies one reply, even if it briefly loses the floor.
        if not current() or any(f.owner is owner for f in self._failures):
            return
        # Replace only the unspent request. All waiters keep joining the same
        # coordinator, including those already waiting for the old lease.
        self._pending = _Preparation(
            options, current, owner, copy_context(), live_reply
        )
        if self._preparing is not None:
            self._progress.set()  # A live reply can replace a waiting ordinary request.
        else:
            task = asyncio.create_task(
                self._prepare_after_close(), name="speko.tts.replace"
            )
            # An eager task can finish before create_task returns.
            self._preparing = None if task.done() else task
            task.add_done_callback(_retrieve)

    async def _prepare_after_close(self) -> None:
        try:
            async with self._lock:
                while self._pending is not None:
                    request = self._pending
                    if self._closed or self._paired or self._conn is not None:
                        return
                    if not self._interrupted and not request.live_reply:
                        return
                    if self._closing and not self._can_overlap(request):
                        # Recheck after either the closing controls or terminal
                        # report. Only the coordinator consumes these wakeups.
                        self._progress.clear()
                        await self._progress.wait()
                        continue
                    # The worker's admission predicate belongs to the selected
                    # caller. Creating the task in its context also works on 3.10.
                    await request.context.run(
                        asyncio.create_task, self._open_replacement(request)
                    )
        finally:
            self._pending = None
            self._opening_owner = None
            self._preparing = None

    def _can_overlap(self, request: _Preparation) -> bool:
        # The old slot is still occupied. A live reply may take its own
        # after the last input is fenced. Rotation, option changes and
        # paired streams keep waiting for full release.
        if not request.live_reply or self._paired or len(self._closing) != 1:
            return False
        old = next(iter(self._closing.values()))
        if old.sink is not None or old.stream.release_after_reply:
            return False
        if self._interrupted:
            return old.cancel_and_close_sent
        return old.idle_retirement and old.close_sent and old.options == request.options

    async def _open_replacement(self, request: _Preparation) -> None:
        # A newer turn may have arrived before this task started.
        if self._pending is not request:
            return
        self._pending = None
        current, owner = request.current, request.owner
        if self._closed or not current():
            return
        self._opening_owner = owner
        self._failures = [f for f in self._failures if f.current()]
        overlap = self._can_overlap(request)
        self._interrupted = False
        try:
            conn = (
                await self._admit(request.options)
                if overlap
                else await self._open(request.options)
            )
        except Exception as error:  # noqa: BLE001
            # A late text consumer must see the same outcome as one
            # already waiting. Never retry an ambiguous open for it
            # or forward a failed handshake to a different owner.
            # Only an explicit refusal without a purchase ID
            # leaves the usual on-demand capacity recovery intact.
            refused = (
                isinstance(error, GatewayError)
                and error.code == "concurrency_exhausted"
                and not error.request_id
            )
            if not refused and not self._closed and current():
                # Future checks can come from a different speech task.
                self._failures.append(
                    _FailedPreparation(
                        owner, partial(request.context.run, current), error
                    )
                )
            return
        try:
            if self._closed or not current():
                return
            self._conn = conn
            conn.idle_timer = asyncio.get_running_loop().call_later(
                _IDLE_CLOSE, self._retire_idle, conn
            )
        finally:
            if self._conn is not conn:
                self._retire(conn)

    async def acquire(
        self, options: dict[str, Any], *, owner: object | None = None
    ) -> NativeTTSReply:
        """Wait for the previous reply to let go, then take the stream, opening it if needed."""
        # An arriving reply joins the open, including its failure. Cancelling
        # that reply must not cancel the shared handshake or the old close.
        if self._preparing is not None:
            await asyncio.shield(self._preparing)
        await self._lock.acquire()
        try:
            if self._closed:
                raise GatewayError("Relay speech session is closed", retryable=False)
            for index, failure in enumerate(self._failures):
                if failure.owner is owner:
                    del self._failures[index]
                    if failure.current():
                        raise failure.error
                    break
            conn = self._conn
            if conn is not None and (conn.dead or conn.options != options):
                self._retire(conn)
                conn = None
            if conn is None:
                self._interrupted = False
                conn = self._conn = await self._open(options)
            return NativeTTSReply(self, conn)
        except BaseException:
            self._lock.release()
            raise

    async def _open(self, options: dict[str, Any]) -> _Conn:
        # A closing stream holds the organization's TTS slot until it has closed.
        if self._closing:
            await asyncio.wait(self._closing)
        return await self._admit(options)

    async def _admit(self, options: dict[str, Any]) -> _Conn:
        stream = await LiveKitTTSBridge(self._client, **options).start()
        self._paired = stream.release_after_reply
        return _Conn(stream, options, self._progress)

    async def _rotate(self, old: _Conn, sink: asyncio.Queue[Any]) -> _Conn:
        if self._closed:
            raise GatewayError("Relay speech session is closed", retryable=False)
        if self._conn is old:
            self._retire(old)
        conn = self._conn = await self._open(old.options)
        conn.sink = sink
        return conn

    def _release(self, conn: _Conn) -> None:
        try:
            if conn.dead or self._closed or conn is not self._conn:
                return
            if conn.busy:
                # Interrupted: nothing says when the provider has cancelled.
                # A speculative replacement would hold the next model's
                # only place on a shared reply lane.
                self._interrupted = not conn.stream.release_after_reply
                self._retire(conn, cancel=True)
                return
            if conn.stream.release_after_reply:
                # End the admitted provider stream, retaining the audio
                # already emitted. _open joins the existing terminal drain.
                self._retire(conn)
                return
            # A reply that sent nothing leaves the bound of the last one running.
            if conn.idle_timer is None:
                conn.idle_timer = asyncio.get_running_loop().call_later(
                    _IDLE_CLOSE, self._retire_idle, conn
                )
        finally:
            conn.sink = None
            self._lock.release()

    def _retire_idle(self, conn: _Conn) -> None:
        # Also under a reply that has sent nothing: the relay's timer still runs.
        if conn is self._conn and not conn.busy:
            conn.idle_retirement = conn.sink is None
            self._retire(conn)

    def _retire(self, conn: _Conn, *, cancel: bool = False) -> None:
        if self._conn is conn:
            self._conn = None
        conn.sink = None
        task = asyncio.create_task(conn.close(cancel=cancel))
        self._closing[task] = conn
        task.add_done_callback(self._retired)

    def _retired(self, task: asyncio.Task[None]) -> None:
        self._closing.pop(task)
        self._progress.set()
        _retrieve(task)

    async def aclose(self) -> None:
        self._closed = True
        self._pending = None
        self._failures.clear()
        if self._preparing is not None:
            task = self._preparing
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            self._preparing = None
        if self._conn is not None:
            self._retire(self._conn)
        if self._closing:
            await asyncio.wait(self._closing)
