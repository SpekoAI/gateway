"""A LiveKit TTS on the native relay keeps one admitted stream for its replies."""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import asynccontextmanager

import pytest
from aiohttp import web
from livekit.agents import APIConnectionError, APIConnectOptions

from speko_gateway import RelaySpeechClient
from speko_gateway import _livekit_native_tts as native_tts
from speko_gateway.livekit import TTS, bind_tts_reply

PCM = {name: bytes([value, 0]) * 480 for name, value in (("one", 1), ("two", 2))}
# livekit-agents before 1.6 holds the last frame back until the next one, with
# frames of 200 ms (4,800 samples at 24 kHz): audio heard mid-utterance needs
# more than two frames to reach the reader before the utterance is done.
HELD = PCM["one"] * 30


class Relay:
    """An owned relay peer: counts admissions and records what each stream was sent."""

    def __init__(
        self,
        *,
        hold_first: bool = False,
        silent_start: bool = False,
        kill_idle_after: float = 0,
        ignore_close: bool = False,
        one_slot: bool = False,
        release_after_reply: object = None,
    ) -> None:
        self.ignore_close = ignore_close
        self.one_slot = one_slot
        self.release_after_reply = release_after_reply
        self.active = 0
        self.refused = 0
        self.texts: list[list[str]] = []
        self.kill_idle_after = kill_idle_after
        self.killed = 0
        self.connections = 0
        self.controls: list[list[str]] = []
        self.closed: list[bool] = []
        self.commits = 0
        self.hold_first = hold_first
        self.silent_start = silent_start
        self.sockets: list[web.WebSocketResponse] = []
        self.first_audio = asyncio.Event()
        self.first_close_gate: asyncio.Event | None = None

    async def handle(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        if self.one_slot and self.active:
            # The stream before still holds the organization's only TTS slot.
            self.refused += 1
            await ws.send_json(
                {
                    "type": "error",
                    "error": {"code": "concurrency_exhausted", "retryable": True},
                }
            )
            await ws.close()
            return ws
        self.active += 1
        try:
            await self.serve(ws)
        finally:
            self.active -= 1
        return ws

    async def serve(self, ws: web.WebSocketResponse) -> None:
        self.connections += 1
        controls: list[str] = []
        self.controls.append(controls)
        self.texts.append([])
        self.closed.append(False)
        index = len(self.closed) - 1
        self.sockets.append(ws)
        await ws.send_json(
            {
                "type": "session.ready",
                **(
                    {"release_after_reply": self.release_after_reply}
                    if self.release_after_reply is not None
                    else {}
                ),
                "request_id": f"request-{self.connections}",
                "route": {"provider": "fixture", "model": "fixture-model"},
            }
        )
        sequence = 0
        killer: asyncio.Task[None] | None = None

        async def kill() -> None:
            # The relay's progress timer: no provider event for a while ends the stream.
            await asyncio.sleep(self.kill_idle_after)
            self.killed += 1
            await ws.send_json(
                {
                    "type": "error",
                    "error": {"code": "request_timeout", "retryable": True},
                }
            )
            await ws.close()

        async for message in ws:
            if killer is not None:
                killer.cancel()
            control = json.loads(message.data)
            controls.append(control["type"])
            if control["type"] == "input.append":
                self.texts[index].append(control["text"])
            if control["type"] == "input.commit":
                self.commits += 1
                if self.hold_first and self.commits == 1:
                    if not self.silent_start:
                        await ws.send_json({"type": "utterance.started", "sequence": 1})
                        await ws.send_bytes(HELD)
                    self.first_audio.set()
                    continue
                sequence += 1
                await ws.send_json({"type": "utterance.started", "sequence": sequence})
                await ws.send_bytes(PCM["two" if self.commits > 1 else "one"])
                await ws.send_json({"type": "utterance.done", "sequence": sequence})
                if self.kill_idle_after:
                    killer = asyncio.create_task(kill())
            elif control["type"] == "session.close" and not self.ignore_close:
                if index == 0 and self.first_close_gate is not None:
                    await self.first_close_gate.wait()
                if self.one_slot:
                    # The slot is held until the provider has closed.
                    await asyncio.sleep(0.05)
                self.closed[index] = True
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()


@asynccontextmanager
async def model_on(relay: Relay, **options):
    app = web.Application()
    app.router.add_get("/v1/{kind}/stream", relay.handle)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", 0).start()
    client = RelaySpeechClient(
        api_key="sk_speko_agent_fixture",
        session_id=str(uuid.uuid4()),
        base_url=f"http://127.0.0.1:{runner.addresses[0][1]}",
    )
    model = TTS(
        client,
        provider="fixture",
        model="fixture-model",
        credential_source="managed",
        **options,
    )
    try:
        yield model
    finally:
        await model.aclose()
        await client.aclose()
        await runner.cleanup()


async def speak(model: TTS, text: str = "hello there") -> bytes:
    stream = model.stream(conn_options=APIConnectOptions(max_retry=0))
    stream.push_text(text)
    stream.end_input()
    try:

        async def audio() -> bytes:
            return b"".join([bytes(e.frame.data) async for e in stream])

        return await asyncio.wait_for(audio(), 5)
    finally:
        await stream.aclose()


async def until(condition, timeout: float = 3.0) -> None:
    async def poll() -> None:
        while not condition():
            await asyncio.sleep(0.005)

    await asyncio.wait_for(poll(), timeout)


async def test_two_replies_share_one_admitted_stream() -> None:
    relay = Relay()
    async with model_on(relay) as model:
        assert PCM["one"] in await speak(model)
        assert PCM["two"] in await speak(model)
        assert relay.connections == 1
        assert relay.commits == 2
        assert "session.close" not in relay.controls[0]
        assert not relay.closed[0]


async def test_call_end_closes_the_stream_cleanly() -> None:
    relay = Relay()
    async with model_on(relay) as model:
        await speak(model)
        await model.aclose()
        assert relay.closed == [True]
        assert relay.controls[0][-1] == "session.close"


@pytest.mark.parametrize("how", ["idle-close", "relay-drops-it"])
async def test_a_stream_idle_too_long_is_reopened_for_the_next_reply(
    monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    monkeypatch.setattr(native_tts, "_IDLE_CLOSE", 0.05 if how == "idle-close" else 999)
    relay = Relay()
    async with model_on(relay) as model:
        await speak(model)
        if how == "idle-close":
            await until(lambda: relay.closed == [True])
        else:
            # The relay ends an idle stream, as at a lease it could not renew.
            await relay.sockets[0].send_json(
                {"type": "error", "error": {"code": "lease_expired", "retryable": True}}
            )
            await relay.sockets[0].close()
            await asyncio.sleep(0.05)
        assert PCM["two"] in await speak(model)
        assert relay.connections == 2
        # The second reply is a new utterance on a new stream, never a replay.
        assert relay.commits == 2


async def test_a_reply_that_sends_nothing_within_the_idle_bound_speaks_on_a_new_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(native_tts, "_IDLE_CLOSE", 0.05)
    relay = Relay()
    async with model_on(relay) as model:
        await speak(model)
        stream = model.stream(conn_options=APIConnectOptions(max_retry=0))
        try:
            # The reply takes the stream at its first token, then its text stalls.
            stream.push_text("hello")
            await until(lambda: relay.closed == [True])
            stream.push_text(" there")
            stream.end_input()

            async def audio() -> bytes:
                return b"".join([bytes(e.frame.data) async for e in stream])

            assert PCM["two"] in await asyncio.wait_for(audio(), 5)
        finally:
            await stream.aclose()
        assert relay.connections == 2 and relay.commits == 2


async def test_the_idle_close_comes_before_the_relay_would_end_the_stream(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The relay ends a stream that is idle after a commit; the client must close it first.
    monkeypatch.setattr(native_tts, "_IDLE_CLOSE", 0.05)
    relay = Relay(kill_idle_after=0.3)
    async with model_on(relay) as model:
        await speak(model)
        await until(lambda: relay.closed == [True])
        await asyncio.sleep(0.4)
        assert relay.killed == 0
        assert PCM["two"] in await speak(model)
        assert relay.connections == 2


async def test_a_reply_that_sent_nothing_leaves_one_idle_timer_running() -> None:
    async with model_on(Relay()) as model:
        await speak(model)
        await until(lambda: model._native._conn.idle_timer is not None)
        conn, armed = model._native._conn, model._native._conn.idle_timer
        # A reply takes the stream at its first token and is interrupted before a full piece.
        stream = model.stream(conn_options=APIConnectOptions(max_retry=0))
        stream.push_text("hello")
        await until(model._native._lock.locked)
        await stream.aclose()
        await until(lambda: not model._native._lock.locked())
        assert model._native._conn is conn and conn.idle_timer is armed
        assert not armed.cancelled()


async def test_the_real_idle_timer_is_armed_under_the_relays_inactivity_timeout() -> (
    None
):
    relay_inactivity = 30.0  # the relay's progress timer, armed by a commit
    async with model_on(Relay()) as model:
        await speak(model)
        await until(lambda: model._native._conn.idle_timer is not None)
        remaining = (
            model._native._conn.idle_timer.when() - asyncio.get_running_loop().time()
        )
        assert 0 < remaining <= native_tts._IDLE_CLOSE < relay_inactivity


def test_the_close_grace_ends_before_the_agent_workers_teardown_bound() -> None:
    # platform-agents closes call resources within 5 s; a slow close ends here first.
    assert 0 < native_tts._CLOSE_GRACE <= 2.0


async def test_a_close_the_relay_never_answers_ends_within_the_grace(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(native_tts, "_CLOSE_GRACE", 0.2)
    relay = Relay(ignore_close=True)
    async with model_on(relay) as model:
        await speak(model)
        started = asyncio.get_running_loop().time()
        await asyncio.wait_for(model.aclose(), 2)
        assert asyncio.get_running_loop().time() - started < 1.0
        assert relay.controls[0][-1] == "session.close"
        # The abrupt close loses the stream's receipt, so it is not silent.
        assert [r.levelname for r in caplog.records if "TTS stream" in r.message] == [
            "WARNING"
        ]


async def test_a_finish_stuck_past_the_grace_is_aborted_not_closed_cleanly(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The grace expires before finish() could send session.close (a write held
    # by backpressure): teardown aborts the stream instead of starting the
    # SDK's own 3.5 s clean close, so it never takes longer than the grace
    # plus the 1 s socket bound.
    monkeypatch.setattr(native_tts, "_CLOSE_GRACE", 0.2)
    relay = Relay(ignore_close=True)
    async with model_on(relay) as model:
        await speak(model)
        conn = model._native._conn
        stuck = asyncio.Event()

        async def finish() -> None:
            await stuck.wait()

        monkeypatch.setattr(conn.stream, "finish", finish)
        started = asyncio.get_running_loop().time()
        await asyncio.wait_for(model.aclose(), 3)
        assert asyncio.get_running_loop().time() - started < 0.2 + 1.0 + 0.3
        assert "session.close" not in relay.controls[0]


@pytest.mark.parametrize("ending", ["\n", " ", ".  \n"])
async def test_a_reply_ending_in_whitespace_sends_no_cancel(ending: str) -> None:
    relay = Relay()
    async with model_on(relay) as model:
        assert PCM["one"] in await speak(model, f"hello there.{ending}")
        assert PCM["two"] in await speak(model, "again")
        await model.aclose()
        # Whitespace that no text follows is never sent, so nothing is left to cancel.
        assert "".join(relay.texts[0]) == f"hello there.{ending}".rstrip() + "again"
        assert "input.cancel" not in relay.controls[0]
        assert relay.connections == 1


async def test_whitespace_is_sent_with_the_text_that_follows_it() -> None:
    relay = Relay()
    async with model_on(relay) as model:
        reply = await model._native.acquire(model._session_options())
        await reply.append_text(" \n")
        await reply.append_text("hello")
        await reply.append_text(" ")
        reply.release()
        await model.aclose()
        assert relay.texts[0] == [" \nhello"]


async def test_a_reply_of_whitespace_alone_sends_nothing() -> None:
    relay = Relay()
    async with model_on(relay) as model:
        reply = await model._native.acquire(model._session_options())
        await reply.append_text(" \n")
        reply.release()
        await model.aclose()
        assert relay.controls[0] == ["session.close"]


async def interrupt(model: TTS, relay: Relay, *, heard: bool) -> None:
    """The caller talks over the first reply, after or before its first audio."""
    first = model.stream(conn_options=APIConnectOptions(max_retry=0))
    first.push_text("hello there")
    first.end_input()
    if heard:
        await asyncio.wait_for(asyncio.create_task(anext(first)), 3)
    await asyncio.wait_for(relay.first_audio.wait(), 3)
    await first.aclose()


@pytest.mark.parametrize("heard", [True, False], ids=["mid-audio", "before-audio"])
async def test_barge_in_closes_the_stream_and_the_next_reply_opens_a_new_one(
    heard: bool,
) -> None:
    relay = Relay(hold_first=True, silent_start=not heard)
    async with model_on(relay) as model:
        await interrupt(model, relay, heard=heard)
        # The utterance is cancelled and the stream closed gracefully, so its
        # usage is reported.
        await until(lambda: relay.closed[0])
        assert relay.controls[0][-2:] == ["input.cancel", "session.close"]
        audio = await speak(model)
        assert PCM["two"] in audio and PCM["one"] not in audio
        assert relay.connections == 2
        assert "input.cancel" not in relay.controls[1]


async def test_a_reply_released_with_uncommitted_text_closes_the_stream() -> None:
    relay = Relay()
    async with model_on(relay) as model:
        reply = await model._native.acquire(model._session_options())
        await reply.append_text("half a sentence")
        reply.release()
        await until(lambda: relay.closed[0])
        assert relay.controls[0] == ["input.append", "input.cancel", "session.close"]
        assert PCM["one"] in await speak(model)
        assert relay.connections == 2


@pytest.mark.parametrize("how", ["rotation", "options", "barge-in", "idle-close"])
async def test_a_replacement_opens_only_after_the_old_stream_freed_its_slot(
    monkeypatch: pytest.MonkeyPatch, how: str
) -> None:
    monkeypatch.setattr(native_tts, "_IDLE_CLOSE", 0.05 if how == "idle-close" else 999)
    relay = Relay(one_slot=True, hold_first=how == "barge-in")
    limit = {"max_input_characters": 15} if how == "rotation" else {}
    async with model_on(relay, **limit) as model:
        if how == "barge-in":
            await interrupt(model, relay, heard=True)
        else:
            await speak(model)
        if how == "options":
            model.update_options(voice="another")
        if how == "idle-close":
            await until(lambda: "session.close" in relay.controls[0])
        # A second admission while the first holds the slot would be refused.
        assert PCM["two"] in await speak(model)
        assert relay.refused == 0
        assert relay.connections == 2
        assert relay.closed[0]


async def test_the_stream_rotates_before_exceeding_its_character_limit() -> None:
    relay = Relay()
    async with model_on(relay, max_input_characters=15) as model:
        await speak(model, "hello there")
        await speak(model, "hello there")
        await until(lambda: relay.closed[0])
        assert relay.connections == 2


async def test_live_reply_prepares_the_first_stream_without_sending_text() -> None:
    relay = Relay()
    async with model_on(relay) as model:
        owner = object()
        model.prepare_reply(lambda: False, owner=owner)
        assert model._native._preparing is None
        model.prepare_reply(lambda: True, owner=owner)
        await until(lambda: model._native._conn is not None)
        assert relay.controls == [[]]
        assert model._native._conn.idle_timer is not None
        model.prepare_reply(lambda: True, owner=owner)
        assert model._native._preparing is None
        with bind_tts_reply(owner):
            assert PCM["one"] in await speak(model)
        assert relay.connections == 1


@pytest.mark.parametrize("one_slot", [True, False])
@pytest.mark.parametrize("idle", [False, True])
async def test_live_reply_can_overlap_a_retiring_streams_terminal_report(
    monkeypatch,
    one_slot: bool,
    idle: bool,
) -> None:
    relay = Relay(hold_first=not idle, one_slot=one_slot)
    relay.first_close_gate = asyncio.Event()
    async with model_on(relay) as model:
        if idle:
            with monkeypatch.context() as patch:
                patch.setattr(native_tts, "_IDLE_CLOSE", 0.05)
                assert PCM["one"] in await speak(model)
        else:
            await interrupt(model, relay, heard=True)
        native = model._native
        await until(lambda: "session.close" in relay.controls[0])
        if idle:
            assert "input.cancel" not in relay.controls[0]
        else:
            assert relay.controls[0][-2:] == ["input.cancel", "session.close"]
        owner = object()
        try:
            model.prepare_reply(lambda: True, owner=owner)
            await until(lambda: native._preparing is None)
            assert not relay.closed[0] and native._closing
            if one_slot:
                # The admission was definitively refused. The ordinary open
                # must wait for the first close before asking once more.
                assert relay.refused == 1 and relay.connections == 1
                assert native._conn is None and not native._failures
            else:
                assert relay.active == 2 and relay.controls[1] == []
            with bind_tts_reply(owner):
                audio = asyncio.create_task(speak(model))
            if one_slot:
                await asyncio.sleep(0.02)
                assert relay.refused == 1 and not audio.done()
            else:
                assert PCM["two"] in await asyncio.wait_for(audio, 1)
                assert not relay.closed[0]
        finally:
            relay.first_close_gate.set()
        assert PCM["two"] in await audio
        await until(lambda: relay.closed[0] and not native._closing)
        assert relay.connections == 2
        assert relay.refused == int(one_slot)
        assert "input.cancel" not in relay.controls[1]


@pytest.mark.parametrize("changed", [False, True])
async def test_idle_overlap_needs_same_options_and_a_written_close(
    monkeypatch, changed
):
    relay = Relay()
    relay.first_close_gate = asyncio.Event()
    async with model_on(relay) as model:
        native = model._native
        assert PCM["one"] in await speak(model)
        old = native._conn
        entered, resume = asyncio.Event(), asyncio.Event()
        finish = old.stream.finish

        async def blocked():
            entered.set()
            await resume.wait()
            await finish()

        monkeypatch.setattr(old.stream, "finish", blocked)
        native._retire_idle(old)
        try:
            await asyncio.wait_for(entered.wait(), 1)
            if changed:
                resume.set()
                await until(lambda: "session.close" in relay.controls[0])
                model.update_options(voice="another")
            owner = object()
            model.prepare_reply(lambda: True, owner=owner)
            await asyncio.sleep(0.03)
            assert native._preparing is not None and relay.connections == 1
            if not changed:
                resume.set()
                await until(lambda: native._conn is not None, timeout=1)
                assert relay.active == 2 and not relay.closed[0]
        finally:
            resume.set()
            relay.first_close_gate.set()
        with bind_tts_reply(owner):
            assert PCM["two"] in await speak(model)
        await until(lambda: relay.closed[0])
        assert relay.connections == 2


async def test_repeated_live_preparation_never_replays_an_uncertain_open(
    monkeypatch,
) -> None:
    from speko_gateway.client import GatewayError

    relay = Relay()
    async with model_on(relay) as model:
        native = model._native
        started, finish = asyncio.Event(), asyncio.Event()
        attempts = 0

        async def unknown(options):
            nonlocal attempts
            attempts += 1
            started.set()
            await finish.wait()
            raise GatewayError("uncertain", code="lost_handshake", retryable=True)

        monkeypatch.setattr(native, "_admit", unknown)
        owner = object()
        model.prepare_reply(lambda: True, owner=owner)
        await asyncio.wait_for(started.wait(), 1)
        model.prepare_reply(lambda: True, owner=owner)
        finish.set()
        await until(lambda: native._preparing is None)
        model.prepare_reply(lambda: True, owner=owner)
        with pytest.raises(GatewayError, match="uncertain"):
            await native.acquire(model._session_options(), owner=owner)
        assert attempts == 1
        assert not native._failures


async def test_live_reply_never_opens_ahead_of_cancellation_controls(monkeypatch):
    relay = Relay(hold_first=True)
    relay.first_close_gate = asyncio.Event()
    async with model_on(relay) as model:
        entered, resume = asyncio.Event(), asyncio.Event()
        end = native_tts._Conn._end

        async def delayed(self, *, cancel):
            if cancel:
                entered.set()
                await resume.wait()
            await end(self, cancel=cancel)

        monkeypatch.setattr(native_tts._Conn, "_end", delayed)
        await interrupt(model, relay, heard=True)
        await asyncio.wait_for(entered.wait(), 1)
        owner = object()
        try:
            model.prepare_reply(lambda: True, owner=owner)
            await asyncio.sleep(0.02)
            assert relay.connections == 1
            assert "input.cancel" not in relay.controls[0]
            assert model._native._preparing is not None
            resume.set()
            await until(lambda: model._native._conn is not None, timeout=1)
            assert relay.controls[0][-2:] == ["input.cancel", "session.close"]
            assert not relay.closed[0] and relay.active == 2
            assert relay.controls[1] == []
        finally:
            resume.set()
            relay.first_close_gate.set()
        with bind_tts_reply(owner):
            assert PCM["two"] in await speak(model)
        assert relay.controls[0][-2:] == ["input.cancel", "session.close"]
        assert relay.connections == 2


async def test_live_reply_rechecks_a_waiting_ordinary_replacement() -> None:
    relay = Relay(hold_first=True)
    relay.first_close_gate = asyncio.Event()
    async with model_on(relay) as model:
        await interrupt(model, relay, heard=True)
        await until(lambda: "session.close" in relay.controls[0])
        owner = object()
        try:
            model.prepare_replacement(lambda: True, owner=object())
            await until(lambda: model._native._lock.locked())
            assert relay.connections == 1
            model.prepare_reply(lambda: True, owner=owner)
            await until(lambda: model._native._conn is not None, timeout=1)
            assert not relay.closed[0] and relay.active == 2
            assert relay.controls[1] == []
        finally:
            relay.first_close_gate.set()
        with bind_tts_reply(owner):
            assert PCM["two"] in await speak(model)
        assert relay.connections == 2


async def test_live_reply_never_overlaps_a_paired_stream() -> None:
    relay = Relay(hold_first=True, release_after_reply=True)
    relay.first_close_gate = asyncio.Event()
    async with model_on(relay) as model:
        await interrupt(model, relay, heard=False)
        await until(lambda: "session.close" in relay.controls[0])
        try:
            model.prepare_reply(lambda: True, owner=object())
            assert model._native._preparing is None
            assert relay.connections == 1
        finally:
            relay.first_close_gate.set()
        assert PCM["two"] in await speak(model)
        assert relay.closed[0]


async def test_live_reply_discards_an_open_that_lost_the_turn(monkeypatch) -> None:
    relay = Relay()
    async with model_on(relay) as model:
        native = model._native
        admit = native._admit
        current = True

        async def lose_turn(options):
            nonlocal current
            conn = await admit(options)
            current = False
            return conn

        monkeypatch.setattr(native, "_admit", lose_turn)
        model.prepare_reply(lambda: current, owner=object())
        await until(lambda: native._preparing is None and not native._closing)
        assert native._conn is None
        assert relay.controls == [["session.close"]]


async def test_replacement_overlaps_model_without_sending_text_or_stealing_a_slot() -> (
    None
):
    relay = Relay(one_slot=True, hold_first=True)
    async with model_on(relay) as model:
        owner = object()
        model.prepare_replacement(lambda: True, owner=owner)
        assert model._native._preparing is None
        await interrupt(model, relay, heard=True)
        model.prepare_replacement(lambda: True)
        assert model._native._preparing is None  # no owner
        model.prepare_replacement(lambda: True, owner=owner)
        model.prepare_replacement(lambda: True, owner=owner)
        await until(lambda: model._native._conn is not None)
        assert relay.closed[0] and relay.refused == 0
        assert relay.controls[0][-2:] == ["input.cancel", "session.close"]
        assert relay.connections == 2 and relay.controls[1] == []
        assert model._native._conn.idle_timer is not None
        with bind_tts_reply(owner):
            assert PCM["two"] in await speak(model)
        assert relay.connections == 2


@pytest.mark.parametrize("stale", ["before", "during", "options", "shutdown"])
async def test_stale_replacement_never_speaks(monkeypatch, stale: str) -> None:
    relay = Relay(one_slot=True, hold_first=True)
    async with model_on(relay) as model:
        await interrupt(model, relay, heard=True)
        current = stale != "before"
        native = model._native
        original = native._open
        waiting, resume = asyncio.Event(), asyncio.Event()

        async def delayed(options):
            waiting.set()
            await resume.wait()
            return await original(options)

        monkeypatch.setattr(native, "_open", delayed)
        model.prepare_replacement(lambda: current, owner=object())
        if stale != "before":
            await asyncio.wait_for(waiting.wait(), 2)
            if stale == "shutdown":
                await model.aclose()
            elif stale == "options":
                model.update_options(voice="another")
            else:
                current = False
        resume.set()
        await until(lambda: native._preparing is None and not native._closing)
        assert native._conn is None and relay.refused == 0
        assert native._pending is None and not native._lock.locked()
        assert relay.connections == (1 if stale in ("before", "shutdown") else 2)
        if relay.connections == 2:
            assert relay.controls[1] == ["session.close"]


@pytest.mark.parametrize("current_at_failure", [False, True])
@pytest.mark.parametrize("waiting", [False, True])
async def test_failed_replacement_belongs_only_to_the_preparing_reply(
    monkeypatch, current_at_failure: bool, waiting: bool
) -> None:
    from speko_gateway.client import GatewayError

    relay = Relay(one_slot=True, hold_first=True)
    async with model_on(relay) as model:
        await interrupt(model, relay, heard=True)
        native = model._native
        original = native._open
        entered, resume = asyncio.Event(), asyncio.Event()
        current = True

        async def delayed(options):
            entered.set()
            await resume.wait()
            raise GatewayError("rejected", retryable=False)

        monkeypatch.setattr(native, "_open", delayed)
        owner = object()
        model.prepare_replacement(lambda: current, owner=owner)
        await asyncio.wait_for(entered.wait(), 2)
        current = current_at_failure
        monkeypatch.setattr(native, "_open", original)
        task = (
            asyncio.create_task(native.acquire(model._session_options(), owner=owner))
            if waiting
            else None
        )
        await asyncio.sleep(0)
        resume.set()
        await until(lambda: native._preparing is None)
        if task is None:
            task = asyncio.create_task(
                native.acquire(model._session_options(), owner=owner)
            )
        if current:
            with pytest.raises(GatewayError, match="rejected"):
                await task
            assert relay.connections == 1
        else:
            reply = await task
            reply.release()
            assert relay.connections == 2


@pytest.mark.parametrize("identified", [True, False])
async def test_preparation_defers_only_an_unpurchased_capacity_refusal(
    monkeypatch, identified: bool
) -> None:
    from speko_gateway.client import GatewayError

    relay = Relay(one_slot=True, hold_first=True)
    async with model_on(relay) as model:
        await interrupt(model, relay, heard=True)
        native = model._native
        original = native._open

        async def refuse(options):
            raise GatewayError(
                "capacity",
                code="concurrency_exhausted",
                request_id="purchased" if identified else "",
            )

        monkeypatch.setattr(native, "_open", refuse)
        owner = object()
        model.prepare_replacement(lambda: True, owner=owner)
        await until(lambda: native._preparing is None)
        monkeypatch.setattr(native, "_open", original)
        if identified:
            with pytest.raises(GatewayError, match="capacity"):
                await native.acquire(model._session_options(), owner=owner)
            assert relay.connections == 1
        else:
            with bind_tts_reply(owner):
                assert PCM["two"] in await speak(model)
            assert relay.connections == 2


@pytest.mark.parametrize("other", [None, []], ids=["unbound", "equal-token"])
@pytest.mark.parametrize("waiting", [False, True])
async def test_other_reply_cannot_take_or_clear_a_live_replacements_error(
    monkeypatch, other, waiting
) -> None:
    from speko_gateway.client import GatewayError

    relay = Relay(one_slot=True, hold_first=True)
    async with model_on(relay) as model:
        await interrupt(model, relay, heard=True)
        native = model._native
        original = native._open
        entered, resume = asyncio.Event(), asyncio.Event()
        owner = []  # Distinct tokens may compare equal and need not be hashable.

        async def fail(options):
            entered.set()
            await resume.wait()
            raise GatewayError("uncertain", code="lost_handshake", retryable=True)

        monkeypatch.setattr(native, "_open", fail)
        model.prepare_replacement(lambda: True, owner=owner)
        await asyncio.wait_for(entered.wait(), 2)
        monkeypatch.setattr(native, "_open", original)
        if other is not None:
            # Admission started. A later preparation cannot move this failure.
            model.prepare_replacement(lambda: True, owner=other)
        if not waiting:
            resume.set()
            await until(lambda: native._preparing is None)
        with bind_tts_reply(owner):
            with bind_tts_reply(other):
                unrelated = asyncio.create_task(speak(model, "other reply"))
            # Capture ownership at creation. Text may arrive from another task.
            intended = model.stream()
        try:
            await asyncio.sleep(0)
            resume.set()
            assert PCM["two"] in await unrelated
            intended.push_text("must not be replayed")
            intended.end_input()
            with pytest.raises(APIConnectionError, match="lost_handshake"):
                await asyncio.wait_for(anext(intended), 2)
            assert relay.connections == 2 and relay.texts[1] == ["other reply"]
            assert not native._lock.locked() and not native._failures
        finally:
            await intended.aclose()


async def test_later_interruption_cannot_overwrite_a_live_failure(monkeypatch) -> None:
    from speko_gateway.client import GatewayError

    relay = Relay(one_slot=True)
    async with model_on(relay) as model:
        native = model._native
        options = model._session_options()
        original = native._open
        first, second = object(), object()
        current = True
        attempts = 0

        def is_current():
            return current

        async def fail(options):
            nonlocal attempts
            attempts += 1
            raise GatewayError(f"failure {attempts}", retryable=False)

        for owner in (first, second):
            previous = await native.acquire(options)
            await previous.append_text("interrupted")
            previous.release()
            monkeypatch.setattr(native, "_open", fail)
            if owner is second:
                # The old reply hasn't produced text yet. A second request
                # from it cannot spend the next interruption on another open.
                current = False
                model.prepare_replacement(lambda: True, owner=first)
                current = True
                await until(lambda: native._preparing is None)
                assert attempts == 1
            model.prepare_replacement(is_current, owner=owner)
            await until(lambda: native._preparing is None)
            monkeypatch.setattr(native, "_open", original)
        for index, owner in enumerate((first, second), 1):
            with pytest.raises(GatewayError, match=f"failure {index}"):
                await native.acquire(options, owner=owner)
        assert attempts == relay.connections == 2 and relay.refused == 0
        assert not native._lock.locked() and not native._failures


@pytest.mark.parametrize(
    "ending", ["interrupted", "finished", "stale", "cancel-waiter", "shutdown"]
)
async def test_prepare_requested_before_release_checks_the_actual_interruption(
    ending: str,
) -> None:
    relay = Relay(one_slot=True)
    async with model_on(relay) as model:
        native = model._native
        previous = await native.acquire(model._session_options())
        owner = object()
        current = True
        try:
            await previous.append_text("old speech")
            model.prepare_replacement(lambda: current, owner=owner)
            pending = native._preparing
            assert pending is not None
            await asyncio.sleep(0)
            assert not pending.done() and relay.connections == 1
            if ending == "finished":
                await previous.commit()
                await until(lambda: not native._conn.busy)
            elif ending == "stale":
                current = False
            elif ending == "cancel-waiter":
                waiter = asyncio.create_task(
                    native.acquire(model._session_options(), owner=owner)
                )
                await asyncio.sleep(0)
                waiter.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await waiter
                assert not pending.done()
            elif ending == "shutdown":
                await asyncio.wait_for(model.aclose(), 2)
        finally:
            previous.release()
        await until(lambda: native._preparing is None and not native._closing)
        assert not native._lock.locked() and relay.refused == 0
        if ending in ("interrupted", "cancel-waiter"):
            assert relay.closed[0] and relay.controls[1] == []
            assert relay.controls[0][-2:] == ["input.cancel", "session.close"]
            with bind_tts_reply(owner):
                assert PCM["one"] in await speak(model, "next line")
            assert relay.connections == 2 and relay.texts[1] == ["next line"]
        else:
            assert relay.connections == 1
            assert (native._conn is not None) == (ending == "finished")


@pytest.mark.parametrize("phase", ["before-release", "during-close"])
@pytest.mark.parametrize("fail", [False, True])
async def test_latest_preparation_owns_the_open_after_consecutive_interruptions(
    monkeypatch, phase: str, fail: bool
) -> None:
    from contextvars import ContextVar

    from speko_gateway.client import GatewayError

    relay = Relay(one_slot=True)
    async with model_on(relay) as model:
        native = model._native
        previous = await native.acquire(model._session_options())
        await previous.append_text("old speech")
        original_close = native._conn.close
        closing, resume = asyncio.Event(), asyncio.Event()

        async def delay_close(*, cancel):
            closing.set()
            await resume.wait()
            await original_close(cancel=cancel)

        monkeypatch.setattr(native._conn, "close", delay_close)
        first, latest = object(), object()
        # The worker's authorization predicate is inherited from the calling task.
        caller = ContextVar("caller", default=None)
        current = first
        opened = []
        original_open = native._open

        async def observe(options):
            opened.append((caller.get(), options))
            if fail:
                raise GatewayError("uncertain", retryable=False)
            return await original_open(options)

        monkeypatch.setattr(native, "_open", observe)
        try:
            token = caller.set(first)
            model.prepare_replacement(lambda: current is first, owner=first)
            caller.reset(token)
            await asyncio.sleep(0)
            if phase == "during-close":
                previous.release()
                await asyncio.wait_for(closing.wait(), 2)
                await asyncio.sleep(0)
            waiter = asyncio.create_task(
                native.acquire(model._session_options(), owner=first)
            )
            await asyncio.sleep(0)
            current = latest
            model.update_options(voice="latest")
            token = caller.set(latest)
            model.prepare_replacement(
                lambda: current is latest and caller.get() is latest, owner=latest
            )
            caller.reset(token)
            waiter.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiter
            # A stale callback arriving out of order must not displace it.
            model.prepare_replacement(lambda: False, owner=first)
            await asyncio.sleep(0)
            assert not opened and relay.connections == 1
        finally:
            previous.release()
            resume.set()

        await until(lambda: native._preparing is None and not native._closing)
        assert opened == [(latest, model._session_options())]
        assert native._pending is None
        assert relay.closed[0] and relay.refused == 0
        if fail:
            # The consumer doesn't inherit the preparing task's ContextVars.
            with pytest.raises(GatewayError, match="uncertain"):
                await native.acquire(model._session_options(), owner=latest)
            assert not native._failures and relay.connections == 1
        else:
            assert relay.texts == [["old speech"], []]
            with bind_tts_reply(latest):
                assert PCM["one"] in await speak(model, "answer")
            assert relay.texts[1] == ["answer"]
        assert len(opened) == 1 and not native._lock.locked()


@pytest.mark.skipif(
    not hasattr(asyncio, "eager_task_factory"), reason="needs Python 3.12"
)
async def test_eager_refusal_does_not_leave_a_finished_preparation(monkeypatch) -> None:
    from speko_gateway.client import GatewayError

    relay = Relay(one_slot=True)
    async with model_on(relay) as model:
        native = model._native
        previous = await native.acquire(model._session_options())
        await previous.append_text("interrupted")
        previous.release()
        await until(lambda: not native._closing)

        async def refuse(options):
            raise GatewayError("capacity", code="concurrency_exhausted", retryable=True)

        monkeypatch.setattr(native, "_open", refuse)
        loop = asyncio.get_running_loop()
        factory = loop.get_task_factory()
        try:
            loop.set_task_factory(asyncio.eager_task_factory)
            model.prepare_replacement(lambda: True, owner=object())
        finally:
            loop.set_task_factory(factory)
        assert native._preparing is None and native._pending is None
        assert not native._failures and not native._lock.locked()


@pytest.mark.parametrize("value", [True, False, "true", 1])
async def test_only_a_shared_reply_lane_releases_speech_at_the_reply_boundary(value):
    relay = Relay(one_slot=True, release_after_reply=value)
    async with model_on(relay) as model:
        assert PCM["one"] in await speak(model)
        if value is True:
            await until(lambda: relay.closed == [True])
        assert PCM["two"] in await speak(model)
        assert relay.commits == 2
        assert relay.refused == 0
        if value is True:
            await until(lambda: relay.closed == [True, True])
            assert relay.connections == 2
            assert all(
                c[-1] == "session.close" and "input.cancel" not in c
                for c in relay.controls
            )
        else:
            assert relay.connections == 1
            assert relay.closed == [False]


async def test_barge_in_on_a_shared_lane_waits_for_actual_replacement_text():
    relay = Relay(one_slot=True, hold_first=True, release_after_reply=True)
    async with model_on(relay) as model:
        owner = object()
        await interrupt(model, relay, heard=True)
        model.prepare_replacement(lambda: True, owner=owner)
        await until(lambda: relay.closed[0])
        assert model._native._preparing is None
        assert relay.connections == 1 and relay.refused == 0
        assert relay.controls[0][-2:] == ["input.cancel", "session.close"]
        with bind_tts_reply(owner):
            assert PCM["two"] in await speak(model)
        await until(lambda: relay.closed[1])
        assert relay.connections == 2
