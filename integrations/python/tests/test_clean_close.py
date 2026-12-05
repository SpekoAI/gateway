"""A relay stream's own close: session.close, the relay's terminal frame, then
the socket, within the close bound (_clean_close.py)."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import aiohttp
from aiohttp import web

from speko_gateway import RelaySpeechClient
from speko_gateway._relay_continuation import ContinuingSpeechSession
from speko_gateway.client import SessionConfig

RATE = 16_000
SESSION = "00000000-0000-4000-8000-000000000000"


@dataclass
class Relay:
    """answer: on session.close, send a trailing final and speech.ended, then
    session.closed. final_only: the same without speech.ended. early: a delta
    right after session.ready, then as answer. drop: close the socket on
    session.close, with no session.closed. bad_type: a frame whose type is
    not a string, then session.closed. silent: never answer the close."""

    mode: str = "answer"
    # Controls received, in order, and whether the client closed the socket
    # after a session.close (True) or without one (False).
    controls: list[str] = field(default_factory=list)
    closed_after_close: list[bool] = field(default_factory=list)
    connections: int = 0
    # The last commit's id, which the trailing final answers.
    commit_id: str | None = None

    async def handle(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        self.connections += 1
        configure = json.loads((await ws.receive()).data)
        ready = {
            "type": "session.ready",
            "request_id": "req_clean_close",
            "route": {"provider": "fixture", "model": "fixture-model", "region": "r1"},
            "turn_events": True,
            "commit_ids": True,
        }
        if isinstance(configure.get("continuation"), dict):
            ready["continuation"] = True
        await ws.send_json(ready)
        if self.mode == "early":
            await ws.send_json({"type": "transcript.delta", "text": "early"})
        async for message in ws:
            if message.type is not aiohttp.WSMsgType.TEXT:
                continue
            frame = json.loads(message.data)
            control = frame["type"]
            self.controls.append(control)
            if control == "input.commit":
                self.commit_id = frame.get("commit_id")
            if control == "session.close" and self.mode == "drop":
                await ws.close()
                break
            if control == "session.close" and self.mode == "bad_type":
                await ws.send_json({"type": ["not", "a", "string"]})
                await ws.send_json(
                    {"type": "session.closed", "usage": {"duration_ms": 100}}
                )
            if control == "session.close" and self.mode in (
                "answer",
                "final_only",
                "early",
            ):
                await asyncio.sleep(0.05)
                final = {"type": "transcript.final", "text": "trailing words"}
                if self.commit_id is not None:
                    final["commit_id"] = self.commit_id
                await ws.send_json(final)
                if self.mode != "final_only":
                    await ws.send_json({"type": "speech.ended"})
                await ws.send_json(
                    {"type": "session.closed", "usage": {"duration_ms": 100}}
                )
        self.closed_after_close.append("session.close" in self.controls)
        return ws


@asynccontextmanager
async def relay(fake: Relay):
    app = web.Application()
    app.router.add_get("/v1/{kind}/stream", fake.handle)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        yield f"http://127.0.0.1:{runner.addresses[0][1]}"
    finally:
        await runner.cleanup()


def config(encoding: str = "pcm_s16le") -> SessionConfig:
    return SessionConfig(
        kind="stt",
        execution={
            "provider_route": "speko_relay",
            "credential_source": "managed",
            "relay_policy": "required",
        },
        request={"provider": "fixture", "model": "fixture-model", "language": "en"},
        media={"encoding": encoding, "sample_rate_hz": RATE, "channels": 1},
    )


def outcomes(caplog) -> list[tuple[str, str, int]]:
    return [
        (record.kind, record.outcome, record.close_wait_ms)
        for record in caplog.records
        if record.name == "speko_gateway.close"
    ]


async def close_on(
    fake: Relay, encoding: str, *, abandon: bool = False, close_timeout: float = 4.0
):
    async with relay(fake) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=SESSION,
            base_url=origin,
            close_timeout=close_timeout,
        )
        try:
            session = await client.open(config(encoding))
            await session.send_audio(b"\x00" * 3200)
            started = time.monotonic()
            if abandon:
                await session.abandon()
            else:
                await session.aclose()
            took = time.monotonic() - started
            # Let the fake see the socket's end.
            await asyncio.sleep(0.1)
        finally:
            await client.aclose()
    return session, took


async def test_an_ordinary_close_sends_session_close_and_reads_to_the_terminal_frame(
    caplog,
):
    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    for encoding in ("pcm_s16le", "opus"):
        caplog.clear()
        fake = Relay()
        session, took = await close_on(fake, encoding)
        assert isinstance(session, ContinuingSpeechSession) is (encoding == "pcm_s16le")
        assert fake.controls == ["session.close"], encoding
        assert fake.closed_after_close == [True], encoding
        # The trailing final and speech.ended were read and dropped, not raised.
        [(kind, outcome, _)] = outcomes(caplog)
        assert (kind, outcome) == ("stt", "closed"), encoding
        assert took < 2, encoding


async def test_a_relay_that_never_answers_is_abandoned_at_the_bound(caplog):
    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    for encoding in ("pcm_s16le", "opus"):
        caplog.clear()
        fake = Relay(mode="silent")
        _, took = await close_on(fake, encoding, close_timeout=0.3)
        assert fake.controls == ["session.close"], encoding
        [(_, outcome, wait_ms)] = outcomes(caplog)
        assert outcome == "abandoned", encoding
        assert 250 <= wait_ms and took < 2.5, (encoding, wait_ms, took)


async def test_abandon_sends_no_close_and_does_not_wait(caplog):
    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    for encoding in ("pcm_s16le", "opus"):
        caplog.clear()
        fake = Relay(mode="silent")
        _, took = await close_on(fake, encoding, abandon=True)
        assert fake.controls == [], encoding
        assert fake.closed_after_close == [False], encoding
        [(_, outcome, _)] = outcomes(caplog)
        assert outcome == "abandoned" and took < 1.5, encoding


async def test_a_caller_that_finished_owns_its_wait(caplog):
    # finish() sent session.close already: aclose neither sends it again nor
    # waits a second bound (native TTS keeps its own 2 s grace).
    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    fake = Relay(mode="silent")
    async with relay(fake) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture", session_id=SESSION, base_url=origin
        )
        try:
            session = await client.open(config("opus"))
            await session.finish()
            started = time.monotonic()
            await session.aclose()
            assert time.monotonic() - started < 1.5
            await asyncio.sleep(0.1)
        finally:
            await client.aclose()
    assert fake.controls == ["session.close"]
    [(_, outcome, _)] = outcomes(caplog)
    assert outcome == "abandoned"


async def test_a_close_under_a_running_reader_drops_the_trailing_frames(caplog):
    # A trailing transcript.final (and speech.ended) after session.close is
    # read and dropped, never handed to the consumer nor raised into it.
    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    for mode in ("answer", "final_only"):
        for encoding in ("pcm_s16le", "opus"):
            caplog.clear()
            fake = Relay(mode=mode)
            events: list[str] = []
            async with relay(fake) as origin:
                client = RelaySpeechClient(
                    api_key="sk_speko_agent_fixture",
                    session_id=SESSION,
                    base_url=origin,
                )
                try:
                    session = await client.open(config(encoding))

                    async def read(session=session, events=events) -> None:
                        async for event in session.events():
                            events.append(event.type)

                    reader = asyncio.create_task(read())
                    # A commit the dropped trailing final answers: no
                    # synthetic commit failure after the close either.
                    await session.send_audio(b"\x00" * 3200)
                    await session.commit_audio()
                    await asyncio.sleep(0.05)
                    await session.aclose()
                    await asyncio.wait_for(reader, 2)
                finally:
                    await client.aclose()
            case = (mode, encoding)
            assert fake.controls == ["input.commit", "session.close"], case
            # The commit carried an id, so it was pending when the close began.
            assert fake.commit_id is not None, case
            assert "transcript.final" not in events, (case, events)
            assert "speech.ended" not in events, (case, events)
            assert "session.closed" in events, (case, events)
            assert [outcome for _, outcome, _ in outcomes(caplog)] == ["closed"], case


async def test_a_consumer_that_stops_at_session_closed_still_closes_the_socket(
    caplog,
):
    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    for encoding in ("pcm_s16le", "opus"):
        caplog.clear()
        # No speech.ended: a continuing stream has no turn events.
        fake = Relay(mode="final_only")
        async with relay(fake) as origin:
            client = RelaySpeechClient(
                api_key="sk_speko_agent_fixture", session_id=SESSION, base_url=origin
            )
            try:
                session = await client.open(config(encoding))
                await session.finish()
                events = session.events()
                async for event in events:
                    if event.type == "session.closed":
                        break
                await events.aclose()
                await asyncio.sleep(0.2)
                assert fake.closed_after_close == [True], encoding
            finally:
                await client.aclose()
        [(_, outcome, _)] = outcomes(caplog)
        assert outcome == "closed", encoding


async def test_a_consumer_that_closes_inside_its_loop_is_not_kept_waiting(caplog):
    # The reader is held at its yield: the close reads to the terminal frame
    # itself instead of waiting the bound for that same consumer.
    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    for encoding in ("pcm_s16le", "opus"):
        caplog.clear()
        fake = Relay(mode="early")
        async with relay(fake) as origin:
            client = RelaySpeechClient(
                api_key="sk_speko_agent_fixture",
                session_id=SESSION,
                base_url=origin,
                close_timeout=3,
            )
            try:
                session = await client.open(config(encoding))
                took = None

                async def read(session=session) -> float | None:
                    async for _ in session.events():
                        started = time.monotonic()
                        await session.aclose()
                        return time.monotonic() - started
                    return None

                took = await asyncio.wait_for(read(), 4)
            finally:
                await client.aclose()
        assert took is not None and took < 1.5, (encoding, took)
        assert fake.controls == ["session.close"], encoding
        assert [outcome for _, outcome, _ in outcomes(caplog)] == ["closed"], encoding


async def test_a_cancelled_close_still_closes_the_socket(caplog):
    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    for encoding in ("pcm_s16le", "opus"):
        caplog.clear()
        fake = Relay(mode="silent")
        async with relay(fake) as origin:
            client = RelaySpeechClient(
                api_key="sk_speko_agent_fixture",
                session_id=SESSION,
                base_url=origin,
                close_timeout=3,
            )
            try:
                session = await client.open(config(encoding))
                closing = asyncio.create_task(session.aclose())
                await asyncio.sleep(0.2)
                closing.cancel()
                await asyncio.gather(closing, return_exceptions=True)
                await asyncio.sleep(0.3)
                assert fake.closed_after_close == [True], encoding
            finally:
                await client.aclose()
        [(_, outcome, _)] = outcomes(caplog)
        assert outcome == "abandoned", encoding


async def test_abandon_cuts_a_clean_close_short(caplog):
    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    for encoding in ("pcm_s16le", "opus"):
        caplog.clear()
        fake = Relay(mode="silent")
        async with relay(fake) as origin:
            client = RelaySpeechClient(
                api_key="sk_speko_agent_fixture",
                session_id=SESSION,
                base_url=origin,
                close_timeout=3,
            )
            try:
                session = await client.open(config(encoding))
                closing = asyncio.create_task(session.aclose())
                await asyncio.sleep(0.2)
                started = time.monotonic()
                await session.abandon()
                assert time.monotonic() - started < 1.5, encoding
                await asyncio.wait_for(closing, 1.5)
            finally:
                await client.aclose()
        assert fake.controls == ["session.close"], encoding
        [(_, outcome, _)] = outcomes(caplog)
        assert outcome == "abandoned", encoding


async def test_a_socket_dropped_during_our_close_does_not_reconnect():
    fake = Relay(mode="drop")
    async with relay(fake) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture", session_id=SESSION, base_url=origin
        )
        try:
            session = await client.open(config(), auto_reconnect=True)
            assert isinstance(session, ContinuingSpeechSession)
            await session.send_audio(b"\x00" * 3200)

            async def read(session=session) -> None:
                async for _ in session.events():
                    pass

            reader = asyncio.create_task(read())
            await asyncio.sleep(0.05)
            await session.send_audio(b"\x00" * 3200)
            await session.aclose()
            await asyncio.wait_for(reader, 2)
            await asyncio.sleep(0.2)
        finally:
            await client.aclose()
    assert fake.connections == 1


async def test_a_malformed_trailing_frame_does_not_stop_the_close(caplog):
    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    for encoding in ("pcm_s16le", "opus"):
        caplog.clear()
        fake = Relay(mode="bad_type")
        _, took = await close_on(fake, encoding)
        assert fake.closed_after_close == [True], encoding
        [(_, outcome, _)] = outcomes(caplog)
        assert outcome == "closed" and took < 2, encoding


def test_a_close_during_a_replay_is_logged_with_its_reason(caplog):
    from speko_gateway._clean_close import log_close

    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    log_close(
        {"route": {"provider": "p"}}, "stt", time.monotonic(), "abandoned", "replay"
    )
    [record] = [r for r in caplog.records if r.name == "speko_gateway.close"]
    assert record.reason == "replay"
    assert record.getMessage().endswith("outcome=abandoned reason=replay")


async def test_the_close_bound_must_be_positive():
    try:
        RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=SESSION,
            base_url="http://127.0.0.1:1",
            close_timeout=0,
        )
    except ValueError:
        return
    raise AssertionError("a zero close bound was accepted")
