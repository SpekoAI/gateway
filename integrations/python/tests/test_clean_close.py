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
    session.closed. silent: never answer the close."""

    mode: str = "answer"
    # Controls received, in order, and whether the client closed the socket
    # after a session.close (True) or without one (False).
    controls: list[str] = field(default_factory=list)
    closed_after_close: list[bool] = field(default_factory=list)

    async def handle(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        configure = json.loads((await ws.receive()).data)
        ready = {
            "type": "session.ready",
            "request_id": "req_clean_close",
            "route": {"provider": "fixture", "model": "fixture-model", "region": "r1"},
            "turn_events": True,
        }
        if isinstance(configure.get("continuation"), dict):
            ready["continuation"] = True
        await ws.send_json(ready)
        async for message in ws:
            if message.type is not aiohttp.WSMsgType.TEXT:
                continue
            control = json.loads(message.data)["type"]
            self.controls.append(control)
            if control == "session.close" and self.mode in ("answer", "final_only"):
                await asyncio.sleep(0.05)
                await ws.send_json(
                    {"type": "transcript.final", "text": "trailing words"}
                )
                if self.mode == "answer":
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


async def test_a_close_under_a_running_reader_waits_for_its_terminal_frame(caplog):
    caplog.set_level(logging.INFO, logger="speko_gateway.close")
    for encoding in ("pcm_s16le", "opus"):
        caplog.clear()
        fake = Relay(mode="final_only")
        events: list[str] = []
        async with relay(fake) as origin:
            client = RelaySpeechClient(
                api_key="sk_speko_agent_fixture", session_id=SESSION, base_url=origin
            )
            try:
                session = await client.open(config(encoding))

                async def read(session=session, events=events) -> None:
                    async for event in session.events():
                        events.append(event.type)

                reader = asyncio.create_task(read())
                await asyncio.sleep(0.05)
                await session.aclose()
                await asyncio.wait_for(reader, 2)
            finally:
                await client.aclose()
        assert fake.controls == ["session.close"], encoding
        assert "session.closed" in events, encoding
        assert [outcome for _, outcome, _ in outcomes(caplog)] == ["closed"], encoding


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
