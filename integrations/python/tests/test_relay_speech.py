from __future__ import annotations

import asyncio
import json
import logging
import uuid
from contextlib import asynccontextmanager
from types import SimpleNamespace

import aiohttp
import pytest
from aiohttp import web

from speko_gateway import GatewayError, RelaySpeechClient
from speko_gateway._livekit_bridge import LiveKitSTTBridge, LiveKitTTSBridge
from speko_gateway.client import SessionConfig


@asynccontextmanager
async def server(handler):
    app = web.Application()
    app.router.add_get("/v1/{kind}/stream", handler)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        yield f"http://127.0.0.1:{runner.addresses[0][1]}"
    finally:
        await runner.cleanup()


def config(kind="stt"):
    return SessionConfig(
        kind=kind,
        execution={
            "provider_route": "speko_relay",
            "credential_source": "managed",
            "relay_policy": "required",
        },
        request={"provider": "fixture", "model": "fixture-model", "language": "en"},
        media={"encoding": "pcm_s16le", "sample_rate_hz": 16000, "channels": 1},
    )


async def ready(ws, **extra):
    await ws.send_json(
        {
            "type": "session.ready",
            "request_id": "request-fixture",
            **extra,
            "route": {
                "provider": "fixture",
                "model": "fixture-model",
                "region": "fixture-region",
            },
        }
    )


@pytest.mark.parametrize(
    ("kind", "hint"),
    [("tts", True), ("stt", True), ("tts", "true"), ("tts", 1), ("tts", False)],
)
async def test_only_an_explicit_synthesis_ready_hint_can_schedule_recognition(
    kind, hint
):
    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        assert (await ws.receive_json())["type"] == "session.configure"
        await ready(ws, prepare_recognition=hint)
        await ws.send_json({"type": "session.closed", "usage": {"duration_ms": 20}})
        await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        try:
            stream = await client.open(config(kind))
            assert ("prepare_recognition" in stream.metadata) is (
                kind == "tts" and hint is True
            )
            await stream.aclose()
        finally:
            await client.aclose()


@pytest.mark.parametrize("kind", ["stt", "tts"])
async def test_native_speech_drives_the_actual_framework_bridge(kind):
    seen, controls, audio = [], [], []
    pcm = b"\xff\x0f" * 16000

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        seen.append((request.headers.copy(), await ws.receive_json()))
        await ready(ws)
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                audio.append(message.data)
                continue
            value = json.loads(message.data)
            controls.append(value)
            if value["type"] == "input.commit":
                if kind == "stt":
                    await ws.send_json(
                        {
                            "type": "transcript.final",
                            "text": "synthetic",
                            "segments": [
                                {"start_ms": 5, "end_ms": 1005, "text": "synthetic"}
                            ],
                        }
                    )
                else:
                    await ws.send_json({"type": "utterance.started", "sequence": 1})
                    await ws.send_bytes(pcm)
                    await ws.send_json({"type": "utterance.done", "sequence": 1})
                await ws.send_json(
                    {"type": "usage.updated", "usage": {"duration_ms": 1000}}
                )
            if value["type"] == "session.close":
                await ws.send_json(
                    {"type": "session.closed", "usage": {"duration_ms": 1000}}
                )
                await ws.close()
        return ws

    session_id = str(uuid.uuid4())
    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture", session_id=session_id, base_url=origin
        )
        try:
            if kind == "stt":
                bridge = LiveKitSTTBridge(
                    client,
                    provider="fixture",
                    model="fixture-model",
                    credential_source="managed",
                )
                stream = await bridge.start(
                    SimpleNamespace(sample_rate=16000, num_channels=1)
                )
                await stream.push_frame(SimpleNamespace(data=pcm))
                await stream.flush()
            else:
                bridge = LiveKitTTSBridge(
                    client,
                    provider="fixture",
                    model="fixture-model",
                    credential_source="managed",
                )
                stream = await bridge.start()
                await stream.append_text("synthetic")
                await stream.commit()
            await stream.finish()
            events = [event async for event in stream.events()]
            if kind == "stt":
                assert audio == [pcm]
                assert [
                    (event.text, event.start_time, event.end_time) for event in events
                ] == [("synthetic", 0.005, 1.005)]
            else:
                assert [event.type for event in events] == [
                    "audio.started",
                    "audio.frame",
                    "audio.done",
                ]
                assert b"".join(event.audio or b"" for event in events) == pcm
                assert controls[0] == {"type": "input.append", "text": "synthetic"}
            assert stream.session_id == session_id
        finally:
            await client.aclose()
    headers, configured = seen[0]
    assert headers["Authorization"] == "Bearer sk_speko_agent_fixture"
    assert headers["Speko-Client-Session-ID"] == session_id
    assert uuid.UUID(headers["Idempotency-Key"]).version == 4
    assert configured["type"] == "session.configure"
    assert configured["routing"] == {
        "mode": "explicit",
        "provider": "fixture",
        "model": "fixture-model",
    }
    assert configured["language"] == "en"
    assert configured["audio"]["encoding"] == "pcm_s16le"
    if kind == "tts":
        assert configured["voice"] == ""
    assert controls[-1] == {"type": "session.close"}


async def test_tts_cancel_is_native_and_cannot_reset_the_session_text_limit():
    controls = []

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ready(ws)
        async for message in ws:
            value = json.loads(message.data)
            controls.append(value)
            if value["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        try:
            cfg = config("tts")
            cfg.request["max_input_characters"] = 3
            stream = await client.open(cfg, idempotency_key="owned-cancel-fixture")
            await stream.append_text("ab")
            await stream.cancel()
            with pytest.raises(GatewayError, match="input limit"):
                await stream.append_text("cd")
            await stream.append_text("c")
            await stream.finish()
            await stream.finish()
            assert [event.type async for event in stream.events()] == [
                "usage.reported",
                "session.closed",
            ]
        finally:
            await client.aclose()
    assert controls == [
        {"type": "input.append", "text": "ab"},
        {"type": "input.cancel"},
        {"type": "input.append", "text": "c"},
        {"type": "session.close"},
    ]


@pytest.mark.parametrize("speed", [None, 1.25])
async def test_native_palabra_speech_names_its_fixed_model_and_keeps_speed(speed):
    seen = []
    route = {"provider": "palabra", "model": "auto"}

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        seen.append(await ws.receive_json())
        await ws.send_json({"type": "session.ready", "request_id": "request-fixture", "route": route})
        async for message in ws:
            if json.loads(message.data)["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin
        )
        try:
            cfg = config("tts")
            cfg.request.update(route)
            if speed is not None:
                cfg.request["tts"] = {"provider_options": {"palabra": {"speed": speed}}}
            stream = await client.open(cfg)
            await stream.finish()
        finally:
            await client.aclose()
    assert len(seen) == 1
    assert seen[0]["routing"] == {"mode": "explicit", **route}
    assert seen[0].get("options") == (
        None if speed is None else {"provider_options": {"palabra": {"speed": speed}}}
    )


async def test_native_speech_refuses_byok_or_auto_routes_before_network_io():
    seen = []

    async def handle(request):
        seen.append(request.path)
        return web.Response(status=500)

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        try:
            cfg = config()
            cfg.execution["credential_source"] = "byok"
            with pytest.raises(ValueError, match="managed"):
                await client.open(cfg)
            cfg = config()
            cfg.request["provider"] = "auto"
            with pytest.raises(ValueError, match="concrete"):
                await client.open(cfg)
            for kind, provider in [("stt", "palabra"), ("tts", "fixture")]:
                cfg = config(kind)
                cfg.request.update(provider=provider, model="auto")
                with pytest.raises(ValueError, match="concrete"):
                    await client.open(cfg)
            cfg = config()
            cfg.request["client_session_id"] = str(uuid.uuid4())
            with pytest.raises(ValueError, match="another platform session"):
                await client.open(cfg)
        finally:
            await client.aclose()
    assert seen == []


async def test_pipecat_stt_interrupt_closes_the_live_native_socket_without_tts_cancel():
    pytest.importorskip("pipecat")
    from unittest.mock import AsyncMock

    from speko_gateway.pipecat import SpekoSTTService

    received = asyncio.Event()
    closed = asyncio.Event()
    controls = []

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ready(ws)
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                received.set()
            else:
                controls.append(json.loads(message.data))
        closed.set()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        service = SpekoSTTService(
            client,
            provider="fixture",
            model="fixture-model",
            credential_source="managed",
            sample_rate=16000,
        )
        service._sample_rate = 16000
        service.push_error = AsyncMock()
        try:
            await service._connect()
            assert [event async for event in service.run_stt(b"\xff\x0f" * 160)] == [
                None
            ]
            await asyncio.wait_for(received.wait(), 2)
            task = service._receive_task
            await service._finish(graceful=False)
            await asyncio.wait_for(closed.wait(), 2)
            assert service._session is None
            assert task.done()
            assert controls == []
            service.push_error.assert_not_awaited()
        finally:
            await service._finish(graceful=False)
            await client.aclose()


async def test_parallel_session_clients_keep_credentials_private_and_report_only_terminal_usage(
    monkeypatch,
):
    seen = []
    monkeypatch.setenv("SPEKO_API_KEY", "sk_speko_global_must_not_be_used")

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        seen.append(
            (
                request.headers["Authorization"],
                request.headers["Speko-Client-Session-ID"],
            )
        )
        await ws.receive_json()
        await ready(ws)
        await ws.send_json({"type": "usage.updated", "usage": {"duration_ms": 1000}})
        await ws.send_json({"type": "session.closed", "usage": {"duration_ms": 2000}})
        await ws.close()
        return ws

    sessions = [str(uuid.uuid4()), str(uuid.uuid4())]
    async with server(handle) as origin:

        async def run(index):
            client = RelaySpeechClient(
                api_key=f"sk_speko_agent_{index}",
                session_id=sessions[index],
                base_url=origin,
            )
            try:
                stream = await client.open(config())
                assert "sk_speko_" not in repr(stream.metadata)
                events = [event async for event in stream.events()]
                assert [event.type for event in events] == [
                    "usage.progress",
                    "usage.reported",
                    "session.closed",
                ]
                assert events[1].data == {"duration_ms": 2000}
            finally:
                await client.aclose()

        await asyncio.gather(run(0), run(1))
    assert sorted(seen) == [
        (f"Bearer sk_speko_agent_{i}", sessions[i]) for i in range(2)
    ]


@pytest.mark.parametrize(
    "phase", ["admission", "stream", "missing-terminal", "missing-usage", "malformed"]
)
async def test_native_refusals_and_lost_terminal_usage_do_not_retry_or_leak_content(
    phase,
):
    seen = []

    async def handle(request):
        seen.append(1)
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        if phase != "admission":
            await ready(ws)
        if phase in {"admission", "stream"}:
            await ws.send_json(
                {
                    "type": "error",
                    "error": {
                        "code": "unauthorized",
                        "retryable": False,
                        "message": "private transcript and sk_speko_agent_secret",
                    },
                }
            )
        elif phase == "malformed":
            await ws.send_str("private transcript malformed")
        elif phase == "missing-usage":
            await ws.send_json({"type": "session.closed"})
        await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        try:
            with pytest.raises(GatewayError) as failure:
                stream = await client.open(config(), auto_reconnect=False)
                async for _ in stream.events():
                    pass
            assert not failure.value.retryable
            assert "private" not in str(failure.value)
            assert "sk_speko" not in str(failure.value)
        finally:
            await client.aclose()
    assert seen == [1]


@pytest.mark.parametrize(
    "refusal",
    [
        "handshake-402",
        "frame-invalid-request",
        "frame-names-continuation",
        "proxy-502",
        "proxy-200",
    ],
)
async def test_a_refused_open_raises_the_same_error_both_ways(refusal):
    # A refused first open raises the relay's own error, unchanged, after one
    # dial, whatever auto_reconnect says: no fallback, no second attempt.
    dials = []

    def envelope(code, message):
        return {
            "error": {
                "code": code,
                "message": message,
                "hint": "owned remediation",
                "retryable": False,
                "request_id": f"refused-{len(dials)}",
            }
        }

    async def handle(request):
        dials.append(1)
        if refusal == "proxy-502":
            return web.Response(status=502, text="bad gateway")
        if refusal == "proxy-200":
            # A proxy that answers without upgrading the socket.
            return web.Response(status=200, text="ok")
        if refusal == "handshake-402":
            return web.json_response(envelope("insufficient_credit", "private"), status=402)
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        message = (
            'json: unknown field "continuation"'
            if refusal == "frame-names-continuation"
            else "the session.configure frame is invalid: language"
        )
        await ws.send_json({"type": "error", **envelope("invalid_request", message)})
        await ws.close()
        return ws

    seen = {}
    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        try:
            for auto_reconnect in (False, True):
                dials.clear()
                with pytest.raises(GatewayError) as failure:
                    await client.open(config(), auto_reconnect=auto_reconnect)
                assert dials == [1]
                error = failure.value
                assert not error.retryable
                seen[auto_reconnect] = (
                    str(error),
                    error.code,
                    error.status,
                    error.request_id,
                    error.source,
                )
        finally:
            await client.aclose()
    assert seen[True] == seen[False]
    expected = {
        "handshake-402": ("insufficient_credit", 402, "refused-1"),
        "frame-invalid-request": ("invalid_request", None, "refused-1"),
        "frame-names-continuation": ("invalid_request", None, "refused-1"),
        "proxy-502": ("http_502", 502, ""),
        "proxy-200": ("http_200", 200, ""),
    }[refusal]
    assert seen[True][1:4] == expected


def test_open_docstring_covers_what_continuation_costs_and_promises():
    doc = " ".join(RelaySpeechClient.open.__doc__.split())
    for fact in (
        "Not passed",
        "fails the stream",
        "billed again",
        "session.gap",
        "covered_ms",
        "Deepgram Listen",
        "mono PCM",
        "auto_reconnect=False",
        "old default",
    ):
        assert fact in doc, fact
    # An older client's explicit auto_reconnect=True sends the same bytes.
    assert "older client" not in doc


async def test_redirect_is_refused_before_a_second_request():
    seen = []

    async def handle(request):
        seen.append(request.path)
        raise web.HTTPFound("/v1/tts/stream")

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        try:
            with pytest.raises(GatewayError, match="redirects"):
                await client.open(config())
        finally:
            await client.aclose()
    assert seen == ["/v1/stt/stream"]


async def test_setup_timeout_closes_the_socket_without_sending_audio():
    closed = asyncio.Event()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        async for _ in ws:
            pytest.fail("Audio cannot be sent before admission")
        closed.set()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
            setup_timeout=0.05,
        )
        try:
            with pytest.raises(GatewayError, match="connection failed"):
                await client.open(config())
            await asyncio.wait_for(closed.wait(), 2)
        finally:
            await client.aclose()


@pytest.mark.parametrize("kind", ["stt", "tts"])
async def test_actual_pipecat_services_use_native_speech_admission_and_audio(kind):
    pytest.importorskip("pipecat")
    from unittest.mock import AsyncMock

    from pipecat.frames.frames import TTSAudioRawFrame

    from speko_gateway.pipecat import SpekoSTTService, SpekoTTSService

    pcm = b"\xff\x0f" * 160
    received, controls = [], []

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        configured = await ws.receive_json()
        assert configured["routing"]["provider"] == "fixture"
        await ready(ws)
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                received.append(message.data)
                continue
            value = json.loads(message.data)
            controls.append(value)
            if value["type"] == "input.commit":
                if kind == "stt":
                    await ws.send_json(
                        {"type": "transcript.final", "text": "synthetic"}
                    )
                else:
                    await ws.send_json({"type": "utterance.started", "sequence": 1})
                    await ws.send_bytes(pcm)
                    await ws.send_json({"type": "utterance.done", "sequence": 1})
            if value["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        if kind == "stt":
            service = SpekoSTTService(
                client,
                provider="fixture",
                model="fixture-model",
                credential_source="managed",
                sample_rate=16000,
            )
            service._sample_rate = 16000
            delivered = asyncio.Event()
            frames = []

            async def capture(frame):
                frames.append(frame)
                delivered.set()

            service.push_frame = AsyncMock(side_effect=capture)
            service.push_error = AsyncMock()
            try:
                await service._connect()
                assert [item async for item in service.run_stt(pcm)] == [None]
                await service._commit_audio()
                await asyncio.wait_for(delivered.wait(), 2)
                assert frames[0].text == "synthetic"
                assert received == [pcm]
                await service._finish(graceful=True)
                service.push_error.assert_not_awaited()
            finally:
                await service._finish(graceful=False)
                await client.aclose()
        else:
            service = SpekoTTSService(
                client,
                provider="fixture",
                model="fixture-model",
                credential_source="managed",
                sample_rate=24000,
            )
            service._sample_rate = 24000
            service.push_error = AsyncMock()
            context_id = "native-relay-turn"
            try:
                await service._ensure_ready()
                await service.create_audio_context(context_id)
                assert [
                    item async for item in service.run_tts("synthetic", context_id)
                ] == [None]
                state = service._contexts[context_id]
                frame = await asyncio.wait_for(
                    service._audio_contexts[context_id].get(), 2
                )
                assert isinstance(frame, TTSAudioRawFrame)
                assert frame.audio == pcm
                await service.flush_audio(context_id)
                await asyncio.wait_for(state.task, 2)
                service.push_error.assert_not_awaited()
            finally:
                await service._finish_all(interrupted=True)
                await client.aclose()
    assert controls[-1] == {"type": "session.close"}


async def test_a_pipecat_tts_interrupt_aborts_its_stream_without_a_close_wait():
    # The plain session's aclose() now waits for the relay's terminal frame;
    # an interrupted utterance must not: it is abandoned, with no
    # session.close, and its reader stops at once.
    pytest.importorskip("pipecat")
    from unittest.mock import AsyncMock

    from speko_gateway.pipecat import SpekoTTSService

    pcm = b"\xff\x0f" * 160
    controls = []

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ready(ws)
        async for message in ws:
            if message.type is not aiohttp.WSMsgType.TEXT:
                continue
            value = json.loads(message.data)
            controls.append(value["type"])
            if value["type"] == "input.commit":
                await ws.send_json({"type": "utterance.started", "sequence": 1})
                await ws.send_bytes(pcm)
            # Never answers session.close.
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        service = SpekoTTSService(
            client,
            provider="fixture",
            model="fixture-model",
            credential_source="managed",
            sample_rate=24000,
        )
        service._sample_rate = 24000
        service.push_error = AsyncMock()
        context_id = "interrupted-turn"
        try:
            await service._ensure_ready()
            await service.create_audio_context(context_id)
            assert [
                item async for item in service.run_tts("synthetic", context_id)
            ] == [None]
            state = service._contexts[context_id]
            await asyncio.wait_for(service._audio_contexts[context_id].get(), 2)
            started = asyncio.get_running_loop().time()
            await service.on_audio_context_interrupted(context_id)
            assert asyncio.get_running_loop().time() - started < 1.5
            assert state.task is None or state.task.done()
            assert "session.close" not in controls
        finally:
            await service._finish_all(interrupted=True)
            await client.aclose()


@pytest.mark.parametrize("commit_ids", [True, False])
async def test_plain_stt_session_matches_a_commits_answer_by_the_id_it_sent(commit_ids, caplog):
    caplog.set_level(logging.INFO, logger="speko_gateway.relay_speech")
    controls = []

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json({
            "type": "session.ready", "request_id": "request-fixture", "commit_ids": commit_ids,
            "route": {"provider": "fixture", "model": "fixture-model", "region": "fixture-region"},
        })
        async for message in ws:
            control = json.loads(message.data)
            controls.append(control)
            if control["type"] == "input.commit":
                # A final the provider sent on its own, one with an id this session never sent, then the answer.
                await ws.send_json({"type": "transcript.final", "text": "own"})
                await ws.send_json({"type": "transcript.final", "text": "foreign", "commit_id": "other"})
                answer = {"commit_id": control["commit_id"]} if "commit_id" in control else {}
                await ws.send_json({"type": "transcript.final", "text": "answer", **answer})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        try:
            session = await client.open(config(), auto_reconnect=False)
            await session.commit_audio()
            await session.finish()
            finals = [event.data async for event in session.events() if event.type == "transcript.final"]
        finally:
            await client.aclose()
    commit = {"type": "input.commit", "commit_id": "speko-c1"} if commit_ids else {"type": "input.commit"}
    assert controls == [commit, {"type": "session.close"}]
    answered = {"commit_id": "speko-c1"} if commit_ids else {}
    assert finals == [{"text": "own"}, {"text": "foreign"}, {"text": "answer", **answered}]
    logged = [record.getMessage().split(" ms")[0].rstrip("0123456789") for record in caplog.records]
    assert logged == ["relay speech final ", "relay speech closed "][0 if commit_ids else 1 :]


async def test_turn_events_are_asked_for_and_pass_only_when_granted():
    configures = []

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        configures.append(await ws.receive_json())
        await ws.send_json({
            "type": "session.ready", "request_id": "request-fixture", "commit_ids": True, "turn_events": True,
            "route": {"provider": "fixture", "model": "fixture-model", "region": "fixture-region"},
        })
        async for message in ws:
            control = json.loads(message.data)
            if control["type"] == "session.close":
                await ws.send_json({"type": "speech.ended", "audio_end_ms": 400, "received_ms": 500})
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    cfg = config()
    cfg = SessionConfig(kind=cfg.kind, execution=cfg.execution, request={**cfg.request, "turn_events": True}, media=cfg.media)
    async with server(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        try:
            with pytest.raises(ValueError, match="turn_events needs auto_reconnect=False"):
                await client.open(cfg, auto_reconnect=True)
            session = await client.open(cfg, auto_reconnect=False)
            assert session.metadata["turn_events"] is True
            await session.finish()
            events = [event async for event in session.events()]
        finally:
            await client.aclose()
    assert configures[0]["turn_events"] is True
    assert [(event.type, event.data) for event in events if event.type == "speech.ended"] == [
        ("speech.ended", {"audio_end_ms": 400, "received_ms": 500})
    ]


@pytest.mark.parametrize("offered", [True, False])
async def test_turn_silence_update_is_sent_only_when_session_ready_offers_it(offered):
    controls = []

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        ready_frame = {
            "type": "session.ready", "request_id": "request-fixture",
            "route": {"provider": "fixture", "model": "fixture-model", "region": "fixture-region"},
        }
        if offered:
            ready_frame["turn_silence_updates"] = True
        await ws.send_json(ready_frame)
        async for message in ws:
            control = json.loads(message.data)
            controls.append(control)
            if control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        try:
            session = await client.open(config(), auto_reconnect=False)
            assert session.metadata["turn_silence_updates"] is offered
            assert await session.update_turn_silence(1300, 3600) is offered
            await session.finish()
            [event async for event in session.events()]
        finally:
            await client.aclose()
    updates = [control for control in controls if control["type"] == "session.update"]
    # Not offered: nothing reaches the relay, and the stream ends as usual.
    assert updates == ([{"type": "session.update", "turn_silence": {"min_ms": 1300, "max_ms": 3600}}] if offered else [])


async def test_turn_silence_update_after_the_relays_terminal_frame_is_not_sent():
    controls = []

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json({
            "type": "session.ready", "request_id": "request-fixture", "turn_silence_updates": True,
            "route": {"provider": "fixture", "model": "fixture-model", "region": "fixture-region"},
        })
        # The relay ends the stream on its own.
        await ws.send_json({"type": "session.closed", "usage": {}})
        async for message in ws:
            controls.append(json.loads(message.data))
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        try:
            session = await client.open(config(), auto_reconnect=False)
            [event async for event in session.events()]
            assert await session.update_turn_silence(1300, 3600) is False
            await session.aclose()
        finally:
            await client.aclose()
    assert [control for control in controls if control["type"] == "session.update"] == []


@pytest.mark.parametrize("case", ["matched", "wrong", "identified", "retryable", "tts"])
async def test_cancelled_stt_open_requires_matching_evidence(case):
    import hashlib

    key = f"voice-open-v1:{uuid.uuid4()}"
    seen = []

    async def handle(request):
        seen.append(request.headers["Idempotency-Key"])
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        error = {
            "code": "request_timeout",
            "retryable": case == "retryable",
            "admission_cancelled_sha256": hashlib.sha256(key.encode()).hexdigest(),
        }
        if case == "identified":
            error["request_id"] = "req"
        if case == "wrong":
            error["admission_cancelled_sha256"] = "0" * 64
        await ws.send_json({"type": "error", "error": error})
        await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        try:
            with pytest.raises(GatewayError) as caught:
                await client.open(
                    config("tts" if case == "tts" else "stt"),
                    idempotency_key=key,
                    auto_reconnect=False,
                )
            assert caught.value.admission_cancelled is (case == "matched")
            assert not caught.value.retryable
        finally:
            await client.aclose()
    assert seen == [key]


@pytest.mark.parametrize("path", ["slot", "ordinary", "older", "twice", "unknown", "error"])
async def test_tts_admission_is_one_optional_hint_before_the_configure_reply(path):
    seen = []
    keys = []

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        keys.append(request.headers["Idempotency-Key"])
        await ws.receive_json()
        if path != "older":
            hint = {"type": "session.admission", "path": path if path in ("slot", "unknown") else "ordinary"}
            await ws.send_json(hint)
            if path == "twice":
                await ws.send_json(hint)
        if path == "error":
            await ws.send_json({"type": "error", "error": {"code": "request_timeout"}})
        elif path not in ("twice", "unknown"):
            await ready(ws)
        await ws.receive()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin
        )
        try:
            opening = client.open(
                config("tts"), on_tts_admission=seen.append, on_open_reply=lambda: seen.append("reply")
            )
            if path in ("twice", "unknown", "error"):
                with pytest.raises(GatewayError) as failed:
                    await opening
                if path == "error":
                    assert failed.value.code == "request_timeout"
                assert seen == (["reply"] if path == "unknown" else ["ordinary", "reply"])
            else:
                stream = await opening
                assert stream.metadata["request_id"] == "request-fixture"
                assert seen == (["reply"] if path == "older" else [path, "reply"])
                await stream.abandon()
            assert len(keys) == 1 and keys[0].startswith("voice-tts-v1:")
        finally:
            await client.aclose()


@pytest.mark.parametrize("echo", [True, False])
@pytest.mark.parametrize(("opt_in", "quiet"), [(False, False), (True, False), (True, True)])
async def test_nova_commit_coverage_id_is_local_to_plain_opt_in(echo, opt_in, quiet):
    controls = []
    cfg = config()
    cfg.request.update(provider="deepgram", model="nova-3")

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        configure = await ws.receive_json()
        assert configure == {
            "type": "session.configure",
            "routing": {"mode": "explicit", "provider": "deepgram", "model": "nova-3"},
            "audio": cfg.media, "language": "en",
        }
        await ws.send_json({
            "type": "session.ready", "request_id": "request-fixture", "commit_ids": echo,
            "route": {"provider": "deepgram", "model": "nova-3", "region": "fixture-region"},
        })
        for _ in range(3):
            control = await ws.receive_json()
            controls.append(control)
            if opt_in and echo:
                await ws.send_json({"type": "transcript.final", "text": "first", "interim": True})
            answer = {"commit_id": control["commit_id"]} if echo else {}
            await ws.send_json({"type": "transcript.final", "text": "last", **answer})
        assert await ws.receive_json() == {"type": "session.close"}
        await ws.send_json({"type": "session.closed", "usage": {}})
        await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        try:
            session = await client.open(
                cfg, auto_reconnect=False, nova_commit_coverage=opt_in, nova_quiet_coverage=quiet
            )
            assert session.nova_quiet_coverage is (quiet and echo)
            await session.commit_audio()
            session.use_timed_nova()  # An existing sequence cannot opt in.
            await session.commit_quiet_audio()
            await session.commit_audio()
            await session.finish()
            finals = [e.data async for e in session.events() if e.type == "transcript.final"]
        finally:
            await client.aclose()
    prefix = "voice-nova-v1:" if opt_in else "speko-c"
    prefixes = (prefix, "voice-nova-q128-v1:" if quiet else prefix, prefix)
    ids = [{"commit_id": f"{p}{i}"} if echo else {} for i, p in enumerate(prefixes, 1)]
    assert controls == [{"type": "input.commit", **key} for key in ids]
    assert [f for f in finals if not f.get("interim")] == [{"text": "last", **key} for key in ids]
    assert [f["text"] for f in finals if f.get("interim")] == (["first"] * 3 if opt_in and echo else [])


@pytest.mark.parametrize("violation", ["partial", "repeated", "pending", "wrong_rate"])
async def test_timed_nova_requires_an_exact_acknowledged_clock(violation):
    cfg = config()
    cfg.request.update(provider="deepgram", model="nova-3")
    if violation == "wrong_rate":
        cfg.media["sample_rate_hz"] = 8000
    controls = []

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json({
            "type": "session.ready", "request_id": "request-fixture", "commit_ids": True,
            "route": {"provider": "deepgram", "model": "nova-3", "region": "fixture-region"},
        })
        async for msg in ws:
            if msg.type == web.WSMsgType.BINARY:
                continue
            control = msg.json()
            if control["type"] == "session.close":
                break
            controls.append(control["commit_id"])
            await ws.send_json({"type": "transcript.final", "text": "", "commit_id": controls[-1]})
        await ws.send_json({"type": "session.closed", "usage": {}})
        await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        try:
            session = await client.open(
                cfg, auto_reconnect=False, nova_commit_coverage=True, nova_quiet_coverage=True
            )
            session.use_timed_nova()
            events = session.events()
            await session.send_audio(bytes(640))
            await session.commit_audio()
            if violation != "pending":
                await anext(events)
            if violation != "repeated":
                await session.send_audio(bytes(2 if violation == "partial" else 640))
            await session.commit_quiet_audio()
            if violation == "pending":
                await anext(events)
            await anext(events)
            session.use_timed_nova()
            await session.send_audio(bytes(638 if violation == "partial" else 640))
            await session.commit_audio()
            await session.finish()
            async for _ in events:
                pass
        finally:
            await client.aclose()
    first = "voice-nova-v1:1" if violation == "wrong_rate" else "voice-nova-timed-v1:1"
    assert controls == [first, "voice-nova-q128-v1:2", "voice-nova-v1:3"]


@pytest.mark.parametrize(("coverage", "quiet"), [(False, True), (True, 1), (True, "true")])
async def test_nova_quiet_coverage_requires_explicit_opt_in_before_io(coverage, quiet):
    cfg = config()
    cfg.request.update(provider="deepgram", model="nova-3")
    client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url="http://127.0.0.1:1")
    try:
        with pytest.raises(ValueError, match="nova_quiet_coverage"):
            await client.open(
                cfg, auto_reconnect=False, nova_commit_coverage=coverage, nova_quiet_coverage=quiet
            )
    finally:
        await client.aclose()


@pytest.mark.parametrize("unsupported", ["turn_events", "continuation", "default", "tts", "other", "stereo", "codec"])
async def test_nova_commit_coverage_rejects_incompatible_open_before_io(unsupported):
    cfg = config("tts" if unsupported == "tts" else "stt")
    cfg.request.update(provider="deepgram", model="nova-3")
    if unsupported == "turn_events":
        cfg.request["turn_events"] = True
    if unsupported == "other":
        cfg.request["model"] = "other"
    if unsupported == "stereo":
        cfg.media["channels"] = 2
    if unsupported == "codec":
        cfg.media["encoding"] = "opus"
    client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url="http://127.0.0.1:1")
    try:
        with pytest.raises(ValueError, match="nova_commit_coverage"):
            await client.open(
                cfg, auto_reconnect=None if unsupported == "default" else unsupported == "continuation",
                nova_commit_coverage=True,
            )
    finally:
        await client.aclose()


def nova_config():
    cfg = config()
    cfg.request.update(provider="deepgram", model="nova-3")
    return cfg


@pytest.mark.parametrize("case", [
    "matched", "ordinary", "wrong_key", "no_proof", "retryable", "wrong_code",
    "identified", "outer_id", "nested", "duplicate", "disconnect", "handshake", "old_relay",
])
async def test_reserved_nova_only_returns_a_miss_for_the_bound_first_reply(case):
    import hashlib

    seen = []

    async def handle(request):
        key = request.headers["Idempotency-Key"]
        seen.append(key)
        error = {
            "code": "concurrency_exhausted",
            "message": "no slot",
            "hint": "wait for speech",
            "retryable": case == "retryable",
            "stt_slot_miss_sha256": hashlib.sha256(key.encode()).hexdigest(),
        }
        body = {"type": "error", "error": error}
        if case == "handshake":
            return web.json_response(body, status=429)
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        wire = await ws.receive_json()
        assert wire["type"] == ("session.configure" if case == "ordinary" else "session.configure.slot_only.v1")
        if case == "wrong_key":
            error["stt_slot_miss_sha256"] = "0" * 64
        elif case == "no_proof":
            del error["stt_slot_miss_sha256"]
        elif case in ("wrong_code", "old_relay"):
            error["code"] = "invalid_request" if case == "old_relay" else "request_timeout"
        elif case == "identified":
            error["request_id"] = "allocated"
        elif case == "nested":
            error["message"] = {"request_id": "allocated"}
        elif case == "outer_id":
            body["request_id"] = ""
        if case == "duplicate":
            await ws.send_str(json.dumps(body).replace('"retryable": false', '"retryable": true, "retryable": false'))
        elif case != "disconnect":
            await ws.send_json(body)
        await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        try:
            if case == "matched":
                assert await client.open_reserved_nova(nova_config()) is None
            else:
                with pytest.raises(GatewayError) as caught:
                    if case == "ordinary":
                        await client.open(nova_config(), idempotency_key=f"voice-stt-slot-v1:{uuid.uuid4()}", auto_reconnect=False)
                    else:
                        await client.open_reserved_nova(nova_config())
                assert not caught.value.retryable
                assert not caught.value.admission_cancelled
        finally:
            await client.aclose()
    assert len(seen) == 1
    prefix, suffix = seen[0].split(":")
    assert prefix == "voice-stt-slot-v1" and uuid.UUID(suffix).version == 4


@pytest.mark.parametrize("formatted", [False, True])
async def test_reserved_nova_opens_one_idle_stream_and_closes_without_audio(formatted):
    controls = []
    session_id = str(uuid.uuid4())
    cfg = nova_config()
    expected = {}
    if formatted:
        cfg.request["stt"] = {"provider_options": {"deepgram": {"smart_format": True}}}
        expected["options"] = {"provider_options": {"deepgram": {"smart_format": True}}}

    async def handle(request):
        if formatted:
            # Mutation while the upgrade is in flight cannot change the checked options.
            cfg.request["stt"]["provider_options"]["deepgram"]["smart_format"] = False
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        assert request.headers["Speko-Client-Session-ID"] == session_id
        controls.append(await ws.receive_json())
        await ws.send_json({
            "type": "session.ready", "request_id": "reserved", "commit_ids": True,
            "lease_expires_at": "2099-01-01T00:00:00Z", "funded_duration_ms": 30000,
            "route": {"provider": "deepgram", "model": "nova-3", "region": "fixture-region"},
        })
        controls.append(await ws.receive_json())
        await ws.send_json({"type": "session.closed", "usage": {}})
        await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=session_id, base_url=origin)
        try:
            session = await client.open_reserved_nova(cfg, nova_quiet_coverage=True)
            assert session is not None and session.nova_quiet_coverage
            await session.aclose()
        finally:
            await client.aclose()
    assert controls == [{
        **expected,
        "type": "session.configure.slot_only.v1", "audio": cfg.media, "language": "en",
        "routing": {"mode": "explicit", "provider": "deepgram", "model": "nova-3"},
    }, {"type": "session.close"}]


@pytest.mark.parametrize("options", [
    {"provider_options": {"deepgram": {"smart_format": flag}}}
    for flag in [False, 1, 1.0, "true", None]
] + [
    {"provider_options": {"deepgram": {"smart_format": True, "punctuate": True}}},
    {"provider_options": {"deepgram": {"smart_format": True}, "other": {}}},
    {"provider_options": {"deepgram": {"smart_format": True}}, "keywords": []},
    {"provider_options": {"deepgram": {"smartFormat": True}}},
    {"provider_options": None},
    {"provider_options": {"deepgram": []}},
    [],
])
async def test_reserved_nova_only_accepts_the_exact_formatting_default(options):
    cfg = nova_config()
    cfg.request["stt"] = options
    client = RelaySpeechClient(
        api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()),
        base_url="http://127.0.0.1:1",
    )
    try:
        with pytest.raises(ValueError):
            await client.open_reserved_nova(cfg)
    finally:
        await client.aclose()


@pytest.mark.parametrize("case", ["user_key", "session", "rate", "options", "provider", "turns", "byok", "channels"])
async def test_reserved_nova_rejects_unsupported_requests_before_dial(case):
    cfg = nova_config()
    if case == "session":
        cfg.request["client_session_id"] = "different"
    if case == "rate":
        cfg.media["sample_rate_hz"] = 8000
    if case == "channels":
        cfg.media["channels"] = 2
    if case == "options":
        cfg.request["stt"] = {"keywords": ["example"]}
    if case == "provider":
        cfg.request["provider"] = "different"
    if case == "turns":
        cfg.request["turn_events"] = True
    if case == "byok":
        cfg.execution["credential_source"] = "byok"
    client = RelaySpeechClient(
        api_key="sk_speko_fixture" if case == "user_key" else "sk_speko_agent_fixture",
        session_id=str(uuid.uuid4()), base_url="http://127.0.0.1:1",
    )
    try:
        with pytest.raises(ValueError):
            await client.open_reserved_nova(cfg)
    finally:
        await client.aclose()


@pytest.mark.parametrize("missing", ["commit_ids", "funded_duration_ms", "lease_expires_at"])
async def test_reserved_nova_requires_turn_and_funding_metadata(missing):
    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        reply = {
            "type": "session.ready", "request_id": "reserved", "commit_ids": True,
            "lease_expires_at": "2099-01-01T00:00:00Z", "funded_duration_ms": 30000,
            "route": {"provider": "deepgram", "model": "nova-3"},
        }
        del reply[missing]
        await ws.send_json(reply)
        await ws.close()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        try:
            with pytest.raises(GatewayError) as caught:
                await client.open_reserved_nova(nova_config())
            assert not caught.value.retryable
        finally:
            await client.aclose()


@pytest.mark.parametrize("cancel", [False, True])
async def test_reserved_nova_bounds_the_close_handshake(monkeypatch, cancel):
    import hashlib

    from speko_gateway import relay_speech

    monkeypatch.setattr(relay_speech, "SOCKET_CLOSE_SECONDS", 0.04)
    started, release = asyncio.Event(), asyncio.Event()
    opens = []

    async def handle(request):
        ws = web.WebSocketResponse(autoclose=False)
        await ws.prepare(request)
        opens.append(await ws.receive_json())
        if not cancel:
            digest = hashlib.sha256(request.headers["Idempotency-Key"].encode()).hexdigest()
            await ws.send_json({"type": "error", "error": {
                "code": "concurrency_exhausted", "retryable": False, "stt_slot_miss_sha256": digest,
            }})
        started.set()
        await release.wait()
        return ws

    async with server(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        task = asyncio.create_task(client.open_reserved_nova(nova_config()))
        try:
            await asyncio.wait_for(started.wait(), 2)
            if cancel:
                task.cancel()
            done, _ = await asyncio.wait({task}, timeout=0.5)
            assert task in done
            if cancel:
                assert task.cancelled()
            else:
                assert task.result() is None
            assert len(opens) == 1
        finally:
            release.set()
            await asyncio.gather(task, return_exceptions=True)
            await client.aclose()


async def test_reserved_nova_does_not_bypass_a_worker_open_override():
    class OwnedClient(RelaySpeechClient):
        async def open(self, *args, **kwargs):
            raise AssertionError("ordinary worker open must not run")

    client = OwnedClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url="http://127.0.0.1:1")
    try:
        with pytest.raises(ValueError):
            await client.open_reserved_nova(nova_config())
    finally:
        await client.aclose()
