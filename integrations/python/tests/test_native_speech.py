from __future__ import annotations

import asyncio
import json
import time
from contextlib import asynccontextmanager

import pytest
from aiohttp import web

from speko_gateway import RelayTTSClient
from speko_gateway.relay import RelayError

TEXT = "  exact café 漢🙂\0\n"
REQUEST = {
    "input": TEXT,
    "routing": {"mode": "explicit", "provider": "cartesia", "model": "sonic-3"},
    "audio": {"encoding": "pcm_s16le", "sample_rate_hz": 24000, "channels": 1},
}


@asynccontextmanager
async def server(handler, **options):
    calls = []
    release = asyncio.Event()

    async def handle(request):
        calls.append(request.path)
        return await handler(request, release)

    app = web.Application()
    app.router.add_route("*", "/{path:.*}", handle)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    origin = f"http://127.0.0.1:{site._server.sockets[0].getsockname()[1]}"
    client = RelayTTSClient(
        api_key="owned-private-key",
        base_url=origin,
        session_id="owned-session",
        **options,
    )
    try:
        yield client, calls
    finally:
        release.set()
        await client.aclose()
        await runner.cleanup()


async def collect(client, request=None, **options):
    return b"".join(
        [
            chunk
            async for chunk in client.synthesize(
                REQUEST if request is None else request,
                **{"idempotency_key": "original-work", **options},
            )
        ]
    )


async def test_exact_unicode_bound_request_and_audio_are_transported_once():
    data = json.loads(json.dumps(REQUEST))
    data["options"] = {"number": 9007199254740993}

    async def handle(request, _):
        assert request.method == "POST" and request.path == "/v1/tts/speech"
        assert request.headers["Authorization"] == "Bearer owned-private-key"
        assert request.headers["Idempotency-Key"] == "original-work"
        assert request.headers["Speko-Client-Session-ID"] == "owned-session"
        assert request.headers["Accept-Encoding"] == "identity"
        data["input"], data["options"]["number"] = "mutated", 0
        body = await request.read()
        assert b"9007199254740993" in body
        assert json.loads(body) == {
            **REQUEST,
            "options": {"number": 9007199254740993},
            "speko_work_nonce": "a" * 64,
            "speko_input_blinder": "b" * 64,
        }
        return web.Response(
            body=b"\x00\x01\x00\xff",
            headers={"Content-Type": "audio/pcm", "Speko-Request-ID": "req:owned"},
        )

    async with server(handle) as (client, calls):
        assert (
            await collect(client, data, work_nonce="a" * 64, input_blinder="b" * 64)
            == b"\x00\x01\x00\xff"
        )
    assert calls == ["/v1/tts/speech"]


async def test_rendered_binding_keeps_exact_style_and_the_explicit_route():
    request = {
        **REQUEST,
        "routing": {"mode": "explicit", "provider": "gemini", "model": "test-tts"},
    }
    style = "Speak softly, then pause."
    binding = {"work_nonce": "a" * 64, "input_blinder": "b" * 64}

    async def handle(http_request, _):
        assert await http_request.json() == {
            **request,
            "speko_work_nonce": binding["work_nonce"],
            "speko_input_blinder": binding["input_blinder"],
            "speko_rendered_input": {
                "provider": "gemini",
                "model": "test-tts",
                "style": style,
            },
        }
        return web.Response(body=b"audio", content_type="audio/pcm")

    async with server(handle) as (client, calls):
        with pytest.raises(ValueError, match="invalid Router speech request"):
            await collect(client, request, rendered_style=style)
        assert calls == []
        assert (
            await collect(client, request, rendered_style=style, **binding) == b"audio"
        )
    assert calls == ["/v1/tts/speech"]


@pytest.mark.parametrize(
    "key", ["k" * 256, "é" * 128, "opaque retry 漢🙂", "inner\tkey"]
)
async def test_router_idempotency_keys_preserve_all_256_utf8_bytes(key):
    async def handle(request, _):
        assert request.headers["Idempotency-Key"] == key
        return web.Response(body=b"audio", content_type="audio/pcm")

    async with server(handle) as (client, calls):
        assert await collect(client, idempotency_key=key) == b"audio"
    assert calls == ["/v1/tts/speech"]


@pytest.mark.parametrize(
    "key",
    [
        "k" * 257,
        "é" * 129,
        "\u2003",
        " key",
        "key\t",
        "key\nvalue",
        "key\rvalue",
        "key\x00value",
        "key\x7fvalue",
        "key\ud800",
    ],
)
async def test_invalid_router_retry_identity_is_refused_before_http(key):
    async def unexpected(*_):
        pytest.fail("invalid retry key crossed HTTP")

    async with server(unexpected) as (client, calls):
        with pytest.raises(ValueError, match="invalid Router speech request"):
            await collect(client, idempotency_key=key)
    assert calls == []


async def test_unbound_speech_sends_no_private_work_markers():
    async def handle(request, _):
        assert await request.json() == REQUEST
        return web.Response(body=b"audio", content_type="application/octet-stream")

    async with server(handle) as (client, calls):
        assert await collect(client) == b"audio"
    assert len(calls) == 1


@pytest.mark.parametrize(
    "change",
    [
        "nonce_only",
        "blinder_only",
        "uppercase",
        "blank_key",
        "header_injection",
        "mixed",
        "missing_input",
        "surrogate",
        "nan",
        "bytes",
        "oversized",
        "nonobject",
    ],
)
async def test_invalid_speech_requests_fail_before_http_without_private_exception_details(
    change,
):
    request = dict(REQUEST)
    kwargs = {}
    if change == "nonce_only":
        kwargs["work_nonce"] = "a" * 64
    elif change == "blinder_only":
        kwargs["input_blinder"] = "b" * 64
    elif change == "uppercase":
        kwargs.update(work_nonce="A" * 64, input_blinder="b" * 64)
    elif change == "blank_key":
        kwargs["idempotency_key"] = ""
    elif change == "header_injection":
        kwargs["idempotency_key"] = "private\r\nvalue"
    elif change == "mixed":
        request["speko_model_request"] = "private"
    elif change == "missing_input":
        del request["input"]
    elif change == "surrogate":
        request["input"] = "private\ud800"
    elif change == "nan":
        request["options"] = {"value": float("nan")}
    elif change == "bytes":
        request["input"] = b"private"
    elif change == "oversized":
        request["input"] = "x" * (1024 * 1024)
    else:
        request = []

    async def unexpected(*_):
        pytest.fail("invalid speech crossed HTTP")

    async with server(unexpected) as (client, calls):
        with pytest.raises(ValueError) as failed:
            await collect(client, request, **kwargs)
        assert str(failed.value) == "invalid Router speech request"
        assert failed.value.__context__ is None
    assert calls == []


@pytest.mark.parametrize("status", [301, 302, 307, 400, 401, 403, 409, 429, 500, 503])
async def test_http_errors_never_redirect_retry_or_echo_response_content(status):
    async def handle(_, __):
        return web.Response(
            status=status,
            text='{"error":{"code":"private-content","message":"private-content"}}',
            headers={"Location": "/sink"},
        )

    async with server(handle) as (client, calls):
        with pytest.raises(RelayError) as failed:
            await collect(client)
        assert "private-content" not in str(failed.value)
        assert "private-content" not in failed.value.code
        assert failed.value.http_status == status
        assert failed.value.__context__ is None
    assert calls == ["/v1/tts/speech"]


@pytest.mark.parametrize(
    "headers",
    [
        {"Content-Type": "application/json"},
        {"Content-Type": "text/plain"},
        {"Content-Type": "audio/pcm", "Content-Encoding": "gzip"},
        [("Content-Type", "audio/pcm"), ("Content-Type", "audio/pcm")],
    ],
)
async def test_invalid_audio_envelopes_are_refused_before_any_bytes(headers):
    async def handle(_, __):
        return web.Response(body=b"private", headers=headers)

    async with server(handle) as (client, calls):
        with pytest.raises(RelayError) as failed:
            await collect(client)
        assert failed.value.code == "invalid_response"
    assert len(calls) == 1


async def test_empty_audio_is_not_reported_as_a_completed_utterance():
    async def handle(_, __):
        return web.Response(body=b"", content_type="audio/pcm")

    async with server(handle) as (client, _):
        with pytest.raises(RelayError, match="no speech audio"):
            await collect(client)


@pytest.mark.parametrize("chunked", [False, True])
async def test_audio_bounds_apply_to_declared_and_streamed_bytes(chunked):
    async def handle(request, _):
        if not chunked:
            return web.Response(body=b"12345", content_type="audio/pcm")
        response = web.StreamResponse(headers={"Content-Type": "audio/pcm"})
        await response.prepare(request)
        await response.write(b"12345")
        await response.write_eof()
        return response

    async with server(handle, max_audio_bytes=4) as (client, calls):
        with pytest.raises(RelayError):
            await collect(client)
    assert len(calls) == 1


@pytest.mark.parametrize("mode", ["headers", "body", "trickle"])
async def test_network_waits_are_bounded_including_total_trickle_time(mode):
    async def handle(request, release):
        if mode == "headers":
            await release.wait()
            return web.Response(body=b"audio", content_type="audio/pcm")
        response = web.StreamResponse(headers={"Content-Type": "audio/pcm"})
        await response.prepare(request)
        try:
            if mode == "body":
                await release.wait()
            else:
                for _ in range(20):
                    await asyncio.sleep(0.02)
                    await response.write(b"x")
        except ConnectionError:
            pass
        return response

    async with server(handle, io_timeout=0.05) as (client, calls):
        started = time.monotonic()
        with pytest.raises(RelayError) as failed:
            await collect(client)
        assert failed.value.code == "timeout"
        assert failed.value.__context__ is None
        assert time.monotonic() - started < 0.5
    assert len(calls) == 1


async def test_consumer_pause_does_not_leave_an_io_timer_active_across_yield():
    releases = []

    async def handle(request, release):
        releases.append(release)
        response = web.StreamResponse(headers={"Content-Type": "audio/pcm"})
        await response.prepare(request)
        await response.write(b"a")
        await release.wait()
        await response.write(b"b")
        await response.write_eof()
        return response

    # CI can spend more than 200 ms on the first loopback read before the
    # consumer pause even starts. Keep the pause longer than the I/O budget.
    io_timeout = 2.0
    async with server(handle, io_timeout=io_timeout) as (client, _):
        iterator = client.synthesize(REQUEST, idempotency_key="original-work")
        assert await anext(iterator) == b"a"
        await asyncio.sleep(io_timeout + 0.25)
        # Consumer work may outlive the network wait budget without a pending
        # SDK timer cancelling it or poisoning a later ready audio read.
        releases[0].set()
        assert await anext(iterator) == b"b"
        with pytest.raises(StopAsyncIteration):
            await anext(iterator)
        assert not client._responses


async def test_cancellation_during_headers_closes_its_owned_request_without_retry():
    entered = asyncio.Event()

    async def handle(_, release):
        entered.set()
        await release.wait()
        return web.Response(body=b"audio", content_type="audio/pcm")

    async with server(handle) as (client, calls):
        pending = asyncio.create_task(collect(client))
        await entered.wait()
        pending.cancel()
        with pytest.raises(asyncio.CancelledError):
            await pending
        assert not client._responses
    assert calls == ["/v1/tts/speech"]


async def test_closing_while_consumer_is_paused_prevents_buffered_audio_delivery():
    async def handle(request, release):
        response = web.StreamResponse(headers={"Content-Type": "audio/pcm"})
        await response.prepare(request)
        await response.write(b"a")
        await release.wait()
        return response

    async with server(handle) as (client, _):
        iterator = client.synthesize(REQUEST, idempotency_key="original-work")
        assert await anext(iterator) == b"a"
        await client.aclose()
        with pytest.raises(RelayError):
            await anext(iterator)
        assert not client._responses


@pytest.mark.parametrize(
    "options",
    [
        {"io_timeout": 0},
        {"io_timeout": True},
        {"io_timeout": float("inf")},
        {"max_audio_bytes": 0},
        {"max_audio_bytes": True},
        {"session_id": "private\nvalue"},
        {"base_url": "https://example.invalid:bad"},
        {"base_url": "https://user:private@example.invalid"},
        {"base_url": "https://example.invalid/?private"},
    ],
)
async def test_invalid_configuration_has_no_transport_or_private_error_details(options):
    with pytest.raises(ValueError) as failed:
        RelayTTSClient(api_key="owned-private-key", **options)
    assert str(failed.value) == "invalid Router speech configuration"
    assert failed.value.__context__ is None


@pytest.mark.parametrize(
    ("status", "code", "header", "body_id", "expected"),
    [
        (502, "provider_error", "req1", "req1", "provider_error"),
        (503, "provider_unavailable", "req2", "req2", "provider_unavailable"),
        (504, "request_timeout", "req3", "req3", "request_timeout"),
        (429, "concurrency_exhausted", "", "", "concurrency_exhausted"),
        (429, "rate_limited", "", "", "request_rejected"),
        (502, "provider_error", "req1", "req2", "request_rejected"),
        (502, "provider_error", "", "", "request_rejected"),
        (403, "provider_error", "req1", "req1", "permission_denied"),
    ],
)
async def test_speech_can_report_typed_relay_failures(
    status, code, header, body_id, expected
):
    async def handle(_, __):
        return web.json_response(
            {"error": {"code": code, "message": "private", "request_id": body_id}},
            status=status,
            headers={"Speko-Request-ID": header} if header else {},
        )

    async with server(handle) as (client, calls):
        with pytest.raises(RelayError) as failed:
            await collect(client, report_failures=True)
        assert failed.value.code == expected
        assert failed.value.request_id == (header if expected == code else "")
        assert "private" not in str(failed.value)
        with pytest.raises(RelayError) as original:
            await collect(client)
        assert original.value.code == (
            "permission_denied" if status == 403 else "request_rejected"
        )
        assert original.value.request_id == ""
    assert len(calls) == 2
