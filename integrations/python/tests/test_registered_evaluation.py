"""RelayEvaluationClient.evaluate_registered: a cell-rendered evaluation body
sent unchanged in the attempt envelope (contracts
agent-graph-routing-judge-profile.md, graph-model-request-binding.md)."""

from __future__ import annotations

from contextlib import asynccontextmanager

import pytest
from aiohttp import web

from speko_gateway.relay import RelayError, RelayEvaluationClient, RelayLLMClient

RENDERING = "agent-graph-routing/typesafe-systemone/v1"
PHONE_RENDERING = "agent-graph-phone/typesafe-systemone/v1"
ATTEMPT = "0f8fad5b-d9cb-469f-a165-70867728950e"


@asynccontextmanager
async def server(handler, *, session_id="owned-session"):
    app = web.Application()
    app.router.add_post("/v1/evaluations", handler)
    app.router.add_post("/elsewhere", handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    client = RelayEvaluationClient(
        api_key="owned-work-key",
        base_url=f"http://127.0.0.1:{port}",
        session_id=session_id,
    )
    try:
        yield client
    finally:
        await client.aclose()
        await runner.cleanup()


def registered(**overrides):
    # Whitespace, escapes and multibyte text must survive as the exact
    # cell-owned request string.
    body = (
        ' { "routing" : {"mode":"explicit","provider":"typesafe",'
        '"model":"jev-1.13.0"}, "state" : {"conversation":[{"speaker":'
        '"answering_party","said":"je veux annuler café \\t"}]},'
        ' "questions":{"c0":{"type":"noul","instructions":"cancel?"}} }\n'
    )
    values = {
        "rendering": RENDERING,
        "request_body": body,
        "work_nonce": "a" * 64,
        "input_blinder": "b" * 64,
        "idempotency_key": "original-work:1",
        "attempt_id": ATTEMPT,
    }
    values.update(overrides)
    return values


@pytest.mark.parametrize("rendering", [RENDERING, PHONE_RENDERING])
async def test_actual_http_sends_the_exact_envelope_key_and_session(rendering):
    requests = []
    response = {
        "model": "jev-1.13.0",
        "answers": {"c0": {"type": "noul", "noul": 0.92}},
        "usage": {},
    }

    async def handler(request):
        requests.append((request.path, await request.json(), dict(request.headers)))
        return web.json_response(response)

    args = registered(rendering=rendering)
    async with server(handler) as client:
        # A deliberate caller retry keeps the original transport identity; the
        # client makes exactly one attempt per invocation.
        for _ in range(2):
            assert await client.evaluate_registered(**args) == response
    assert len(requests) == 2
    for path, body, headers in requests:
        assert path == "/v1/evaluations"
        assert body == {
            "speko_work_nonce": args["work_nonce"],
            "speko_input_blinder": args["input_blinder"],
            "speko_model_rendering": rendering,
            "speko_model_request": args["request_body"],
            "speko_model_attempt_id": ATTEMPT,
        }
        assert body["speko_model_request"].encode("utf-8") == args[
            "request_body"
        ].encode("utf-8")
        assert headers["Idempotency-Key"] == "original-work:1"
        assert headers["Speko-Client-Session-ID"] == "owned-session"
        assert headers["Authorization"] == "Bearer owned-work-key"
        assert headers["Content-Type"] == "application/json"
        assert headers["Accept"] == "application/json"


@pytest.mark.parametrize(
    "overrides",
    [
        {"attempt_id": None},
        {"attempt_id": "not-an-attempt"},
        {"rendering": "agent-graph/openai-responses/v2"},
        {"rendering": "agent-graph/chat-completions/v1"},
        {"request_body": '{"stream":false,"questions":{}}'},
        {"request_body": '{"questions":{},"questions":{}}'},
        {"request_body": "[]"},
        {"request_body": '{"x":NaN}'},
        {"request_body": ""},
        {"work_nonce": "A" * 64},
        {"input_blinder": "b" * 63},
        {"idempotency_key": ""},
    ],
)
async def test_invalid_registered_input_is_refused_before_a_socket(overrides):
    client = RelayEvaluationClient(
        api_key="owned", base_url="http://127.0.0.1:1", session_id="owned"
    )
    try:
        with pytest.raises(ValueError):
            await client.evaluate_registered(**registered(**overrides))
    finally:
        await client.aclose()


async def test_a_session_id_is_required():
    client = RelayEvaluationClient(api_key="owned", base_url="http://127.0.0.1:1")
    try:
        with pytest.raises(ValueError, match="session_id"):
            await client.evaluate_registered(**registered())
    finally:
        await client.aclose()


@pytest.mark.parametrize("attempt_id", [ATTEMPT, None])
@pytest.mark.parametrize("rendering", [RENDERING, PHONE_RENDERING])
async def test_the_llm_client_never_sends_the_evaluation_rendering(attempt_id, rendering):
    client = RelayLLMClient(
        api_key="owned", base_url="http://127.0.0.1:1", session_id="owned"
    )
    args = registered(rendering=rendering, request_body='{"stream":false}', attempt_id=attempt_id)
    try:
        with pytest.raises(ValueError, match="registered model input is invalid"):
            await client.complete_registered_response(**args)
    finally:
        await client.aclose()


async def test_the_evaluation_client_never_sends_a_model_rendering():
    # A non-attempt model rendering without an attempt id passes the shared
    # envelope checks: only the evaluation client's own guard refuses it.
    client = RelayEvaluationClient(
        api_key="owned", base_url="http://127.0.0.1:1", session_id="owned"
    )
    args = registered(rendering="agent-graph/openai-responses/v1", attempt_id=None)
    try:
        with pytest.raises(ValueError, match="registered model input is invalid"):
            await client.evaluate_registered(**args)
    finally:
        await client.aclose()


ESCAPED_SURROGATE = (
    '{"routing":{},"state":{},"questions":{"c0":{"x":"' + "\\" + 'ud800"}}}'
)


@pytest.mark.parametrize(
    "body",
    [
        '{"model":"gpt","messages":[]}',
        '{"routing":{},"state":{},"questions":{},"model":"gpt"}',
        '{"routing":{},"questions":{}}',
        '{"routing":[],"state":{},"questions":{}}',
        '{"routing":{},"state":{},"questions":[]}',
        ESCAPED_SURROGATE,
        '{"routing":{},"state":{"n":1e999},"questions":{}}',
    ],
)
async def test_a_body_that_is_not_an_evaluation_is_refused_before_a_socket(body):
    client = RelayEvaluationClient(
        api_key="owned", base_url="http://127.0.0.1:1", session_id="owned"
    )
    try:
        with pytest.raises(ValueError, match="registered model input is invalid"):
            await client.evaluate_registered(**registered(request_body=body))
    finally:
        await client.aclose()


async def test_a_200_that_reports_an_error_is_an_error():
    async def handler(request):
        return web.json_response(
            {
                "error": {"code": "provider_error", "message": "no"},
                "answers": {"c0": {"type": "noul", "noul": 0.9}},
            }
        )

    async with server(handler) as client:
        with pytest.raises(RelayError):
            await client.evaluate_registered(**registered())


@pytest.mark.parametrize(
    ("status", "payload", "retryable"),
    [
        (402, {"error": {"code": "insufficient_credit", "message": "no"}}, False),
        (503, "not json", True),
    ],
)
async def test_a_rejection_raises_without_a_retry(status, payload, retryable):
    calls = []

    async def handler(request):
        calls.append(request.path)
        if isinstance(payload, dict):
            return web.json_response(payload, status=status)
        return web.Response(text=payload, status=status)

    async with server(handler) as client:
        with pytest.raises(RelayError) as raised:
            await client.evaluate_registered(**registered())
    assert calls == ["/v1/evaluations"]
    assert raised.value.retryable is retryable


async def test_a_redirect_is_not_followed():
    calls = []

    async def handler(request):
        calls.append(request.path)
        raise web.HTTPTemporaryRedirect("/elsewhere")

    async with server(handler) as client:
        with pytest.raises(RelayError):
            await client.evaluate_registered(**registered())
    assert calls == ["/v1/evaluations"]


@pytest.mark.parametrize(
    "text",
    [
        '{"model":"jev-1.13.0","usage":{}}',
        '{"answers":{},"answers":{}}',
        '{"answers":{"c0":{"noul":NaN}}}',
        "[]",
    ],
)
async def test_a_malformed_answer_is_an_error(text):
    async def handler(request):
        return web.Response(text=text, content_type="application/json")

    async with server(handler) as client:
        with pytest.raises(RelayError):
            await client.evaluate_registered(**registered())
