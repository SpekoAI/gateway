"""Authenticated HTTPS client for the hosted Speko Router LLM surface.

Unlike the local Gateway socket, Router is a hosted Speko service
(`router.speko.dev`): requests authenticate with the Speko API key and the
conversation content travels to Router. The wire contract is the public
`relayapi` package in the Speko Gateway repository.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import math
import os
import re
import uuid
from collections.abc import AsyncIterator
from typing import Any, Literal, TypedDict

import aiohttp
import aiohttp.http_exceptions
from yarl import URL

from ._relay_socket import (
    NATIVE_SOCKET_ORIGIN,
    cancelled_open,
    reject_redirects,
    socket_headers,
)
from ._user_agent import USER_AGENT
from .client import _env_secret
from .probe import ConversationProbe, active_probe
from .probe import report_leg as _report_probe_leg

_DEFAULT_RELAY_URL = "https://router.speko.dev"
_TERMINAL_EVENTS = {"response.completed", "error"}
_REGISTERED_RESPONSE_LIMIT = 1024 * 1024
# Renderings sent with a claimed attempt id (contracts graph-model-request-binding.md): every
# cursor-v2 graph request, and cursor v3's localized say line and collect-ahead capture, as
# OpenAI Responses, Anthropic Messages or chat-completions bodies.
_ATTEMPT_RENDERINGS = {
    "agent-graph/openai-responses/v2",
    "agent-graph/anthropic-messages/v2",
    "agent-graph-localize-say/openai-responses/v1",
    "agent-graph-localize-say/anthropic-messages/v1",
    "agent-graph-collect-ahead/openai-responses/v1",
    "agent-graph-collect-ahead/anthropic-messages/v1",
    "agent-graph/chat-completions/v1",
    "agent-graph-localize-say/chat-completions/v1",
    "agent-graph-collect-ahead/chat-completions/v1",
}
# Renderings of the Router's /v1/evaluations body (contracts
# agent-graph-routing-judge-profile.md): a graph's routing work judged by Jev.
# Always sent with the claimed attempt id, and never to /v1/llm/responses.
_EVALUATION_RENDERINGS = {
    "agent-graph-routing/typesafe-systemone/v1",
    "agent-graph-phone/typesafe-systemone/v1",
}
_EVALUATION_FIELDS = {"routing", "state", "questions"}
_REGISTERED_EVENTS = {
    "response.created",
    "response.item.added",
    "response.text.delta",
    "response.function_call_arguments.delta",
    "response.item.completed",
    "response.completed",
    "error",
}

ReasoningEffort = Literal["none", "minimal", "low", "medium", "high", "xhigh"]
"""The Router's provider-neutral reasoning control, sent as `reasoning_effort`.

`"none"` turns reasoning off. `"minimal"` asks for the least reasoning the
routed model allows; the Router maps it onto each provider's own scale, so on
some models it means no reasoning and on others the lowest level. `"low"`
through `"xhigh"` ask for progressively more. Leaving it unset sends no field
and keeps the provider's default.

`"none"` is accepted on models that cannot reason, where it changes nothing
(older Routers refuse it there). Four models always reason and refuse `"none"`,
with `"minimal"` as their floor: Inception mercury-voice, gpt-oss-120b on
Cerebras and Together, and Together zai-org/GLM-5.3-Flash. Every other value,
`"minimal"` included, needs a model that can reason.

While reasoning is enabled (any value other than `"none"`), the Router refuses
`temperature` and `top_p` in the same request.
"""

REASONING_EFFORTS: tuple[ReasoningEffort, ...] = (
    "none",
    "minimal",
    "low",
    "medium",
    "high",
    "xhigh",
)


def validate_reasoning_effort(value: object) -> ReasoningEffort | None:
    """Return `value` if it is None or a Router reasoning level, else raise.

    Raises ValueError naming the accepted levels, so a typo fails where the
    integration is configured rather than as a Router 400 on the first reply.
    """

    if value is None:
        return None
    if isinstance(value, str) and value in REASONING_EFFORTS:
        return value  # type: ignore[return-value]
    raise ValueError(
        f"reasoning_effort must be None or one of {', '.join(REASONING_EFFORTS)};"
        f" got {value!r}"
    )


PENALTIES: tuple[str, ...] = (
    "frequency_penalty",
    "presence_penalty",
    "repetition_penalty",
)
"""The Router's repetition penalties, sent as top-level fields of the same name.

`frequency_penalty` lowers a token's odds in proportion to how often it has
already appeared, `presence_penalty` lowers them once it has appeared at all
(both -2 to 2, neutral 0), and `repetition_penalty` divides the odds of every
token already in the context (greater than 0 and at most 2, neutral 1). A
value above neutral is the guard against a model looping on one phrase until
`max_output_tokens`. Leaving one unset sends no field.

The Router applies a non-neutral penalty only on Together and Baseten. Auto
routing keeps such a request to those models, and a model pinned elsewhere is
refused (`capability_unsupported`). Routers before the penalties shipped
refuse `frequency_penalty` and `presence_penalty` on `/v1/chat/completions`
and ignore all three on `/v1/llm/responses`, which these integrations use.
"""


def validate_penalty(name: str, value: object) -> float | None:
    """Return `value` if it is None or within the Router's range, else raise.

    Raises ValueError naming the range, so a bad value fails where the
    integration is configured rather than as a Router 400 on the first reply.
    """

    if name not in PENALTIES:
        raise ValueError(f"unknown penalty {name!r}")
    if value is None:
        return None
    number = (
        float(value)
        if isinstance(value, (int, float)) and not isinstance(value, bool)
        else math.nan
    )
    if name == "repetition_penalty":
        if 0 < number <= 2:
            return number
        raise ValueError(
            f"repetition_penalty must be None or a number greater than 0 and at"
            f" most 2; got {value!r}"
        )
    if -2 <= number <= 2:
        return number
    raise ValueError(f"{name} must be None or a number from -2 to 2; got {value!r}")


class RelayError(RuntimeError):
    """A relay HTTP or stream failure carrying the normalized error code."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "",
        retryable: bool = False,
        request_id: str = "",
        incomplete_stream: bool = False,
        http_status: int | None = None,
        admission_cancelled: bool = False,
        retry_after_seconds: int | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable
        self.request_id = request_id
        self.incomplete_stream = incomplete_stream
        self.http_status = http_status
        self.admission_cancelled = admission_cancelled
        self.retry_after_seconds = retry_after_seconds


JSONValue = str | int | float | bool | None | list["JSONValue"] | dict[str, "JSONValue"]


class _RequiredEvaluationQuestion(TypedDict):
    type: Literal["noul", "choice", "score"]
    instructions: JSONValue


class EvaluationQuestion(_RequiredEvaluationQuestion, total=False):
    criteria: JSONValue


class EvaluationAnswer(TypedDict, total=False):
    type: Literal["noul", "choice", "score"]
    noul: float
    choice: str
    score: float
    probabilities: dict[str, float]
    confidence: float
    legend: dict[str, JSONValue]


class EvaluationUsage(TypedDict, total=False):
    input_tokens: int
    output_tokens: int


class EvaluationResponse(TypedDict):
    model: str
    answers: dict[str, EvaluationAnswer]
    usage: EvaluationUsage


async def _prepare_https(session: aiohttp.ClientSession, origin: str) -> bool:
    """Leave an idle TLS connection in this client's own pool. Never send HTTP."""
    connector = session.connector
    if not isinstance(connector, aiohttp.TCPConnector) or session.closed:
        return False

    async def connect() -> bool:
        url = URL(origin)
        if url.scheme != "https" or not url.host or url.user is not None or url.password is not None:
            return False
        # The connector needs the real origin and normal TLS verification.
        # No session headers, token, content or request send. Return the
        # socket synchronously before cancellation can strand a pool slot.
        request = aiohttp.ClientRequest("POST", url, loop=asyncio.get_running_loop())
        connection = await connector.connect(
            request, traces=[], timeout=aiohttp.ClientTimeout(sock_connect=2)
        )
        connection.release()
        return True

    try:
        return await asyncio.wait_for(connect(), 2)
    except (aiohttp.ClientError, OSError, asyncio.TimeoutError, ValueError, RuntimeError):
        # Optional preparation has no bearing on admission or retry policy.
        return False


class RelayEvaluationClient:
    """Pooled async client for the Router's non-streaming evaluation API."""

    def __init__(
        self,
        *,
        api_key: str,
        base_url: str = _DEFAULT_RELAY_URL,
        session_id: str = "",
    ) -> None:
        if not api_key:
            raise ValueError("api_key is required")
        self._base_url = base_url.rstrip("/")
        self._platform_session_id = session_id
        self._session = aiohttp.ClientSession(
            headers={
                "Authorization": f"Bearer {api_key}",
                "User-Agent": USER_AGENT,
            },
            raise_for_status=False,
        )

    @classmethod
    def from_env(cls, *, session_id: str = "") -> RelayEvaluationClient:
        api_key = _env_secret("SPEKO_API_KEY")
        if not api_key:
            raise ValueError("SPEKO_API_KEY is required for Router evaluations")
        base_url = (
            os.environ.get("SPEKO_ROUTER_URL", "").strip()
            or os.environ.get("SPEKO_RELAY_URL", "").strip()
            or _DEFAULT_RELAY_URL
        )
        return cls(api_key=api_key, base_url=base_url, session_id=session_id)

    async def aclose(self) -> None:
        await self._session.close()

    async def prepare_connection(self) -> bool:
        """Warm only the HTTPS connection. No evaluation or authorization is sent."""
        return await _prepare_https(self._session, self._base_url)

    async def evaluate(
        self,
        *,
        state: JSONValue,
        questions: dict[str, EvaluationQuestion],
        idempotency_key: str,
        provider: str = "typesafe",
        model: str = "jev-1.13.0",
    ) -> EvaluationResponse:
        """Evaluate one batch; cancelling this coroutine cancels the HTTP call."""

        if not idempotency_key:
            raise ValueError("idempotency_key is required")
        headers = {"Idempotency-Key": idempotency_key}
        if self._platform_session_id:
            headers["Speko-Client-Session-ID"] = self._platform_session_id
        body = {
            "routing": {
                "mode": "explicit",
                "provider": provider,
                "model": model,
            },
            "state": state,
            "questions": questions,
        }
        probe = active_probe()
        probe_turn_id = probe.current_turn_id if probe is not None else None
        async with self._session.post(
            f"{self._base_url}/v1/evaluations", json=body, headers=headers
        ) as response:
            decoded = await _decode_json(response)
            if response.status != 200:
                raise _envelope_error(response.status, decoded)
            _report_evaluation_leg(response, probe, probe_turn_id)
            if not isinstance(decoded.get("answers"), dict):
                raise RelayError(
                    "Router returned a malformed evaluation response",
                    retryable=True,
                )
            return decoded  # type: ignore[return-value]

    async def evaluate_registered(
        self,
        *,
        rendering: str,
        request_body: str,
        work_nonce: str,
        input_blinder: str,
        idempotency_key: str,
        attempt_id: str,
    ) -> EvaluationResponse:
        """Send one cell-rendered evaluation body under this work's bearer.

        The registered-request counterpart of `evaluate` (contracts
        agent-graph-routing-judge-profile.md): the exact request string, nonce,
        private blinder, retry key and acquired attempt id come from the
        caller's registered work, in the attempt envelope of
        graph-model-request-binding.md. No retry, fallback or redirect is
        made. A response is not a cell result commit, settlement or no-I/O
        proof.
        """
        if not isinstance(rendering, str) or rendering not in _EVALUATION_RENDERINGS:
            raise ValueError("registered model input is invalid")
        body, headers = _registered_envelope(
            session_id=self._platform_session_id,
            rendering=rendering,
            request_body=request_body,
            work_nonce=work_nonce,
            input_blinder=input_blinder,
            idempotency_key=idempotency_key,
            stream=None,
            attempt_id=attempt_id,
            attempt_renderings=_EVALUATION_RENDERINGS,
        )
        probe = active_probe()
        probe_turn_id = probe.current_turn_id if probe is not None else None
        async with self._session.post(
            f"{self._base_url}/v1/evaluations",
            data=body,
            headers=headers,
            allow_redirects=False,
        ) as response:
            if response.status != 200:
                error = await _registered_rejection(response)
                raise error
            decoded = await _decode_json(response, strict=True)
            if "error" in decoded:
                # A 200 that reports an error is no evaluation, answers or not.
                raise _event_error(decoded)
            if not isinstance(decoded.get("answers"), dict):
                raise RelayError(
                    "Router returned a malformed evaluation response",
                    retryable=False,
                )
            _report_evaluation_leg(response, probe, probe_turn_id)
            return decoded  # type: ignore[return-value]


class RelayLLMClient:
    """Own one authenticated HTTPS transport to the hosted Speko Router."""

    def __init__(
        self,
        *,
        api_key: str,
        base_url: str | None = None,
        session_id: str = "",
        socket_path: str | None = None,
        local_auth_token: str | None = None,
    ) -> None:
        if not api_key:
            raise ValueError("api_key is required")
        local_headers: dict[str, str] = {}
        self._native_socket = socket_path is not None
        if socket_path is not None:
            if base_url is not None:
                raise ValueError("Specify a relay origin or native socket, not both")
            local_headers = socket_headers(
                socket_path=socket_path,
                local_auth_token=local_auth_token,
                api_key=api_key,
                session_id=session_id,
            )
            base_url = NATIVE_SOCKET_ORIGIN
        elif local_auth_token is not None:
            raise ValueError("local_auth_token requires a native Gateway socket")
        self._base_url = (base_url or _DEFAULT_RELAY_URL).rstrip("/")
        self._session = aiohttp.ClientSession(
            connector=aiohttp.UnixConnector(path=socket_path)
            if socket_path is not None
            else None,
            headers={
                "Authorization": f"Bearer {api_key}",
                "User-Agent": USER_AGENT,
                **local_headers,
            },
            trace_configs=[reject_redirects()],
            raise_for_status=False,
        )
        self._platform_session_id = session_id

    @classmethod
    def from_env(cls, *, session_id: str = "") -> RelayLLMClient:
        """Create a client from SPEKO_API_KEY and optional SPEKO_ROUTER_URL.

        SPEKO_RELAY_URL remains a compatibility fallback for existing
        deployments.
        """

        api_key = _env_secret("SPEKO_API_KEY")
        if not api_key:
            raise ValueError("SPEKO_API_KEY is required for Router LLM requests")
        base_url = (
            os.environ.get("SPEKO_ROUTER_URL", "").strip()
            or os.environ.get("SPEKO_RELAY_URL", "").strip()
            or _DEFAULT_RELAY_URL
        )
        return cls(api_key=api_key, base_url=base_url, session_id=session_id)

    async def aclose(self) -> None:
        await self._session.close()

    async def prepare_connection(self) -> bool:
        """Warm only the HTTPS connection. No prompt or authorization is sent."""
        return await _prepare_https(self._session, self._base_url)

    def _registered_request(
        self,
        *,
        rendering: str,
        request_body: str,
        work_nonce: str,
        input_blinder: str,
        idempotency_key: str,
        stream: bool,
        attempt_id: str | None = None,
    ) -> tuple[bytes, dict[str, str]]:
        """Transport only: the cell and native router verify execution authority."""
        if isinstance(rendering, str) and rendering in _EVALUATION_RENDERINGS:
            # An evaluation rendering goes to /v1/evaluations only.
            raise ValueError("registered model input is invalid")
        return _registered_envelope(
            session_id=self._platform_session_id,
            rendering=rendering,
            request_body=request_body,
            work_nonce=work_nonce,
            input_blinder=input_blinder,
            idempotency_key=idempotency_key,
            stream=stream,
            attempt_id=attempt_id,
            attempt_renderings=_ATTEMPT_RENDERINGS,
        )

    async def complete_registered_response(
        self,
        *,
        rendering: str,
        request_body: str,
        work_nonce: str,
        input_blinder: str,
        idempotency_key: str,
        attempt_id: str | None = None,
    ) -> dict[str, Any]:
        """Send one cell-rendered stream:false request under this work's bearer.

        The original request string, nonce, private blinder and retry key must
        come from the caller's registered work. No retry or fallback is made.
        V2 also carries this invocation's acquired attempt ID, never a new key.
        A response is not a cell result commit, settlement or no-I/O proof.
        """
        body, headers = self._registered_request(
            rendering=rendering,
            request_body=request_body,
            work_nonce=work_nonce,
            input_blinder=input_blinder,
            idempotency_key=idempotency_key,
            stream=False,
            attempt_id=attempt_id,
        )
        async with self._session.post(
            f"{self._base_url}/v1/llm/responses",
            data=body,
            headers=headers,
            allow_redirects=False,
        ) as response:
            if response.status != 200:
                error = await _registered_rejection(response)
                raise error
            decoded = await _decode_json(response, strict=True)
            if "error" in decoded:
                raise _event_error(decoded)
            if not decoded:
                raise RelayError("Router returned a malformed response", retryable=True)
            _report_llm_leg(response)
            return decoded

    async def stream_registered_response(
        self,
        *,
        rendering: str,
        request_body: str,
        work_nonce: str,
        input_blinder: str,
        idempotency_key: str,
        attempt_id: str | None = None,
    ) -> AsyncIterator[tuple[str, dict[str, Any]]]:
        """Stream one exact registered stream:true request, without a new key.

        Never reconstruct the provider body from parsed JSON, add unknown fields to
        the protected envelope, follow redirects or retry an uncertain send.
        Success is delivered only after clean HTTP EOF: malformed payloads or
        additional events after the terminal cannot be hidden by early return.
        """
        body, headers = self._registered_request(
            rendering=rendering,
            request_body=request_body,
            work_nonce=work_nonce,
            input_blinder=input_blinder,
            idempotency_key=idempotency_key,
            stream=True,
            attempt_id=attempt_id,
        )
        async with self._session.post(
            f"{self._base_url}/v1/llm/responses",
            data=body,
            headers=headers,
            allow_redirects=False,
        ) as response:
            if response.status != 200:
                error = await _registered_rejection(response)
                raise error
            _report_llm_leg(response)
            request_id = _response_request_id(response)
            terminal = None
            try:
                async with _stream_failures(request_id):
                    async for event, payload in _sse_events(response, strict=True):
                        if terminal is not None:
                            raise RelayError(
                                "relay stream sent events after its terminal",
                                retryable=False,
                            )
                        if event not in _REGISTERED_EVENTS:
                            raise RelayError(
                                "relay stream sent an unsupported event",
                                retryable=False,
                            )
                        if event == "error":
                            raise _event_error(payload)
                        if event == "response.completed":
                            terminal = payload
                        else:
                            yield event, payload
            except RelayError as error:
                # A terminal already consumed by the parser is kept from callers
                # if the tail breaks. aiohttp can also discard unread frames on
                # connection loss. Those attempts have an unknown delivery outcome.
                error.incomplete_stream = terminal is None and (
                    error.incomplete_stream
                    or error.retryable
                    and not error.code
                    and isinstance(
                        error.__cause__,
                        (
                            aiohttp.ClientConnectionError,
                            aiohttp.ClientPayloadError,
                            OSError,
                        ),
                    )
                )
                raise
            if terminal is None:
                raise RelayError(
                    "relay stream ended without a terminal event",
                    retryable=True,
                    request_id=request_id,
                    incomplete_stream=True,
                )
            yield "response.completed", terminal

    async def stream_response(
        self, request: dict[str, Any], *, idempotency_key: str | None = None
    ) -> AsyncIterator[tuple[str, dict[str, Any]]]:
        """Stream a response; socket failures never authorize a fresh attempt.

        `idempotency_key` is the request's `Idempotency-Key`, a fresh UUID by
        default. A caller sets it when the key carries meaning to the relay's
        cell, such as a model recovery probe's: 1 to 256 visible ASCII
        characters, which the relay and the native Gateway socket both take.
        """
        try:
            async for event in self._stream_response(
                request, idempotency_key=idempotency_key
            ):
                yield event
        except RelayError as error:
            if not self._native_socket:
                raise
            raise RelayError(
                "Native relay LLM request failed",
                code=error.code,
                request_id=error.request_id,
                retryable=False,
                http_status=error.http_status,
                admission_cancelled=error.admission_cancelled,
                retry_after_seconds=error.retry_after_seconds,
            ) from None
        except (aiohttp.ClientError, OSError, TimeoutError, asyncio.TimeoutError):
            if not self._native_socket:
                raise
            raise RelayError(
                "Native relay LLM transport failed", retryable=False
            ) from None

    def _on_single_reply_lane(self) -> None:
        """A paired grant serializes generation, evaluation and synthesis.

        Called in this response's reading task before any event. This hint
        may delay a consumer. It never permits work or bypasses admission.
        """

    async def _stream_response(
        self, request: dict[str, Any], *, idempotency_key: str | None = None
    ) -> AsyncIterator[tuple[str, dict[str, Any]]]:
        """POST /v1/llm/responses with stream=true, yielding (event, payload).

        `request` is sent as-is. An optional top-level `reasoning_effort`
        (see `ReasoningEffort`) controls reasoning; the framework LLM classes
        validate it before it gets here.

        Every stream carries exactly one terminal event: response.completed on
        success — yielded to the caller — or error, raised as RelayError. A
        socket that closes without either was truncated and raises too.
        """

        if idempotency_key is None:
            idempotency_key = str(uuid.uuid4())
        elif not isinstance(idempotency_key, str) or not re.fullmatch(
            r"[\x21-\x7e]{1,256}", idempotency_key
        ):
            raise ValueError(
                "an explicit idempotency_key is 1 to 256 visible ASCII characters"
            )
        body = dict(request)
        body["stream"] = True
        headers = {
            "Idempotency-Key": idempotency_key,
            "Accept": "text/event-stream",
        }
        if self._platform_session_id:
            headers["Speko-Client-Session-ID"] = self._platform_session_id
        async with self._session.post(
            f"{self._base_url}/v1/llm/responses", json=body, headers=headers
        ) as response:
            if response.status != 200:
                envelope = await _decode_json(response)
                failure = _envelope_error(response.status, envelope)
                if (
                    response.status == 504
                    and "Speko-Request-ID" not in response.headers
                ):
                    failure.admission_cancelled = cancelled_open(
                        envelope, idempotency_key
                    )
                if response.status in (401, 429) and not failure.request_id:
                    failure.request_id = _response_request_id(response)
                if response.status == 429:
                    # The router sends Retry-After as an integer number of
                    # seconds. Only the response header carries this hint.
                    delay = response.headers.get("Retry-After", "").strip()
                    if re.fullmatch(r"[0-9]{1,10}", delay):
                        failure.retry_after_seconds = int(delay)
                raise failure
            _report_llm_leg(response)
            request_id = _response_request_id(response)
            if (
                self._platform_session_id
                and request_id
                and response.headers.get("Speko-Reply-Concurrency") == "1"
            ):
                self._on_single_reply_lane()
            terminal = False
            async with _stream_failures(request_id):
                async for event, payload in _sse_events(response):
                    if event == "error":
                        raise _event_error(payload)
                    yield event, payload
                    if event in _TERMINAL_EVENTS:
                        terminal = True
            if not terminal:
                raise RelayError(
                    "relay stream ended without a terminal event",
                    retryable=True,
                    request_id=request_id,
                )


def _response_request_id(response: aiohttp.ClientResponse) -> str:
    return str(response.headers.get("Speko-Request-ID", ""))


@contextlib.asynccontextmanager
async def _stream_failures(request_id: str) -> AsyncIterator[None]:
    """Name the relay request on a failure after its headers arrived.

    A stream that fails mid-way (a dropped connection, a malformed or truncated
    stream) raises RelayError carrying the `Speko-Request-ID`, so a caller can
    cancel that request at the cell. A connection error becomes a retryable
    RelayError, which adapters already treat as a connection failure.
    """
    try:
        yield
    except RelayError as error:
        if not error.request_id:
            error.request_id = request_id
        raise
    except (
        aiohttp.ClientError,
        aiohttp.http_exceptions.HttpProcessingError,
        OSError,
        asyncio.TimeoutError,
    ) as error:
        # The pure-Python HTTP parser raises its framing errors (for example
        # TransferEncodingError) outside aiohttp.ClientError.
        raise RelayError(
            "relay stream connection failed", retryable=True, request_id=request_id
        ) from error


def _report_llm_leg(response: aiohttp.ClientResponse) -> None:
    """Bind the relay request ID to the active conversation probe, if any.

    The `Speko-Request-ID` header is the relay's identity namespace for this
    LLM leg — the only identifier the profiler can use to join relay-side
    records to a caller turn. Strictly a no-op when no probe is active.
    """

    request_id = str(response.headers.get("Speko-Request-ID", ""))
    if request_id:
        _report_probe_leg("llm", request_id=request_id)


def _report_evaluation_leg(
    response: aiohttp.ClientResponse,
    probe: ConversationProbe | None,
    turn_id: str | None,
) -> None:
    request_id = str(response.headers.get("Speko-Request-ID", ""))
    if request_id and probe is not None and turn_id:
        probe.report_leg("evaluation", request_id=request_id, expected_turn_id=turn_id)


async def _sse_events(
    response: aiohttp.ClientResponse,
    *,
    strict: bool = False,
) -> AsyncIterator[tuple[str, dict[str, Any]]]:
    # JSONDecodeError, UnicodeDecodeError, and aiohttp's line-limit overrun
    # are all ValueError: a stream that cannot be parsed is normalized to a
    # retryable RelayError so it stays inside the adapter's connection-error
    # classification instead of escaping as a raw decoding exception.
    event = ""
    event_seen = False
    data_lines: list[str] = []
    size, malformed = 0, False
    try:
        async for raw_line in response.content:
            if strict:
                size += len(raw_line)
                if size > _REGISTERED_RESPONSE_LIMIT:
                    raise ValueError()
                # aiohttp splits on LF. A bare CR could otherwise hide another
                # event inside a comment. Registered streams accept LF/CRLF
                # only; reject any other CR before interpreting the line.
                if b"\r" in raw_line.removesuffix(b"\r\n"):
                    raise ValueError()
            line = raw_line.decode("utf-8").rstrip("\r\n")
            if line == "":
                if strict and (event_seen or data_lines):
                    if not data_lines:
                        raise ValueError()
                    yield (
                        event or "message",
                        _strict_response_json("\n".join(data_lines)),
                    )
                elif event and data_lines:
                    payload = json.loads("\n".join(data_lines))
                    if isinstance(payload, dict):
                        yield event, payload
                event = ""
                event_seen = False
                data_lines = []
                continue
            if line.startswith(":"):
                continue
            field, _, value = line.partition(":")
            value = value.removeprefix(" ")
            if field == "event":
                if strict and event_seen:
                    raise ValueError()
                event = value
                event_seen = True
            elif field == "data":
                data_lines.append(value)
        if event or data_lines or strict and event_seen:
            # EOF does not dispatch an SSE event. Even valid terminal JSON is
            # incomplete until the frame's empty-line delimiter was received.
            raise RelayError(
                "relay stream ended with an unterminated event",
                retryable=True,
                incomplete_stream=strict,
            )
    except (ValueError, TypeError, RecursionError, OverflowError) as err:
        if not strict:
            if not isinstance(err, ValueError):
                raise
            raise RelayError(
                "relay stream sent a malformed event", retryable=True
            ) from err
        malformed = True
    if malformed:
        # No original payload/parser error, even in __context__.
        raise RelayError("relay stream sent a malformed event", retryable=False)


def _registered_idempotency_key(value: str) -> bool:
    # Relay keys are opaque and bounded to 256 UTF-8 bytes. Refuse HTTP field
    # controls or surrounding OWS, which a receiver would trim and thus change
    # the original retry identity. Interior spaces/tabs and Unicode stay exact.
    if not isinstance(value, str) or not value.strip() or value.strip(" \t") != value:
        return False
    try:
        return len(value.encode("utf-8")) <= 256 and all(
            (ord(char) >= 32 and ord(char) != 127) or char == "\t" for char in value
        )
    except UnicodeError:
        return False


def _registered_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError()
        result[key] = value
    return result


def _invalid_registered_constant(_value: str) -> Any:
    raise ValueError()


def _strict_response_json(data: str | bytes) -> dict[str, Any]:
    value = json.loads(
        data.decode("utf-8") if isinstance(data, bytes) else data,
        object_pairs_hook=_registered_object,
        parse_constant=_invalid_registered_constant,
    )
    if not isinstance(value, dict):
        raise TypeError()
    # Check escaped invalid Unicode and overflowing JSON fractions too. Keep
    # the original values: raw tool arguments remain unparsed string content.
    json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
    return value


def _registered_envelope(
    *,
    session_id: object,
    rendering: str,
    request_body: str,
    work_nonce: str,
    input_blinder: str,
    idempotency_key: str,
    stream: bool | None,
    attempt_id: str | None,
    attempt_renderings: set[str],
) -> tuple[bytes, dict[str, str]]:
    """The attempt envelope of one registered request, and its headers.

    `stream`: the body's own `stream` must be this value; None means an
    evaluation body: exactly `routing`, `state` and `questions`. A rendering in
    `attempt_renderings` needs an attempt id; any other refuses one.
    """
    if not isinstance(session_id, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9._:/-]{0,199}", session_id
    ):
        raise ValueError("a valid session_id is required for registered model input")
    if not _registered_idempotency_key(idempotency_key):
        raise ValueError("a bounded explicit idempotency_key is required")
    try:
        if (
            not isinstance(rendering, str)
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]{0,127}", rendering)
            or not isinstance(work_nonce, str)
            or not re.fullmatch(r"[0-9a-f]{64}", work_nonce)
            or not isinstance(input_blinder, str)
            or not re.fullmatch(r"[0-9a-f]{64}", input_blinder)
            or not isinstance(request_body, str)
            or not 0 < len(request_body.encode("utf-8")) <= 262144
        ):
            raise ValueError()
        if rendering in attempt_renderings:
            if not isinstance(attempt_id, str) or not re.fullmatch(
                r"[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}",
                attempt_id,
            ):
                raise ValueError()
        elif attempt_id is not None:
            raise ValueError()
        # Inspect mode without rewriting a byte of the registered request.
        # Reject ambiguous JSON rather than accepting a last-property wins
        # interpretation of the stream setting, and escaped invalid Unicode or
        # overflowing numbers the relay would refuse (the response rules).
        value = _strict_response_json(request_body)
        if stream is None:
            # An evaluation body: exactly the profile's top-level fields.
            if (
                set(value) != _EVALUATION_FIELDS
                or not isinstance(value["routing"], dict)
                or not isinstance(value["questions"], dict)
            ):
                raise ValueError()
        elif value.get("stream") is not stream:
            raise ValueError()
    except (ValueError, TypeError, RecursionError, OverflowError):
        raise ValueError("registered model input is invalid") from None
    envelope = {
        "speko_work_nonce": work_nonce,
        "speko_input_blinder": input_blinder,
        "speko_model_rendering": rendering,
        "speko_model_request": request_body,
    }
    if attempt_id is not None:
        envelope["speko_model_attempt_id"] = attempt_id
    return json.dumps(envelope, ensure_ascii=False, separators=(",", ":")).encode(
        "utf-8"
    ), {
        "Idempotency-Key": idempotency_key,
        "Speko-Client-Session-ID": session_id,
        "Content-Type": "application/json",
        "Accept": "text/event-stream" if stream else "application/json",
    }


async def _registered_rejection(response: aiohttp.ClientResponse) -> RelayError:
    decoded = None
    try:
        decoded = await _decode_json(response, strict=True)
    except (RelayError, aiohttp.ClientConnectionError, aiohttp.ClientPayloadError):
        pass
    if decoded is None:
        # A non-JSON or ambiguous error body cannot become success or override
        # the original HTTP status. Preserve fixed status-only diagnostics.
        return RelayError(
            f"Router rejected request (HTTP {response.status})",
            retryable=response.status >= 500,
            http_status=response.status,
        )
    return _envelope_error(response.status, decoded)


async def _decode_json(
    response: aiohttp.ClientResponse, *, strict: bool = False
) -> dict[str, Any]:
    if strict:
        result = None
        try:
            chunks, size = [], 0
            async for chunk in response.content.iter_chunked(65536):
                size += len(chunk)
                if size > _REGISTERED_RESPONSE_LIMIT:
                    raise ValueError()
                chunks.append(chunk)
            result = _strict_response_json(b"".join(chunks))
        except (ValueError, TypeError, UnicodeError, RecursionError, OverflowError):
            pass
        if result is None:
            raise RelayError("Router returned a malformed response", retryable=False)
        return result
    try:
        value = await response.json(content_type=None)
    except (aiohttp.ContentTypeError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def _envelope_error(status: int, body: dict[str, Any]) -> RelayError:
    error = body.get("error")
    if not isinstance(error, dict):
        return RelayError(
            f"Router rejected request (HTTP {status})",
            retryable=status >= 500,
            http_status=status,
        )
    return RelayError(
        f"Router rejected request ({error.get('code', '')}, HTTP {status})",
        code=str(error.get("code", "")),
        retryable=bool(error.get("retryable", status >= 500)),
        request_id=str(error.get("request_id", "")),
        http_status=status,
    )


def _event_error(payload: dict[str, Any]) -> RelayError:
    error = payload.get("error")
    if not isinstance(error, dict):
        return RelayError("relay stream failed", retryable=True)
    return RelayError(
        f"relay stream failed ({error.get('code', '')})",
        code=str(error.get("code", "")),
        retryable=bool(error.get("retryable", False)),
        request_id=str(error.get("request_id", "")),
    )
