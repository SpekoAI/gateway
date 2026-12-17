"""Connection preparation and explicit native relay socket transport."""

from __future__ import annotations

import asyncio
import hashlib
import re
from pathlib import Path
from weakref import WeakKeyDictionary

import aiohttp
from yarl import URL

NATIVE_SOCKET_ORIGIN = "http://speko-gateway"
NATIVE_LOCAL_AUTHORIZATION = "Speko-Local-Authorization"
_PLATFORM_SESSION_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,199}")

# The relay's first header deadline is 5 s from accept. A prepared socket
# has yet to send HTTP, so aiohttp's normal idle keepalive is too long.
_FIRST_HEADER_BUDGET = 3.5


class RelayTCPConnector(aiohttp.TCPConnector):
    """Expire unclaimed TLS sockets before handing them to a real request."""

    def __init__(self, **options):
        super().__init__(**options)
        self._unclaimed = WeakKeyDictionary()

    async def connect(self, req, traces, timeout, *, preparing=False):
        loop = asyncio.get_running_loop()
        while True:
            started = loop.time()
            connection = await super().connect(req, traces, timeout)
            # No await between borrowing a connection and closing or returning
            # it. No HTTP has been sent, even when discarding an expired one.
            protocol = connection.protocol
            deadline = self._unclaimed.get(protocol)
            if deadline is not None and loop.time() >= deadline:
                self._unclaimed.pop(protocol)
                connection.close()
                continue
            if preparing:
                # Repeated preparation cannot move the first-header deadline.
                self._unclaimed.setdefault(protocol, started + _FIRST_HEADER_BUDGET)
            elif deadline is not None:
                self._unclaimed.pop(protocol)
            return connection


async def prepare_https(session: aiohttp.ClientSession, origin: str) -> bool:
    """Leave an idle TLS connection in this client's own pool. Never send HTTP."""
    connector = session.connector
    if not isinstance(connector, RelayTCPConnector) or session.closed:
        return False

    async def connect() -> bool:
        url = URL(origin)
        if (
            url.scheme != "https"
            or not url.host
            or url.user is not None
            or url.password is not None
        ):
            return False
        # The connector needs the real origin and normal TLS verification.
        # No session headers, token, content or request send. Return the
        # socket synchronously before cancellation can strand a pool slot.
        request = aiohttp.ClientRequest("POST", url, loop=asyncio.get_running_loop())
        connection = await connector.connect(
            request,
            traces=[],
            timeout=aiohttp.ClientTimeout(sock_connect=2),
            preparing=True,
        )
        connection.release()
        return True

    try:
        return await asyncio.wait_for(connect(), 2)
    except (
        aiohttp.ClientError,
        OSError,
        asyncio.TimeoutError,
        ValueError,
        RuntimeError,
    ):
        # Optional preparation has no bearing on admission or retry policy.
        return False


def cancelled_open(body: dict, key: str | None) -> bool:
    """Only the first, pre-dispatch refusal can carry a voice cancellation."""
    error = body.get("error")
    return (
        isinstance(key, str)
        and re.fullmatch(
            r"(?:pickup-primary-stt:)?voice-open-v1:[0-9a-f]{8}-[0-9a-f]{4}-"
            r"4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
            key,
        )
        is not None
        and isinstance(error, dict)
        and error.get("code") == "request_timeout"
        and error.get("retryable") is False
        and "request_id" not in error
        and "request_id" not in body
        and error.get("admission_cancelled_sha256")
        == hashlib.sha256(key.encode("ascii")).hexdigest()
    )


def reserved_nova_miss(body: dict, key: str) -> bool:
    """Only a fresh, pre-redemption refusal proves that the slot was not spent."""
    error = body.get("error")
    return (
        body.keys() == {"type", "error"}
        and body["type"] == "error"
        and isinstance(error, dict)
        and error.keys() <= {"code", "retryable", "message", "hint", "stt_slot_miss_sha256"}
        and isinstance(error.get("message", ""), str)
        and isinstance(error.get("hint", ""), str)
        and error.get("code") == "concurrency_exhausted"
        and error.get("retryable") is False
        and error.get("stt_slot_miss_sha256") == hashlib.sha256(key.encode("ascii")).hexdigest()
    )


def validate_session_id(session_id: str) -> None:
    # Match speko.agents.v1's opaque identity grammar without normalization.
    # The cell still authenticates its binding to the model credential.
    if not isinstance(session_id, str) or not _PLATFORM_SESSION_ID.fullmatch(session_id):
        raise ValueError("A valid platform session identifier is required")


def socket_headers(
    *, socket_path: str, local_auth_token: str | None, api_key: str, session_id: str
) -> dict[str, str]:
    if not socket_path or not Path(socket_path).is_absolute():
        raise ValueError("An absolute native Gateway socket_path is required")
    if not local_auth_token or any(
        ord(char) < 33 or ord(char) > 126 for char in local_auth_token
    ):
        raise ValueError("Native Gateway local_auth_token is required")
    if not api_key.startswith("sk_speko_") or any(
        ord(char) < 33 or ord(char) > 126 for char in api_key
    ):
        raise ValueError("A Speko model credential is required")
    validate_session_id(session_id)
    return {NATIVE_LOCAL_AUTHORIZATION: f"Bearer {local_auth_token}"}


def reject_redirects() -> aiohttp.TraceConfig:
    trace = aiohttp.TraceConfig()

    async def reject(*_):
        # A redirect cannot move either the model bearer or socket credential.
        from .relay import RelayError

        raise RelayError("Relay redirects are not accepted", retryable=False)

    trace.on_request_redirect.append(reject)
    return trace
