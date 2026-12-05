"""The clean close of a relay stream: session.close, then the relay's terminal
frame, then the socket.

The edge settles a report-billed stream from its connector's report. After a
``session.close`` it waits for that report for as long as the provider's close
takes, but a socket closed before the terminal frame loses it, and a socket
closed with no ``session.close`` leaves the report a 2 s race. So a stream
that ends its own session sends ``session.close`` and keeps reading, dropping
what still arrives (a trailing final, ``speech.ended``), until
``session.closed``, an error frame or the relay's own close, for at most the
close bound. Past the bound the socket is closed anyway: the stream is
abandoned and its receipt may stay pending.

Each close logs one line, with ``provider``, ``kind``, ``close_wait_ms`` and
``outcome`` (``closed`` or ``abandoned``), so the real drain can be measured
and abandoned closes counted. A continuing STT stream closed while it is
reconnecting (before its replay has caught up) is abandoned with
``reason=replay``: its replacement socket is closed with no ``session.close``,
so that receipt is left to the edge's 2 s departure wait. A known limit.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any

import aiohttp

# With the 1 s socket close below, one stream's close takes at most
# 3.5 + 1 = 4.5 s, inside the agent worker's 5 s call teardown.
CLOSE_TIMEOUT_SECONDS = 3.5
# The socket close after the settle, bounded on its own: a relay that never
# answers the close frame would otherwise hold it for aiohttp's own timeout.
SOCKET_CLOSE_SECONDS = 1.0

_log = logging.getLogger("speko_gateway.close")

TIMEOUTS = (asyncio.TimeoutError, TimeoutError)
_TERMINAL = frozenset({"session.closed", "error"})


def check_close_timeout(value: float) -> float:
    if not value > 0:
        raise ValueError("close_timeout must be positive")
    return float(value)


async def drain_to_terminal(
    websocket: aiohttp.ClientWebSocketResponse, timeout: float
) -> bool:
    """Read and drop frames until the relay ends the stream, for at most
    timeout seconds. True when the relay ended it: its terminal frame or its
    close. False on the bound or a socket that failed under the read."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    messages = websocket.__aiter__()
    while True:
        remaining = deadline - loop.time()
        if remaining <= 0:
            return False
        try:
            message = await asyncio.wait_for(messages.__anext__(), remaining)
        except StopAsyncIteration:
            # aiohttp ends the iteration at any close: only the relay's own
            # normal close (1000) ends the stream; a drop (1006) does not.
            return getattr(websocket, "close_code", None) == 1000
        except TIMEOUTS:
            return False
        except (aiohttp.ClientError, ConnectionError, RuntimeError):
            return False
        if message.type is aiohttp.WSMsgType.TEXT:
            try:
                payload = json.loads(message.data)
            except ValueError:
                continue
            kind = payload.get("type") if isinstance(payload, dict) else None
            if isinstance(kind, str) and kind in _TERMINAL:
                return True
            continue
        if message.type is aiohttp.WSMsgType.CLOSE:
            return message.data == 1000
        if message.type in (aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.CLOSED):
            return False
        if message.type is aiohttp.WSMsgType.ERROR:
            return False
        # BINARY: audio nobody reads any more.


def log_close(
    metadata: dict[str, Any],
    kind: str,
    started: float,
    outcome: str,
    reason: str = "",
) -> None:
    route = metadata.get("route")
    route = route if isinstance(route, dict) else {}
    provider = str(route.get("provider", ""))
    wait_ms = int((time.monotonic() - started) * 1000)
    _log.info(
        "relay stream close provider=%s kind=%s close_wait_ms=%d outcome=%s%s",
        provider,
        kind,
        wait_ms,
        outcome,
        f" reason={reason}" if reason else "",
        extra={
            "provider": provider,
            "model": str(route.get("model", "")),
            "kind": kind,
            "close_wait_ms": wait_ms,
            "outcome": outcome,
            "reason": reason,
            "request_id": str(metadata.get("request_id", "")),
        },
    )
