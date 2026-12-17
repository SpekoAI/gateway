"""Session-bound STT/TTS over the router's native execution-grant streams.

Credentials are explicit and remain on this client. The relay obtains its
execution grant from the cell before provider I/O; this client neither obtains
provider keys nor borrows a process-wide Gateway plan or credential.
"""

from __future__ import annotations

import asyncio
import ipaddress
import json
import logging
import re
import sys
import time
import uuid
import weakref
from collections.abc import AsyncIterator, Callable
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from ._clean_close import (
    CLOSE_TIMEOUT_SECONDS,
    SOCKET_CLOSE_SECONDS,
    check_close_timeout,
    drain_to_terminal,
    log_close,
)
from ._clean_close import (
    TIMEOUTS as _TIMEOUTS,
)
from ._relay_continuation import (
    _RELAY_CODES,
    ContinuingSpeechSession,
    DialCancelled,
    DialRefused,
    DialUnknown,
)
from ._relay_socket import (
    NATIVE_SOCKET_ORIGIN,
    RelayTCPConnector,
    cancelled_open,
    prepare_https,
    reserved_nova_miss,
    socket_headers,
    validate_session_id,
)
from ._user_agent import USER_AGENT
from .client import (
    _NOVA_ENDPOINT_MS,
    _NOVA_QUIET_MS,
    CanonicalEvent,
    GatewayError,
    NovaPosition,
    SessionConfig,
)

_log = logging.getLogger(__name__)

_EVENTS = {
    "stt": {"transcript.delta", "transcript.final", "usage.updated", "speech.ended"},
    "tts": {
        "utterance.started",
        "utterance.done",
        "utterance.timings",
        "usage.updated",
    },
}
_EVENT_NAMES = {
    "utterance.started": "audio.started",
    "utterance.done": "audio.done",
    "utterance.timings": "audio.timings",
    "usage.updated": "usage.progress",
}


def _error(payload: dict[str, Any], *, status: int | None = None) -> GatewayError:
    value = payload.get("error", payload)
    value = value if isinstance(value, dict) else {}
    code = value.get("code", "")
    # Only the Router's closed code set passes: the code reaches integration
    # logs, so unknown text never does.
    if not isinstance(code, str) or code not in _RELAY_CODES:
        code = ""
    request_id = value.get("request_id", "")
    if not isinstance(request_id, str) or not re.fullmatch(r"[!-~]{1,256}", request_id):
        request_id = ""
    error = GatewayError(
        "Relay speech request failed",
        code=code,
        source="relay",
        request_id=request_id,
        status=status,
        # A relay retry hint does not prove that this model request did no I/O.
        # Framework retries open a new request and could charge it twice.
        retryable=False,
    )
    # Stream continuation reads the relay's own hint to decide on a new
    # session; it never reaches framework retries.
    error.relay_retryable = value.get("retryable") is True  # type: ignore[attr-defined]
    return error


def _unique_fields(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value = dict(pairs)
    if len(value) != len(pairs):
        raise ValueError("Duplicate reply field")
    return value


def _json(message: aiohttp.WSMessage, *, strict: bool = False) -> dict[str, Any]:
    if message.type is not aiohttp.WSMsgType.TEXT:
        raise GatewayError("Relay speech protocol failed", retryable=False)
    try:
        value = json.loads(message.data, object_pairs_hook=_unique_fields if strict else None)
    except (ValueError, TypeError):
        raise GatewayError("Relay speech protocol failed", retryable=False) from None
    if not isinstance(value, dict) or not isinstance(value.get("type"), str):
        raise GatewayError("Relay speech protocol failed", retryable=False)
    return value


async def _close_socket(websocket: aiohttp.ClientWebSocketResponse) -> None:
    try:
        await asyncio.wait_for(websocket.close(), SOCKET_CLOSE_SECONDS)
    except (*_TIMEOUTS, ConnectionError, aiohttp.ClientError, RuntimeError):
        pass


def reserved_nova_options(options: object) -> dict[str, Any] | None:
    """Snapshot the supported options, or return None for ordinary admission only."""
    if options is None or (isinstance(options, dict) and not options):
        return {}
    if not isinstance(options, dict) or options.keys() != {"provider_options"}:
        return None
    providers = options["provider_options"]
    if not isinstance(providers, dict) or providers.keys() != {"deepgram"}:
        return None
    flags = providers["deepgram"]
    if not isinstance(flags, dict) or flags.keys() != {"smart_format"}:
        return None
    # Equality also accepts the number 1. Only the boolean default is supported.
    if flags["smart_format"] is not True:
        return None
    return {"provider_options": {"deepgram": {"smart_format": True}}}


class RelaySpeechClient:
    """One model credential and platform session, with no environment fallback.

    Supply ``credential_source='managed'`` to the LiveKit/Pipecat integrations
    using this client. A worker's TTS original voice stays blank: its cell signs
    the compiled voice override. Caller-provided voices are forwarded unchanged
    and remain subject to the cell's policy.

    ``close_timeout`` (default 3.5 s) bounds a plain relay stream's own clean
    close: the session.close and the read to the relay's terminal frame
    (``_clean_close.py``). The socket close after it is bounded at 1 s, so one
    stream's close takes at most 3.5 + 1 = 4.5 s, inside an agent worker's 5 s
    call teardown. A continuing STT stream (``auto_reconnect``) closes as
    before.
    """

    def __init__(
        self,
        *,
        api_key: str,
        session_id: str,
        base_url: str | None = None,
        setup_timeout: float = 15,
        socket_path: str | None = None,
        local_auth_token: str | None = None,
        close_timeout: float = CLOSE_TIMEOUT_SECONDS,
    ) -> None:
        # How long a stream's own close waits for the relay's terminal frame.
        self._close_timeout = check_close_timeout(close_timeout)
        if not api_key.startswith("sk_speko_") or any(
            ord(char) < 33 or ord(char) > 126 for char in api_key
        ):
            raise ValueError("A Speko model credential is required")
        validate_session_id(session_id)
        local_headers: dict[str, str] = {}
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
        if base_url is None:
            raise ValueError("A configured relay origin or native socket is required")
        parsed = urlsplit(base_url)
        loopback = parsed.hostname == "localhost"
        try:
            loopback = (
                loopback or ipaddress.ip_address(parsed.hostname or "").is_loopback
            )
        except ValueError:
            pass
        if socket_path is None and (
            parsed.scheme not in {"https", "http"}
            or not parsed.hostname
            or parsed.scheme == "http"
            and not loopback
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or parsed.path not in {"", "/"}
        ):
            raise ValueError("Relay origin must be HTTPS (HTTP is allowed on loopback)")
        if setup_timeout <= 0:
            raise ValueError("setup_timeout must be positive")
        self._origin = base_url.rstrip("/")
        self._api_key = api_key
        self._platform_session_id = session_id
        self._setup_timeout = setup_timeout
        # Continuing sessions to end when the client closes: one with no
        # audio would otherwise wait for input forever.
        self._continuing: weakref.WeakSet[ContinuingSpeechSession] = weakref.WeakSet()
        self._closing = False
        trace = aiohttp.TraceConfig()

        async def reject_redirect(*_: Any) -> None:
            raise GatewayError("Relay redirects are not accepted", retryable=False)

        trace.on_request_redirect.append(reject_redirect)

        async def identify_request(_session, _context, params):
            # Each connection is its own admission. Callers that do not name
            # one (LiveKit realtime models) get a fresh key, never a shared one.
            params.headers.setdefault("Idempotency-Key", str(uuid.uuid4()))

        trace.on_request_start.append(identify_request)

        async def preserve_rejection(_session, _context, params):
            response = params.response
            if response.status < 400:
                return
            try:
                try:
                    raw = await response.content.readexactly(8193)
                except asyncio.IncompleteReadError as incomplete:
                    raw = incomplete.partial
                value = json.loads(raw) if len(raw) <= 8192 else None
            except (ValueError, aiohttp.ClientError):
                value = None
            finally:
                response.close()
            if (
                isinstance(value, dict)
                and isinstance(value.get("error"), dict)
                and isinstance(value["error"].get("hint"), str)
                and isinstance(value["error"].get("retryable"), bool)
            ):
                raise _error(value, status=response.status)
            raise GatewayError(
                "Relay speech handshake failed",
                source="relay",
                code=f"http_{response.status}",
                status=response.status,
                retryable=False,
            )

        trace.on_request_end.append(preserve_rejection)
        self._session = aiohttp.ClientSession(
            connector=aiohttp.UnixConnector(path=socket_path)
            if socket_path is not None
            else RelayTCPConnector(),
            headers={
                "Authorization": f"Bearer {api_key}",
                "User-Agent": USER_AGENT,
                "Speko-Client-Session-ID": session_id,
                **local_headers,
            },
            trace_configs=[trace],
            timeout=aiohttp.ClientTimeout(total=None, connect=setup_timeout),
        )

    async def prepare_connection(self) -> bool:
        """Open only verified TLS. Never upgrade or configure a provider stream."""
        if self._closing:
            return False
        return await prepare_https(self._session, self._origin)

    async def aclose(self) -> None:
        # Set first: a session that open() registers after this (its dial
        # answered just before) still learns of the close.
        self._closing = True
        for session in list(self._continuing):
            session.client_closed()
        await self._session.close()

    async def open(
        self,
        config: SessionConfig,
        *,
        idempotency_key: str | None = None,
        auto_reconnect: bool | None = None,
        on_open_reply: Callable[[], None] | None = None,
        on_tts_admission: Callable[[str], None] | None = None,
        nova_commit_coverage: bool = False,
        nova_quiet_coverage: bool = False,
    ) -> RelaySpeechSession | ContinuingSpeechSession:
        """Open a native relay speech session.

        ``auto_reconnect`` continues a dropped STT stream on 16-bit PCM in a
        new session that replays the buffered audio and drops the words
        already delivered at the seam; see ``speko_gateway._relay_continuation``.
        Not passed (``None``), only an exact stream continues: one that has
        had a final with ``covered_ms`` (Deepgram Listen on mono PCM, or Soniox on
        mono PCM without Soniox's own translation); before
        that a drop fails the stream with its original error, as a plain
        session does. ``True`` continues every stream; without ``covered_ms``
        it continues from the last timed final or an overlap, and empty commit
        answers or out-of-order finals can move the replay point or merge
        turns. Replayed audio is billed again, as audio of the new session.
        ``session.gap`` marks audio whose transcript cannot be trusted. TTS
        and other encodings open a plain session either way. ``auto_reconnect=False`` opens a plain session
        that fails on a drop. For PCM STT the setting changes the
        ``session.configure`` bytes (TTS and other encodings send the same
        bytes either way), and the relay ties an ``idempotency_key`` to them. So an open that passes
        its own ``idempotency_key`` and no ``auto_reconnect`` keeps the old
        default (a plain session): a retry of an open sent before the upgrade
        matches. Pass ``auto_reconnect=True`` with a key to continue; a key
        replayed with the other setting gets ``idempotency_conflict``.

        For a plain mono PCM Nova-3 stream with local turn detection,
        ``nova_commit_coverage=True`` asks a supporting relay to distinguish
        a stable prefix from the answer to an audio commit. It changes only
        the generated commit ID. Older relays still echo the ID.
        With this option, ``nova_quiet_coverage=True`` also lets
        ``commit_quiet_audio()`` signal an early flush after at least
        128 ms of VAD silence in the STT input. Upgrade the relay before opting in.

        For plain sessions, ``on_open_reply`` runs when the initial configure
        reply arrives, before validation or socket cleanup. For an unkeyed
        TTS open, ``on_tts_admission`` opts into one optional earlier timing
        hint ("slot" or "ordinary"). It never replaces the configure reply.
        """
        session = await self._open_relay_speech(
            config, idempotency_key=idempotency_key, auto_reconnect=auto_reconnect,
            on_open_reply=on_open_reply, on_tts_admission=on_tts_admission,
            nova_commit_coverage=nova_commit_coverage, nova_quiet_coverage=nova_quiet_coverage,
            reserved_nova=False,
        )
        assert session is not None
        return session

    async def open_reserved_nova(
        self,
        config: SessionConfig,
        *,
        nova_quiet_coverage: bool = False,
        on_open_reply: Callable[[], None] | None = None,
    ) -> RelaySpeechSession | None:
        """Use one existing agent reservation. Never request new admission.

        Only a verified pre-redemption miss returns None. An exception may
        follow provider dispatch and must not trigger a replacement open.
        The caller owns a returned session, even if no speech follows.
        """
        # A worker wrapper may override open() to enforce ownership. Its
        # owner must explicitly call this on the underlying transport.
        if type(self) is not RelaySpeechClient:
            raise ValueError("Reserved Nova requires a dedicated relay transport")
        if (
            not self._api_key.startswith("sk_speko_agent_")
            or (config.media or {}).get("sample_rate_hz") != 16000
        ):
            raise ValueError("Reserved Nova requires an agent key and 16 kHz audio")
        session = await self._open_relay_speech(
            config, idempotency_key=f"voice-stt-slot-v1:{uuid.uuid4()}", auto_reconnect=False,
            on_open_reply=on_open_reply, on_tts_admission=None,
            nova_commit_coverage=True, nova_quiet_coverage=nova_quiet_coverage,
            reserved_nova=True,
        )
        assert not isinstance(session, ContinuingSpeechSession)
        return session

    async def _open_relay_speech(
        self,
        config: SessionConfig,
        *,
        idempotency_key: str | None,
        auto_reconnect: bool | None,
        on_open_reply: Callable[[], None] | None,
        on_tts_admission: Callable[[str], None] | None,
        nova_commit_coverage: bool,
        nova_quiet_coverage: bool,
        reserved_nova: bool,
    ) -> RelaySpeechSession | ContinuingSpeechSession | None:
        if on_tts_admission is not None:
            if config.kind != "tts" or idempotency_key is not None:
                raise ValueError("TTS admission timing requires an unkeyed TTS open")
            idempotency_key = f"voice-tts-v1:{uuid.uuid4()}"
        if config.kind not in _EVENTS:
            raise ValueError("RelaySpeechClient supports only STT and TTS")
        execution = config.execution
        if (
            execution.get("credential_source") != "managed"
            or execution.get("provider_route") not in {"auto", "speko_relay"}
            or execution.get("relay_policy") not in {"allowed", "required"}
        ):
            raise ValueError("Native relay speech requires managed relay execution")
        request = config.request
        if request.get("client_session_id") not in (
            None,
            "",
            self._platform_session_id,
        ):
            raise ValueError("The speech request belongs to another platform session")
        provider, model = request.get("provider"), request.get("model")
        fixed_palabra_tts = config.kind == "tts" and provider == "palabra" and model == "auto"
        if (
            not isinstance(provider, str)
            or not isinstance(model, str)
            or not provider
            or provider == "auto"
            or not model
            or (model == "auto" and not fixed_palabra_tts)
        ):
            raise ValueError(
                "Native relay speech requires a concrete provider and model"
            )
        configure: dict[str, Any] = {
            "type": "session.configure.slot_only.v1" if reserved_nova else "session.configure",
            "routing": {"mode": "explicit", "provider": provider, "model": model},
            "audio": dict(config.media or {}) if reserved_nova else config.media,
            "language": request.get("language", ""),
        }
        if config.kind == "tts":
            configure["voice"] = request.get("voice", "")
        options = request.get(config.kind)
        if reserved_nova:
            options = reserved_nova_options(options)
            if options is None:
                raise ValueError("Unsupported reserved Nova STT options")
        if options:
            configure["options"] = options
        if nova_quiet_coverage is not False and (
            nova_quiet_coverage is not True or nova_commit_coverage is not True
        ):
            raise ValueError("nova_quiet_coverage requires nova_commit_coverage=True")
        if nova_commit_coverage is not False:
            media = config.media or {}
            if (
                nova_commit_coverage is not True
                or config.kind != "stt"
                or (provider, model) != ("deepgram", "nova-3")
                or auto_reconnect is not False
                or request.get("turn_events") is True
                or media.get("encoding") != "pcm_s16le"
                or type(media.get("channels")) is not int
                or media["channels"] != 1
                or type(media.get("sample_rate_hz")) is not int
                or media["sample_rate_hz"] <= 0
            ):
                raise ValueError(
                    "nova_commit_coverage requires plain mono PCM Nova-3 STT "
                    "with local turns and auto_reconnect=False"
                )
        # Not passed: continue only exact sessions (covered_ms). An open with
        # the caller's own idempotency_key may retry one sent before the
        # upgrade: its configure bytes stay as they were unless the caller
        # asks for continuation.
        exact_only = auto_reconnect is None
        if auto_reconnect is None:
            auto_reconnect = idempotency_key is None
        turn_events = config.kind == "stt" and request.get("turn_events") is True
        if turn_events:
            # The provider's own end of turn rides plain sessions only: a
            # continued session would replay audio its verdicts already covered.
            if auto_reconnect:
                raise ValueError("turn_events needs auto_reconnect=False")
            configure["turn_events"] = True
        media = config.media or {}
        if (
            auto_reconnect
            and config.kind == "stt"
            and media.get("encoding") == "pcm_s16le"
            and type(media.get("sample_rate_hz")) is int
            and type(media.get("channels")) is int
            and media["sample_rate_hz"] > 0
            and media["channels"] > 0
        ):
            return await self._open_continuing(
                config.kind,
                configure,
                provider,
                model,
                media,
                idempotency_key,
                exact_only=exact_only,
            )
        text_limit = request.get("max_input_characters")
        if text_limit is not None and (type(text_limit) is not int or text_limit <= 0):
            raise ValueError("max_input_characters must be a positive integer")
        websocket: aiohttp.ClientWebSocketResponse | None = None

        async def establish() -> RelaySpeechSession | None:
            nonlocal websocket
            websocket = await self._session.ws_connect(
                f"{self._origin}/v1/{config.kind}/stream",
                headers={"Idempotency-Key": idempotency_key or str(uuid.uuid4())},
                max_msg_size=2 << 20,
                heartbeat=15,
            )
            await websocket.send_json(configure)
            reply = await websocket.receive()
            if on_tts_admission is not None:
                try:
                    first = _json(reply)
                except GatewayError:
                    if on_open_reply is not None:
                        on_open_reply()
                    raise
                if first in (
                    {"type": "session.admission", "path": "slot"},
                    {"type": "session.admission", "path": "ordinary"},
                ):
                    on_tts_admission(first["path"])
                    reply = await websocket.receive()
            if on_open_reply is not None:
                on_open_reply()
            ready = _json(reply, strict=reserved_nova)
            if ready["type"] == "error":
                if reserved_nova and idempotency_key and reserved_nova_miss(ready, idempotency_key):
                    await _close_socket(websocket)
                    return None
                failure = _error(ready)
                if config.kind == "stt":
                    failure.admission_cancelled = cancelled_open(ready, idempotency_key)
                raise failure
            route = ready.get("route")
            if (
                ready["type"] != "session.ready"
                or not isinstance(ready.get("request_id"), str)
                or not ready["request_id"]
                or not isinstance(route, dict)
                or route.get("provider") != provider
                or route.get("model") != model
                or reserved_nova and (
                    ready.get("commit_ids") is not True
                    or not isinstance(ready.get("lease_expires_at"), str)
                    or not ready["lease_expires_at"]
                    or type(ready.get("funded_duration_ms")) is not int
                    or ready["funded_duration_ms"] <= 0
                )
            ):
                raise GatewayError("Relay speech admission failed", retryable=False)
            return RelaySpeechSession(
                websocket,
                config.kind,
                {
                    "session_id": self._platform_session_id,
                    "request_id": ready["request_id"],
                    "route": dict(route),
                    "commit_ids": ready.get("commit_ids") is True,
                    **(
                        {"release_after_reply": True}
                        if config.kind == "tts" and ready.get("release_after_reply") is True
                        else {}
                    ),
                    **(
                        {"prepare_recognition": True}
                        if config.kind == "tts" and ready.get("prepare_recognition") is True
                        else {}
                    ),
                    "turn_events": turn_events and ready.get("turn_events") is True,
                    "turn_silence_updates": config.kind == "stt"
                    and ready.get("turn_silence_updates") is True,
                    **(
                        {"lease_expires_at": ready["lease_expires_at"]}
                        if isinstance(ready.get("lease_expires_at"), str)
                        and ready["lease_expires_at"]
                        else {}
                    ),
                    **(
                        {"funded_duration_ms": ready["funded_duration_ms"]}
                        if isinstance(ready.get("funded_duration_ms"), int)
                        and not isinstance(ready.get("funded_duration_ms"), bool)
                        and ready["funded_duration_ms"] > 0
                        else {}
                    ),
                },
                text_limit=text_limit,
                commit_ids=ready.get("commit_ids") is True,
                nova_commit_coverage=nova_commit_coverage,
                nova_quiet_coverage=nova_quiet_coverage,
                nova_positions=nova_quiet_coverage and media["sample_rate_hz"] == 16_000,
                close_timeout=self._close_timeout,
            )

        try:
            return await asyncio.wait_for(establish(), self._setup_timeout)
        except BaseException as error:
            if websocket is not None:
                if reserved_nova:
                    await _close_socket(websocket)
                else:
                    await websocket.close()
            if isinstance(error, aiohttp.WSServerHandshakeError):
                raise GatewayError(
                    "Relay speech handshake failed",
                    source="relay",
                    code=f"http_{error.status}",
                    status=error.status,
                    retryable=False,
                ) from None
            if isinstance(
                error, (aiohttp.ClientError, TimeoutError, asyncio.TimeoutError)
            ):
                raise GatewayError(
                    "Relay speech connection failed", retryable=False
                ) from None
            raise

    async def _open_continuing(
        self,
        kind: str,
        configure: dict[str, Any],
        provider: str,
        model: str,
        media: dict[str, Any],
        idempotency_key: str | None,
        *,
        exact_only: bool = False,
    ) -> ContinuingSpeechSession:
        """A refused first dial raises the relay's own error, as the plain
        path does."""

        async def dial(
            text: str, key: str, cancelled: Callable[[], bool]
        ) -> tuple[Any, dict[str, Any]]:
            return await self._dial(kind, text, key, provider, model, cancelled)

        first = json.dumps({**configure, "continuation": {}}, separators=(",", ":"))
        try:
            websocket, ready = await dial(
                first, idempotency_key or str(uuid.uuid4()), lambda: False
            )
        except DialRefused as refusal:
            raise refusal.error or GatewayError(
                "Relay speech request failed",
                code=refusal.code,
                source="relay",
                retryable=False,
            ) from None
        except DialUnknown as unknown:
            raise unknown.error or GatewayError(
                "Relay speech connection failed", retryable=False
            ) from None
        session = ContinuingSpeechSession(
            dial=dial,
            configure=configure,
            websocket=websocket,
            ready=ready,
            metadata={
                "session_id": self._platform_session_id,
                "request_id": ready["request_id"],
                "route": dict(ready["route"]),
                **(
                    {"lease_expires_at": ready["lease_expires_at"]}
                    if isinstance(ready.get("lease_expires_at"), str)
                    and ready["lease_expires_at"]
                    else {}
                ),
                **(
                    {"funded_duration_ms": ready["funded_duration_ms"]}
                    if isinstance(ready.get("funded_duration_ms"), int)
                    and not isinstance(ready.get("funded_duration_ms"), bool)
                    and ready["funded_duration_ms"] > 0
                    else {}
                ),
            },
            sample_rate=media["sample_rate_hz"],
            channels=media["channels"],
            exact_only=exact_only,
        )
        self._continuing.add(session)
        if self._closing:
            session.client_closed()
        return session

    async def _dial(
        self,
        kind: str,
        text: str,
        key: str,
        provider: str,
        model: str,
        cancelled: Callable[[], bool],
    ) -> tuple[aiohttp.ClientWebSocketResponse, dict[str, Any]]:
        """One dial: DialRefused when the relay answered with an error,
        DialUnknown when it may or may not have started the request,
        DialCancelled when the stream was cancelled before the configure."""
        websocket: aiohttp.ClientWebSocketResponse | None = None

        async def establish() -> tuple[aiohttp.ClientWebSocketResponse, dict]:
            nonlocal websocket
            websocket = await self._session.ws_connect(
                f"{self._origin}/v1/{kind}/stream",
                headers={"Idempotency-Key": key},
                max_msg_size=2 << 20,
                heartbeat=15,
            )
            if cancelled():
                # No configure went out, so no session started.
                raise DialCancelled()
            await websocket.send_str(text)
            message = await websocket.receive()
            if message.type is not aiohttp.WSMsgType.TEXT:
                raise DialUnknown()
            ready = _json(message)
            if ready["type"] == "error":
                refused = _error(ready)
                # Only a well-formed code goes on: it names the cause in
                # errors and logs.
                raise DialRefused(
                    refused.code or "error",
                    refused.relay_retryable,  # type: ignore[attr-defined]
                    refused,
                )
            route = ready.get("route")
            if (
                ready["type"] != "session.ready"
                or not isinstance(ready.get("request_id"), str)
                or not ready["request_id"]
                or not isinstance(route, dict)
                or route.get("provider") != provider
                or route.get("model") != model
            ):
                raise GatewayError("Relay speech admission failed", retryable=False)
            return websocket, ready

        try:
            return await asyncio.wait_for(establish(), self._setup_timeout)
        except BaseException as error:
            if websocket is not None:
                await websocket.close()
            if isinstance(error, GatewayError) and error.code and error.status:
                if error.code.startswith("http_"):
                    # No relay envelope: a proxy answered. A 5xx proves nothing
                    # about the request behind it.
                    if error.status >= 500:
                        raise DialUnknown(error) from None
                    raise
                raise DialRefused(
                    error.code, getattr(error, "relay_retryable", False), error
                ) from None
            if isinstance(error, aiohttp.WSServerHandshakeError):
                # Answered without an upgrade (a proxy's 200, say): the plain
                # path's error, which a first dial raises as is.
                raise DialUnknown(
                    GatewayError(
                        "Relay speech handshake failed",
                        source="relay",
                        code=f"http_{error.status}",
                        status=error.status,
                        retryable=False,
                    )
                ) from None
            if isinstance(
                error,
                (
                    aiohttp.ClientError,
                    ConnectionError,
                    TimeoutError,
                    asyncio.TimeoutError,
                ),
            ):
                raise DialUnknown() from None
            raise


class RelaySpeechSession:
    """Native controls and events projected onto the shared speech interface."""

    def __init__(
        self,
        websocket: aiohttp.ClientWebSocketResponse,
        kind: str,
        metadata: dict[str, Any],
        *,
        text_limit: int | None = None,
        commit_ids: bool = False,
        nova_commit_coverage: bool = False,
        nova_quiet_coverage: bool = False,
        nova_positions: bool = False,
        close_timeout: float = CLOSE_TIMEOUT_SECONDS,
    ) -> None:
        self._websocket, self._kind, self.metadata = websocket, kind, metadata
        self._speaker_scope = uuid.uuid4().hex if kind == "stt" else None
        self._close_timeout = check_close_timeout(close_timeout)
        self._close_task: asyncio.Future[None] | None = None
        # A reader is iterating the socket now: a close waits for it to see the
        # end instead of reading under it.
        self._receiving = False
        self._ended = asyncio.Event()
        # An owner's clean close is under way (the reader drops trailing
        # frames); the close reads the socket itself; the close was cut short.
        self._closing = self._close_owns_receive = self._aborted = False
        # The relay failed the stream (an error frame): never a clean close.
        self._failed = False
        # The one socket close every closer joins.
        self._shut_task: asyncio.Future[None] | None = None
        self._lock = asyncio.Lock()
        self._finishing = self._closed = self._reading = self._terminal = False
        self._commit_sent_at: float | None = None
        # The relay echoes commit ids: each audio commit sends one, and the
        # final that carries it back is that commit's answer.
        self._commit_ids, self._commit_seq = commit_ids, 0
        self._commit_prefix = "voice-nova-v1:" if nova_commit_coverage else "speko-c"
        self._nova_quiet_coverage = nova_quiet_coverage is True
        self._commits: dict[str, float] = {}
        self._nova_positions = nova_positions and self.nova_quiet_coverage
        self._timed_nova = False
        self._sealed_bytes = 0
        self._written_bytes = 0
        self._zero_tail_bytes = 0
        self._nova_boundaries: dict[str, tuple[int, int]] = {}
        self._text_limit, self._text_characters = text_limit, 0

    @property
    def nova_commit_coverage(self) -> bool:
        """Whether this physical session opted into Nova's correlated coverage markers."""
        return self._commit_prefix == "voice-nova-v1:" and self._commit_ids

    @property
    def nova_quiet_coverage(self) -> bool:
        """Whether an early flush can mark a quiet input tail on this session."""
        return self._nova_quiet_coverage and self.nova_commit_coverage

    def use_timed_nova(self) -> None:
        """Opt into aligned late finals before the first commit on a positioned reader."""
        if self._nova_positions and not self._commit_seq:
            self._timed_nova = True

    def _stamp_commit(self, value: dict[str, Any], prefix: str) -> None:
        # Called under the PCM writer lock. Only new, whole milliseconds on
        # an unbroken sequence of acknowledged intervals can take late words.
        self._commit_sent_at = time.monotonic()
        if not self._commit_ids:
            return
        self._commit_seq += 1
        if self._timed_nova:
            if self._commits or self._written_bytes <= self._sealed_bytes or self._written_bytes % 32:
                self._timed_nova = False
            else:
                self._sealed_bytes = self._written_bytes
                prefix = prefix.replace("voice-nova-", "voice-nova-timed-", 1)
        value["commit_id"] = key = f"{prefix}{self._commit_seq}"
        if self._nova_positions:
            if self._written_bytes % 32 == 0:
                # A timed follow-up to resumed speech uses the ordinary
                # wire marker. Snapshot its bytes too. Only the detector
                # can establish that they came from unpadded input.
                limit = 0
                if not self._commits:
                    if prefix in ("voice-nova-timed-q128-v1:", "voice-nova-timed-v1:"):
                        limit = _NOVA_ENDPOINT_MS
                    elif prefix == "voice-nova-q128-v1:":
                        limit = _NOVA_QUIET_MS
                self._nova_boundaries[key] = (
                    self._written_bytes // 32,
                    min(limit, self._zero_tail_bytes // 32),
                )
            self._zero_tail_bytes = 0
        self._commits[key] = self._commit_sent_at

    async def _send(self, value: dict[str, Any] | bytes, *, commit_prefix: str | None = None) -> None:
        async with self._lock:
            if self._closed or self._finishing:
                if isinstance(value, dict) and value["type"] == "session.close":
                    return
                raise GatewayError("Relay speech session is closed", retryable=False)
            if isinstance(value, bytes):
                await self._websocket.send_bytes(value)
                if self._nova_positions:
                    self._written_bytes += len(value)
                    # Count bytes across packet boundaries without retaining PCM.
                    limit = _NOVA_ENDPOINT_MS * 32
                    tail = value[-limit:]
                    used = len(tail.rstrip(b"\0"))
                    self._zero_tail_bytes = (
                        len(tail) - used if used
                        else min(limit, self._zero_tail_bytes + len(tail))
                    )
            else:
                if commit_prefix is not None:
                    self._stamp_commit(value, commit_prefix)
                characters = (
                    len(value["text"]) if value["type"] == "input.append" else 0
                )
                if (
                    self._text_limit is not None
                    and self._text_characters + characters > self._text_limit
                ):
                    raise GatewayError(
                        "Relay speech input limit exceeded", retryable=False
                    )
                if value["type"] == "session.close":
                    # Before the write: a write that is cancelled after its
                    # frame reached the transport must not let a later close
                    # send a second session.close.
                    self._finishing = True
                await self._websocket.send_json(value)
                self._text_characters += characters

    async def send_audio(self, data: bytes | bytearray | memoryview) -> None:
        if self._kind != "stt":
            raise ValueError("Audio input requires STT")
        await self._send(bytes(data))

    async def commit_audio(self) -> None:
        await self._commit_audio(self._commit_prefix)

    async def commit_quiet_audio(self) -> None:
        """Flush early after at least 128 ms of VAD silence in the STT input.

        Sessions without the quiet opt-in send an ordinary commit.
        """
        await self._commit_audio("voice-nova-q128-v1:" if self.nova_quiet_coverage else self._commit_prefix)

    async def _commit_audio(self, prefix: str) -> None:
        if self._kind != "stt":
            raise ValueError("Audio commit requires STT")
        await self._send({"type": "input.commit"}, commit_prefix=prefix)

    async def update_turn_silence(self, min_ms: int, max_ms: int) -> bool:
        """Change the silences after which the provider ends the caller's turn,
        on the open stream (relayapi session.update). Sends nothing and returns
        False when session.ready did not offer it: the stream keeps the
        silences it opened with. The relay refuses values outside its bounds
        with an error that ends the stream."""
        if self._kind != "stt":
            raise ValueError("Turn silences require STT")
        if self.metadata.get("turn_silence_updates") is not True:
            return False
        frame = {
            "type": "session.update",
            "turn_silence": {"min_ms": int(min_ms), "max_ms": int(max_ms)},
        }
        async with self._lock:
            # Optional: never after the relay's terminal frame or our own close,
            # and a socket closing under the write is an update not sent.
            if self._closed or self._finishing or self._terminal:
                return False
            try:
                await self._websocket.send_json(frame)
            except (ConnectionError, aiohttp.ClientError, RuntimeError):
                return False
        return True

    async def append_text(self, text: str) -> None:
        if self._kind != "tts" or not text:
            raise ValueError("Nonempty text input requires TTS")
        await self._send({"type": "input.append", "text": text})

    async def commit_text(self) -> None:
        if self._kind != "tts":
            raise ValueError("Text commit requires TTS")
        await self._send({"type": "input.commit"})

    async def cancel(self) -> None:
        if self._kind == "stt":
            # Native STT has no cancel control. Disconnect aborts that stream;
            # its durable receipt and settlement lifecycle remains on the relay.
            await self.abandon()
            return
        await self._send({"type": "input.cancel"})

    async def finish(self) -> None:
        await self._send({"type": "session.close"})

    async def aclose(self) -> None:
        """End the stream cleanly: unless the caller already finished it,
        send session.close and wait, up to the close bound, for the relay's
        terminal frame before closing the socket (_clean_close.py)."""
        await self._end(clean=True)

    async def abandon(self) -> None:
        """Close the socket at once, with no session.close: for a stream this
        client no longer owns (a takeover's seal)."""
        await self._end(clean=False)

    async def _end(self, *, clean: bool) -> None:
        # One settle for every closer: the first decides clean or abandon. An
        # abandon closes the socket first, which cuts a clean settle short;
        # a closer that is cancelled still closes it.
        owner = self._close_task is None
        if owner:
            self._close_task = asyncio.ensure_future(self._settle(clean))
        task = self._close_task
        if not clean:
            await self._shut(task)
            if not owner and not task.done():
                # A clean settle still waiting (on the send lock, say): an
                # abort does not wait it out.
                task.cancel()
        try:
            await asyncio.shield(task)
        finally:
            # A clean closer that only joined and was cancelled leaves the
            # socket to the closer that started the settle.
            if owner or task.done() or not clean:
                await self._shut(task)

    async def _shut(self, task: asyncio.Future[None]) -> None:
        if not task.done() and not self._terminal:
            # Cut short: whatever the settle reads next is not a clean close.
            self._aborted = True
        self._closed = True
        # Wake a settle waiting on the reader: an abort does not wait.
        self._ended.set()
        # One socket close, which a cancelled closer does not cut short.
        if self._shut_task is None:
            self._shut_task = asyncio.ensure_future(_close_socket(self._websocket))
        await asyncio.shield(self._shut_task)

    async def _settle(self, clean: bool) -> None:
        started = time.monotonic()
        ended = self._terminal
        try:
            if (
                clean
                and not self._terminal
                and not self._closed
                and not getattr(self._websocket, "closed", False)
            ):
                # One deadline over the send lock, the send and the drain.
                loop = asyncio.get_running_loop()
                deadline = loop.time() + self._close_timeout
                ended = await asyncio.wait_for(
                    self._clean(deadline), self._close_timeout
                )
        except (Exception, asyncio.CancelledError):  # noqa: BLE001
            # Any failure, or an abort that cancelled this settle, is an
            # abandoned close; this task is the stream's own, so it ends here.
            ended = False
        finally:
            outcome = "closed" if ended and not self._aborted else "abandoned"
            log_close(self.metadata, self._kind, started, outcome)

    async def _clean(self, deadline: float) -> bool:
        async with self._lock:
            if self._closed:
                return self._terminal
            if not self._finishing:
                # From here the reader drops what still arrives; set before
                # the write, as in _send, so no second session.close follows.
                self._closing = self._finishing = True
                await self._websocket.send_json({"type": "session.close"})
            # Otherwise finish() sent it already. Its caller may have stopped
            # waiting (a hang-up cancels the reader): read to the terminal
            # frame anyway, within the same bound, without a second close.
        while not self._terminal:
            if self._closed:
                # Aborted meanwhile.
                return False
            if self._receiving:
                # The reader is in a receive: it marks the terminal frame, or
                # wakes this close when it leaves.
                self._ended.clear()
                await self._ended.wait()
                continue
            # No reader in a receive (none, or one its consumer holds): this
            # close reads, and a reader that comes back ends quietly.
            self._close_owns_receive = True
            remaining = deadline - asyncio.get_running_loop().time()
            return await drain_to_terminal(self._websocket, remaining)
        return True

    async def events(self) -> AsyncIterator[CanonicalEvent]:
        if self._reading:
            raise GatewayError(
                "Relay speech events already have a reader", retryable=False
            )
        self._reading = True
        try:
            messages = self._websocket.__aiter__()
            while True:
                if self._close_owns_receive:
                    return
                self._receiving = True
                try:
                    message = await messages.__anext__()
                except StopAsyncIteration:
                    break
                finally:
                    self._receiving = False
                    # Wake a close waiting on this reader: if the reader now
                    # yields to a consumer that is not reading, the close
                    # takes the receive instead of waiting out its bound.
                    self._ended.set()
                if message.type is aiohttp.WSMsgType.BINARY:
                    if self._closing:
                        continue
                    if self._kind != "tts":
                        raise GatewayError(
                            "Relay speech protocol failed", retryable=False
                        )
                    yield CanonicalEvent(type="audio.frame", audio=bytes(message.data))
                    continue
                try:
                    payload = _json(message)
                except GatewayError:
                    if self._closing:
                        # A malformed trailing frame: dropped like the rest.
                        continue
                    raise
                event = payload["type"]
                if self._closing and event not in ("error", "session.closed"):
                    # Our own close: a trailing final, speech.ended, audio.
                    continue
                if event == "error":
                    self._terminal = True
                    self._ended.set()
                    if self._closing:
                        return
                    self._failed = True
                    raise _error(payload)
                if event == "session.closed":
                    if not isinstance(payload.get("usage"), dict):
                        raise GatewayError(
                            "Relay speech ended without final usage", retryable=False
                        )
                    self._terminal = True
                    self._ended.set()
                    if self._commit_sent_at is not None:
                        _log.info("relay speech closed %.0f ms after commit", (time.monotonic() - self._commit_sent_at) * 1000)
                    yield CanonicalEvent(
                        type="usage.reported", data=payload.get("usage") or {}
                    )
                    yield CanonicalEvent(type="session.closed")
                    return
                if event == "speech.ended" and self.metadata.get("turn_events") is not True:
                    # Only a session whose session.ready granted turn_events gets them.
                    raise GatewayError("Relay speech protocol failed", retryable=False)
                if event not in _EVENTS[self._kind]:
                    raise GatewayError("Relay speech protocol failed", retryable=False)
                data = {key: value for key, value in payload.items() if key != "type"}
                if event == "usage.updated":
                    if not isinstance(payload.get("usage"), dict):
                        raise GatewayError(
                            "Relay speech protocol failed", retryable=False
                        )
                    data = payload["usage"]
                boundary = None
                zero_tail = 0
                if event == "transcript.final" and "commit_id" in data:
                    commit_id = data["commit_id"]
                    sent = (
                        self._commits.pop(commit_id, None)
                        if isinstance(commit_id, str)
                        else None
                    )
                    if sent is None:
                        # Only an id this session sent marks a commit's answer.
                        del data["commit_id"]
                    else:
                        boundary, zero_tail = self._nova_boundaries.pop(commit_id, (None, 0))
                        _log.info("relay speech final %.0f ms after commit", (time.monotonic() - sent) * 1000)
                nova_commit = None
                if event == "transcript.final" and self.nova_commit_coverage:
                    nova_commit = data.get("commit_id")
                    if nova_commit is None and data.get("interim") is True and len(self._commits) == 1:
                        nova_commit = next(iter(self._commits))
                segments = data.get("segments")
                if (
                    event == "transcript.final"
                    and isinstance(segments, list)
                    and segments
                    and all(isinstance(segment, dict) for segment in segments)
                ):
                    data["audio_start_ms"] = segments[0].get("start_ms")
                    data["audio_end_ms"] = segments[-1].get("end_ms")
                yield CanonicalEvent(
                    type=_EVENT_NAMES.get(event, event), data=data, speaker_scope=self._speaker_scope,
                    nova_commit=nova_commit,
                    nova_position=NovaPosition(self._written_bytes // 32, boundary, zero_tail_ms=zero_tail)
                    if self._nova_positions and event in {"transcript.delta", "transcript.final"} else None,
                )
            if not self._terminal and not self._closed and not self._closing:
                raise GatewayError(
                    "Relay speech ended without final usage", retryable=False
                )
        finally:
            # Before the close: a close already waiting on this reader returns.
            self._receiving = False
            self._ended.set()
            # A reader its consumer stopped leaves the close to the stream's
            # owner, which decides clean (aclose, a hang-up) or abort (abandon,
            # cancel). A stream that failed is not closed cleanly: the relay or
            # the protocol already ended it. One that ended closes as before.
            error = sys.exc_info()[1]
            stopped = isinstance(error, (asyncio.CancelledError, GeneratorExit))
            if self._close_task is not None:
                # A close is under way: its closer owns the socket.
                pass
            elif self._failed or (error is not None and not stopped):
                await self.abandon()
            elif self._terminal or error is None:
                # The relay ended the stream, even if the consumer stopped at
                # its last event: close, with nothing left to wait for.
                await self.aclose()
