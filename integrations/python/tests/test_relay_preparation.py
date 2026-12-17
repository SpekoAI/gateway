"""An owned TLS peer observes connection establishment separately from HTTP."""

import asyncio
import ssl
import subprocess

import aiohttp
import pytest
from aiohttp import web

from speko_gateway import RelayEvaluationClient, RelayLLMClient, RelaySpeechClient
from speko_gateway._relay_socket import RelayTCPConnector


@pytest.fixture(scope="module")
def tls_pair(tmp_path_factory):
    base = tmp_path_factory.mktemp("tls")
    cert, key = base / "cert.pem", base / "server.key"
    subprocess.run(
        [
            "openssl",
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "1",
            "-subj",
            "/CN=local-test",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        capture_output=True,
        check=True,
    )
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(cert, key)
    return server, ssl.create_default_context(cafile=str(cert))


@pytest.mark.parametrize("client_type", [RelayEvaluationClient, RelayLLMClient])
async def test_idle_tls_has_no_request_then_one_authenticated_reuse(
    tls_pair, client_type
):
    connections = []
    data = bytearray()
    connected = asyncio.Event()
    closed = asyncio.Event()

    class Peer(asyncio.Protocol):
        def connection_made(self, transport):
            connections.append(transport)
            self.transport = transport
            connected.set()

        def data_received(self, chunk):
            data.extend(chunk)
            if b"\r\n\r\n" in data:
                self.transport.write(b"HTTP/1.1 204 No Content\r\n\r\n")

        def connection_lost(self, exc):
            closed.set()

    ssl_server, ssl_client = tls_pair
    async with await asyncio.get_running_loop().create_server(
        Peer, "127.0.0.1", 0, ssl=ssl_server
    ) as server:
        origin = f"https://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        client = client_type(api_key="sk_speko_test", base_url=origin)
        # The fixture certificate is not trusted by default.
        assert not await client.prepare_connection()
        assert not connections
        headers = client._session.headers.copy()
        await client._session.close()
        client._session = aiohttp.ClientSession(
            connector=RelayTCPConnector(ssl=ssl_client), headers=headers
        )
        try:
            assert await client.prepare_connection()
            await asyncio.wait_for(connected.wait(), 2)
            assert await client.prepare_connection()
            assert len(connections) == 1 and not data
            async with client._session.post(origin + "/fixture") as reply:
                assert reply.status == 204
            assert len(connections) == 1
            assert data.startswith(b"POST /fixture HTTP/1.1\r\n")
            assert data.count(b"Authorization: Bearer sk_speko_test\r\n") == 1
        finally:
            await client.aclose()
        await asyncio.wait_for(closed.wait(), 2)
        assert not await client.prepare_connection()


async def test_repeated_preparation_does_not_extend_the_first_header_window(
    tls_pair, monkeypatch
):
    from speko_gateway import _relay_socket

    server_tls, client_tls = tls_pair
    accepted, requests = [], []

    class Peer(web.Server):
        def connection_made(self, handler, transport):
            accepted.append(transport)
            super().connection_made(handler, transport)

    async def reply(request):
        requests.append((request.transport, request.path))
        return web.Response(status=204)

    peer = Peer(reply)
    async with await asyncio.get_running_loop().create_server(
        peer, "127.0.0.1", 0, ssl=server_tls
    ) as server:
        origin = f"https://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        pool = RelayTCPConnector(ssl=client_tls, limit=1)
        async with aiohttp.ClientSession(connector=pool) as session:
            monkeypatch.setattr(_relay_socket, "_FIRST_HEADER_BUDGET", 0.2)
            assert await _relay_socket.prepare_https(session, origin)
            monkeypatch.setattr(_relay_socket, "_FIRST_HEADER_BUDGET", 20)
            assert await _relay_socket.prepare_https(session, origin)
            await asyncio.sleep(0.22)
            assert len(accepted) == 1 and not requests
            async with session.post(origin + "/once") as response:
                assert response.status == 204
            # After a real response this is a normal keep-alive connection.
            async with session.post(origin + "/twice") as response:
                assert response.status == 204
            assert len(accepted) == 2
            assert requests == [(accepted[1], "/once"), (accepted[1], "/twice")]


async def test_prepared_speech_transport_sends_nothing_until_the_authenticated_upgrade(
    tls_pair,
):
    accepted, requests = [], []
    connected = asyncio.Event()

    class Peer(web.Server):
        def connection_made(self, handler, transport):
            accepted.append(transport)
            connected.set()
            super().connection_made(handler, transport)

    async def handshake(request):
        requests.append(request)
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.send_str("ready")
        await ws.close()
        return ws

    server_tls, client_tls = tls_pair
    peer = Peer(handshake)
    async with await asyncio.get_running_loop().create_server(
        peer, "127.0.0.1", 0, ssl=server_tls
    ) as server:
        origin = f"https://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        client = RelaySpeechClient(
            api_key="sk_speko_fixture", session_id="caller", base_url=origin
        )
        assert not await client.prepare_connection()
        headers = client._session.headers.copy()
        await client._session.close()
        client._session = aiohttp.ClientSession(
            connector=RelayTCPConnector(ssl=client_tls), headers=headers
        )
        try:
            assert await client.prepare_connection()
            await asyncio.wait_for(connected.wait(), 2)
            assert len(accepted) == 1 and not requests
            async with client._session.ws_connect(origin + "/v1/stt/stream") as ws:
                assert await ws.receive_str() == "ready"
            assert len(accepted) == len(requests) == 1
            assert requests[0].headers["Authorization"] == "Bearer sk_speko_fixture"
            assert requests[0].headers["Speko-Client-Session-ID"] == "caller"
        finally:
            await client.aclose()
            await peer.shutdown(1)
        assert not await client.prepare_connection()


async def test_warming_a_slow_socket_is_cancellable_and_does_not_attach_credentials(
    monkeypatch,
):
    client = RelayLLMClient(
        api_key="sk_speko_fixture", base_url="https://relay.invalid"
    )
    entered = asyncio.Event()
    stopped = asyncio.Event()

    async def block(request, **options):
        assert "Authorization" not in request.headers
        entered.set()
        try:
            await asyncio.Future()
        finally:
            stopped.set()

    monkeypatch.setattr(client._session.connector, "connect", block)
    task = asyncio.create_task(client.prepare_connection())
    try:
        await asyncio.wait_for(entered.wait(), 1)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert stopped.is_set()
    finally:
        await client.aclose()


@pytest.mark.parametrize(
    "origin",
    ["http://relay.invalid", "https://name:secret@relay.invalid", "not an origin"],
)
async def test_unsupported_transport_is_skipped_before_dial(monkeypatch, origin):
    client = RelayLLMClient(api_key="sk_speko_fixture", base_url=origin)

    async def refuse(*args, **kwargs):
        pytest.fail("unexpected connection")

    try:
        monkeypatch.setattr(client._session.connector, "connect", refuse)
        assert not await client.prepare_connection()
    finally:
        await client.aclose()
