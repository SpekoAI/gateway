"""Native relay STT in session mode: one relay request for the stream, turns from commits or from the
provider's own end of turn (speech.ended)."""

from __future__ import annotations

import asyncio
import json
import uuid
from contextlib import asynccontextmanager, suppress

import aiohttp
import pytest
from aiohttp import web
from livekit import rtc
from livekit.agents import APIConnectionError, stt, vad

from speko_gateway import RelaySpeechClient
from speko_gateway._livekit_native_stt import _Decision
from speko_gateway.livekit import STT


@asynccontextmanager
async def peer(handler):
    app = web.Application()
    app.router.add_get("/v1/{kind}/stream", handler)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    try:
        await web.TCPSite(runner, "127.0.0.1", 0).start()
        yield f"http://127.0.0.1:{runner.addresses[0][1]}"
    finally:
        await runner.cleanup()


def audio(samples, value=b"\xff\x0f"):
    return rtc.AudioFrame(data=value * samples, sample_rate=16000, num_channels=1, samples_per_channel=samples)


class ControlledVAD(vad.VAD):
    """Boundaries come from the test, never from the transcript."""

    def __init__(self):
        super().__init__(capabilities=vad.VADCapabilities(update_interval=0.02))
        self.current = None
        self.frames = asyncio.Queue()
        self.index = 0
        self.prefix = []

    def stream(self):
        self.current = ControlledVADStream(self)
        return self.current

    def processed(self, value):
        self.index += value.samples_per_channel
        self.prefix.append(value)
        self.emit(vad.VADEventType.INFERENCE_DONE, frames=[value])

    def emit(self, kind, *, frames=None, silence_duration=0.0):
        assert self.current is not None
        self.current._event_ch.send_nowait(
            vad.VADEvent(
                type=kind,
                samples_index=self.index,
                timestamp=self.index / 16000,
                speech_duration=0.02,
                silence_duration=silence_duration,
                frames=list(self.prefix if frames is None else frames),
            )
        )


class ControlledVADStream(vad.VADStream):
    async def _main_task(self):
        async for value in self._input_ch:
            if not isinstance(value, self._FlushSentinel):
                await self._vad.frames.put(value)


async def push(stream, source, frame):
    stream.push_frame(frame)
    await asyncio.wait_for(source.frames.get(), 2)
    source.processed(frame)


def session_stt(client, source, **options):
    return STT(
        client,
        provider="soniox",
        model="stt-rt-v6",
        credential_source="managed",
        turn_vad=source,
        auto_reconnect=False,
        session_stream=True,
        **options,
    )


def ready(**grants):
    return {
        "type": "session.ready",
        "request_id": "session-request",
        "route": {"provider": "soniox", "model": "stt-rt-v6", "region": "owned", "attempt_id": "att_1"},
        "commit_ids": True,
        **grants,
    }


async def next_event(stream):
    return await asyncio.wait_for(anext(stream), 2)


async def test_session_stream_keeps_one_request_and_forms_each_turn_from_its_commit():
    source = ControlledVAD()
    connections, configures, sent, controls = [], [], [], []

    async def handle(request):
        connections.append(request)
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        configures.append(await ws.receive_json())
        await ws.send_json(ready())
        answers = iter(["first", "second"])  # then the closing commit's empty answer
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                sent.append(len(message.data))
                continue
            control = json.loads(message.data)
            controls.append(control["type"])
            if control["type"] == "input.commit":
                await ws.send_json({"type": "transcript.final", "text": next(answers, ""), "commit_id": control["commit_id"]})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(320))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            assert (await next_event(stream)).type is stt.SpeechEventType.START_OF_SPEECH
            source.emit(vad.VADEventType.END_OF_SPEECH)
            final, end = await next_event(stream), await next_event(stream)
            assert (final.type, final.alternatives[0].text) == (stt.SpeechEventType.FINAL_TRANSCRIPT, "first")
            assert end.type is stt.SpeechEventType.END_OF_SPEECH

            # The silence between turns goes to the same request; the next speech opens nothing new.
            await push(stream, source, audio(320, b"\0\0"))
            await push(stream, source, audio(320))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            assert (await next_event(stream)).type is stt.SpeechEventType.START_OF_SPEECH
            source.emit(vad.VADEventType.END_OF_SPEECH)
            final, end = await next_event(stream), await next_event(stream)
            assert (final.type, final.alternatives[0].text) == (stt.SpeechEventType.FINAL_TRANSCRIPT, "second")
            assert end.type is stt.SpeechEventType.END_OF_SPEECH

            stream.end_input()
            # Nothing was heard after the last turn: the request ends without another.
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    assert len(connections) == 1
    assert "turn_events" not in configures[0]
    # Two turns, then the close finalizes what is left.
    assert controls == ["input.commit", "input.commit", "input.commit", "session.close"]
    assert sum(sent) == 3 * 320 * 2


async def test_closing_the_stream_stops_its_receiver_before_the_relay_stream_closes():
    # The SDK's clean close must not run from inside the relay stream's own
    # consumer loop (README, "How a relay speech stream closes"). The native
    # stream cancels its receiver first; this pins that order.
    source = ControlledVAD()
    opened = asyncio.Event()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready())
        opened.set()
        async for message in ws:
            if message.type is aiohttp.WSMsgType.TEXT and json.loads(message.data)["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    order = []
    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        # As the agent worker opens it: a plain session, one request per stream.
        model = session_stt(client, source)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(320))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            assert (await next_event(stream)).type is stt.SpeechEventType.START_OF_SPEECH
            await asyncio.wait_for(opened.wait(), 2)
            for _ in range(100):
                if stream._gateway_stream is not None and stream._receiver is not None:
                    break
                await asyncio.sleep(0.01)
            gateway, receiver = stream._gateway_stream, stream._receiver
            assert gateway is not None and receiver is not None
            close = gateway.aclose

            async def recorded():
                order.append(receiver.done())
                await close()

            gateway.aclose = recorded
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    assert order and order[0] is True, "the relay stream was closed while its receiver still ran"


async def test_stt_turns_end_the_turn_at_the_providers_speech_ended_not_the_vad():
    source = ControlledVAD()
    configures, controls = [], []
    heard = asyncio.Event()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        configures.append(await ws.receive_json())
        await ws.send_json(ready(turn_events=True))
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                if not heard.is_set():
                    heard.set()
                    await ws.send_json({"type": "transcript.final", "text": "hello there"})
                    await ws.send_json({"type": "speech.ended", "audio_end_ms": 400, "received_ms": 500})
                continue
            control = json.loads(message.data)
            controls.append(control["type"])
            if control["type"] == "input.commit":
                await ws.send_json({"type": "transcript.final", "text": "", "commit_id": control["commit_id"]})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source, stt_turns=True)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(8000))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            assert (await next_event(stream)).type is stt.SpeechEventType.START_OF_SPEECH
            # The provider ends the turn while the local VAD still hears speech.
            final, end = await next_event(stream), await next_event(stream)
            assert (final.type, final.alternatives[0].text) == (stt.SpeechEventType.FINAL_TRANSCRIPT, "hello there")
            assert end.type is stt.SpeechEventType.END_OF_SPEECH
            assert end.alternatives[0].end_time == pytest.approx(0.4, abs=0.001)

            # The VAD's own end of speech forms no second turn and commits nothing.
            source.emit(vad.VADEventType.END_OF_SPEECH)
            stream.end_input()
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    assert configures[0]["turn_events"] is True
    # No commit at the VAD's end of speech; only the close finalizes what is left.
    assert controls == ["input.commit", "session.close"]


async def test_stt_turns_without_the_relays_grant_end_turns_at_the_vad():
    source = ControlledVAD()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready())
        answers = iter(["hello"])
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                continue
            control = json.loads(message.data)
            if control["type"] == "input.commit":
                await ws.send_json({"type": "transcript.final", "text": next(answers, ""), "commit_id": control["commit_id"]})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source, stt_turns=True)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(320))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            assert (await next_event(stream)).type is stt.SpeechEventType.START_OF_SPEECH
            source.emit(vad.VADEventType.END_OF_SPEECH)
            final, end = await next_event(stream), await next_event(stream)
            assert final.alternatives[0].text == "hello"
            assert end.type is stt.SpeechEventType.END_OF_SPEECH
            stream.end_input()
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()


async def test_speech_ended_the_relay_did_not_grant_fails_the_session():
    source = ControlledVAD()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready())
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                await ws.send_json({"type": "speech.ended"})
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(320))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            assert (await next_event(stream)).type is stt.SpeechEventType.START_OF_SPEECH
            with pytest.raises(APIConnectionError) as failure:
                await asyncio.wait_for(anext(stream), 2)
            assert failure.value.retryable is False
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()


@pytest.mark.parametrize(
    "options, message",
    [
        ({"session_stream": True}, "auto_reconnect=False"),
        ({"session_stream": True, "auto_reconnect": True}, "auto_reconnect=False"),
        ({"stt_turns": True, "auto_reconnect": False}, "stt_turns needs session_stream"),
    ],
)
async def test_session_options_are_refused_before_any_request(options, message):
    client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url="http://127.0.0.1:9")
    try:
        with pytest.raises(ValueError, match=message):
            STT(client, provider="soniox", model="stt-rt-v6", credential_source="managed", turn_vad=ControlledVAD(), **options)
    finally:
        await client.aclose()


async def test_session_options_need_the_native_relay():
    with pytest.raises(ValueError, match="native relay"):
        STT(object(), provider="soniox", model="stt-rt-v6", session_stream=True, auto_reconnect=False)


async def test_a_final_after_the_commits_answer_joins_the_next_turn():
    source = ControlledVAD()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready())
        commits = 0
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                continue
            control = json.loads(message.data)
            if control["type"] == "input.commit":
                commits += 1
                text = {1: "first", 2: "second"}.get(commits, "")
                await ws.send_json({"type": "transcript.final", "text": text, "commit_id": control["commit_id"]})
                if commits == 1:
                    # Sent on the provider's own, right behind the answer.
                    await ws.send_json({"type": "transcript.final", "text": "after"})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(320))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            source.emit(vad.VADEventType.END_OF_SPEECH)
            first = [await next_event(stream) for _ in range(3)]
            await push(stream, source, audio(320))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            source.emit(vad.VADEventType.END_OF_SPEECH)
            second = [await next_event(stream) for _ in range(4)]
            stream.end_input()
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    S = stt.SpeechEventType
    assert [(e.type, e.alternatives[0].text if e.type is S.FINAL_TRANSCRIPT else None) for e in first] == [
        (S.START_OF_SPEECH, None), (S.FINAL_TRANSCRIPT, "first"), (S.END_OF_SPEECH, None)
    ]
    assert [(e.type, e.alternatives[0].text if e.type is S.FINAL_TRANSCRIPT else None) for e in second] == [
        (S.START_OF_SPEECH, None), (S.FINAL_TRANSCRIPT, "after"), (S.FINAL_TRANSCRIPT, "second"), (S.END_OF_SPEECH, None)
    ]


async def test_two_provider_turns_in_one_vad_interval_each_open_and_close_speech():
    source = ControlledVAD()
    sent = asyncio.Event()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready(turn_events=True))
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                if not sent.is_set():
                    sent.set()
                    await ws.send_json({"type": "transcript.final", "text": "one"})
                    await ws.send_json({"type": "speech.ended", "audio_end_ms": 200})
                    await ws.send_json({"type": "transcript.final", "text": "two"})
                    await ws.send_json({"type": "speech.ended", "audio_end_ms": 400})
                continue
            control = json.loads(message.data)
            if control["type"] == "input.commit":
                await ws.send_json({"type": "transcript.final", "text": "", "commit_id": control["commit_id"]})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source, stt_turns=True)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(8000))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            events = [await next_event(stream) for _ in range(6)]
            source.emit(vad.VADEventType.END_OF_SPEECH)
            stream.end_input()
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    S = stt.SpeechEventType
    assert [e.type for e in events] == [
        S.START_OF_SPEECH, S.FINAL_TRANSCRIPT, S.END_OF_SPEECH, S.START_OF_SPEECH, S.FINAL_TRANSCRIPT, S.END_OF_SPEECH
    ]
    # Each provider turn is its own FINAL: the second does not repeat the first.
    assert [events[1].alternatives[0].text, events[4].alternatives[0].text] == ["one", "two"]
    assert [events[2].alternatives[0].end_time, events[5].alternatives[0].end_time] == [
        pytest.approx(0.2, abs=0.001), pytest.approx(0.4, abs=0.001)
    ]


async def test_an_interim_after_a_provider_turn_opens_speech_and_an_empty_close_adds_no_turn():
    source = ControlledVAD()
    sent = asyncio.Event()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready(turn_events=True))
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                if not sent.is_set():
                    sent.set()
                    await ws.send_json({"type": "transcript.final", "text": "one"})
                    await ws.send_json({"type": "speech.ended", "audio_end_ms": 200})
                    await ws.send_json({"type": "transcript.delta", "text": "tw"})
                    await ws.send_json({"type": "transcript.final", "text": "two"})
                    await ws.send_json({"type": "speech.ended", "audio_end_ms": 400})
                continue
            control = json.loads(message.data)
            if control["type"] == "input.commit":
                # The closing commit's empty answer, then a provider end with nothing new before the terminal frame.
                await ws.send_json({"type": "transcript.final", "text": "", "commit_id": control["commit_id"]})
                await ws.send_json({"type": "speech.ended", "audio_end_ms": 450})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source, stt_turns=True)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(8000))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            events = [await next_event(stream) for _ in range(7)]
            source.emit(vad.VADEventType.END_OF_SPEECH)
            stream.end_input()
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    S = stt.SpeechEventType
    assert [e.type for e in events] == [
        S.START_OF_SPEECH,
        S.FINAL_TRANSCRIPT,
        S.END_OF_SPEECH,
        S.START_OF_SPEECH,
        S.INTERIM_TRANSCRIPT,
        S.FINAL_TRANSCRIPT,
        S.END_OF_SPEECH,
    ]


async def test_a_dropped_provider_turn_publishes_nothing():
    source = ControlledVAD()
    sent = asyncio.Event()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready(turn_events=True))
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                if not sent.is_set():
                    sent.set()
                    await ws.send_json({"type": "transcript.final", "text": "echo"})
                    await ws.send_json({"type": "speech.ended", "audio_end_ms": 300})
                continue
            control = json.loads(message.data)
            if control["type"] == "input.commit":
                await ws.send_json({"type": "transcript.final", "text": "", "commit_id": control["commit_id"]})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        def answered(text, final=True):
            # Already answered when handed over: it counts at once.
            verdict = asyncio.get_running_loop().create_future()
            verdict.set_result(text == "echo")
            return verdict

        model = session_stt(client, source, stt_turns=True, drop_final=answered)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(8000))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            await sent.wait()
            source.emit(vad.VADEventType.END_OF_SPEECH)
            stream.end_input()
            events = [event async for event in stream]
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    # The filter dropped the words, so they never opened speech: the provider's end has nothing to close.
    assert events == []


async def test_stt_turns_granted_request_without_words_publishes_nothing():
    source = ControlledVAD()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready(turn_events=True))
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                continue
            control = json.loads(message.data)
            if control["type"] == "input.commit":
                await ws.send_json({"type": "transcript.final", "text": "", "commit_id": control["commit_id"]})
                await ws.send_json({"type": "speech.ended", "audio_end_ms": 100})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source, stt_turns=True)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(320))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            source.emit(vad.VADEventType.END_OF_SPEECH)
            stream.end_input()
            # The local onset opens no speech: no words, no events.
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()


async def test_stt_turns_show_an_interim_between_a_held_final_and_its_end():
    source = ControlledVAD()
    sent = asyncio.Event()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready(turn_events=True))
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                if not sent.is_set():
                    sent.set()
                    await ws.send_json({"type": "transcript.final", "text": "hello"})
                    await ws.send_json({"type": "transcript.delta", "text": "hello"})
                    await ws.send_json({"type": "speech.ended"})
                continue
            control = json.loads(message.data)
            if control["type"] == "input.commit":
                await ws.send_json({"type": "transcript.final", "text": "", "commit_id": control["commit_id"]})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source, stt_turns=True)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(8000))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            events = [await next_event(stream) for _ in range(4)]
            source.emit(vad.VADEventType.END_OF_SPEECH)
            stream.end_input()
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    S = stt.SpeechEventType
    # The final waits for the provider's end; the interim after it is shown at once.
    assert [e.type for e in events] == [S.START_OF_SPEECH, S.INTERIM_TRANSCRIPT, S.FINAL_TRANSCRIPT, S.END_OF_SPEECH]
    # An endpoint without the provider's time leaves END_OF_SPEECH without one.
    assert events[3].alternatives[0].end_time == 0


async def test_dropped_words_and_an_empty_close_publish_no_final():
    source = ControlledVAD()
    sent = asyncio.Event()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready(turn_events=True))
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                if not sent.is_set():
                    sent.set()
                    await ws.send_json({"type": "transcript.final", "text": "echo"})
                continue
            control = json.loads(message.data)
            if control["type"] == "input.commit":
                await ws.send_json({"type": "transcript.final", "text": "", "commit_id": control["commit_id"]})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source, stt_turns=True, drop_final=lambda text, final=True: text == "echo")
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(8000))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            await sent.wait()
            source.emit(vad.VADEventType.END_OF_SPEECH)
            stream.end_input()
            rest = [event async for event in stream]
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    # Dropped words open no speech, and the empty answer is no final: the close publishes nothing.
    assert rest == []


async def test_a_late_interim_in_vad_commit_mode_does_not_reopen_speech():
    source = ControlledVAD()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready())
        commits = 0
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                continue
            control = json.loads(message.data)
            if control["type"] == "input.commit":
                commits += 1
                await ws.send_json({"type": "transcript.final", "text": "ready" if commits == 1 else "", "commit_id": control["commit_id"]})
                if commits == 1:
                    await ws.send_json({"type": "transcript.delta", "text": "uh"})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(320))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            source.emit(vad.VADEventType.END_OF_SPEECH)
            events = [await next_event(stream) for _ in range(4)]
            stream.end_input()
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    S = stt.SpeechEventType
    # The local VAD, not a late interim, opens the next speech interval.
    assert [e.type for e in events] == [S.START_OF_SPEECH, S.FINAL_TRANSCRIPT, S.END_OF_SPEECH, S.INTERIM_TRANSCRIPT]


async def test_a_filter_answer_done_before_its_callback_ran_counts():
    loop = asyncio.get_running_loop()
    verdict = loop.create_future()
    decision = _Decision(verdict, loop.time())
    # Resolved, then read with no yield in between: its done callback has not run yet.
    verdict.set_result(True)
    assert await decision.dropped() is True


def _echo_peer(sent: asyncio.Event, frames: list[dict]):
    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready(turn_events=True))
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                if not sent.is_set():
                    sent.set()
                    for frame in frames:
                        await ws.send_json(frame)
                continue
            control = json.loads(message.data)
            if control["type"] == "input.commit":
                await ws.send_json({"type": "transcript.final", "text": "", "commit_id": control["commit_id"]})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    return handle


async def test_a_dropped_first_interim_opens_no_speech_the_kept_final_does():
    # The filter's user is the echo guard: words it drops are the agent's own voice, not the caller's. Speech
    # opens with the first words that are kept, here the final, when its turn is published.
    source = ControlledVAD()
    sent = asyncio.Event()
    frames = [
        {"type": "transcript.delta", "text": "hello"},
        {"type": "transcript.final", "text": "hello"},
        {"type": "speech.ended", "audio_end_ms": 300},
    ]
    async with peer(_echo_peer(sent, frames)) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        # The interim is dropped, the final kept.
        model = session_stt(client, source, stt_turns=True, drop_final=lambda text, final=True: not final)
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(8000))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            events = [await next_event(stream) for _ in range(4)]
            source.emit(vad.VADEventType.END_OF_SPEECH)
            stream.end_input()
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    S = stt.SpeechEventType
    assert [e.type for e in events] == [S.INTERIM_TRANSCRIPT, S.START_OF_SPEECH, S.FINAL_TRANSCRIPT, S.END_OF_SPEECH]
    assert events[0].alternatives[0].text == ""
    assert events[2].alternatives[0].text == "hello"


async def test_an_echo_the_filter_drops_whole_opens_no_speech():
    source = ControlledVAD()
    sent = asyncio.Event()
    frames = [
        {"type": "transcript.delta", "text": "okay"},
        {"type": "transcript.final", "text": "okay"},
        {"type": "speech.ended", "audio_end_ms": 300},
        {"type": "transcript.delta", "text": "yes please"},
        {"type": "transcript.final", "text": "yes please"},
        {"type": "speech.ended", "audio_end_ms": 900},
    ]
    async with peer(_echo_peer(sent, frames)) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        # The echo "okay" is dropped, interim and final; the caller's "yes please" is kept.
        model = session_stt(client, source, stt_turns=True, drop_final=lambda text, final=True: text == "okay")
        stream = model.stream(manual_turns=True)
        try:
            await push(stream, source, audio(8000))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            events = [await next_event(stream) for _ in range(5)]
            source.emit(vad.VADEventType.END_OF_SPEECH)
            stream.end_input()
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    S = stt.SpeechEventType
    # The echo's turn tells the framework nothing but an empty interim; the caller's opens speech with its words.
    assert [e.type for e in events] == [
        S.INTERIM_TRANSCRIPT, S.START_OF_SPEECH, S.INTERIM_TRANSCRIPT, S.FINAL_TRANSCRIPT, S.END_OF_SPEECH,
    ]
    assert [e.alternatives[0].text for e in events if e.type in (S.INTERIM_TRANSCRIPT, S.FINAL_TRANSCRIPT)] == [
        "",
        "yes please",
        "yes please",
    ]


async def test_turn_silence_is_applied_at_open_and_live_once_per_value():
    source = ControlledVAD()
    updates = []
    got = asyncio.Event()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready(turn_silence_updates=True))
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                continue
            control = json.loads(message.data)
            if control["type"] == "session.update":
                updates.append(control["turn_silence"])
                got.set()
            elif control["type"] == "input.commit":
                await ws.send_json({"type": "transcript.final", "text": "", "commit_id": control["commit_id"]})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source)
        stream = model.stream(manual_turns=True)
        try:
            # Asked before any request is open: the request sends it when it opens.
            await model.update_turn_silence(800, 1600)
            await push(stream, source, audio(8000))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            assert (await next_event(stream)).type is stt.SpeechEventType.START_OF_SPEECH
            await asyncio.wait_for(got.wait(), 2)
            # A change goes out on the open request; the same value again does not.
            got.clear()
            await model.update_turn_silence(1300, 3600)
            await model.update_turn_silence(1300, 3600)
            await asyncio.wait_for(got.wait(), 2)
            stream.end_input()
            [event async for event in stream]
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    assert updates == [{"min_ms": 800, "max_ms": 1600}, {"min_ms": 1300, "max_ms": 3600}]


async def test_a_turn_silence_send_cut_off_after_its_frame_went_out_is_sent_again():
    source = ControlledVAD()
    updates = []
    got = asyncio.Event()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready(turn_silence_updates=True))
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                continue
            control = json.loads(message.data)
            if control["type"] == "session.update":
                updates.append(control["turn_silence"])
                got.set()
            elif control["type"] == "input.commit":
                await ws.send_json({"type": "transcript.final", "text": "", "commit_id": control["commit_id"]})
            elif control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    async with peer(handle) as origin:
        client = RelaySpeechClient(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = session_stt(client, source)
        stream = model.stream(manual_turns=True)
        try:
            await model.update_turn_silence(1300, 3600)
            await push(stream, source, audio(8000))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            assert (await next_event(stream)).type is stt.SpeechEventType.START_OF_SPEECH
            await asyncio.wait_for(got.wait(), 2)
            # The next send writes its frame, then stalls as a socket waiting to drain would, and is cut off.
            gateway_stream = stream._gateway_stream
            send, stalled = gateway_stream.update_turn_silence, asyncio.Event()

            async def written_then_stalled(min_ms, max_ms):
                await send(min_ms, max_ms)
                await stalled.wait()
                return True

            gateway_stream.update_turn_silence = written_then_stalled
            got.clear()
            cut = asyncio.create_task(model.update_turn_silence(400, 1200))
            await asyncio.wait_for(got.wait(), 2)
            cut.cancel()
            with suppress(asyncio.CancelledError):
                await cut
            gateway_stream.update_turn_silence = send
            # The request may now hold 400/1200: asking for 1300/3600 again sends it.
            got.clear()
            await model.update_turn_silence(1300, 3600)
            await asyncio.wait_for(got.wait(), 2)
            stream.end_input()
            [event async for event in stream]
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    assert updates == [
        {"min_ms": 1300, "max_ms": 3600},
        {"min_ms": 400, "max_ms": 1200},
        {"min_ms": 1300, "max_ms": 3600},
    ]


@pytest.mark.parametrize("mode", ["drop", "keep", "silence", "legacy", "truncated", "failed"])
async def test_nova_stable_windows_are_filtered_as_one_final(mode):
    """Join only trusted prefixes of one outstanding commit. Never release an orphaned prefix."""
    source = ControlledVAD()
    judged = []

    def guard(text, *, final):
        judged.append((text, final))
        return mode != "keep" and text in {"echo these words", "echo these words now"}

    class Owner(RelaySpeechClient):
        async def open(self, *args, **kwargs):
            return await super().open(*args, nova_commit_coverage=mode != "legacy", **kwargs)

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(ready(route={"provider": "deepgram", "model": "nova-3", "region": "owned"}))
        count = 0
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                continue
            control = json.loads(message.data)
            if control["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
                break
            assert control["type"] == "input.commit"
            count += 1
            if count == 1:
                # Splitting a stable final by speaker must not duplicate any canonical text.
                await ws.send_json({
                    "type": "transcript.final", "text": "echo these", "interim": True,
                    "segments": [
                        {"speaker": "0", "text": "echo", "start_ms": 0, "end_ms": 5},
                        {"speaker": "1", "text": "these", "start_ms": 5, "end_ms": 10},
                    ],
                })
                await ws.send_json({"type": "transcript.final", "text": "words", "interim": True})
                if mode in {"truncated", "failed"}:
                    if mode == "truncated":
                        await ws.send_json({"type": "session.closed", "usage": {}})
                    else:
                        await ws.send_json({"type": "error", "error": {"code": "provider_unavailable"}})
                    await ws.close()
                    break
            text = ("" if mode == "silence" else "now") if count == 1 else "next" if count == 2 else ""
            await ws.send_json({"type": "transcript.final", "text": text, "commit_id": control["commit_id"]})
        return ws

    async with peer(handle) as origin:
        client = Owner(api_key="sk_speko_agent_fixture", session_id=str(uuid.uuid4()), base_url=origin)
        model = STT(
            client, provider="deepgram", model="nova-3", credential_source="managed",
            turn_vad=source, auto_reconnect=False, session_stream=True, drop_final=guard,
        )
        stream = model.stream(manual_turns=True)

        async def turn():
            await push(stream, source, audio(320))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            source.emit(vad.VADEventType.END_OF_SPEECH)
            words = []
            while True:
                event = await next_event(stream)
                if event.type is stt.SpeechEventType.END_OF_SPEECH:
                    return words
                if event.type is stt.SpeechEventType.FINAL_TRANSCRIPT:
                    words.append(event.alternatives[0].text)

        try:
            if mode in {"truncated", "failed"}:
                with pytest.raises(APIConnectionError):
                    await turn()
                assert judged == []
                return
            first = await turn()
            assert first == (["echo", "these", "words", "now"] if mode in {"keep", "legacy"} else [])
            if mode == "legacy":
                assert judged == [("echo these", True), ("words", True), ("now", True)]
            else:
                assert judged == [("echo these words" if mode == "silence" else "echo these words now", True)]
            assert await turn() == ["next"]
            assert judged[-1] == ("next", True)
            stream.end_input()
            assert [event async for event in stream] == []
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
