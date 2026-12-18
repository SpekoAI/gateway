"""A short first Nova turn must finish on the admitted stream, even during a reply."""

import json
import uuid

import aiohttp
import pytest
from aiohttp import web
from livekit.agents import APIConnectionError, stt, vad
from test_native_session_stream import (
    ControlledVAD,
    audio,
    next_event,
    peer,
    push,
    ready,
)

from speko_gateway import RelaySpeechClient
from speko_gateway.livekit import STT


class Detector(ControlledVAD):
    def emit(self, kind, *args, **kwargs):
        if kind == "metrics_collected":
            return vad.VAD.emit(self, kind, *args)
        return super().emit(kind, **kwargs)


@pytest.mark.parametrize(
    "mode",
    ["drain", "again", "limit", "no_opt_in", "other_provider", "long", "empty", "drop"],
)
async def test_owner_can_drain_a_short_first_nova_turn_and_reopen_without_replay(mode):
    source = Detector()
    frames, controls = [], []
    drain = mode in {"drain", "again", "limit", "empty", "drop"}

    async def handle(request):
        index = len(frames)
        frames.append(bytearray())
        controls.append([])
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        route = {
            "provider": provider,
            "model": name,
            "region": "owned",
            "attempt_id": "att_1",
        }
        await ws.send_json(ready(route=route, request_id=f"physical-{index}"))
        answers = iter(["next"] if index else ["stop", "next"])
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                frames[index].extend(message.data)
                continue
            control = json.loads(message.data)
            controls[index].append(control["type"])
            if control["type"] == "input.commit":
                await ws.send_json(
                    {
                        "type": "transcript.final",
                        "text": next(answers, ""),
                        "commit_id": control["commit_id"],
                    }
                )
            elif control["type"] == "session.close":
                if mode == "again" and index == 1:
                    await ws.send_json({"type": "transcript.final", "text": "next"})
                if drain and index == 0:
                    if mode == "drop":
                        await ws.close()
                        break
                    if mode != "empty":
                        await ws.send_json({"type": "transcript.final", "text": "stop"})
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    class Owner(RelaySpeechClient):
        async def open(self, *args, **kwargs):
            session = await super().open(*args, **kwargs)
            session.drain_short_nova = mode != "no_opt_in" and (
                len(frames) == 1 or mode == "again"
            )
            return session

    async with peer(handle) as origin:
        client = Owner(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        provider, name = (
            ("soniox", "stt-rt-v6")
            if mode == "other_provider"
            else ("deepgram", "nova-3")
        )
        model = STT(
            client,
            provider=provider,
            model=name,
            credential_source="managed",
            turn_vad=source,
            auto_reconnect=False,
            session_stream=True,
        )
        stream = model.stream(manual_turns=True)
        try:
            first, second = audio(320), audio(320, b"\x12\x34")
            await push(stream, source, first)
            source.emit(vad.VADEventType.START_OF_SPEECH)
            assert (
                await next_event(stream)
            ).type is stt.SpeechEventType.START_OF_SPEECH
            if mode in {"long", "limit"}:
                for _ in range(200 if mode == "long" else 199):
                    await push(stream, source, first)
            source.emit(vad.VADEventType.END_OF_SPEECH)
            if mode == "drop":
                with pytest.raises(APIConnectionError):
                    await next_event(stream)
                assert len(frames) == 1
                return
            if mode != "empty":
                final = await next_event(stream)
                assert (
                    final.type is stt.SpeechEventType.FINAL_TRANSCRIPT
                    and final.alternatives[0].text == "stop"
                )
            assert (await next_event(stream)).type is stt.SpeechEventType.END_OF_SPEECH
            assert controls[0] == (["session.close"] if drain else ["input.commit"])
            await push(stream, source, second)
            source.emit(vad.VADEventType.START_OF_SPEECH)
            assert (
                await next_event(stream)
            ).type is stt.SpeechEventType.START_OF_SPEECH
            source.emit(vad.VADEventType.END_OF_SPEECH)
            final, end = await next_event(stream), await next_event(stream)
            assert (
                final.type is stt.SpeechEventType.FINAL_TRANSCRIPT
                and final.alternatives[0].text == "next"
            )
            assert end.type is stt.SpeechEventType.END_OF_SPEECH
            stream.end_input()
            assert [event async for event in stream] == []
            assert len(frames) == (2 if drain else 1)
            if drain:
                assert frames == [
                    bytes(first.data) * (200 if mode == "limit" else 1),
                    bytes(second.data),
                ]
                assert controls[1] == (
                    ["session.close"]
                    if mode == "again"
                    else ["input.commit", "input.commit", "session.close"]
                )
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
