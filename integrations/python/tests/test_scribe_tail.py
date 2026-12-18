"""A closing Scribe flush must not restart a finished caller turn over silence."""

import json
import uuid

import aiohttp
import pytest
from aiohttp import web
from livekit.agents import stt, vad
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


@pytest.mark.parametrize(
    "case",
    [
        "idle",
        "idle_decoded",
        "novel",
        "word_boundary",
        "loud",
        "partial_loud",
        "partial_quiet",
        "new_onset",
        "no_opt_in",
        "other_provider",
    ],
)
async def test_scribe_terminal_tail_needs_fresh_audio_to_repeat_a_word(case):
    source = ControlledVAD()
    provider, name = (
        ("soniox", "stt-rt-v6")
        if case == "other_provider"
        else ("elevenlabs", "scribe_v3_live")
    )
    tail = {"novel": "wait", "word_boundary": "ate"}.get(case, "Gate.")
    controls = []
    pcm = bytearray()

    async def handle(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(
            ready(
                route={
                    "provider": provider,
                    "model": name,
                    "region": "owned",
                    "attempt_id": "att_1",
                }
            )
        )
        replies = iter(["Use the gate!", tail])
        async for message in ws:
            if message.type is aiohttp.WSMsgType.BINARY:
                pcm.extend(message.data)
                continue
            cmd = json.loads(message.data)
            controls.append(cmd["type"])
            if cmd["type"] == "input.commit":
                await ws.send_json(
                    {
                        "type": "transcript.final",
                        "text": next(replies, ""),
                        "commit_id": cmd["commit_id"],
                    }
                )
            if cmd["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    class Owner(RelaySpeechClient):
        async def open(self, *args, **kwargs):
            session = await super().open(*args, **kwargs)
            session.scribe_tail_guard = case != "no_opt_in"
            return session

    async with peer(handle) as origin:
        client = Owner(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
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
            await push(stream, source, audio(320))
            source.emit(vad.VADEventType.START_OF_SPEECH)
            assert (
                await next_event(stream)
            ).type is stt.SpeechEventType.START_OF_SPEECH
            if case.startswith("partial_"):
                # An older, equally long quiet window cannot prove a silent tail.
                await push(stream, source, audio(80, b"\0\0"))
            source.emit(vad.VADEventType.END_OF_SPEECH)
            assert (await next_event(stream)).alternatives[0].text == "Use the gate!"
            assert (await next_event(stream)).type is stt.SpeechEventType.END_OF_SPEECH
            for i in range(4):
                value = b"\0\0"
                if case == "loud" and i == 1:
                    value = b"\x64\x00"
                if case == "idle_decoded":
                    value = b"\xfe\xff"
                await push(stream, source, audio(320, value))
            if case == "new_onset":
                source.emit(vad.VADEventType.START_OF_SPEECH)
                assert (
                    await next_event(stream)
                ).type is stt.SpeechEventType.START_OF_SPEECH
            if case.startswith("partial_"):
                # Input closes before the detector classifies this final window.
                value = b"\0\0" if case == "partial_quiet" else b"\x21\x00"
                stream.push_frame(audio(80, value))
            stream.end_input()
            events = [event async for event in stream]
            if case in ("idle", "idle_decoded", "partial_quiet"):
                assert events == []
            else:
                assert [
                    e.alternatives[0].text
                    for e in events
                    if e.type is stt.SpeechEventType.FINAL_TRANSCRIPT
                ] == [tail]
        finally:
            await stream.aclose()
            await model.aclose()
            await client.aclose()
    assert controls == ["input.commit", "input.commit", "session.close"]
    assert len(pcm) == (5 * 320 + (160 if case.startswith("partial_") else 0)) * 2
