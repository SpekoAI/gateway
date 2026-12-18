"""Only loopback WebSocket with synthetic events. No provider, authority or call credentials."""

import asyncio
import json
import logging
import uuid

import aiohttp
import pytest
from aiohttp import web
from livekit import rtc
from livekit.agents import stt
from test_relay_speech_livekit import owned_probability_vad, peer

from speko_gateway import RelaySpeechClient
from speko_gateway.livekit import STT


def frame(text, spans, start, end, **attrs):
    return dict(
        type="transcript.final",
        text=text,
        words=[
            {"text": t, "start_ms": a, "end_ms": b}
            for (a, b), t in zip(spans, text.split(), strict=True)
        ],
        segments=[{"text": text, "start_ms": start, "end_ms": end}],
        **attrs,
    )


@pytest.mark.parametrize(
    "kind",
    [
        "earlier",
        "mixed",
        "fresh",
        "echo",
        "resume",
        "cancel",
        "close",
        "no_second",
        "intervening",
        "late",
    ],
)
async def test_nova_turn_uses_timed_words_without_extending_endpoint(
    kind, monkeypatch, caplog
):
    caplog.set_level(logging.INFO, logger="speko_gateway._livekit_native_stt")
    saw_ack = asyncio.Event()
    arrived = asyncio.Event()
    observed = asyncio.Event()
    from speko_gateway._livekit_bridge import LiveKitSTTStream

    original = LiveKitSTTStream.events

    async def traced(stream, **options):
        async for event in original(stream, **options):
            if event.type == "transcript.final" and not event.commit_id:
                observed.set()
            yield event

    monkeypatch.setattr(LiveKitSTTStream, "events", traced)
    responses = []
    received = bytearray()
    attempts = []

    corrections = []

    async def handler(request):
        attempts.append(True)
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(
            {
                "type": "session.ready",
                "request_id": "test",
                "commit_ids": True,
                "route": {"provider": "deepgram", "model": "nova-3", "region": "owned"},
            }
        )
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.BINARY:
                received.extend(msg.data)
                if (
                    len(received) == (12 if kind == "late" else 8) * 1024
                    and kind != "no_second"
                ):
                    if kind == "fresh":
                        tail = frame("fresh", [(224, 245)], 160, 256)
                    elif kind == "mixed":
                        tail = frame("old fresh", [(162, 205), (224, 245)], 160, 256)
                    else:
                        tail = frame("old", [(162, 205)], 160, 256)
                    if kind == "intervening":
                        await ws.send_json(
                            {"type": "transcript.delta", "text": "preview"}
                        )
                    await ws.send_json(tail)
                    arrived.set()
                continue
            m = json.loads(msg.data)
            if m["type"] == "input.commit":
                responses.append((m["commit_id"], len(received) // 2))
                if len(responses) == 1:
                    await ws.send_json(
                        frame("prefix", [(0, 150)], 0, 160, commit_id=m["commit_id"])
                    )
                    saw_ack.set()
                else:
                    extra = (
                        (
                            "continued"
                            if kind == "resume"
                            else "new"
                            if kind in ("fresh", "mixed", "late")
                            else ""
                        )
                        if len(responses) == 2
                        else ""
                    )
                    if extra:
                        await ws.send_json(
                            frame(
                                extra, [(385, 424)], 384, 448, commit_id=m["commit_id"]
                            )
                        )
                    else:
                        await ws.send_json(
                            {
                                "type": "transcript.final",
                                "text": "",
                                "commit_id": m["commit_id"],
                            }
                        )
            elif m["type"] == "session.close":
                await ws.send_json({"type": "session.closed", "usage": {}})
                await ws.close()
        return ws

    checked = []

    async def guard(text, *, final):
        assert final
        checked.append(text)
        return kind == "echo"

    source = owned_probability_vad(
        "inference",
        min_speech_duration=0.02,
        min_silence_duration=0.25,
        prefix_padding_duration=0,
    )
    async with peer(handler) as origin:

        class Owner(RelaySpeechClient):
            async def open(self, *args, **kwargs):
                session = await super().open(
                    *args, nova_commit_coverage=True, nova_quiet_coverage=True, **kwargs
                )
                session.nova_flush_overlap = True
                session.parallel_nova = True
                session.correct_nova = lambda commit, event: corrections.append(
                    (commit, event)
                )
                return session

        client = Owner(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        model = STT(
            client,
            provider="deepgram",
            model="nova-3",
            credential_source="managed",
            turn_vad=source,
            auto_reconnect=False,
            session_stream=True,
            drop_final=guard,
        )
        stream = model.stream(manual_turns=True)
        sent = bytearray()

        def push(voice, count):
            for _ in range(count):
                data = (b"\xff\x0f" if voice else b"\0\0") * 512
                sent.extend(data)
                stream.push_frame(
                    rtc.AudioFrame(
                        data=data,
                        sample_rate=16000,
                        num_channels=1,
                        samples_per_channel=512,
                    )
                )

        turns, buffer = [], []
        completed = asyncio.Event()

        async def collect():
            async for e in stream:
                if e.type == stt.SpeechEventType.FINAL_TRANSCRIPT:
                    v = e.alternatives[0]
                    buffer.append(
                        (v.text, round(v.start_time * 1000), round(v.end_time * 1000))
                    )
                if e.type == stt.SpeechEventType.END_OF_SPEECH:
                    turns.append(buffer.copy())
                    buffer.clear()
                    completed.set()

        async def exercise_turn():
            push(True, 3)
            push(False, 4)
            await saw_ack.wait()
            await asyncio.shield(stream._commit_answer)
            push(False, 1)
            if kind not in ("no_second", "late"):
                await arrived.wait()
                await observed.wait()
            assert not completed.is_set() and not buffer and not checked
            if kind == "cancel":
                await stream.aclose()
                assert not completed.is_set() and not buffer and not checked
            else:
                if kind == "resume":
                    push(True, 2)
                    push(False, 8)
                elif kind != "close":
                    push(False, 3)
                if kind != "close":
                    await completed.wait()
                if kind in ("fresh", "mixed", "late"):
                    completed.clear()
                    push(True, 3)
                    push(False, 8)
                    await completed.wait()
                stream.end_input()
                await collector

        collector = asyncio.create_task(collect())
        try:
            await asyncio.wait_for(exercise_turn(), timeout=4)
        finally:
            await stream.aclose()
            await asyncio.gather(collector, return_exceptions=True)
            await model.aclose()
            await client.aclose()
    assert len(attempts) == 1
    assert responses[0] == ("voice-nova-timed-q128-v1:1", 3584)
    for i, (commit, end) in enumerate(responses[1:], 2):
        if end == responses[i - 2][1]:
            # Closing a resumed turn can flush twice at the same PCM position.
            assert kind == "resume" and i == 3 and commit == "voice-nova-v1:3"
        else:
            assert commit in (
                f"voice-nova-timed-v1:{i}",
                f"voice-nova-timed-q128-v1:{i}",
            )
    metrics = [
        record for record in caplog.records if record.msg == "native stt Nova input"
    ]
    assert metrics and len(metrics) <= 3
    first = metrics[0]
    assert first.commit_number == 1 and first.marked_quiet and first.overlap
    assert first.tail_audio_ms == 128 and first.drain_ms >= 0 and first.flush_ms >= 0
    # All these frames arrived before the funded socket was accepted.
    assert first.delivery_ms is None and first.detector_wait_ms is None
    assert len(responses) == (
        3
        if kind in ("resume", "mixed", "fresh", "late")
        else 1
        if kind == "cancel"
        else 2
    )
    if kind != "cancel":
        assert sent == received
    assert all(
        t.get_name() not in ("speko.nova.final", "speko.nova.sender")
        for t in asyncio.all_tasks()
    )
    if kind == "cancel":
        return
    contents = [[p[0] for p in row] for row in turns]
    if kind == "late":
        assert contents == [["prefix"], ["new"]] and checked == ["prefix", "new"]
        assert len(corrections) == 1
        commit, part = corrections[0]
        assert commit == responses[0][0] and part.text == "old" and part.speaker_scope
        assert (part.start_time, part.end_time) == (0.162, 0.205)
        return
    assert not corrections
    if kind == "resume":
        assert contents == [["prefix", "old", "continued"]] and checked == [
            "prefix old continued"
        ]
    elif kind == "close":
        assert contents == [["prefix", "old"]] and checked == ["prefix old"]
    elif kind == "echo":
        assert contents == [[]] and checked == ["prefix old"]
    elif kind in ("earlier", "intervening"):
        assert (
            contents == [["prefix", "old"]]
            and checked == ["prefix old"]
            and turns[0][1][1:] == (162, 205)
        )
    elif kind == "fresh":
        assert (
            contents == [["prefix"], ["fresh", "new"]]
            and checked == ["prefix", "fresh", "new"]
            and turns[1][0][1:] == (224, 245)
        )
    elif kind == "mixed":
        assert (
            contents == [["prefix", "old"], ["fresh", "new"]]
            and checked == ["prefix old", "fresh", "new"]
            and turns[0][1][1:] == (162, 205)
            and turns[1][0][1:] == (224, 245)
        )
    else:
        assert contents == [["prefix"]] and checked == ["prefix"]


@pytest.mark.parametrize("kind", ["network", "cancel", "close", "ok"])
async def test_writer_stops_a_waiting_commit_and_preserves_pcm_order(kind):
    from speko_gateway._livekit_nova_input import NovaInput
    from speko_gateway.client import GatewayError

    running = asyncio.Event()
    unblock = asyncio.Event()
    fatal = asyncio.get_running_loop().create_future()
    writes = []

    async def send(raw):
        writes.append(raw)
        running.set()
        await unblock.wait()
        if kind == "network":
            raise OSError("sensitive")
        if kind == "cancel":
            raise asyncio.CancelledError

    sender = NovaInput(send, fatal, 4)
    try:
        await sender.allow(1)
        sender.capture(bytearray(b"abcd"), padded=False)
        await asyncio.wait_for(running.wait(), 1)
        with pytest.raises(GatewayError):
            await sender.drain()
        sender.acknowledge(b"abcd")
        await sender.allow(1)
        sender.capture(bytearray(b"xy\0\0"), padded=True)
        sender.acknowledge(b"xy")
        drain = asyncio.create_task(sender.drain())
        await asyncio.sleep(0)
        assert writes == [b"abcd"] and not drain.done()
        if kind == "close":
            await sender.aclose()
        else:
            unblock.set()
        if kind == "ok":
            await asyncio.wait_for(drain, 1)
            assert writes == [b"abcd", b"xy"]
        else:
            with pytest.raises(GatewayError):
                await asyncio.wait_for(drain, 1)
            assert writes == [b"abcd"]
        if kind in ("network", "cancel"):
            with pytest.raises(GatewayError, match="^Nova input delivery failed$"):
                await fatal
        else:
            assert not fatal.done()
    finally:
        await sender.aclose()


async def test_writer_does_not_duplicate_or_accept_changed_windows_and_bounds_backpressure():
    from speko_gateway._livekit_nova_input import NovaInput
    from speko_gateway.client import GatewayError

    fatal = asyncio.get_running_loop().create_future()
    sender = NovaInput(lambda _: asyncio.Event().wait(), fatal, 4)
    try:
        await sender.allow(1)
        sender.capture(bytearray(b"abcd"), padded=False)
        sender.capture(bytearray(b"abcdef"), padded=False)
        with pytest.raises(GatewayError, match="window changed"):
            sender.acknowledge(b"abce")
        sender.acknowledge(b"abcd")
        for _ in range(63):
            sender.acknowledge(b"abcd")
        with pytest.raises(GatewayError, match="writer unavailable"):
            sender.acknowledge(b"abcd")
    finally:
        await sender.aclose()
    assert not fatal.done()


@pytest.mark.parametrize("mode", ["resume", "close", "timeout", "failure"])
async def test_a_late_final_does_not_overrun_the_bounded_sender(mode):
    from speko_gateway._livekit_nova_input import NovaInput
    from speko_gateway.client import GatewayError

    entered, release = asyncio.Event(), asyncio.Event()
    fatal = asyncio.get_running_loop().create_future()
    sequence = [i.to_bytes(4, "little") for i in range(268)]
    sent = []

    async def send(raw):
        entered.set()
        await release.wait()
        if mode == "failure":
            raise OSError("private")
        sent.append(raw)

    sender = NovaInput(send, fatal, 4)

    async def one(i):
        await sender.allow(1)
        if i % 2:
            sender.capture(bytearray(sequence[i]), padded=False)
        sender.acknowledge(sequence[i])

    try:
        await one(0)
        await asyncio.wait_for(entered.wait(), 1)
        for i in range(1, 65):
            await one(i)
        if mode == "timeout":
            with pytest.raises(asyncio.TimeoutError):
                await sender.allow(0)
            assert not sender._ready
            return
        waiting = asyncio.create_task(sender.allow(1))
        await asyncio.sleep(0)
        sender.capture(bytearray(sequence[65]), padded=False)
        assert not waiting.done() and not sender._ahead
        assert sender._queue.qsize() == 64
        if mode == "close":
            await sender.aclose()
        else:
            release.set()
        if mode != "resume":
            with pytest.raises(GatewayError, match="writer unavailable"):
                await waiting
            if mode == "failure":
                with pytest.raises(GatewayError, match="delivery failed"):
                    await fatal
            return
        await waiting
        sender.acknowledge(sequence[65])
        for i in range(66, len(sequence)):
            await one(i)
        await asyncio.wait_for(sender.drain(), 1)
        assert sent == sequence and not fatal.done()
    finally:
        await sender.aclose()


def timed_final(text, spans, *, stop=None, offset=0, scope="first"):
    from speko_gateway._livekit_bridge import _speech_events
    from speko_gateway.client import CanonicalEvent, NovaPosition

    data = frame(text, spans, offset, offset + 1024)
    label = f"voice-nova-q128-v1:{stop}" if stop is not None else None
    if label:
        data["commit_id"] = label
    (event,) = _speech_events(
        CanonicalEvent(
            type=data.pop("type"),
            data=data,
            speaker_scope=scope,
            nova_position=NovaPosition(1024, stop, offset),
            nova_commit=label,
        )
    )
    return event


async def no_events():
    for event in ():
        yield event


async def release(turns, event, *, prefix=(), ended=True):
    gate = asyncio.get_running_loop().create_future()
    gate.set_result(ended)
    return await turns.release(gate, event, 1, prefix)


@pytest.mark.parametrize("stage", ["ack", "pending", "later"])
@pytest.mark.parametrize(
    "fault", ["old", "future", "unordered", "missing", "formatted", "crossing"]
)
async def test_segment_cannot_hide_conflicting_word_bounds(stage, fault):
    from speko_gateway import GatewayError
    from speko_gateway._livekit_bridge import _speech_events
    from speko_gateway._livekit_nova_turns import NovaTurns
    from speko_gateway.client import CanonicalEvent, NovaPosition

    lower = 224 if stage == "later" and fault != "crossing" else 32
    upper = 448 if stage == "later" or fault == "crossing" else 224
    key = "voice-nova-timed-q128-v1:1"
    data = frame(
        "twenty three", [(lower + 5, lower + 60), (lower + 60, upper - 5)], lower, upper
    )
    # Formatting can change the number of tokens. A whole segment can
    # still own the formatted text if all timing evidence fits inside it.
    data.update(text="23", audio_start_ms=lower, audio_end_ms=upper)
    data["segments"][0]["text"] = "23"
    if fault == "old":
        data["words"][0]["start_ms"] = 12
    elif fault == "future":
        data["words"][1]["end_ms"] = upper + 80
    elif fault == "unordered":
        data["words"].reverse()
    elif fault == "missing":
        del data["words"][1]["end_ms"]
    if stage == "ack":
        data["commit_id"] = key
    elif stage == "pending":
        data["interim"] = True
    (event,) = _speech_events(
        CanonicalEvent(
            type=data.pop("type"),
            data=data,
            speaker_scope="first",
            nova_position=NovaPosition(512, 224 if stage == "ack" else None),
            nova_commit=key if stage in ("ack", "pending") else None,
        )
    )
    assert not event.word_times

    async def source():
        if stage == "later":
            yield event

    turns = NovaTurns(source(), lambda *_: pytest.fail("unexpected correction"))

    async def publish():
        if stage == "later":
            await release(turns, timed_final("prior", [(15, 170)], stop=224))
            assert (await anext(turns)).text == "23"
        elif stage == "pending":
            await release(turns, timed_final("", [], stop=224), prefix=[event])
        else:
            _, answer, _ = await release(turns, event)
            assert answer.text == "23"

    try:
        if fault == "formatted":
            await publish()
        else:
            with pytest.raises(
                GatewayError, match="Uncertain Nova transcript ownership"
            ):
                await publish()
    finally:
        await turns.aclose()


async def test_conflicting_interim_does_not_drop_a_later_confirmed_result():
    from dataclasses import replace

    from speko_gateway._livekit_nova_turns import NovaTurns

    async def source():
        yield replace(
            timed_final("unusable", [(310, 390)]),
            type="transcript.delta",
            start_time=0.310,
            end_time=0.390,
            word_times=(),
            nova_word_conflict=True,
        )
        yield timed_final("fresh", [(320, 425)])

    turns = NovaTurns(source(), lambda *_: pytest.fail("unexpected correction"))
    await release(turns, timed_final("prior", [(20, 190)], stop=224))
    assert (await anext(turns)).text == "fresh"
    await turns.aclose()


@pytest.mark.parametrize("resumed", [False, True])
async def test_ack_words_belong_to_their_audio_and_only_a_sealed_turn_splits(resumed):
    from speko_gateway._livekit_nova_turns import NovaTurns

    turns = NovaTurns(no_events(), lambda *_: pytest.fail("unexpected correction"))
    ack = timed_final("one two", [(24, 210), (224, 280)], stop=224)
    ended, answer, tail = await release(turns, ack, ended=not resumed)
    assert not tail and ended != resumed
    assert answer.commit_id == ack.commit_id
    if resumed:
        assert answer is ack
    else:
        assert answer.text == "one" and answer.end_time == 0.210
        nxt = await anext(turns)
        assert (
            nxt.text == "two"
            and nxt.start_time == 0.224
            and not nxt.commit_id
            and not nxt.nova_commit
        )
    assert await anext(turns, None) is None
    await turns.aclose()


@pytest.mark.parametrize(
    "bad",
    [
        "straddle",
        "invalid",
        "overlap",
        "wordless",
        "future",
        "duplicate",
        "speaker",
        "missing",
    ],
)
async def test_a_mixed_or_ambiguous_final_never_becomes_the_next_caller_turn(bad):
    from dataclasses import replace

    from speko_gateway._livekit_nova_turns import NovaTurns
    from speko_gateway.client import GatewayError

    event = timed_final("end new", [(170, 205), (250, 301)])
    if bad == "straddle":
        event = timed_final("straddles", [(220, 250)])
    elif bad == "overlap":
        event = timed_final("end new", [(170, 205), (200, 301)])
    elif bad == "invalid":
        event = timed_final("end new", [(170, 205), (False, 301)])
    elif bad == "duplicate":
        event = timed_final("again new", [(120, 205), (250, 301)])
    elif bad == "wordless":
        event = replace(event, word_times=())
    elif bad == "future":
        event = timed_final("end new", [(170, 205), (250, 1055)])
    elif bad == "speaker":
        event = replace(event, speaker_id="speaker")
    else:
        event = replace(event, canonical_text="end new elsewhere")

    async def source():
        yield event

    turns = NovaTurns(source(), lambda *_: pytest.fail("unexpected correction"))
    await release(turns, timed_final("one", [(10, 130)], stop=224))
    with pytest.raises(GatewayError, match="Uncertain Nova transcript ownership"):
        await anext(turns)
    await turns.aclose()


async def test_separate_socket_clocks_and_correction_owners_across_multiple_commits():
    from speko_gateway._livekit_nova_turns import NovaTurns

    corrections = []

    async def source():
        yield timed_final("a b c", [(100, 132), (325, 360), (501, 550)])
        yield timed_final("new", [(505, 590)], scope="second", offset=500)
        yield timed_final(
            "tail next", [(650, 677), (740, 810)], scope="second", offset=500
        )

    turns = NovaTurns(
        source(), lambda key, ev: corrections.append((key, ev.speaker_scope, ev.text))
    )
    first = timed_final("first", [(30, 90)], stop=224)
    second = timed_final("second", [(228, 297)], stop=448)
    await release(turns, first)
    await release(turns, second)
    assert (await anext(turns)).text == "c"
    assert corrections == [
        (first.commit_id, "first", "a"),
        (second.commit_id, "first", "b"),
    ]
    head = await anext(turns)
    assert head.text == "new"
    changed = timed_final("after", [(604, 640)], stop=224, scope="second", offset=500)
    await release(turns, changed, prefix=[head])
    assert (await anext(turns)).text == "next"
    assert corrections[-1] == (first.commit_id, "second", "tail")
    await turns.aclose()


async def test_a_stable_prefix_before_an_empty_ack_still_bounds_later_words():
    from speko_gateway._livekit_nova_turns import NovaTurns
    from speko_gateway.client import GatewayError

    async def source():
        yield timed_final("old", [(130, 190)])

    turns = NovaTurns(source(), lambda *_: pytest.fail("overlapping correction"))
    await release(
        turns, timed_final("", [], stop=224), prefix=[timed_final("one", [(10, 140)])]
    )
    with pytest.raises(GatewayError):
        await anext(turns)
    await turns.aclose()


async def test_resumed_turn_ends_with_a_regular_commit_and_still_owns_late_words():
    from dataclasses import replace

    from speko_gateway._livekit_nova_turns import NovaTurns

    corrections = []

    async def source():
        yield timed_final("tail new", [(400, 425), (500, 550)])

    turns = NovaTurns(source(), lambda key, ev: corrections.append((key, ev.text)))
    first = timed_final("head", [(10, 130)], stop=224)
    assert not (await release(turns, first, ended=False))[0]
    boundary = "voice-nova-v1:2"
    normal = replace(
        timed_final("body", [(265, 355)], stop=448),
        commit_id=boundary,
        nova_commit=boundary,
    )
    assert await turns.release(None, normal, 1, [first]) == (True, normal, [])
    assert (await anext(turns)).text == "new"
    assert corrections == [(boundary, "tail")]
    await turns.aclose()


async def test_untimed_ack_covering_later_audio_never_assigns_the_next_word_to_the_old_turn():
    from dataclasses import replace

    from speko_gateway._livekit_nova_turns import NovaTurns
    from speko_gateway.client import GatewayError

    turns = NovaTurns(no_events(), lambda *_: pytest.fail("unexpected correction"))
    ack = replace(
        timed_final("one two", [(10, 130), (310, 380)], stop=224), word_times=()
    )
    with pytest.raises(GatewayError):
        await release(turns, ack)
    await turns.aclose()


@pytest.mark.parametrize(
    "case",
    [
        "one packet",
        "maximum",
        "longer",
        "nonzero",
        "padding",
        "source gap",
        "short history",
        "unclassified",
        "unwritten",
        "stopped at commit",
        "changed",
        "words",
        "ordinary",
        "no gate",
        "wrong clock",
        "replacement",
        "unmarked",
        "no sender",
        "two segments",
        "after seal",
    ],
)
async def test_quiet_result_overrun_needs_continuous_verified_zeros(case):
    from types import SimpleNamespace

    from speko_gateway import GatewayError
    from speko_gateway._livekit_bridge import _speech_events
    from speko_gateway._livekit_native_stt import NativeSpeechStream
    from speko_gateway._livekit_nova_turns import NovaTurns
    from speko_gateway.client import CanonicalEvent, NovaPosition

    extra = {"maximum": 128, "longer": 129}.get(case, 32)
    offset = 10 if case == "replacement" else 0
    sent = {"unwritten": 543, "stopped at commit": 512}.get(case, 672)
    key = (
        "voice-nova-timed-v1:1" if case == "ordinary" else "voice-nova-timed-q128-v1:1"
    )
    start = 512 if case == "after seal" else offset
    end = 512 + extra + offset
    segment = {
        "start_ms": start,
        "end_ms": end,
        "text": "changed" if case == "changed" else "one",
    }
    data = {
        "commit_id": key,
        "text": "one",
        "segments": [segment],
        "audio_start_ms": start,
        "audio_end_ms": end,
    }
    if case == "words":
        data["words"] = []
    if case == "two segments":
        data["segments"].append(segment.copy())
    (event,) = _speech_events(
        CanonicalEvent(
            type="transcript.final",
            data=data,
            speaker_scope="one",
            nova_commit=key,
            nova_position=NovaPosition(sent, 512, offset),
        )
    )
    first = (100 + 512) * 16
    available = (31 if case == "unclassified" else 160) * 16
    history = bytearray(2 * (first + available))
    # Sound on either side is not part of the proof.
    history[2 * first - 1] = 1
    if extra * 16 < available:
        history[2 * first + extra * 32 - (case == "nonzero")] = 1
    owner = SimpleNamespace(
        _nova_input=None if case == "no sender" else object(),
        _history=history[-8:] if case == "short history" else history,
        _request_start_sample=1600 + (case == "wrong clock"),
        _quiet_commit_sample=None if case == "unmarked" else first,
        _processed_samples=first + available,
        _unpadded_samples=available + 128 * 16 - (case == "padding"),
        _real_source=lambda count: case != "source gap" or count <= available,
    )
    turns = NovaTurns(no_events(), lambda *_: pytest.fail("unexpected correction"))
    gate = asyncio.get_running_loop().create_future()
    gate.set_result(True)
    reply = turns.release(
        None if case == "no gate" else gate,
        event,
        1,
        verified_padding=lambda ack: NativeSpeechStream._verified_padding(owner, ack),
    )
    if case in ("one packet", "maximum"):
        assert await reply == (True, event, [])
        assert turns._closed[-1].end_ms == 512
        assert event.nova_window == (0, end)
        assert turns._closed[-1].quiet_end is None
    else:
        with pytest.raises(GatewayError, match="Uncertain Nova transcript ownership"):
            await reply
        assert not turns._closed
    await turns.aclose()


@pytest.mark.parametrize(
    "gap,fault",
    [
        (129, None),
        (160, None),
        (250, None),
        (251, "long"),
        (224, "nonzero"),
        (160, "no writer proof"),
        (160, "no gate"),
        (160, "source gap"),
        (160, "padded"),
        (160, "old profile"),
        (160, "other clock"),
        (160, "not adjacent"),
    ],
)
async def test_early_result_needs_writer_and_detector_zeros_before_the_seal(gap, fault):
    from types import SimpleNamespace

    from speko_gateway import GatewayError
    from speko_gateway._livekit_bridge import LiveKitSpeechEvent
    from speko_gateway._livekit_native_stt import NativeSpeechStream
    from speko_gateway._livekit_nova_turns import NovaTurns
    from speko_gateway.client import NovaPosition

    def final(seq, start, stop, zero):
        profile = (
            "voice-nova-q128-v1"
            if fault == "old profile"
            else "voice-nova-timed-q128-v1"
        )
        key = f"{profile}:{seq}"
        return LiveKitSpeechEvent(
            type="transcript.final",
            text=str(seq),
            canonical_text=str(seq),
            start_time=start / 1000,
            end_time=stop / 1000,
            nova_position=NovaPosition(seq * 512 + 160, seq * 512, zero_tail_ms=zero),
            commit_id=key,
            nova_commit=key,
            nova_window=(start, stop),
            nova_alignment_supplied=True,
            speaker_scope="one",
        )

    end = 512 - gap
    ack = final(1, 0, end, gap - (fault == "no writer proof"))
    follow = final(2, end + (fault == "not adjacent"), 1024, 0)

    async def source():
        yield follow

    history = bytearray((100 + 512 + 160) * 32)
    history[(100 + end) * 32 - 1 + (fault == "nonzero")] = 1
    history[(100 + 512) * 32] = 1
    owner = SimpleNamespace(
        _nova_input=object(),
        _history=history,
        _request_start_sample=1600 + (fault == "other clock"),
        _quiet_commit_sample=(100 + 512) * 16,
        _processed_samples=len(history) // 2,
        _unpadded_samples=(160 + gap) * 16 - (fault == "padded"),
        _real_source=lambda count: fault != "source gap" or count <= (160 + 128) * 16,
    )
    turns = NovaTurns(source(), lambda *_: pytest.fail("unexpected correction"))
    gate = asyncio.get_running_loop().create_future()
    gate.set_result(True)
    assert await turns.release(
        None if fault == "no gate" else gate,
        ack,
        1,
        verified_padding=lambda event: NativeSpeechStream._verified_padding(
            owner, event
        ),
    ) == (True, ack, [])
    assert turns._closed[-1].end_ms == 512
    if fault is None:
        assert await anext(turns) is follow
    else:
        with pytest.raises(GatewayError, match="Uncertain Nova transcript ownership"):
            await anext(turns)
    await turns.aclose()


async def test_timed_ack_does_not_remove_uncertainty_from_an_untimed_prefix():
    from dataclasses import replace

    from speko_gateway._livekit_nova_turns import NovaTurns
    from speko_gateway.client import GatewayError

    async def source():
        yield timed_final("tail", [(409, 427)])

    turns = NovaTurns(source(), lambda *_: pytest.fail("unexpected correction"))
    ack = timed_final("body", [(250, 355)], stop=448)
    head = replace(timed_final("head", [(10, 130)]), word_times=())
    await release(turns, ack, prefix=[head])
    with pytest.raises(GatewayError):
        await anext(turns)
    await turns.aclose()


def test_commit_timing_distinguishes_audio_from_wall_time_and_stops_at_three():
    from speko_gateway._livekit_nova_input import NovaTiming

    timing = NovaTiming()
    for index, at in enumerate([0.000, 0.041, 0.085, 0.143, 0.182]):
        timing.capture(512 * index, 512 * (index + 1), at)

    def sample(real=True):
        return timing.mark(
            speech_end=512,
            processed=2560,
            available=640,
            rate=16000,
            real=real,
            now=0.195,
        )

    assert sample() == {
        "commit_number": 1,
        "tail_audio_ms": 128,
        "delivery_ms": 182,
        "detector_wait_ms": 13,
        "backlog_ms": 40,
    }
    synthetic = sample(False)
    assert (
        synthetic["tail_audio_ms"]
        is synthetic["delivery_ms"]
        is synthetic["detector_wait_ms"]
        is None
    )
    timing.capture(3200, 3520, 0.196)
    gap = sample()
    assert gap["delivery_ms"] is gap["detector_wait_ms"] is None
    assert gap["tail_audio_ms"] == 128
    assert sample() is None


def test_commit_timing_uses_the_packet_containing_each_boundary_and_evicts_old_arrivals():
    from speko_gateway._livekit_nova_input import NovaTiming

    timing = NovaTiming()
    for index in range(129):
        timing.capture(320 * index, 320 * (index + 1), index * 0.021)
    # Position 320 was in the last evicted packet. The detector side is still known.
    for end, expected in [(320, None), (321, 21)]:
        metrics = timing.mark(
            speech_end=end, processed=641, available=0, rate=16000, real=True, now=2.710
        )
        assert (
            metrics["delivery_ms"] == expected and metrics["detector_wait_ms"] == 2668
        )


@pytest.mark.parametrize("timed", [True, False])
@pytest.mark.parametrize("deficit", [1, 32, 96, 128, 129, -32])
async def test_nova_contiguous_segments_may_only_overlap_in_proven_zero_pcm(
    timed, deficit
):
    from test_relay_speech import config

    from speko_gateway import GatewayError
    from speko_gateway._livekit_bridge import _speech_events
    from speko_gateway._livekit_nova_turns import NovaTurns

    gap = abs(deficit)
    stop = 512 - gap
    echoed = []
    recorded = bytearray()

    async def handler(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(
            {
                "type": "session.ready",
                "request_id": "fixture",
                "commit_ids": True,
                "route": {
                    "provider": "deepgram",
                    "model": "nova-3",
                    "region": "fixture",
                },
            }
        )
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.BINARY:
                recorded.extend(msg.data)
                continue
            m = msg.json()
            if m["type"] == "session.close":
                break
            echoed.append(m["commit_id"])
            text, start, end = (
                ("old", 0, stop) if len(echoed) == 1 else ("new", stop, 992)
            )
            await ws.send_json(
                {
                    "type": "transcript.final",
                    "text": text,
                    "commit_id": echoed[-1],
                    "segments": [{"text": text, "start_ms": start, "end_ms": end}],
                }
            )
        await ws.send_json({"type": "session.closed", "usage": {}})
        await ws.close()
        return ws

    async with peer(handler) as origin:
        client = RelaySpeechClient(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        cfg = config()
        cfg.request.update(provider="deepgram", model="nova-3")
        try:
            session = await client.open(
                cfg,
                auto_reconnect=False,
                nova_commit_coverage=True,
                nova_quiet_coverage=True,
            )
            if timed:
                session.use_timed_nova()
            raw = session.events()

            async def source():
                async for event in raw:
                    for mapped in _speech_events(event):
                        yield mapped

            turns = NovaTurns(source(), lambda *_: pytest.fail("unexpected correction"))
            pcm = b"\x01" * (stop * 32) + bytes([deficit < 0]) + bytes(gap * 32 - 1)
            for i in range(0, len(pcm), 638):
                await session.send_audio(pcm[i : i + 638])
            await session.commit_quiet_audio()
            # The answer is read after nonzero audio has advanced the clock.
            await session.send_audio(b"\x03" * 12288)
            first = await anext(turns)
            # The writer observes a longer span on a timed socket. Without
            # the detector's own proof a 129 ms overlap still fails.
            assert first.nova_position.zero_tail_ms == min(
                250 if timed else 128, gap - (deficit < 0)
            )
            assert await release(turns, first) == (True, first, [])
            await session.send_audio(bytes(4096))
            await session.commit_quiet_audio()
            if 0 < deficit <= 128:
                nxt = await anext(turns)
                assert nxt.text == "new"
                assert nxt.nova_window == (stop, 992)
                assert nxt.nova_position.commit_ms == 1024
                assert await release(turns, nxt) == (True, nxt, [])
            else:
                with pytest.raises(
                    GatewayError, match="Uncertain Nova transcript ownership"
                ):
                    await anext(turns)
            await session.finish()
            async for _ in raw:
                pass
            await turns.aclose()
        finally:
            await client.aclose()
    prefix = "voice-nova-timed-q128-v1:" if timed else "voice-nova-q128-v1:"
    assert echoed == [prefix + "1", prefix + "2"]
    assert recorded == pcm + b"\x03" * 12288 + bytes(4096)


@pytest.mark.parametrize(
    "bad",
    [
        "words",
        "malformed",
        "mixed",
        "translation",
        "speaker",
        "prefix",
        "unconfirmed",
        "gap",
        "overlap",
        "old",
        "beyond",
        "boolean",
        "no_id",
        "nonquiet",
        "skipped",
        "other_clock",
        "ordinary",
        "previous_words",
        "intervening",
        "mismatched",
    ],
)
async def test_silent_tail_cannot_rescue_ambiguous_finals(bad, caplog):
    from dataclasses import replace

    from speko_gateway import GatewayError
    from speko_gateway._livekit_bridge import _speech_events
    from speko_gateway._livekit_nova_turns import NovaTurns
    from speko_gateway.client import CanonicalEvent, NovaPosition

    def make(seq, start, end, *, offset=0, **changes):
        key = f"voice-nova-q128-v1:{seq}"
        segment = {"start_ms": start, "end_ms": end, "text": "word"}
        data = {
            "text": "word",
            "commit_id": key,
            "segments": [segment],
            "audio_start_ms": start,
            "audio_end_ms": end,
        }
        data.update(changes)
        (event,) = _speech_events(
            CanonicalEvent(
                type="transcript.final",
                data=data,
                speaker_scope="one",
                nova_position=NovaPosition(1280, seq * 512, offset, 128),
                nova_commit=key,
            )
        )
        return event

    ack = make(1, 0, 480)
    nxt = make(2, 480, 992)
    prefix = []
    if bad == "words":
        nxt = make(
            2, 480, 992, words=[{"text": "word", "start_ms": 480, "end_ms": 524}]
        )
    elif bad == "malformed":
        nxt = make(2, 480, 992, words=[{}])
    elif bad == "mixed":
        nxt = make(
            2, 480, 992, segments=[{"text": "word", "start_ms": 480, "end_ms": 992}, {}]
        )
    elif bad == "translation":
        nxt = make(2, 480, 992, translation={"text": "word"})
    elif bad == "speaker":
        nxt = replace(nxt, speaker_id="speaker")
    elif bad == "prefix":
        prefix.append(make(1, 0, 32))
    elif bad == "unconfirmed":
        nxt = replace(nxt, nova_commit=None)
    elif bad == "gap":
        nxt = make(2, 481, 992)
    elif bad == "overlap":
        nxt = make(2, 479, 992)
    elif bad == "old":
        nxt = make(2, 480, 512)
    elif bad == "beyond":
        nxt = make(2, 480, 1025)
    elif bad == "boolean":
        nxt = make(2, False, 992)
    elif bad == "no_id":
        nxt = replace(nxt, commit_id="")
    elif bad in ("nonquiet", "ordinary", "skipped"):
        key = "voice-nova-v1:2" if bad == "ordinary" else "voice-nova-q128-v1:3"
        if bad == "nonquiet":
            ack = replace(
                ack, commit_id="voice-nova-v1:1", nova_commit="voice-nova-v1:1"
            )
        else:
            nxt = replace(nxt, commit_id=key, nova_commit=key)
    elif bad == "other_clock":
        nxt = make(2, 480, 992, offset=6)
    elif bad == "previous_words":
        ack = make(1, 0, 480, words=[])
    elif bad == "mismatched":
        nxt = make(2, 480, 992, text="other")

    async def source():
        if bad == "intervening":
            yield replace(make(2, 540, 560), commit_id="", nova_commit=None)
        yield nxt

    turns = NovaTurns(source(), lambda *_: pytest.fail("unexpected correction"))
    await release(turns, ack, prefix=prefix)
    if bad == "intervening":
        assert (await anext(turns)).start_time == 0.54
    with pytest.raises(GatewayError, match="Uncertain Nova transcript ownership"):
        await anext(turns)
    records = [r for r in caplog.records if r.message == "Nova turn rejected"]
    assert len(records) == 1
    record = records[0]
    assert "word" not in record.message and "voice-nova" not in str(record.__dict__)
    if bad == "gap":
        assert record.reason == "unproved_interval"
        assert record.window_start_gap_ms == -31
        assert record.window_end_gap_ms == 480
        assert record.quiet_proof and not record.adjacent_window
        assert record.confirmed_commit and record.aligned_window
    await turns.aclose()


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "missing source",
        "not enough zeros",
        "skipped",
        "other socket",
        "unconfirmed",
        "different offset",
        "changed prefix",
        "words",
        "gap",
        "short prefix",
        "past provisional",
        "no resumed speech",
        "short source",
        "long source",
        "longer than endpoint",
        "short zero proof",
        "extra prefix",
        "no prefix",
        "ordinary next",
    ],
)
@pytest.mark.parametrize("twice", [False, True])
async def test_quiet_overlap_after_a_resumed_utterance_needs_every_window(fault, twice):
    from dataclasses import replace

    from speko_gateway import GatewayError
    from speko_gateway._livekit_bridge import _speech_events
    from speko_gateway._livekit_nova_turns import NovaTurns
    from speko_gateway.client import CanonicalEvent, NovaPosition

    def segment(index, text, start, end, stop, *, quiet=True, zeros=0):
        profile = "voice-nova-timed-q128-v1" if quiet else "voice-nova-timed-v1"
        key = f"{profile}:{index}"
        data = {
            "text": text,
            "commit_id": key,
            "segments": [{"start_ms": start, "end_ms": end, "text": text}],
            "audio_start_ms": start,
            "audio_end_ms": end,
        }
        if index == 2 and fault == "words":
            data["words"] = []
        (event,) = _speech_events(
            CanonicalEvent(
                type="transcript.final",
                data=data,
                speaker_scope="one",
                nova_commit=key,
                nova_position=NovaPosition(stop + 320, stop, zero_tail_ms=zeros),
            )
        )
        return event

    earlier = segment(1, "earlier", 1216, 2176, 2240)
    first = segment(2, "one", 2176, 4352, 4352, quiet=not twice)
    if fault == "skipped":
        first = segment(1, "one", 2176, 4352, 4352, quiet=not twice)
    elif fault == "other socket":
        first = replace(first, speaker_scope="other")
    elif fault == "unconfirmed":
        first = replace(first, nova_commit=None)
    elif fault == "different offset":
        first = replace(first, nova_position=NovaPosition(4672, 4342, offset_ms=10))
    elif fault == "changed prefix":
        first = replace(first, text="changed")
    elif fault == "short prefix":
        first = segment(2, "one", 2176, 4352, 4481, quiet=not twice)
    elif fault == "past provisional":
        first = segment(2, "one", 2176, 4352, 4351, quiet=not twice)
    elif fault == "no resumed speech":
        first = segment(2, "one", 2176, 4352, 4480, quiet=not twice)
    end = {
        "short source": 5376,
        "longer than endpoint": 5317,
        "short zero proof": 5376,
        "no resumed speech": 4480,
    }.get(fault, 5440)
    seal = 4608 if fault == "no resumed speech" else 5568
    zeros = {
        "not enough zeros": 127,
        "short zero proof": 191,
        "short source": 192,
        "longer than endpoint": 251,
    }.get(fault, 128)
    ack = segment(
        3,
        "two",
        4353 if fault == "gap" else 4352,
        end,
        seal,
        quiet=False,
        zeros=zeros,
    )
    new = segment(4, "new", end, 8160, 8160, quiet=fault != "ordinary next")

    async def source():
        yield new

    turns = NovaTurns(source(), lambda *_: pytest.fail("unexpected correction"))
    try:
        prefix = [earlier, first] if twice else [first]
        for i, item in enumerate(prefix):
            assert not (await release(turns, item, prefix=prefix[:i], ended=False))[0]
        if fault == "extra prefix":
            prefix.append(first)
        if fault == "no prefix":
            prefix.clear()
        assert await turns.release(
            None,
            ack,
            1,
            prefix,
            resumed_quiet_ms={
                "missing source": 0,
                "short source": 191,
                "long source": 251,
            }.get(fault, 250),
        ) == (True, ack, [])
        if fault is None:
            assert await anext(turns) is new
        else:
            with pytest.raises(
                GatewayError, match="Uncertain Nova transcript ownership"
            ):
                await anext(turns)
    finally:
        await turns.aclose()


@pytest.mark.parametrize(
    "split,stop,nonzero",
    [
        (224, 448, False),
        (192, 384, False),
        (128, 326, False),
        (96, 326, False),
        (192, 384, True),
    ],
)
@pytest.mark.parametrize("ready,again", [(False, False), (True, False), (True, True)])
async def test_resumed_follow_up_keeps_its_id_and_a_fresh_turn_after_silent_overlap(
    split, stop, nonzero, ready, again
):
    """Exercise detection, ordered PCM, the actual writer and two publications."""
    from livekit.agents import APIConnectionError

    got = bytearray()
    commits = []
    stop += 224 if again else 0
    boundary = 800 if again else 576
    windows = [(0, split, "one")]
    if again:
        windows.extend([(split, 448, "two"), (448, stop, "three")])
    else:
        windows.append((split, stop, "two"))
    windows.append((stop, boundary + 224, "new"))
    prefix_sent = asyncio.Event()
    endpoint = asyncio.Event()

    async def handler(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(
            {
                "type": "session.ready",
                "request_id": "test",
                "commit_ids": True,
                "route": {
                    "provider": "deepgram",
                    "model": "nova-3",
                    "region": "fixture",
                },
            }
        )
        async for message in ws:
            if message.type == aiohttp.WSMsgType.BINARY:
                got.extend(message.data)
                continue
            command = message.json()
            if command["type"] == "session.close":
                break
            i = len(commits)
            commits.append((command["commit_id"], len(got) // 32))
            start, end, text = windows[i] if i < len(windows) else (0, 0, "")
            if not i and not ready:
                # Capture must reach the detector's end without waiting
                # for a late first acknowledgement.
                await endpoint.wait()
            await ws.send_json(
                {
                    "type": "transcript.final",
                    "text": text,
                    "commit_id": command["commit_id"],
                    "segments": [{"text": text, "start_ms": start, "end_ms": end}]
                    if text
                    else [],
                }
            )
            if not i:
                prefix_sent.set()
        await ws.send_json({"type": "session.closed", "usage": {}})
        await ws.close()
        return ws

    class Owner(RelaySpeechClient):
        async def open(self, *args, **kwargs):
            stream = await super().open(
                *args, nova_commit_coverage=True, nova_quiet_coverage=True, **kwargs
            )
            stream.nova_flush_overlap = stream.parallel_nova = True
            return stream

    vad = owned_probability_vad(
        "inference",
        min_speech_duration=0.02,
        min_silence_duration=0.25,
        prefix_padding_duration=0,
    )
    async with peer(handler) as origin:
        owner = Owner(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        model = STT(
            owner,
            provider="deepgram",
            model="nova-3",
            credential_source="managed",
            turn_vad=vad,
            auto_reconnect=False,
            session_stream=True,
        )
        stream = model.stream(manual_turns=True)
        sent = bytearray()
        published = []
        words = []
        original_end = stream._vad_end
        stops = []

        async def note_end(event):
            stops.append(stream._processed_samples // 16)
            endpoint.set()
            await original_end(event)

        async def wait_for_prefix():
            await prefix_sent.wait()
            await asyncio.shield(stream._commit_published)

        async def collect_turns():
            async for event in stream:
                if event.type == stt.SpeechEventType.FINAL_TRANSCRIPT:
                    words.append(event.alternatives[0].text)
                elif event.type == stt.SpeechEventType.END_OF_SPEECH:
                    published.append(" ".join(words))
                    words.clear()

        stream._vad_end = note_end
        try:
            for voiced, count in [
                (True, 3),
                (False, 5),
                *([(True, 2), (False, 5)] if again else []),
                (True, 2),
                (False, 8),
                (True, 3),
                (False, 8),
            ]:
                data = (b"\xff\x0f" if voiced else b"\x00\x00") * 512
                for _ in range(count):
                    # The changed byte is inside the claimed overlap.
                    # With a late first answer it is also outside the
                    # last 128 ms of the ordinary commit.
                    raw = (
                        b"\x01" + data[1:]
                        if nonzero and len(sent) == stop * 32
                        else data
                    )
                    sent.extend(raw)
                    stream.push_frame(rtc.AudioFrame(raw, 16000, 1, 512))
                if ready and len(sent) == 320 * 32:
                    await asyncio.wait_for(wait_for_prefix(), timeout=3)
                    assert not endpoint.is_set()
            stream.end_input()
            await asyncio.wait_for(collect_turns(), timeout=5)
        except APIConnectionError:
            if not nonzero:
                raise
        finally:
            await stream.aclose()
            await model.aclose()
            await owner.aclose()
        assert got == sent[: len(got)] and (nonzero or got == sent)
        assert stops[0] == boundary
        count = 4 if again else 3
        assert commits[:count] == [
            ("voice-nova-timed-q128-v1:1", 224),
            ("voice-nova-timed-v1:2", 448 if ready else 576),
            *([("voice-nova-timed-v1:3", 800)] if again else []),
            (f"voice-nova-timed-q128-v1:{count}", boundary + 224),
        ]
        answer = "one two three" if again else "one two"
        assert published == ([answer] if nonzero else [answer, "new"]) and not words


@pytest.mark.parametrize("words", [False, True])
async def test_only_a_confirmed_prefix_on_the_same_timed_clock_can_overlap_again(words):
    from dataclasses import replace
    from types import SimpleNamespace

    from speko_gateway._livekit_native_stt import NativeSpeechStream
    from speko_gateway.client import NovaPosition

    label = "voice-nova-timed-q128-v1:1"
    prefix = replace(
        timed_final("first", [(32, 192)], stop=256),
        commit_id=label,
        nova_commit=label,
        word_times=((32, 192, "first"),) if words else (),
        nova_window=None if words else (0, 192),
    )
    published = asyncio.get_running_loop().create_future()
    state = SimpleNamespace(
        _commit_published=published,
        _quiet_commit_sample=1600 + 256 * 16,
        _request_start_sample=1600,
        _nova_input=object(),
        _finals=[prefix],
    )
    ready = NativeSpeechStream._retained_nova_prefix
    assert not ready(state)
    published.set_result(None)
    assert ready(state)
    for part in [
        replace(prefix, text="changed"),
        replace(prefix, speaker_id="other"),
        replace(prefix, nova_commit=None),
        replace(prefix, nova_prefix=True),
        replace(prefix, nova_word_conflict=True),
        replace(prefix, nova_position=NovaPosition(1024, 255)),
        replace(prefix, nova_position=NovaPosition(1024, 256, offset_ms=16)),
        replace(prefix, word_times=((32, 257, "first"),)),
        replace(prefix, word_times=(), nova_window=None),
        replace(prefix, word_times=(), nova_window=(0, 127)),
        replace(prefix, word_times=(), nova_window=(0, 257)),
    ]:
        state._finals = [part]
        assert not ready(state)
    state._finals = [prefix, prefix]
    assert not ready(state)
    state._finals = [prefix]
    state._quiet_commit_sample = None
    assert not ready(state)


@pytest.mark.parametrize("case", ["speech", "end", "cancel", "timeout"])
async def test_post_endpoint_audio_does_not_wait_for_recognition_or_cross_a_new_onset(
    case,
):
    """Keep the same funded transport moving while the prior answer is in flight."""
    from livekit.agents import APIConnectionError, APIConnectOptions

    gate, arrived = asyncio.Event(), asyncio.Event()
    wire, sent = bytearray(), bytearray()
    commits = []
    silent_end = 83 * 32

    async def handler(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        await ws.send_json(
            {
                "type": "session.ready",
                "request_id": "test",
                "commit_ids": True,
                "route": {
                    "provider": "deepgram",
                    "model": "nova-3",
                    "region": "fixture",
                },
            }
        )

        async def answer(index):
            if index == 0:
                await gate.wait()
            if ws.closed:
                return
            text = (
                "one" if not index else "two" if index == 1 and case == "speech" else ""
            )
            start = 0 if not index else silent_end
            end = start + 96
            await ws.send_json(
                {
                    "type": "transcript.final",
                    "text": text,
                    "commit_id": commits[index][0],
                    "segments": [{"text": text, "start_ms": start, "end_ms": end}]
                    if text
                    else [],
                }
            )

        delayed = None
        try:
            async for message in ws:
                if message.type == aiohttp.WSMsgType.BINARY:
                    wire.extend(message.data)
                    if len(wire) >= silent_end * 32:
                        arrived.set()
                    continue
                command = message.json()
                if command["type"] == "session.close":
                    await ws.send_json({"type": "session.closed", "usage": {}})
                    await ws.close()
                    break
                commits.append((command["commit_id"], len(wire) // 32))
                if len(commits) == 1:
                    delayed = asyncio.create_task(answer(0))
                else:
                    await answer(len(commits) - 1)
        finally:
            if delayed is not None:
                delayed.cancel()
                await asyncio.gather(delayed, return_exceptions=True)
        return ws

    class Owner(RelaySpeechClient):
        async def open(self, *args, **kwargs):
            session = await super().open(
                *args, nova_commit_coverage=True, nova_quiet_coverage=True, **kwargs
            )
            session.nova_flush_overlap = session.parallel_nova = True
            return session

    vad = owned_probability_vad(
        "inference",
        min_speech_duration=0.02,
        min_silence_duration=0.25,
        prefix_padding_duration=0,
    )
    async with peer(handler) as origin:
        owner = Owner(
            api_key="sk_speko_agent_fixture",
            session_id=str(uuid.uuid4()),
            base_url=origin,
        )
        model = STT(
            owner,
            provider="deepgram",
            model="nova-3",
            credential_source="managed",
            turn_vad=vad,
            auto_reconnect=False,
            session_stream=True,
        )
        options = APIConnectOptions(
            timeout=0.6 if case == "timeout" else 3, max_retry=0
        )
        stream = model.stream(manual_turns=True, conn_options=options)
        finals = []

        def submit(voice, count):
            block = (b"\xff\x0f" if voice else b"\0\0") * 512
            for _ in range(count):
                sent.extend(block)
                stream.push_frame(rtc.AudioFrame(block, 16000, 1, 512))

        async def listen():
            async for event in stream:
                if event.type == stt.SpeechEventType.FINAL_TRANSCRIPT:
                    finals.append(event.alternatives[0].text)

        listener = asyncio.create_task(listen())
        try:
            submit(True, 3)
            submit(False, 80)
            if case == "speech":
                submit(True, 3)
                submit(False, 8)
            if case == "end":
                stream.end_input()
            await asyncio.wait_for(arrived.wait(), 1.5)
            assert not finals
            assert commits == [("voice-nova-timed-q128-v1:1", 224)]
            assert wire == sent[: silent_end * 32]
            if case == "cancel":
                await stream.aclose()
            elif case == "timeout":
                with pytest.raises(APIConnectionError):
                    await asyncio.wait_for(listener, 2)
            else:
                gate.set()
                if case == "speech":
                    stream.end_input()
                await asyncio.wait_for(listener, 2)
                assert wire == sent
                assert finals == (["one", "two"] if case == "speech" else ["one"])
                if case == "speech":
                    assert commits[1] == (
                        "voice-nova-timed-q128-v1:2",
                        silent_end + 224,
                    )
        finally:
            await stream.aclose()
            await asyncio.gather(listener, return_exceptions=True)
            await model.aclose()
            await owner.aclose()
    assert all(t.get_name() != "speko.nova.endpoint" for t in asyncio.all_tasks())
