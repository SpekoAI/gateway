from __future__ import annotations

import asyncio
from types import SimpleNamespace

from livekit.agents import stt

from speko_gateway._livekit_native_transcript import (
    NativeFinalBatch,
    NativeTranscript,
)
from speko_gateway.livekit import discard_native_final


class Stream:
    def __init__(self, previous: str = "") -> None:
        self._final_batches: dict[str, NativeFinalBatch] = {}
        self._turn_commit = asyncio.get_running_loop().create_future()
        self._commit_mark: int | None = 5
        self._stt = object()
        self.reconsidered = 0
        self._previous = NativeTranscript(None, previous) if previous else None

    def _reconsider_turn(self) -> None:
        self.reconsidered += 1

    def request(self, *finals: str) -> NativeFinalBatch:
        node = NativeTranscript(self._previous, " ".join(finals))
        self._canonical_turn = node
        self._turn_text = node.render()
        return NativeFinalBatch(self, node, finals, finals)


def final(batch: NativeFinalBatch, index: int, text: str | None = None) -> object:
    data = SimpleNamespace(
        text=batch.texts[index] if text is None else text,
        _native_final=(batch.token, index),
    )
    return SimpleNamespace(
        type=stt.SpeechEventType.FINAL_TRANSCRIPT, alternatives=[data]
    )


async def test_a_turn_with_only_the_discarded_final_settles() -> None:
    stream = Stream()
    batch = stream.request("uh huh")
    assert discard_native_final(final(batch, 0))
    assert stream._turn_text == ""
    assert stream._canonical_turn is None
    assert stream._turn_commit.done()
    assert stream._commit_mark is None
    assert not stream._final_batches
    assert stream.reconsidered == 1


async def test_the_turn_keeps_its_earlier_words() -> None:
    stream = Stream(previous="book a table")
    batch = stream.request("uh huh")
    assert discard_native_final(final(batch, 0))
    assert stream._turn_text == "book a table"
    assert not stream._turn_commit.done()


async def test_the_rest_of_the_request_stays_and_validates() -> None:
    stream = Stream()
    batch = stream.request("uh huh", "for two")
    assert discard_native_final(final(batch, 0))
    assert stream._turn_text == "for two"
    assert not stream._turn_commit.done()
    batch.validate(1, "for two")
    assert batch.next_index == 2


async def test_a_discarded_last_final_completes_the_delivered_text() -> None:
    stream = Stream()
    batch = stream.request("for two", "uh huh")
    batch.validate(0, "for two")
    batch.delivered = ("binding", "recognition")
    completed = []
    batch.complete = lambda *args: completed.append((args, batch.transcript.render()))
    assert discard_native_final(final(batch, 1))
    assert completed == [(("binding", "recognition"), "for two")]
    assert not stream._final_batches


async def test_a_final_the_turn_cannot_drop_is_refused() -> None:
    stream = Stream()
    batch = stream.request("one", "two")
    assert not discard_native_final(final(batch, 1))
    assert not discard_native_final(final(batch, 0, text="changed"))
    stream._canonical_turn = NativeTranscript(stream._canonical_turn, "later")
    assert not discard_native_final(final(batch, 0))
    stream._canonical_turn = batch.transcript
    stream._turn_commit.set_result(None)
    assert not discard_native_final(final(batch, 0))
    assert batch.next_index == 0
    assert stream._turn_text == "one two"


async def test_events_that_are_not_native_finals_are_refused() -> None:
    plain = SimpleNamespace(
        type=stt.SpeechEventType.FINAL_TRANSCRIPT,
        alternatives=[stt.SpeechData(language="en", text="hi")],
    )
    assert not discard_native_final(plain)
    interim = SimpleNamespace(
        type=stt.SpeechEventType.INTERIM_TRANSCRIPT, alternatives=[]
    )
    assert not discard_native_final(interim)
