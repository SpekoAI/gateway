from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from livekit.agents import stt

from speko_gateway._livekit_native_stt import NativeSpeechStream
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
        self._stt = SimpleNamespace(_native_input_binding=None)
        self.reconsidered = 0
        self._canonical_turn = NativeTranscript(None, previous) if previous else None
        self._turn_text = previous

    def _reconsider_turn(self) -> None:
        self.reconsidered += 1

    def request(
        self, *finals: str, canonical: tuple[str, ...] | None = None
    ) -> NativeFinalBatch:
        canonical = finals if canonical is None else canonical
        text = " ".join(part for part in canonical if part)
        node = (
            self._canonical_turn
            if not text
            else NativeTranscript(self._canonical_turn, text)
        )
        self._canonical_turn = node
        self._turn_text = node.render() if node is not None else ""
        return NativeFinalBatch(self, node, finals, canonical)


def final(batch: NativeFinalBatch, index: int = 0, text: str | None = None) -> object:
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
    assert discard_native_final(final(batch))
    assert (stream._turn_text, stream._canonical_turn) == ("", None)
    assert stream._turn_commit.done() and stream._commit_mark is None
    assert not stream._final_batches and stream.reconsidered == 1


async def test_the_turn_keeps_its_earlier_words() -> None:
    stream = Stream(previous="book a table")
    batch = stream.request("uh huh")
    assert discard_native_final(final(batch))
    assert stream._turn_text == "book a table"
    assert not stream._turn_commit.done()


async def test_the_sdks_pending_text_becomes_the_turns() -> None:
    stream = Stream(previous="book a table")
    recognition = SimpleNamespace(
        _closing=asyncio.Event(), _audio_transcript="book a table uh huh"
    )
    activity = SimpleNamespace(_audio_recognition=recognition, stt=object())
    binding = SimpleNamespace(owners=[], _session=SimpleNamespace(_activity=activity))
    stream._stt = SimpleNamespace(
        _native_input_binding=binding, _owns_native_recognition=lambda _stt: True
    )
    binding.owners = [stream._stt]
    batch = stream.request("uh huh")
    assert discard_native_final(final(batch))
    assert recognition._audio_transcript == "book a table"


async def test_a_request_with_more_than_one_final_is_kept() -> None:
    # One provider final split in segments, or several finals: none is taken out alone.
    stream = Stream()
    batch = stream.request("echo", "caller", canonical=("", "echo caller"))
    assert not discard_native_final(final(batch, 0))
    assert stream._turn_text == "echo caller" and batch.next_index == 0


async def test_a_request_with_no_text_of_its_own_is_kept() -> None:
    stream = Stream(previous="book a table")
    batch = stream.request("")
    assert not discard_native_final(final(batch))
    assert stream._turn_text == "book a table"


async def test_a_final_the_turn_cannot_drop_is_refused() -> None:
    stream = Stream()
    batch = stream.request("one")
    assert not discard_native_final(final(batch, text="changed"))
    stream._canonical_turn = NativeTranscript(stream._canonical_turn, "later")
    assert not discard_native_final(final(batch))
    stream._canonical_turn = batch.transcript
    stream._turn_commit.set_result(None)
    assert not discard_native_final(final(batch))
    assert batch.next_index == 0 and stream._turn_text == "one"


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


async def test_a_turn_settled_during_the_continuation_check_lets_the_onset_go_on() -> (
    None
):
    loop = asyncio.get_running_loop()

    async def undecided(text: str, gap: float) -> float:
        await asyncio.sleep(10)
        return 1.0

    stream = SimpleNamespace(
        _turn_commit=loop.create_future(),
        _turn_text="uh huh",
        _continuation_delay=undecided,
        _conn_options=SimpleNamespace(timeout=1.0),
    )
    loop.call_later(0.05, stream._turn_commit.set_result, None)
    assert await NativeSpeechStream._classify_continuation(stream, 0.5) is None
    stream._turn_commit = loop.create_future()
    stream._conn_options.timeout = 0.05
    with pytest.raises(asyncio.TimeoutError):
        await NativeSpeechStream._classify_continuation(stream, 0.5)
