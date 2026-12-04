from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from speko_gateway import _livekit_native_stt
from speko_gateway._livekit_native_stt import (
    _final_closes,
    _interim_dropped,
    _judge_final,
)


def final(text: str, canonical: str | None = None) -> SimpleNamespace:
    return SimpleNamespace(text=text, canonical_text=canonical)


def test_a_provider_final_closes_on_its_whole_text_and_an_empty_final_on_its_own() -> (
    None
):
    assert not _final_closes(final("echo", ""))
    assert not _final_closes(
        final(" ", "")
    )  # an attributed space inside a provider final
    assert _final_closes(final("caller", "echo caller"))
    assert _final_closes(final("", ""))  # an empty commit answer is a final of its own
    assert _final_closes(final("yes"))


async def test_the_decision_starts_when_the_final_arrives_and_judges_the_whole_text() -> (
    None
):
    seen = []

    def drop(text: str, *, final: bool) -> bool:
        seen.append((text, final))
        return True

    decision = _judge_final(drop, (final("echo", ""), final("caller", "echo caller")))
    assert seen == [("echo caller", True)]
    assert decision.drops_now() and await decision.dropped()
    assert not await _judge_final(drop, (final("", ""),)).dropped() and len(seen) == 1


@pytest.mark.parametrize(
    "answer",
    ["raises", "cancels", "stalls", "late_true", "done_late", "cancelled", "not_true"],
)
async def test_a_failed_slow_or_late_predicate_keeps_the_final(
    monkeypatch, answer
) -> None:
    monkeypatch.setattr(_livekit_native_stt, "DROP_FINAL_TIMEOUT_S", 0.05)

    async def stalls(text: str, *, final: bool) -> bool:
        await asyncio.sleep(1)
        return True

    async def late_true(text: str, *, final: bool) -> bool:
        try:
            await asyncio.sleep(1)
        except asyncio.CancelledError:
            return True  # an answer after its deadline is discarded
        return True

    def done_late(text: str, *, final: bool):
        future = asyncio.get_running_loop().create_future()
        asyncio.get_running_loop().call_later(
            0.08, lambda: future.done() or future.set_result(True)
        )
        return future

    def raises(text: str, *, final: bool) -> bool:
        raise RuntimeError("guard failed")

    def cancels(text: str, *, final: bool) -> bool:
        raise asyncio.CancelledError

    def cancelled(text: str, *, final: bool):
        future = asyncio.get_running_loop().create_future()
        future.cancel()
        return future

    predicate = {
        "raises": raises,
        "cancels": cancels,
        "stalls": stalls,
        "late_true": late_true,
        "done_late": done_late,
        "cancelled": cancelled,
        "not_true": lambda text, final: 1,
    }[answer]
    decision = _judge_final(predicate, (final("okay"),))
    if answer in ("late_true", "done_late"):
        await asyncio.sleep(
            0.1
        )  # finished before the request's end, but after its deadline
    assert not await decision.dropped()


async def test_an_answer_in_time_counts_even_when_the_request_ends_later(
    monkeypatch,
) -> None:
    monkeypatch.setattr(_livekit_native_stt, "DROP_FINAL_TIMEOUT_S", 0.05)

    async def quick(text: str, *, final: bool) -> bool:
        return True

    decision = _judge_final(quick, (final("okay"),))
    await asyncio.sleep(0.1)
    assert await decision.dropped()


def test_an_interim_needs_an_immediate_answer() -> None:
    async def later(text: str, *, final: bool) -> bool:
        return True

    assert _interim_dropped(lambda text, final: not final, "okay")
    assert not _interim_dropped(later, "okay")
    assert not _interim_dropped(lambda text, final: True, "  ")


async def test_a_synchronous_answer_past_the_deadline_keeps_the_final(
    monkeypatch,
) -> None:
    import time

    monkeypatch.setattr(_livekit_native_stt, "DROP_FINAL_TIMEOUT_S", 0.02)

    def slow(text: str, *, final: bool) -> bool:
        time.sleep(0.05)  # blocks the loop past the deadline
        return True

    decision = _judge_final(slow, (final("okay"),))
    assert not decision.drops_now() and not await decision.dropped()


async def test_a_task_returned_past_the_deadline_is_cancelled(monkeypatch) -> None:
    import time

    monkeypatch.setattr(_livekit_native_stt, "DROP_FINAL_TIMEOUT_S", 0.02)
    tasks: list[asyncio.Task[bool]] = []

    async def answer() -> bool:
        await asyncio.sleep(1)
        return True

    def slow(text: str, *, final: bool) -> asyncio.Task[bool]:
        time.sleep(0.05)
        tasks.append(asyncio.ensure_future(answer()))
        return tasks[0]

    decision = _judge_final(slow, (final("okay"),))
    assert not await decision.dropped()
    await asyncio.sleep(0)
    assert tasks[0].cancelled()


def test_a_pending_turn_with_a_dropped_requests_promoted_interim_is_still_that_turn() -> (
    None
):
    from speko_gateway._livekit_native_stt import NativeSpeechStream

    stream = SimpleNamespace(
        _turn_text="I need a refill", _promotable={"you", "thank you"}
    )
    is_turn = NativeSpeechStream._is_turn.__get__(stream)
    assert is_turn("I need a refill")
    assert is_turn("I need a refill thank you")
    assert is_turn("I need a  refill you")
    assert not is_turn("I need a refill please")
    assert not is_turn("I need a refill thank you you")
