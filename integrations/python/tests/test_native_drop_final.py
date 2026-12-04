from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from speko_gateway import _livekit_native_stt
from speko_gateway._livekit_native_stt import (
    _dropped,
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
    assert await _dropped(decision, asyncio.get_running_loop().time())
    assert _judge_final(drop, (final("", ""),)) is None and len(seen) == 1


@pytest.mark.parametrize(
    "answer", ["raises", "stalls", "late_true", "cancelled", "not_true"]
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

    def raises(text: str, *, final: bool) -> bool:
        raise RuntimeError("guard failed")

    def cancelled(text: str, *, final: bool):
        future = asyncio.get_running_loop().create_future()
        future.cancel()
        return future

    predicate = {
        "raises": raises,
        "stalls": stalls,
        "late_true": late_true,
        "cancelled": cancelled,
        "not_true": lambda text, final: 1,
    }[answer]
    decision = _judge_final(predicate, (final("okay"),))
    assert not await _dropped(decision, asyncio.get_running_loop().time())


def test_an_interim_needs_an_immediate_answer() -> None:
    async def later(text: str, *, final: bool) -> bool:
        return True

    assert _interim_dropped(lambda text, final: not final, "okay")
    assert not _interim_dropped(later, "okay")
    assert not _interim_dropped(lambda text, final: True, "  ")
