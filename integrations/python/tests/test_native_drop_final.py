from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from speko_gateway import _livekit_native_stt
from speko_gateway._livekit_native_stt import kept_finals


def final(text: str, canonical: str | None = None) -> SimpleNamespace:
    return SimpleNamespace(text=text, canonical_text=canonical)


async def test_a_dropped_final_never_reaches_the_turn() -> None:
    finals = [final("uh huh"), final("book a table")]
    kept = await kept_finals(finals, lambda text: text == "uh huh")
    assert [event.text for event in kept] == ["book a table"]


async def test_a_provider_final_is_judged_and_dropped_whole() -> None:
    seen = []

    def drop(text: str) -> bool:
        seen.append(text)
        return text == "echo caller"

    finals = [final("echo", ""), final("caller", "echo caller"), final("yes")]
    kept = await kept_finals(finals, drop)
    assert seen == ["echo caller", "yes"]
    assert [event.text for event in kept] == ["yes"]


async def test_an_async_predicate_is_awaited() -> None:
    async def drop(text: str) -> bool:
        await asyncio.sleep(0)
        return True

    assert await kept_finals([final("okay")], drop) == []


@pytest.mark.parametrize("answer", ["raises", "stalls", "not_true"])
async def test_a_failed_or_slow_predicate_keeps_the_final(monkeypatch, answer) -> None:
    monkeypatch.setattr(_livekit_native_stt, "DROP_FINAL_TIMEOUT_S", 0.05)

    async def stalls(text: str) -> bool:
        await asyncio.sleep(1)
        return True

    def raises(text: str) -> bool:
        raise RuntimeError("guard failed")

    predicate = {"raises": raises, "stalls": stalls, "not_true": lambda text: 1}[answer]
    finals = [final("okay")]
    assert await kept_finals(finals, predicate) == finals
