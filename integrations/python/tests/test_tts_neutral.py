"""Provider-neutral TTS speed and instructions become the routed provider's own
settings (_tts_neutral.py, mirrored from the Go ttsoptions.Neutral table)."""

from __future__ import annotations

import pytest

import speko_gateway
from speko_gateway._tts_neutral import MAX_INSTRUCTIONS, neutral_provider_options
from speko_gateway.livekit import TTS


class FakeClient:
    async def aclose(self) -> None:
        return None


def test_the_mapping_is_public_for_requests_built_by_hand() -> None:
    assert speko_gateway.neutral_provider_options is neutral_provider_options


def test_speed_is_clamped_to_the_providers_range() -> None:
    assert neutral_provider_options("cartesia", "sonic-3.6", speed=1.1) == {
        "cartesia": {"speed": 1.1}
    }
    assert neutral_provider_options("cartesia", "sonic-3", speed=2.0) == {
        "cartesia": {"speed": 1.5}
    }
    assert neutral_provider_options("elevenlabs", "eleven_flash_v2_5", speed=0.5) == {
        "elevenlabs": {"speed": 0.7}
    }
    # OpenAI takes a speed on every speech model, Fish on every model.
    for model in ("gpt-4o-mini-tts", "tts-1", "tts-1-hd"):
        assert neutral_provider_options("openai", model, speed=1.1) == {"openai": {"speed": 1.1}}
    assert neutral_provider_options("openai", "tts-1", speed=5.0) == {"openai": {"speed": 4}}
    assert neutral_provider_options("fish", "s2.1-pro", speed=1.25) == {"fish": {"speed": 1.25}}
    assert neutral_provider_options("fish", "drama-3", speed=0.2) == {"fish": {"speed": 0.5}}


@pytest.mark.parametrize(
    ("provider", "model"),
    [
        ("elevenlabs", "eleven_v3"),  # the text-to-dialogue socket takes no speed
        ("cartesia", "sonic-2"),
        ("deepgram", "aura-2"),
        ("gemini", "gemini-3.8-flash-tts"),
        ("auto", "auto"),
    ],
)
def test_a_provider_that_takes_no_speed_keeps_its_normal_rate(provider, model) -> None:
    assert neutral_provider_options(provider, model, speed=1.3) == {}


def test_normal_speed_sends_nothing() -> None:
    assert neutral_provider_options("cartesia", "sonic-3.6", speed=1.0) == {}
    assert neutral_provider_options("cartesia", "sonic-3.6") == {}
    with pytest.raises(ValueError):
        neutral_provider_options("cartesia", "sonic-3.6", speed=float("nan"))


def test_a_speed_of_zero_or_below_is_the_slowest_the_provider_takes() -> None:
    for speed in (0, -1.0):
        assert neutral_provider_options("cartesia", "sonic-3.6", speed=speed) == {
            "cartesia": {"speed": 0.6}
        }
        assert neutral_provider_options("deepgram", "aura-2", speed=speed) == {}


def test_instructions_reach_the_models_that_take_them() -> None:
    text = "Speak warmly.\nSlow down for numbers."
    assert neutral_provider_options("openai", "gpt-4o-mini-tts", instructions=text) == {
        "openai": {"instructions": text}
    }
    assert neutral_provider_options(
        "gemini", "gemini-3.8-flash-tts", instructions=text
    ) == {"gemini": {"instructions": text}}
    assert neutral_provider_options("openai", "tts-1-hd", instructions=text) == {}
    assert neutral_provider_options("cartesia", "sonic-3.6", instructions=text) == {}
    # Only line breaks and tabs among control characters, within the bound.
    long = neutral_provider_options(
        "openai", "gpt-4o-mini-tts", instructions="a\rb" + "x" * 5000
    )["openai"]["instructions"]
    assert long.startswith("a b") and len(long) == MAX_INSTRUCTIONS


def test_tts_sends_them_as_provider_options_and_explicit_ones_win() -> None:
    plugin = TTS(  # type: ignore[arg-type]
        FakeClient(),
        provider="elevenlabs",
        model="eleven_flash_v2_5",
        speed=1.1,
        provider_options={"elevenlabs": {"stability": 0.4}},
    )
    assert plugin._session_options()["tts_options"] == {
        "provider_options": {"elevenlabs": {"speed": 1.1, "stability": 0.4}}
    }
    plugin.update_options(provider_options={"elevenlabs": {"speed": 0.9}})
    assert plugin._session_options()["tts_options"] == {
        "provider_options": {"elevenlabs": {"speed": 0.9}}
    }
    plain = TTS(FakeClient(), provider="deepgram", model="aura-2", speed=1.2)  # type: ignore[arg-type]
    assert plain._session_options()["tts_options"] is None


def test_an_explicit_option_spelled_another_way_replaces_the_neutral_one() -> None:
    plugin = TTS(  # type: ignore[arg-type]
        FakeClient(),
        provider="cartesia",
        model="sonic-3.6",
        speed=1.1,
        provider_options={"Cartesia": {" Speed": 0.8}},
    )
    assert plugin._session_options()["tts_options"] == {
        "provider_options": {"Cartesia": {" Speed": 0.8}}
    }


def test_the_callers_own_collisions_reach_the_gateway_untouched() -> None:
    explicit = {"cartesia": {"speed": 0.8, "Speed": 1.2}, "Cartesia": {"speed": 1.0}}
    for speed in (None, 1.1):
        plugin = TTS(  # type: ignore[arg-type]
            FakeClient(),
            provider="cartesia",
            model="sonic-3.6",
            speed=speed,
            provider_options=explicit,
        )
        assert plugin._session_options()["tts_options"] == {
            "provider_options": explicit
        }
