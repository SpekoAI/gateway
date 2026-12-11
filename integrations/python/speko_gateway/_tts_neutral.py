"""A provider-neutral TTS speed and instructions, as the routed provider's own
settings.

Each provider spells these differently (Cartesia, ElevenLabs, Fish Audio,
MiniMax, OpenAI, Palabra, and Smallest take a ``speed`` in their own ranges. OpenAI and Gemini take
``instructions``), and some take neither. The table is the Gateway's own (Go
``providers/ttsoptions.Neutral``), mirrored in ``tts_neutral.json``; a Go test
fails when the two differ.
"""

from __future__ import annotations

import json
import math
import unicodedata
from importlib import resources
from typing import Any

_NEUTRAL: dict[str, dict[str, Any]] = json.loads(
    resources.files(__package__).joinpath("tts_neutral.json").read_text("utf-8")
)
# protocol.MaxTtsInstructions
MAX_INSTRUCTIONS = 4096


def _serves(rule: dict[str, Any], model: str) -> bool:
    model = model.strip()
    if any(model.startswith(prefix) for prefix in rule.get("except_models") or ()):
        return False
    models = rule.get("models") or ()
    return not models or any(model.startswith(prefix) for prefix in models)


def _clean(instructions: str) -> str:
    # The Gateway takes line breaks and tabs, no other control character.
    text = "".join(
        " " if unicodedata.category(ch) == "Cc" and ch not in "\n\t" else ch
        for ch in instructions
    )
    return text.strip()[:MAX_INSTRUCTIONS]


def neutral_provider_options(
    provider: str,
    model: str,
    *,
    speed: float | None = None,
    instructions: str = "",
) -> dict[str, dict[str, Any]]:
    """The routed provider's settings for ``speed`` (a multiple of the normal
    rate: 1.1 is 10% faster) and ``instructions`` (how to speak).

    A speed outside the provider's range, zero or below included, becomes the
    nearest it takes. A provider or model that takes no speed keeps its normal
    rate, and one that takes no instructions gets none: neither ever refuses
    the session. An unresolved provider (``auto``) gets nothing. Only a speed
    that is not a finite number is an error.
    """

    if speed is not None and not math.isfinite(speed):
        raise ValueError("speed must be a finite number")
    name = provider.strip().lower()
    table = _NEUTRAL.get(name) or {}
    settings: dict[str, Any] = {}
    rate = table.get("speed")
    if speed is not None and speed != 1 and rate and _serves(rate, model):
        settings[rate["key"]] = min(rate["max"], max(rate["min"], speed))
    direction = table.get("instructions")
    text = _clean(instructions)
    if text and direction and _serves(direction, model):
        settings[direction["key"]] = text
    return {name: settings} if settings else {}
