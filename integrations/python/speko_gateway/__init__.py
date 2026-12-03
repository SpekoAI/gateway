"""Framework integrations for the local Speko Gateway."""

from ._tts_neutral import neutral_provider_options
from .client import CanonicalEvent, GatewayClient, GatewayError, GatewaySession
from .relay import (
    EvaluationAnswer,
    EvaluationQuestion,
    EvaluationResponse,
    ReasoningEffort,
    RelayEvaluationClient,
    RelayLLMClient,
)
from .relay_speech import RelaySpeechClient, RelaySpeechSession
from .speech import RelayTTSClient

__all__ = [
    "CanonicalEvent",
    "EvaluationAnswer",
    "EvaluationQuestion",
    "EvaluationResponse",
    "GatewayClient",
    "GatewayError",
    "GatewaySession",
    "ReasoningEffort",
    "RelayEvaluationClient",
    "RelayLLMClient",
    "RelaySpeechClient",
    "RelaySpeechSession",
    "RelayTTSClient",
    "neutral_provider_options",
]
