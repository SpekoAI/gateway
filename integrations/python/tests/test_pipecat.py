from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from unittest.mock import AsyncMock, Mock, patch

import pytest

pytest.importorskip("pipecat")

from pipecat.adapters.schemas.function_schema import FunctionSchema
from pipecat.audio.turn.base_turn_analyzer import BaseTurnAnalyzer, EndOfTurnState
from pipecat.frames.frames import (
    ErrorFrame,
    InterimTranscriptionFrame,
    STTMetadataFrame,
    TranscriptionFrame,
    TTSAudioRawFrame,
    TTSStoppedFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.settings import LLMSettings, STTSettings, TTSSettings
from pipecat.services.stt_service import STTService as PipecatSTTService
from pipecat.turns.user_stop.turn_analyzer_user_turn_stop_strategy import (
    TurnAnalyzerUserTurnStopStrategy,
)
from pipecat.utils.asyncio.task_manager import TaskManager

from speko_gateway.client import (
    CanonicalEvent,
    GatewayError,
    SessionConfig,
)
from speko_gateway.pipecat import (
    SpekoLLMService,
    SpekoSTTService,
    SpekoTTSService,
    _transcription_frame,
)


class FakeRelayClient:
    def __init__(self, events: list[tuple[str, dict]] | None = None) -> None:
        self.events = events or []
        self.requests: list[dict] = []
        self.closed = False

    async def stream_response(self, request: dict):
        self.requests.append(request)
        for event in self.events:
            yield event

    async def aclose(self) -> None:
        self.closed = True


class FakeGatewaySession:
    def __init__(self, events: list[CanonicalEvent] | None = None) -> None:
        self._events = events or []
        self.sent_audio: list[bytes] = []
        self.audio_commits = 0
        self.appended_text: list[str] = []
        self.text_commits = 0
        self.finishes = 0
        self.cancels = 0
        self.closed = False
        self.finish_called = asyncio.Event()

    async def send_audio(self, audio: bytes) -> None:
        self.sent_audio.append(audio)

    async def commit_audio(self) -> None:
        self.audio_commits += 1

    async def append_text(self, text: str) -> None:
        self.appended_text.append(text)

    async def commit_text(self) -> None:
        self.text_commits += 1

    async def finish(self) -> None:
        self.finishes += 1
        self.finish_called.set()

    async def cancel(self) -> None:
        self.cancels += 1

    async def aclose(self) -> None:
        self.closed = True

    async def events(self) -> AsyncIterator[CanonicalEvent]:
        for event in self._events:
            yield event
        if any(event.type == "audio.frame" for event in self._events):
            await self.finish_called.wait()


class FakeGatewayClient:
    def __init__(self, *sessions: FakeGatewaySession | BaseException) -> None:
        self._sessions = list(sessions)
        self.ready_timeouts: list[float] = []
        self.opened: list[SessionConfig] = []
        self.closed = False

    async def wait_until_ready(self, *, timeout: float) -> None:
        self.ready_timeouts.append(timeout)

    async def open(self, config: SessionConfig) -> FakeGatewaySession:
        self.opened.append(config)
        result = self._sessions.pop(0)
        if isinstance(result, BaseException):
            raise result
        return result

    async def aclose(self) -> None:
        self.closed = True


async def _run_once(generator):
    return [frame async for frame in generator]


def test_transcription_events_map_to_native_pipecat_frames() -> None:
    interim = _transcription_frame(
        CanonicalEvent(
            type="transcript.delta",
            data={"text": "hel", "provider_request_id": "req-1"},
        ),
        user_id="caller",
        language="en",
    )
    final = _transcription_frame(
        CanonicalEvent(
            type="transcript.final",
            data={
                "text": "hello",
                "provider_request_id": "req-1",
                "speech_final": True,
            },
            extensions={"deepgram": {"words": []}},
        ),
        user_id="caller",
        language="en",
    )

    assert isinstance(interim, InterimTranscriptionFrame)
    assert interim.text == "hel"
    assert isinstance(final, TranscriptionFrame)
    assert final.text == "hello"
    assert final.finalized is True
    assert final.result == {
        "provider_request_id": "req-1",
        "extensions": {"deepgram": {"words": []}},
        "language": "en",
    }


def test_transcription_uses_detected_language_when_gateway_supplies_it() -> None:
    frame = _transcription_frame(
        CanonicalEvent(
            type="transcript.final",
            data={"text": "Salom", "language": "uz"},
        ),
        user_id="caller",
        language="en",
    )
    assert isinstance(frame, TranscriptionFrame)
    assert frame.language is not None and frame.language.value == "uz"
    assert frame.result["language"] == "uz"


def test_llm_request_maps_universal_messages_and_full_tool_schema() -> None:
    async def handler(_params) -> None:
        return None

    tool = FunctionSchema(
        name="book_slot",
        description="Book a slot",
        properties={
            "day": {"type": "string", "enum": ["monday", "tuesday"]},
            "count": {"type": "integer", "minimum": 1},
        },
        required=["day"],
        handler=handler,
    )
    context = LLMContext(
        messages=[
            {"role": "developer", "content": "Be concise"},
            {"role": "user", "content": "Book Monday"},
            {
                "role": "assistant",
                "tool_calls": [
                    {
                        "id": "call-1",
                        "type": "function",
                        "function": {"name": "book_slot", "arguments": '{"day":"monday"}'},
                    }
                ],
            },
            {"role": "tool", "tool_call_id": "call-1", "content": "confirmed"},
        ],
        tools=[tool],
    )
    llm = SpekoLLMService(FakeRelayClient(), system_instruction="Base prompt")  # type: ignore[arg-type]

    request = llm._request(context)

    assert request["routing"] == {"mode": "auto", "objective": "balanced"}
    assert request["input"] == [
        {
            "type": "message",
            "role": "system",
            "content": [{"type": "text", "text": "Base prompt"}],
        },
        {
            "type": "message",
            "role": "system",
            "content": [{"type": "text", "text": "Be concise"}],
        },
        {
            "type": "message",
            "role": "user",
            "content": [{"type": "text", "text": "Book Monday"}],
        },
        {
            "type": "function_call",
            "call_id": "call-1",
            "name": "book_slot",
            "arguments": '{"day":"monday"}',
        },
        {"type": "function_result", "call_id": "call-1", "result": "confirmed"},
    ]
    assert request["tools"] == [
        {
            "name": "book_slot",
            "description": "Book a slot",
            "parameters": {
                "type": "object",
                "properties": {
                    "day": {"type": "string", "enum": ["monday", "tuesday"]},
                    "count": {"type": "integer", "minimum": 1},
                },
                "required": ["day"],
            },
        }
    ]


async def test_llm_run_inference_collects_streamed_text() -> None:
    relay = FakeRelayClient(
        [
            ("response.created", {"response_id": "response-1"}),
            ("response.text.delta", {"delta": "CONVER"}),
            ("response.text.delta", {"delta": "SATION"}),
            ("response.completed", {"usage": {"input_tokens": 2, "output_tokens": 1}}),
        ]
    )
    llm = SpekoLLMService(relay)  # type: ignore[arg-type]

    result = await llm.run_inference(
        LLMContext(messages=[{"role": "user", "content": "Classify"}]),
        max_tokens=4,
        system_instruction="Return one word",
    )

    assert result == "CONVERSATION"
    assert relay.requests[0]["max_output_tokens"] == 4
    assert relay.requests[0]["input"][0]["content"][0]["text"] == "Return one word"


async def test_llm_typed_settings_updates_change_router_request() -> None:
    llm = SpekoLLMService(  # type: ignore[arg-type]
        FakeRelayClient(),
        provider="openai",
        model="gpt-default",
        max_output_tokens=100,
    )
    await llm._update_settings(
        LLMSettings(
            model="gpt-node",
            temperature=0.2,
            top_p=0.8,
            max_tokens=321,
        )
    )

    request = llm._request(LLMContext(messages=[{"role": "user", "content": "Hi"}]))

    assert request["routing"] == {
        "mode": "explicit",
        "provider": "openai",
        "model": "gpt-node",
    }
    assert request["max_output_tokens"] == 321
    assert request["temperature"] == 0.2
    assert request["top_p"] == 0.8


async def test_llm_settings_update_without_model_keeps_route() -> None:
    llm = SpekoLLMService(  # type: ignore[arg-type]
        FakeRelayClient(), provider="openai", model="gpt-default"
    )

    await llm._update_settings(LLMSettings(temperature=0.4))

    request = llm._request(LLMContext(messages=[{"role": "user", "content": "Hi"}]))
    assert request["routing"]["model"] == "gpt-default"
    assert request["temperature"] == 0.4


def test_llm_omits_reasoning_effort_by_default() -> None:
    llm = SpekoLLMService(FakeRelayClient())  # type: ignore[arg-type]

    request = llm._request(LLMContext(messages=[{"role": "user", "content": "Hi"}]))

    assert "reasoning_effort" not in request
    assert llm._settings.reasoning_effort is None


@pytest.mark.parametrize(
    "effort", ["none", "minimal", "low", "medium", "high", "xhigh"]
)
async def test_llm_sends_each_reasoning_effort(effort: str) -> None:
    relay = FakeRelayClient([("response.completed", {})])
    llm = SpekoLLMService(relay, reasoning_effort=effort)  # type: ignore[arg-type]

    await llm.run_inference(LLMContext(messages=[{"role": "user", "content": "Hi"}]))

    assert relay.requests[0]["reasoning_effort"] == effort


@pytest.mark.parametrize("effort", ["", "None", "max", "HIGH", True, 1])
def test_llm_rejects_unknown_reasoning_effort(effort: object) -> None:
    with pytest.raises(ValueError, match="reasoning_effort must be None or one of"):
        SpekoLLMService(FakeRelayClient(), reasoning_effort=effort)  # type: ignore[arg-type]


def test_llm_omits_penalties_by_default() -> None:
    llm = SpekoLLMService(FakeRelayClient())  # type: ignore[arg-type]

    request = llm._request(LLMContext(messages=[{"role": "user", "content": "Hi"}]))

    for name in ("frequency_penalty", "presence_penalty", "repetition_penalty"):
        assert name not in request


async def test_llm_sends_penalties() -> None:
    relay = FakeRelayClient([("response.completed", {})])
    llm = SpekoLLMService(  # type: ignore[arg-type]
        relay,
        provider="together",
        model="deepseek-ai/DeepSeek-V4.1-Flash",
        frequency_penalty=0.4,
        presence_penalty=-0.2,
        repetition_penalty=1.1,
    )

    await llm.run_inference(LLMContext(messages=[{"role": "user", "content": "Hi"}]))

    assert relay.requests[0]["frequency_penalty"] == 0.4
    assert relay.requests[0]["presence_penalty"] == -0.2
    assert relay.requests[0]["repetition_penalty"] == 1.1


@pytest.mark.parametrize(
    ("name", "value", "message"),
    [
        ("frequency_penalty", 2.5, "from -2 to 2"),
        ("presence_penalty", -2.1, "from -2 to 2"),
        ("frequency_penalty", True, "from -2 to 2"),
        ("repetition_penalty", 0, "greater than 0 and at most 2"),
        ("repetition_penalty", 2.01, "greater than 0 and at most 2"),
        ("repetition_penalty", float("nan"), "greater than 0 and at most 2"),
    ],
)
def test_llm_rejects_out_of_range_penalties(
    name: str, value: object, message: str
) -> None:
    with pytest.raises(ValueError, match=f"{name} must be None or a number {message}"):
        SpekoLLMService(FakeRelayClient(), **{name: value})  # type: ignore[arg-type]


async def test_llm_penalties_update_at_runtime() -> None:
    llm = SpekoLLMService(  # type: ignore[arg-type]
        FakeRelayClient(), provider="baseten", model="deepseek-ai/DeepSeek-V4.1-Flash"
    )
    context = LLMContext(messages=[{"role": "user", "content": "Hi"}])

    # frequency_penalty and presence_penalty are Pipecat's own fields.
    changed = await llm._update_settings(
        LLMSettings(frequency_penalty=0.5, presence_penalty=0.1)
    )
    assert {"frequency_penalty", "presence_penalty"} <= set(changed)
    request = llm._request(context)
    assert request["frequency_penalty"] == 0.5
    assert request["presence_penalty"] == 0.1

    # repetition_penalty is Speko's, typed or through a generic mapping.
    await llm._update_settings(SpekoLLMService.Settings(repetition_penalty=1.2))
    assert llm._request(context)["repetition_penalty"] == 1.2
    await llm._update_settings(LLMSettings.from_mapping({"repetition_penalty": 1.05}))
    assert llm._request(context)["repetition_penalty"] == 1.05
    assert "repetition_penalty" not in llm._settings.extra

    # A plain delta leaves the penalties alone; None clears one.
    await llm._update_settings(LLMSettings(max_tokens=64))
    assert llm._request(context)["frequency_penalty"] == 0.5
    await llm._update_settings(LLMSettings(frequency_penalty=None))
    assert "frequency_penalty" not in llm._request(context)

    with pytest.raises(ValueError, match="repetition_penalty must be None or a number"):
        await llm._update_settings(SpekoLLMService.Settings(repetition_penalty=0))
    with pytest.raises(ValueError, match="presence_penalty must be None or a number"):
        await llm._update_settings(LLMSettings(presence_penalty=3))
    with pytest.raises(ValueError, match="repetition_penalty must be None or a number"):
        await llm._update_settings(LLMSettings(extra={"repetition_penalty": 5}))
    with pytest.raises(ValueError, match="set twice"):
        await llm._update_settings(
            SpekoLLMService.Settings(
                repetition_penalty=1.1, extra={"repetition_penalty": 1.3}
            )
        )
    assert llm._request(context)["repetition_penalty"] == 1.05
    assert llm._request(context)["presence_penalty"] == 0.1


async def test_llm_reasoning_effort_updates_at_runtime() -> None:
    llm = SpekoLLMService(  # type: ignore[arg-type]
        FakeRelayClient(), provider="openai", model="gpt-5.6-luna"
    )
    context = LLMContext(messages=[{"role": "user", "content": "Hi"}])

    changed = await llm._update_settings(
        SpekoLLMService.Settings(reasoning_effort="none")
    )
    assert "reasoning_effort" in changed
    assert llm._request(context)["reasoning_effort"] == "none"

    # A plain LLMSettings delta leaves the reasoning control alone.
    await llm._update_settings(LLMSettings(max_tokens=64))
    assert llm._request(context)["reasoning_effort"] == "none"

    # The deprecated dict form of LLMUpdateSettingsFrame maps onto the field.
    await llm._update_settings(
        SpekoLLMService.Settings.from_mapping({"reasoning_effort": "high"})
    )
    assert llm._request(context)["reasoning_effort"] == "high"

    with pytest.raises(ValueError, match="reasoning_effort must be None or one of"):
        await llm._update_settings(SpekoLLMService.Settings(reasoning_effort="max"))  # type: ignore[arg-type]
    assert llm._settings.reasoning_effort == "high"

    # A generic LLMSettings mapping files the key under extra; it is lifted
    # onto the field, validated, and kept out of extra (and so out of tracing).
    await llm._update_settings(LLMSettings.from_mapping({"reasoning_effort": "low"}))
    assert llm._request(context)["reasoning_effort"] == "low"
    assert "reasoning_effort" not in llm._settings.extra
    assert llm._settings.given_fields()["reasoning_effort"] == "low"
    with pytest.raises(ValueError, match="reasoning_effort must be None or one of"):
        await llm._update_settings(LLMSettings(extra={"reasoning_effort": "bogus"}))
    with pytest.raises(ValueError, match="set twice"):
        await llm._update_settings(
            SpekoLLMService.Settings(
                reasoning_effort="none", extra={"reasoning_effort": "high"}
            )
        )
    assert llm._settings.reasoning_effort == "low"

    await llm._update_settings(SpekoLLMService.Settings(reasoning_effort=None))
    assert "reasoning_effort" not in llm._request(context)


async def test_llm_settings_cannot_change_auto_route_mode() -> None:
    auto = SpekoLLMService(FakeRelayClient())  # type: ignore[arg-type]
    explicit = SpekoLLMService(  # type: ignore[arg-type]
        FakeRelayClient(), provider="openai", model="gpt-default"
    )

    for service, model in ((auto, "gpt-node"), (explicit, "auto")):
        try:
            await service._update_settings(LLMSettings(model=model))
        except ValueError as error:
            assert "cannot change between auto and explicit routing" in str(error)
        else:
            raise AssertionError("expected route-mode update to be rejected")

    assert auto._settings.model == "auto"
    assert explicit._settings.model == "gpt-default"


async def test_stt_streams_audio_and_commits_before_vad_stop() -> None:
    session = FakeGatewaySession()
    client = FakeGatewayClient(session)
    service = SpekoSTTService(client, sample_rate=16_000)  # type: ignore[arg-type]
    service._sample_rate = 16_000
    await service._connect()

    assert await _run_once(service.run_stt(b"\x01\x00" * 160)) == [None]
    parent_process = AsyncMock()
    with patch.object(PipecatSTTService, "process_frame", parent_process):
        await service.process_frame(
            VADUserStoppedSpeakingFrame(), FrameDirection.DOWNSTREAM
        )

    assert session.sent_audio == [b"\x01\x00" * 160]
    assert session.audio_commits == 1
    parent_process.assert_awaited_once()
    config = client.opened[0].as_json()
    assert config["media"] == {
        "encoding": "pcm_s16le",
        "sample_rate_hz": 16_000,
        "channels": 1,
    }
    assert config["integration"] == {
        "name": "pipecat-python",
        "version": "0.1.0",
        "transport": "pipecat",
    }

    await service._finish(graceful=False)


def test_voice_services_initialize_complete_pipecat_settings() -> None:
    session = FakeGatewaySession()
    client = FakeGatewayClient(session)

    stt = SpekoSTTService(  # type: ignore[arg-type]
        client, model="nova-3", language="en"
    )
    tts = SpekoTTSService(  # type: ignore[arg-type]
        client, model="sonic-3", voice="amy", language="en"
    )

    assert stt._settings == STTSettings(model="nova-3", language="en")
    assert tts._settings == TTSSettings(model="sonic-3", voice="amy", language="en")


def test_voice_services_honor_caller_supplied_pipecat_settings() -> None:
    session = FakeGatewaySession()
    client = FakeGatewayClient(session)

    stt = SpekoSTTService(  # type: ignore[arg-type]
        client, settings=STTSettings(model="whisper-1", language="fr")
    )
    tts = SpekoTTSService(  # type: ignore[arg-type]
        client,
        settings=TTSSettings(model="sonic-3", voice="amy", language="fr"),
    )

    assert stt._model == "whisper-1"
    assert stt._language == "fr"
    assert tts._model == "sonic-3"
    assert tts._voice == "amy"
    assert tts._language == "fr"


def test_voice_services_keep_arguments_absent_from_partial_settings() -> None:
    client = FakeGatewayClient(FakeGatewaySession())

    stt = SpekoSTTService(  # type: ignore[arg-type]
        client, model="nova-3", settings=STTSettings(language="es")
    )
    tts = SpekoTTSService(  # type: ignore[arg-type]
        client, model="sonic-3", voice="amy", settings=TTSSettings(language="es")
    )

    assert stt._model == "nova-3"
    assert stt._language == "es"
    assert tts._model == "sonic-3"
    assert tts._voice == "amy"
    assert tts._language == "es"


async def test_stt_start_surfaces_gateway_admission_failure_as_fatal() -> None:
    client = FakeGatewayClient(FakeGatewaySession())
    service = SpekoSTTService(client)  # type: ignore[arg-type]
    failure = GatewayError(
        "Gateway rejected request (no_eligible_route, HTTP 422)",
        code="no_eligible_route",
        retryable=False,
    )
    service._connect = AsyncMock(side_effect=failure)  # type: ignore[method-assign]
    service.push_error = AsyncMock()  # type: ignore[method-assign]

    with patch.object(PipecatSTTService, "start", AsyncMock()):
        await service.start(object())  # type: ignore[arg-type]

    service.push_error.assert_awaited_once_with(
        "Speko Gateway STT failed (no_eligible_route)",
        exception=failure,
        fatal=True,
    )


async def test_stt_can_fallback_to_managed_auto_when_explicit_route_is_ineligible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SPEKO_API_KEY", "test-managed-key")
    failure = GatewayError(
        "Gateway rejected request (no_eligible_route, HTTP 422)",
        code="no_eligible_route",
        retryable=False,
    )
    session = FakeGatewaySession()
    client = FakeGatewayClient(failure, session)
    service = SpekoSTTService(  # type: ignore[arg-type]
        client,
        provider="meta",
        model="muse-voice-transcribe-1.0",
        credential_source="auto",
        fallback_to_auto_on_no_eligible_route=True,
        sample_rate=16_000,
    )
    service._sample_rate = 16_000

    await service._connect()

    assert [config.request for config in client.opened] == [
        {
            "provider": "meta",
            "language": "en",
            "model": "muse-voice-transcribe-1.0",
        },
        {"provider": "auto", "language": "en", "model": "auto"},
    ]
    await service._finish(graceful=False)


async def test_tts_streams_sentences_in_one_turn_and_closes_context() -> None:
    session = FakeGatewaySession(
        [
            CanonicalEvent(type="audio.started"),
            CanonicalEvent(type="audio.frame", audio=b"\x01\x00" * 240),
            CanonicalEvent(type="audio.done"),
            CanonicalEvent(type="audio.started"),
            CanonicalEvent(type="audio.frame", audio=b"\x02\x00" * 240),
            CanonicalEvent(type="audio.done"),
        ]
    )
    client = FakeGatewayClient(session)
    service = SpekoTTSService(client, sample_rate=24_000)  # type: ignore[arg-type]
    service._sample_rate = 24_000
    context_id = "turn-1"
    await service.create_audio_context(context_id)

    assert await _run_once(service.run_tts("Hello.", context_id)) == [None]
    assert await _run_once(service.run_tts("How are you?", context_id)) == [None]
    await service.flush_audio(context_id)

    state = service._contexts[context_id]
    assert state.task is not None
    await state.task

    queued = []
    queue = service._audio_contexts[context_id]
    while not queue.empty():
        queued.append(queue.get_nowait())

    audio = [frame for frame in queued if isinstance(frame, TTSAudioRawFrame)]
    assert [frame.audio for frame in audio] == [
        b"\x01\x00" * 240,
        b"\x02\x00" * 240,
    ]
    assert any(isinstance(frame, TTSStoppedFrame) for frame in queued)
    assert queued[-1] is None
    assert session.appended_text == ["Hello.", "How are you?"]
    assert session.text_commits == 2
    assert session.finishes == 1
    assert session.closed is True
    assert client.ready_timeouts == [15.0]


async def test_tts_admission_failure_is_fatal() -> None:
    client = FakeGatewayClient(FakeGatewaySession())
    service = SpekoTTSService(client)  # type: ignore[arg-type]
    failure = GatewayError(
        "Gateway rejected request (no_eligible_route, HTTP 422)",
        code="no_eligible_route",
        retryable=False,
    )
    service._context = AsyncMock(side_effect=failure)  # type: ignore[method-assign]

    frames = await _run_once(service.run_tts("Hello", "turn-failed"))

    error = next(frame for frame in frames if isinstance(frame, ErrorFrame))
    assert error.fatal is True
    assert error.error == "Speko Gateway TTS failed (no_eligible_route)"


async def test_tts_can_fallback_to_managed_auto_without_vendor_voice(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SPEKO_API_KEY", "test-managed-key")
    failure = GatewayError(
        "Gateway rejected request (no_eligible_route, HTTP 422)",
        code="no_eligible_route",
        retryable=False,
    )
    first = FakeGatewaySession()
    second = FakeGatewaySession()
    client = FakeGatewayClient(failure, first, second)
    service = SpekoTTSService(  # type: ignore[arg-type]
        client,
        provider="openai",
        model="gpt-4o-mini-tts",
        voice="coral",
        credential_source="auto",
        fallback_to_auto_on_no_eligible_route=True,
        sample_rate=24_000,
    )
    service._sample_rate = 24_000

    first_state = await service._context("turn-1")
    second_state = await service._context("turn-2")

    assert [config.request for config in client.opened] == [
        {
            "provider": "openai",
            "language": "en",
            "model": "gpt-4o-mini-tts",
            "max_input_characters": 100_000,
            "voice": "coral",
        },
        {
            "provider": "auto",
            "language": "en",
            "model": "auto",
            "max_input_characters": 100_000,
        },
        {
            "provider": "auto",
            "language": "en",
            "model": "auto",
            "max_input_characters": 100_000,
        },
    ]
    await service._close_state("turn-1", first_state, interrupted=True)
    await service._close_state("turn-2", second_state, interrupted=True)


async def test_tts_interruption_cancels_only_the_active_turn() -> None:
    session = FakeGatewaySession()
    client = FakeGatewayClient(session)
    service = SpekoTTSService(client, sample_rate=24_000)  # type: ignore[arg-type]
    service._sample_rate = 24_000
    context_id = "turn-interrupted"
    await service.create_audio_context(context_id)
    await _run_once(service.run_tts("Please interrupt me.", context_id))

    await service.on_audio_context_interrupted(context_id)

    assert session.cancels == 1
    assert session.closed is True
    assert context_id not in service._contexts


class SequentialTTSGatewaySession(FakeGatewaySession):
    """A Gateway stream whose next utterance requires the previous audio.done."""

    def __init__(self) -> None:
        super().__init__()
        self.pending: asyncio.Queue[CanonicalEvent | None] = asyncio.Queue()
        self.active = False
        self.overlapped = False

    async def append_text(self, text: str) -> None:
        if self.active:
            self.overlapped = True
            await self.pending.put(
                CanonicalEvent(
                    type="error",
                    data={"source": "runtime", "code": "internal"},
                )
            )
        await super().append_text(text)

    async def commit_text(self) -> None:
        self.active = True
        await super().commit_text()

    async def complete_utterance(self) -> None:
        self.active = False
        await self.pending.put(CanonicalEvent(type="audio.done"))

    async def finish(self) -> None:
        await super().finish()
        await self.pending.put(None)

    async def events(self) -> AsyncIterator[CanonicalEvent]:
        while (event := await self.pending.get()) is not None:
            yield event


async def test_tts_waits_for_audio_done_before_submitting_next_sentence() -> None:
    session = SequentialTTSGatewaySession()
    service = SpekoTTSService(FakeGatewayClient(session), sample_rate=24_000)
    service._sample_rate = 24_000
    service.push_error = AsyncMock()
    context_id = "turn-sequential"
    await service.create_audio_context(context_id)
    await _run_once(service.run_tts("Hi there!", context_id))
    state = service._contexts[context_id]
    await session.pending.put(CanonicalEvent(type="audio.frame", audio=b"\x01\x00"))
    # Audio must stream while synthesis is still in progress.
    first_audio = await asyncio.wait_for(service._audio_contexts[context_id].get(), 2)
    assert isinstance(first_audio, TTSAudioRawFrame)
    second = asyncio.create_task(
        _run_once(service.run_tts("Thanks for calling.", context_id))
    )
    try:
        await asyncio.sleep(0)
        assert not second.done()
        assert session.appended_text == ["Hi there!"]
        assert not session.overlapped
        await session.complete_utterance()
        assert await asyncio.wait_for(second, 2) == [None]
        assert session.appended_text == ["Hi there!", "Thanks for calling."]
        assert session.text_commits == 2
        await session.complete_utterance()
        await service.flush_audio(context_id)
        await asyncio.wait_for(state.task, 2)
        service.push_error.assert_not_awaited()
        assert session.finishes == 1
        assert session.closed
    finally:
        second.cancel()
        await asyncio.gather(second, return_exceptions=True)
        await service._finish_all(interrupted=True)


@pytest.mark.parametrize("terminal", ["interrupt", "error", "eof"])
async def test_tts_waiting_sentence_is_released_on_terminal_event(terminal: str) -> None:
    session = SequentialTTSGatewaySession()
    service = SpekoTTSService(FakeGatewayClient(session), sample_rate=24_000)
    service._sample_rate = 24_000
    service.push_error = AsyncMock()
    context_id = "turn-terminal"
    await service.create_audio_context(context_id)
    await _run_once(service.run_tts("First sentence.", context_id))
    state = service._contexts[context_id]
    second = asyncio.create_task(
        _run_once(service.run_tts("Queued sentence.", context_id))
    )
    try:
        await asyncio.sleep(0)
        assert not second.done()
        if terminal == "interrupt":
            await service.on_audio_context_interrupted(context_id)
        elif terminal == "error":
            await session.pending.put(
                CanonicalEvent(
                    type="error",
                    data={"source": "provider", "code": "provider_unavailable"},
                )
            )
        else:
            await session.pending.put(None)
        await asyncio.wait_for(second, 2)
        await asyncio.wait_for(
            asyncio.gather(state.task, return_exceptions=True), 2
        )
        assert state.task.done()
        assert session.appended_text == ["First sentence."]
        assert not session.overlapped
        assert service.push_error.await_count == (1 if terminal == "error" else 0)
    finally:
        second.cancel()
        await asyncio.gather(second, return_exceptions=True)
        await service._finish_all(interrupted=True)


@pytest.mark.parametrize("speech_final", [True, False, None])
async def test_stt_completion_releases_turn_without_waiting_for_safety_timer(
    speech_final: bool | None,
) -> None:
    # Exercise the Gateway receive loop and Pipecat's actual turn strategy.
    # The analyzer verdict and safety timer are controlled independently: an
    # utterance final must release the turn now, a stable chunk must still wait.
    analyzer = Mock(spec=BaseTurnAnalyzer)
    analyzer.analyze_end_of_turn = AsyncMock(
        return_value=(EndOfTurnState.COMPLETE, None)
    )
    analyzer.cleanup = AsyncMock()
    strategy = TurnAnalyzerUserTurnStopStrategy(turn_analyzer=analyzer)
    await strategy.setup(TaskManager())
    stopped = AsyncMock()
    strategy.add_event_handler("on_user_turn_stopped", stopped)
    timer = asyncio.Event()
    timer_started = asyncio.Event()

    async def pending_timer(_timeout: float) -> None:
        timer_started.set()
        await timer.wait()

    data = {"text": "Hello there", "is_final": True}
    if speech_final is not None:
        data["speech_final"] = speech_final
    session = FakeGatewaySession([
        CanonicalEvent(type="transcript.final", data=data),
        CanonicalEvent(type="speech.ended"),
    ])
    service = SpekoSTTService(FakeGatewayClient(session), sample_rate=16_000)
    received = []

    async def receive_frame(frame):
        received.append(frame)
        await strategy.process_frame(frame)

    service.push_frame = AsyncMock(side_effect=receive_frame)
    try:
        with patch.object(strategy, "_timeout_handler", pending_timer):
            await strategy.process_frame(
                STTMetadataFrame(service_name="SpekoSTT", ttfs_p99_latency=1.0)
            )
            await strategy.process_frame(VADUserStartedSpeakingFrame(start_secs=0.2))
            await strategy.process_frame(VADUserStoppedSpeakingFrame(stop_secs=0.2))
            await timer_started.wait()
            await service._connect()
            await service._receive_task

        assert [frame.text for frame in received] == ["Hello there"]
        assert received[0].finalized is (speech_final is True)
        if speech_final:
            stopped.assert_awaited_once()
        else:
            stopped.assert_not_awaited()
    finally:
        await service.cleanup()
        await strategy.cleanup()



async def test_stt_logs_a_gateway_warning_and_keeps_the_stream_open(
    caplog: pytest.LogCaptureFixture,
) -> None:
    session = FakeGatewaySession([
        CanonicalEvent(
            type="warning",
            data={
                "provider_request_id": "aai-test",
                "ignored_option": (
                    "provider_options.assemblyai.end_of_turn_confidence_threshold"
                ),
                "model": "universal-3-7-pro",
                "message": "universal-3-7-pro ignores the threshold",
            },
        ),
        CanonicalEvent(type="transcript.final", data={"text": "hello"}),
    ])
    service = SpekoSTTService(FakeGatewayClient(session), sample_rate=16_000)
    service.push_frame = AsyncMock()  # type: ignore[method-assign]
    service.push_error = AsyncMock()  # type: ignore[method-assign]
    try:
        with caplog.at_level("WARNING", logger="speko_gateway"):
            await service._connect()
            await service._receive_task

        service.push_error.assert_not_awaited()
        frames = [call.args[0] for call in service.push_frame.await_args_list]
        assert [type(frame) for frame in frames] == [TranscriptionFrame]
        assert frames[0].text == "hello"
        warnings = [
            record
            for record in caplog.records
            if record.levelname == "WARNING" and "STT warning" in record.getMessage()
        ]
        assert len(warnings) == 1
        message = warnings[0].getMessage()
        assert "universal-3-7-pro ignores the threshold" in message
        assert (
            "ignored_option="
            "provider_options.assemblyai.end_of_turn_confidence_threshold"
        ) in message
        assert "provider_request_id=aai-test" in message
    finally:
        await service.cleanup()


def test_cache_write_tokens_are_included_in_llm_usage() -> None:
    from speko_gateway.pipecat import _llm_token_usage

    usage = _llm_token_usage({
        "input_tokens": 300,
        "cached_input_tokens": 100,
        "cache_write_5m_tokens": 11,
        "cache_write_1h_tokens": 19,
        "output_tokens": 34,
    })
    assert usage.prompt_tokens == 430
    assert usage.cache_read_input_tokens == 100
    assert usage.total_tokens == 464


async def test_tts_provider_options_ride_every_session_request() -> None:
    first = FakeGatewaySession(
        [
            CanonicalEvent(type="audio.started"),
            CanonicalEvent(type="audio.frame", audio=b"\x01\x00" * 240),
            CanonicalEvent(type="audio.done"),
        ]
    )
    client = FakeGatewayClient(first)
    service = SpekoTTSService(  # type: ignore[arg-type]
        client,
        sample_rate=24_000,
        provider="cartesia",
        model="sonic-3.6",
        language="hi",
        provider_options={"cartesia": {"normalization": "en-IN"}},
    )
    service._sample_rate = 24_000
    await service.create_audio_context("turn-1")
    assert await _run_once(service.run_tts("आपका प्लान 19,497 रुपये का है", "turn-1")) == [None]
    await service.flush_audio("turn-1")
    state = service._contexts["turn-1"]
    assert state.task is not None
    await state.task

    assert client.opened[0].request["tts"] == {
        "provider_options": {"cartesia": {"normalization": "en-IN"}}
    }
    assert client.opened[0].request["language"] == "hi"


def test_tts_without_provider_options_sends_no_tts_block() -> None:
    service = SpekoTTSService(FakeGatewayClient())  # type: ignore[arg-type]
    assert service._tts_options is None



class ContinuingFakeSession(FakeGatewaySession):
    """Reports a continuation, then holds its last final until released."""

    def __init__(self, events: list[CanonicalEvent], release: asyncio.Event) -> None:
        super().__init__(events)
        self.release = release
        self.recovering = False

    async def events(self) -> AsyncIterator[CanonicalEvent]:
        for event in self._events:
            yield event
        await self.release.wait()
        yield CanonicalEvent(type="transcript.final", data={"text": "after the replay"})


async def test_stt_surfaces_continuation_and_failed_commits() -> None:
    seen: list[str] = []
    session = ContinuingFakeSession(
        [
            CanonicalEvent(type="transcript.delta", data={"text": "hel"}),
            CanonicalEvent(type="session.reconnecting", data={"cause": "socket_closed"}),
            CanonicalEvent(type="session.continued", data={"request_id": "req_1", "route": {}, "replayed_ms": 900, "exact": False}),
            CanonicalEvent(type="session.gap", data={"from_ms": 0, "to_ms": 400}),
            CanonicalEvent(type="transcript.final", data={"text": "", "commit_id": "speko-c1", "commit_failed": "audio_fell_out_of_log"}),
            CanonicalEvent(type="transcript.final", data={"text": "hello"}),
        ],
        asyncio.Event(),
    )
    session.release.set()
    service = SpekoSTTService(
        FakeGatewayClient(session), sample_rate=16_000, on_continuation=lambda event: seen.append(event.type)
    )
    service.push_frame = AsyncMock()  # type: ignore[method-assign]
    service.push_error = AsyncMock()  # type: ignore[method-assign]
    try:
        await service._connect()
        await service._receive_task
        frames = [call.args[0] for call in service.push_frame.await_args_list]
        # The interim is cleared on reconnecting. A failed commit ends the
        # stream, as in LiveKit: what follows lacks the utterance's start
        # and is never published as a transcript.
        assert [(type(frame), frame.text) for frame in frames] == [
            (InterimTranscriptionFrame, "hel"),
            (InterimTranscriptionFrame, ""),
        ]
        service.push_error.assert_awaited_once()
        assert "audio_fell_out_of_log" in service.push_error.await_args.args[0]
        assert service.push_error.await_args.kwargs["fatal"] is True
        assert seen == ["session.reconnecting", "session.continued", "session.gap"]
        assert service.continuation_counts["session.gap"] == 1
        assert service.continuation_counts["commit_failed"] == 1
    finally:
        await service.cleanup()


class ScriptedSession(FakeGatewaySession):
    """Yields its events, then raises the given error, if any."""

    def __init__(self, events: list[CanonicalEvent], error: BaseException | None = None, commit_ids: bool = True) -> None:
        super().__init__(events)
        self.error = error
        self.recovering = False
        self.commit_ids = commit_ids

    async def events(self) -> AsyncIterator[CanonicalEvent]:
        for event in self._events:
            yield event
        if self.error is not None:
            raise self.error


def _gap_events() -> list[CanonicalEvent]:
    return [
        CanonicalEvent(type="session.reconnecting", data={"cause": "socket_closed"}),
        CanonicalEvent(type="session.continued", data={"request_id": "req_1", "route": {}, "replayed_ms": 900, "exact": False}),
        CanonicalEvent(type="session.gap", data={"from_ms": 0, "to_ms": 400}),
    ]


async def _run_stt(session: FakeGatewaySession) -> tuple[list[object], AsyncMock]:
    service = SpekoSTTService(FakeGatewayClient(session), sample_rate=16_000)
    service.push_frame = AsyncMock()  # type: ignore[method-assign]
    service.push_error = AsyncMock()  # type: ignore[method-assign]
    try:
        await service._connect()
        await service._receive_task
        return [call.args[0] for call in service.push_frame.await_args_list], service.push_error
    finally:
        await service.cleanup()


async def test_stt_holds_text_after_a_gap_until_the_commit_fails() -> None:
    # The rest of an utterance whose start was lost arrives before the VAD
    # commits it: it is never published, and the failed commit ends the stream.
    frames, push_error = await _run_stt(
        ScriptedSession(
            [
                *_gap_events(),
                CanonicalEvent(type="transcript.final", data={"text": "rest of it"}),
                CanonicalEvent(type="transcript.final", data={"text": "", "commit_id": "speko-c1", "commit_failed": "audio_fell_out_of_log"}),
            ]
        )
    )
    assert not [frame for frame in frames if isinstance(frame, TranscriptionFrame)]
    push_error.assert_awaited_once()
    assert push_error.await_args.kwargs["fatal"] is True


async def test_stt_releases_held_text_when_the_commit_is_answered() -> None:
    # A gap that spared this utterance: its commit is answered, and the held
    # text goes out in order before the answer.
    frames, push_error = await _run_stt(
        ScriptedSession(
            [
                *_gap_events(),
                CanonicalEvent(type="transcript.final", data={"text": "first part"}),
                CanonicalEvent(type="transcript.final", data={"text": "second part", "commit_id": "speko-c1"}),
            ]
        )
    )
    assert [frame.text for frame in frames if isinstance(frame, TranscriptionFrame)] == ["first part", "second part"]
    push_error.assert_not_awaited()


async def test_stt_an_empty_commit_answer_releases_held_text() -> None:
    # The commit's answer carries no words of its own: the held text still
    # goes out then, and the next utterance is not held behind it.
    frames, push_error = await _run_stt(
        ScriptedSession(
            [
                *_gap_events(),
                CanonicalEvent(type="transcript.final", data={"text": "ready text"}),
                CanonicalEvent(type="transcript.final", data={"text": "", "commit_id": "speko-c1"}),
                CanonicalEvent(type="transcript.delta", data={"text": "nex"}),
                CanonicalEvent(type="transcript.final", data={"text": "next utterance"}),
            ]
        )
    )
    assert [(type(frame), frame.text) for frame in frames if isinstance(frame, (TranscriptionFrame, InterimTranscriptionFrame)) and frame.text] == [
        (TranscriptionFrame, "ready text"),
        (InterimTranscriptionFrame, "nex"),
        (TranscriptionFrame, "next utterance"),
    ]
    push_error.assert_not_awaited()


async def test_stt_does_not_hold_text_when_commits_carry_no_ids() -> None:
    # Without commit ids no answer can release held text: it goes out at once,
    # as before continuation.
    frames, push_error = await _run_stt(
        ScriptedSession(
            [
                *_gap_events(),
                CanonicalEvent(type="transcript.final", data={"text": "committed words"}),
                CanonicalEvent(type="transcript.delta", data={"text": "next"}),
            ],
            commit_ids=False,
        )
    )
    # Published as they arrived: the final first, then the next interim.
    assert [(type(frame), frame.text) for frame in frames if frame.text] == [
        (TranscriptionFrame, "committed words"),
        (InterimTranscriptionFrame, "next"),
    ]
    push_error.assert_not_awaited()


async def test_stt_drops_held_text_at_a_clean_end() -> None:
    # The stream ends (a cancel, or the relay closing) before any commit
    # answered the held text: it is never published.
    frames, push_error = await _run_stt(
        ScriptedSession([*_gap_events(), CanonicalEvent(type="transcript.final", data={"text": "cancelled part"})])
    )
    assert not [frame for frame in frames if isinstance(frame, TranscriptionFrame)]
    push_error.assert_not_awaited()


async def test_stt_never_releases_held_text_once_cancellation_began() -> None:
    # The commit's answer is already queued in the socket when the pipeline
    # cancels: the reader still gets it while cancel() runs, but the held
    # text must not reach the next processor ahead of the CancelFrame.
    gate = asyncio.Event()

    class QueuedAnswer(ScriptedSession):
        async def events(self) -> AsyncIterator[CanonicalEvent]:
            async for event in super().events():
                yield event
            await gate.wait()
            yield CanonicalEvent(type="transcript.final", data={"text": "answer", "commit_id": "speko-c1"})
            await asyncio.Event().wait()

        async def cancel(self) -> None:
            await super().cancel()
            gate.set()
            await asyncio.sleep(0.05)

    session = QueuedAnswer([*_gap_events(), CanonicalEvent(type="transcript.final", data={"text": "held part"})])
    service = SpekoSTTService(FakeGatewayClient(session), sample_rate=16_000)
    service.push_frame = AsyncMock()  # type: ignore[method-assign]
    service.push_error = AsyncMock()  # type: ignore[method-assign]
    try:
        await service._connect()
        await asyncio.sleep(0.05)
        await service._finish(graceful=False)
        assert session.cancels == 1
        texts = [call.args[0].text for call in service.push_frame.await_args_list if isinstance(call.args[0], TranscriptionFrame)]
        assert texts == []
    finally:
        await service.cleanup()


async def test_stt_drops_held_text_whose_release_waits_on_metrics_when_cancel_begins() -> None:
    # The release already started and waits on the usage metrics when the
    # pipeline cancels: the rest of the held text must not reach the next
    # processor ahead of the CancelFrame.
    gate = asyncio.Event()

    class Stuck(ScriptedSession):
        async def events(self) -> AsyncIterator[CanonicalEvent]:
            async for event in super().events():
                yield event
            await asyncio.Event().wait()

        async def cancel(self) -> None:
            await super().cancel()
            gate.set()
            await asyncio.sleep(0.05)

    session = Stuck([
        *_gap_events(),
        CanonicalEvent(type="transcript.final", data={"text": "held part"}),
        CanonicalEvent(type="transcript.final", data={"text": "answer", "commit_id": "speko-c1"}),
    ])
    service = SpekoSTTService(FakeGatewayClient(session), sample_rate=16_000)
    service.push_frame = AsyncMock()  # type: ignore[method-assign]
    service.push_error = AsyncMock()  # type: ignore[method-assign]
    metrics_waiting = asyncio.Event()

    async def slow_metrics() -> None:
        metrics_waiting.set()
        await gate.wait()

    service.emit_stt_usage_metrics = slow_metrics  # type: ignore[method-assign]
    try:
        await service._connect()
        await asyncio.wait_for(metrics_waiting.wait(), 1)
        await service._finish(graceful=False)
        texts = [call.args[0].text for call in service.push_frame.await_args_list if isinstance(call.args[0], TranscriptionFrame)]
        assert texts == []
    finally:
        await service.cleanup()


async def test_stt_drops_held_text_paused_inside_push_frame_when_cancel_begins() -> None:
    # The release is already inside push_frame (which awaits before handing
    # the frame on) when the pipeline cancels: the frame must not reach the
    # next processor ahead of the CancelFrame.
    class Stuck(ScriptedSession):
        async def events(self) -> AsyncIterator[CanonicalEvent]:
            async for event in super().events():
                yield event
            await asyncio.Event().wait()

        async def cancel(self) -> None:
            await super().cancel()
            await asyncio.sleep(0.1)

    session = Stuck([
        *_gap_events(),
        CanonicalEvent(type="transcript.final", data={"text": "held part"}),
        CanonicalEvent(type="transcript.final", data={"text": "answer", "commit_id": "speko-c1"}),
    ])
    service = SpekoSTTService(FakeGatewayClient(session), sample_rate=16_000)
    service.push_error = AsyncMock()  # type: ignore[method-assign]
    delivered: list[str] = []
    pushing = asyncio.Event()

    async def push_frame(frame: object, *args: object, **kwargs: object) -> None:
        if isinstance(frame, TranscriptionFrame):
            pushing.set()
            await asyncio.sleep(0.05)
            delivered.append(frame.text)

    service.push_frame = push_frame  # type: ignore[method-assign]
    try:
        await service._connect()
        await asyncio.wait_for(pushing.wait(), 1)
        await service._finish(graceful=False)
        assert delivered == []
    finally:
        await service.cleanup()


async def test_stt_stops_the_reader_before_pipecat_waits_on_its_process_task_at_cancel() -> None:
    # Pipecat's CancelFrame handling first waits for the frame processing
    # task to stop, and only then calls cancel(). A held-text release already
    # inside push_frame must not finish meanwhile and reach the next processor.
    from pipecat.frames.frames import CancelFrame

    class Stuck(ScriptedSession):
        async def events(self) -> AsyncIterator[CanonicalEvent]:
            async for event in super().events():
                yield event
            await asyncio.Event().wait()

    session = Stuck([
        *_gap_events(),
        CanonicalEvent(type="transcript.final", data={"text": "held part"}),
        CanonicalEvent(type="transcript.final", data={"text": "answer", "commit_id": "speko-c1"}),
    ])
    service = SpekoSTTService(FakeGatewayClient(session), sample_rate=16_000)
    service.push_error = AsyncMock()  # type: ignore[method-assign]
    delivered: list[str] = []
    pushing = asyncio.Event()

    async def push_frame(frame: object, *args: object, **kwargs: object) -> None:
        if isinstance(frame, TranscriptionFrame):
            pushing.set()
            await asyncio.sleep(0.05)
            delivered.append(frame.text)

    async def slow_process_task_cancel() -> None:
        await asyncio.sleep(0.1)

    service.push_frame = push_frame  # type: ignore[method-assign]
    service._FrameProcessor__cancel_process_task = slow_process_task_cancel  # type: ignore[attr-defined]
    try:
        await service._connect()
        await asyncio.wait_for(pushing.wait(), 1)
        await service.process_frame(CancelFrame(), FrameDirection.DOWNSTREAM)
        assert delivered == []
    finally:
        await service.cleanup()

async def test_stt_restart_does_not_carry_held_text_into_the_new_session() -> None:
    class StuckSession(ScriptedSession):
        async def events(self) -> AsyncIterator[CanonicalEvent]:
            async for event in super().events():
                yield event
            await asyncio.Event().wait()

    old = StuckSession([*_gap_events(), CanonicalEvent(type="transcript.final", data={"text": "old text"})])
    new = ScriptedSession([CanonicalEvent(type="transcript.final", data={"text": "new text", "commit_id": "speko-c1"})])
    service = SpekoSTTService(FakeGatewayClient(old, new), sample_rate=16_000)
    service.push_frame = AsyncMock()  # type: ignore[method-assign]
    service.push_error = AsyncMock()  # type: ignore[method-assign]
    try:
        await service._connect()
        await asyncio.sleep(0.05)
        # stop() gave up waiting and cancelled the reader.
        service._receive_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await service._receive_task
        service._session = None
        service._receive_task = None
        await service._connect()
        await service._receive_task
        texts = [call.args[0].text for call in service.push_frame.await_args_list if isinstance(call.args[0], TranscriptionFrame)]
        assert texts == ["new text"]
    finally:
        await service.cleanup()


async def test_stt_surfaces_the_stream_error_behind_a_failed_commit() -> None:
    # A provider error fails the pending commit first; the error itself, with
    # its request_id, still reaches the pipeline.
    error = GatewayError("provider failed", code="provider_error", request_id="req_x", retryable=False)
    _, push_error = await _run_stt(
        ScriptedSession(
            [CanonicalEvent(type="transcript.final", data={"text": "", "commit_id": "speko-c1", "commit_failed": "provider_error"})],
            error,
        )
    )
    fatal = [call for call in push_error.await_args_list if call.kwargs.get("fatal")]
    assert len(fatal) == 1
    assert fatal[0].kwargs["exception"] is error


async def test_stt_finish_waits_while_the_stream_is_continued(monkeypatch: pytest.MonkeyPatch) -> None:
    from speko_gateway import pipecat

    monkeypatch.setattr(pipecat, "_RECEIVE_GRACE_SECONDS", 0.1)
    release = asyncio.Event()
    session = ContinuingFakeSession([], release)
    session.recovering = True
    service = SpekoSTTService(FakeGatewayClient(session), sample_rate=16_000)
    service.push_frame = AsyncMock()  # type: ignore[method-assign]
    service.push_error = AsyncMock()  # type: ignore[method-assign]

    async def caught_up() -> None:
        # The replay takes several grace periods, then the final arrives.
        await asyncio.sleep(0.5)
        session.recovering = False
        release.set()

    try:
        await service._connect()
        helper = asyncio.create_task(caught_up())
        await service._finish(graceful=True)
        await helper
        frames = [call.args[0] for call in service.push_frame.await_args_list]
        assert [frame.text for frame in frames] == ["after the replay"]
    finally:
        await service.cleanup()


async def test_stt_finish_still_gives_up_on_a_stalled_stream(monkeypatch: pytest.MonkeyPatch) -> None:
    from speko_gateway import pipecat

    monkeypatch.setattr(pipecat, "_RECEIVE_GRACE_SECONDS", 0.1)
    session = ContinuingFakeSession([], asyncio.Event())
    service = SpekoSTTService(FakeGatewayClient(session), sample_rate=16_000)
    service.push_frame = AsyncMock()  # type: ignore[method-assign]
    try:
        await service._connect()
        await asyncio.wait_for(service._finish(graceful=True), 1)
        service.push_frame.assert_not_awaited()
    finally:
        await service.cleanup()



async def test_stt_finish_waits_after_a_recovery_that_ends_before_the_first_timer(monkeypatch: pytest.MonkeyPatch) -> None:
    from speko_gateway import pipecat

    monkeypatch.setattr(pipecat, "_RECEIVE_GRACE_SECONDS", 0.1)
    release = asyncio.Event()
    session = ContinuingFakeSession([], release)
    session.recovering = True
    service = SpekoSTTService(FakeGatewayClient(session), sample_rate=16_000)
    service.push_frame = AsyncMock()  # type: ignore[method-assign]
    service.push_error = AsyncMock()  # type: ignore[method-assign]

    async def caught_up() -> None:
        # Recovery ends before the first timer; the last final comes later.
        await asyncio.sleep(0.03)
        session.recovering = False
        await asyncio.sleep(0.12)
        release.set()

    try:
        await service._connect()
        helper = asyncio.create_task(caught_up())
        await service._finish(graceful=True)
        await helper
        frames = [call.args[0] for call in service.push_frame.await_args_list]
        assert [frame.text for frame in frames] == ["after the replay"]
    finally:
        await service.cleanup()
