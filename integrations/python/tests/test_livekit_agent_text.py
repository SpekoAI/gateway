"""Agent text: the LiveKit plugin sends what the agent says to an STT session."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator

import pytest
from livekit import rtc
from livekit.agents import APIConnectionError, APIConnectOptions
from livekit.agents import stt as agents_stt
from livekit.agents.voice import io as voice_io
from livekit.agents.voice.transcription import TranscriptSynchronizer

from speko_gateway import livekit as speko_livekit
from speko_gateway._livekit_bridge import LiveKitSpeechEvent
from speko_gateway._voice import stt_options_payload
from speko_gateway.client import GatewayError
from speko_gateway.livekit import STT
from speko_gateway.relay_speech import RelaySpeechClient


class FakeClient:
    async def aclose(self) -> None:
        pass


class AgentTextStream:
    """A Gateway STT stream that records every write in order."""

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.finished = asyncio.Event()
        self.closed = False

    async def push_frame(self, _frame: rtc.AudioFrame) -> None:
        self.calls.append("audio")

    async def flush(self) -> None:
        self.calls.append("audio.commit")

    async def append_agent_text(self, text: str) -> None:
        self.calls.append(f"text:{text}")

    async def end_agent_turn(self) -> None:
        self.calls.append("turn.end")

    async def finish(self) -> None:
        self.calls.append("finish")
        self.finished.set()

    async def aclose(self) -> None:
        self.closed = True

    async def events(self) -> AsyncIterator[LiveKitSpeechEvent]:
        yield LiveKitSpeechEvent(type="speech.started")
        await self.finished.wait()
        yield LiveKitSpeechEvent(type="transcript.final", text="yes please")
        yield LiveKitSpeechEvent(type="speech.ended")


class RefusingTextStream(AgentTextStream):
    async def append_agent_text(self, text: str) -> None:
        self.calls.append(f"refused:{text}")
        raise GatewayError("Gateway session is finishing")


class DroppedStream(AgentTextStream):
    async def events(self) -> AsyncIterator[LiveKitSpeechEvent]:
        raise GatewayError("Gateway provider stream failed", retryable=False)
        yield  # pragma: no cover


class FakeBridge:
    def __init__(self, stream: AgentTextStream) -> None:
        self.stream = stream

    async def start(self, _frame: rtc.AudioFrame) -> AgentTextStream:
        return self.stream


class RecordingTextOutput(voice_io.TextOutput):
    def __init__(self) -> None:
        super().__init__(label="Recording", next_in_chain=None)
        self.text: list[str] = []
        self.flushes = 0

    async def capture_text(self, text: str) -> None:
        self.text.append(text)

    def flush(self) -> None:
        self.flushes += 1


def frame(samples: int = 320) -> rtc.AudioFrame:
    return rtc.AudioFrame(
        data=b"\x00\x00" * samples,
        sample_rate=16_000,
        num_channels=1,
        samples_per_channel=samples,
    )


def agent_text_stt() -> STT:
    return STT(FakeClient(), provider="soniox", model="stt-rt-v6", agent_text=True)  # type: ignore[arg-type]


async def wait_for(condition, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.01)


def test_agent_text_rides_the_stt_request_block() -> None:
    assert stt_options_payload(agent_text=True) == {"agent_text": True}
    assert stt_options_payload(agent_text=False) == {"agent_text": False}
    assert stt_options_payload() is None
    plugin = agent_text_stt()
    assert plugin._stt_options == {"agent_text": True}
    assert STT(FakeClient())._stt_options is None  # type: ignore[arg-type]


def test_agent_text_output_needs_the_option_and_one_session() -> None:
    with pytest.raises(ValueError, match="agent_text=True"):
        STT(FakeClient()).agent_text_output()  # type: ignore[arg-type]
    plugin = agent_text_stt()
    plugin.agent_text_output()
    with pytest.raises(ValueError, match="one STT per AgentSession"):
        plugin.agent_text_output()


def test_agent_text_is_refused_on_the_native_relay() -> None:
    # Only the client type matters: refused before anything connects.
    client = RelaySpeechClient.__new__(RelaySpeechClient)
    with pytest.raises(ValueError, match="colocated Speko Gateway"):
        STT(client, agent_text=True)


async def test_agent_words_reach_the_session_in_order_and_each_flush_ends_a_turn() -> None:
    plugin = agent_text_stt()
    downstream = RecordingTextOutput()
    output = plugin.agent_text_output(next_in_chain=downstream)
    gateway = AgentTextStream()
    stream = plugin.stream()
    stream._bridge = FakeBridge(gateway)  # type: ignore[assignment]

    # Nothing is open yet: early text is not held for a later session.
    await output.capture_text("before the call ")
    stream.push_frame(frame())
    await wait_for(lambda: "audio" in gateway.calls)

    await output.capture_text("Your table ")
    await output.capture_text('<break time="1s"/>')
    await output.capture_text("is at seven. ")
    output.flush()
    output.flush()  # a second end of turn with nothing open sends nothing
    await output.capture_text("Anything else?")
    stream.end_input()
    events = [event async for event in stream]

    sent = [call for call in gateway.calls if call.startswith(("text:", "turn.end"))]
    first_turn = sent[: sent.index("turn.end")]
    assert "".join(call[5:] for call in first_turn) == "Your table is at seven. "
    # The turn still open when the session closes is ended before the close.
    assert sent[len(first_turn) + 1 :] == ["text:Anything else?", "turn.end"]
    last_turn_end = max(index for index, call in enumerate(gateway.calls) if call == "turn.end")
    assert gateway.calls.index("text:Anything else?") < last_turn_end < gateway.calls.index("finish")
    assert "before the call" not in " ".join(gateway.calls)
    # The chain below sees the text exactly as it arrived.
    assert downstream.text == ["before the call ", "Your table ", '<break time="1s"/>', "is at seven. ", "Anything else?"]
    assert downstream.flushes == 2
    assert agents_stt.SpeechEventType.FINAL_TRANSCRIPT in {event.type for event in events}
    await plugin.aclose()


async def test_a_refused_append_leaves_transcription_running() -> None:
    plugin = agent_text_stt()
    output = plugin.agent_text_output()
    gateway = RefusingTextStream()
    stream = plugin.stream()
    stream._bridge = FakeBridge(gateway)  # type: ignore[assignment]

    stream.push_frame(frame())
    await wait_for(lambda: "audio" in gateway.calls)
    await output.capture_text("Hello ")
    await wait_for(lambda: any(call.startswith("refused:") for call in gateway.calls))
    await output.capture_text("again ")
    output.flush()
    stream.push_frame(frame())
    stream.end_input()
    events = [event async for event in stream]

    assert agents_stt.SpeechEventType.FINAL_TRANSCRIPT in {event.type for event in events}
    assert [call for call in gateway.calls if "again" in call or call == "turn.end"] == []
    assert gateway.calls.count("audio") == 2
    await plugin.aclose()


async def test_a_dropped_session_stops_taking_agent_text() -> None:
    plugin = agent_text_stt()
    output = plugin.agent_text_output()
    gateway = DroppedStream()
    stream = plugin.stream(conn_options=APIConnectOptions(max_retry=0))
    stream._bridge = FakeBridge(gateway)  # type: ignore[assignment]

    stream.push_frame(frame())
    with pytest.raises(APIConnectionError):
        async for _ in stream:
            pass
    assert stream._agent_text_queue is None
    assert stream._agent_text_task is None
    await output.capture_text("after the drop ")
    output.flush()
    assert not any(call.startswith(("text:", "turn.end")) for call in gateway.calls)
    await plugin.aclose()


async def test_long_text_is_split_and_a_full_backlog_still_ends_the_turn() -> None:
    plugin = agent_text_stt()
    stream = plugin.stream()
    queue: asyncio.Queue[object] = asyncio.Queue()
    stream._agent_text_queue = queue

    stream._push_agent_text("a" * (2 * speko_livekit._AGENT_TEXT_PIECE + 5))
    pieces = [queue.get_nowait() for _ in range(queue.qsize())]
    assert [len(piece) for piece in pieces] == [speko_livekit._AGENT_TEXT_PIECE] * 2 + [5]  # type: ignore[arg-type]

    for _ in range(speko_livekit._AGENT_TEXT_BACKLOG + 10):
        stream._push_agent_text("word ")
    assert queue.qsize() == speko_livekit._AGENT_TEXT_BACKLOG
    stream._end_agent_turn()
    assert queue.qsize() == speko_livekit._AGENT_TEXT_BACKLOG + 1
    await stream.aclose()
    await plugin.aclose()


async def test_recognize_streams_do_not_take_agent_text() -> None:
    plugin = agent_text_stt()
    stream = plugin._stream(language="en", conn_options=APIConnectOptions(), recognize=True)
    assert stream._takes_agent_text is False  # type: ignore[attr-defined]
    await stream.aclose()
    await plugin.aclose()


def spoken(*chunks: str) -> str:
    text = speko_livekit._SpokenText()
    return "".join(text.push(chunk) for chunk in chunks) + text.flush()


def test_only_spoken_words_are_sent() -> None:
    assert spoken("Hello [laughs] there.") == "Hello  there."
    assert spoken('Your table <break ', 'time="1s"/>is at seven.') == "Your table is at seven."
    assert spoken("<speak>Hi</speak> <emphasis level='strong'>now</emphasis>") == "Hi now"
    assert spoken("3 < 5 and 7 > 2") == "3 < 5 and 7 > 2"
    # A cue that never closes is text, at the end of the turn or past the hold.
    assert spoken("Press [", "pound") == "Press [pound"
    long = "[" + "x" * speko_livekit._MARKUP_HOLD + " still open"
    assert spoken(long) == long
    assert spoken("Hi ", "there ") == "Hi there "
    # Brackets holding anything but words are spoken.
    assert spoken("Your code is [1234].") == "Your code is [1234]."
    assert spoken("[sighs softly] Okay, [", "Room 4B] is free.") == " Okay, [Room 4B] is free."
    # A Markdown link is read as its text: the URL is not.
    assert spoken("Try [Maple Cafe](https://example.com/maple) tonight.") == "Try Maple Cafe tonight."
    assert spoken("Try [Maple Cafe]", "(https://exa", "mple.com) or [Room 4B](/r/4b).") == "Try Maple Cafe or Room 4B."
    assert spoken("Ends with a cue [laughs]") == "Ends with a cue "
    # A link that never closes is text, as LiveKit leaves it for the TTS.
    assert spoken("Choose [option 2](press pound ", "to confirm.") == "Choose [option 2](press pound to confirm."
    unclosed = "[a](" + "x" * speko_livekit._LINK_URL_LIMIT + " spoken"
    assert spoken(unclosed, " on") == unclosed + " on"
    assert spoken("Code [1234]") == "Code [1234]"


def test_text_full_of_openers_is_stripped_in_linear_time() -> None:
    noisy = "[" * 200_000 + "<a" * 50_000 + "[a](" * 50_000
    started = time.monotonic()
    assert spoken(noisy) == noisy
    assert time.monotonic() - started < 1.0


async def test_agent_text_reaches_only_the_job_that_asked_for_it(monkeypatch) -> None:
    job_a, job_b = object(), object()
    monkeypatch.setattr(speko_livekit, "_job_scope", lambda: job_a)
    plugin = agent_text_stt()
    output = plugin.agent_text_output()
    ours = plugin.stream()
    monkeypatch.setattr(speko_livekit, "_job_scope", lambda: job_b)
    theirs = plugin.stream()
    for stream in (ours, theirs):
        stream._agent_text_queue = asyncio.Queue()  # type: ignore[attr-defined]

    await output.capture_text("Account ending 1234. ")
    output.flush()
    assert ours._agent_text_queue.qsize() == 2  # type: ignore[attr-defined]
    assert theirs._agent_text_queue.qsize() == 0  # type: ignore[attr-defined]
    for stream in (ours, theirs):
        stream._agent_text_queue = None  # type: ignore[attr-defined]
        await stream.aclose()
    await plugin.aclose()


class SlowTextStream(AgentTextStream):
    def __init__(self) -> None:
        super().__init__()
        self.release = asyncio.Event()

    async def append_agent_text(self, text: str) -> None:
        await super().append_agent_text(text)
        if len([call for call in self.calls if call.startswith("text:")]) == 1:
            await self.release.wait()


async def test_words_queued_behind_a_busy_socket_go_out_as_one_append() -> None:
    plugin = agent_text_stt()
    output = plugin.agent_text_output()
    gateway = SlowTextStream()
    stream = plugin.stream()
    stream._bridge = FakeBridge(gateway)  # type: ignore[assignment]

    stream.push_frame(frame())
    await wait_for(lambda: "audio" in gateway.calls)
    await output.capture_text("One ")
    await wait_for(lambda: "text:One " in gateway.calls)
    for word in ("two ", "three ", "four "):
        await output.capture_text(word)
    output.flush()
    gateway.release.set()
    await wait_for(lambda: "turn.end" in gateway.calls)
    stream.end_input()
    _ = [event async for event in stream]

    assert [call for call in gateway.calls if call.startswith(("text:", "turn.end"))] == [
        "text:One ",
        "text:two three four ",
        "turn.end",
    ]
    await plugin.aclose()


class FakePlayout(voice_io.AudioOutput):
    """An audio sink that starts playback on the first frame and reports an
    interruption when its buffer is cleared."""

    def __init__(self) -> None:
        super().__init__(
            label="FakePlayout",
            capabilities=voice_io.AudioOutputCapabilities(pause=False),
            next_in_chain=None,
            sample_rate=16_000,
        )
        self._started_at: float | None = None

    async def capture_frame(self, frame: rtc.AudioFrame) -> None:
        await super().capture_frame(frame)
        if self._started_at is None:
            self._started_at = time.time()
            self.on_playback_started(created_at=self._started_at)

    def flush(self) -> None:
        super().flush()

    def clear_buffer(self) -> None:
        played = time.time() - (self._started_at or time.time())
        self.on_playback_finished(playback_position=played, interrupted=True)


async def test_an_interrupted_turn_ends_with_the_words_the_caller_heard() -> None:
    """RoomIO's synchronizer releases words as their audio plays and, when the
    caller barges in, flushes the chain: the provider is told the agent's turn
    ended without the words that never played."""
    plugin = agent_text_stt()
    received: list[object] = []
    output = plugin.agent_text_output()
    plugin._push_agent_text = received.append  # type: ignore[method-assign]
    plugin._end_agent_turn = lambda: received.append("END")  # type: ignore[method-assign]
    synchronizer = TranscriptSynchronizer(next_in_chain_audio=FakePlayout(), next_in_chain_text=output)

    words = "one two three four five six seven eight nine ten eleven twelve"
    await synchronizer.text_output.capture_text(words)
    synchronizer.text_output.flush()
    for _ in range(50):  # five seconds of audio for twelve words
        await synchronizer.audio_output.capture_frame(frame(1_600))
    synchronizer.audio_output.flush()
    await wait_for(lambda: bool(received))
    synchronizer.audio_output.clear_buffer()
    await wait_for(lambda: "END" in received)

    spoken = "".join(str(item) for item in received if item != "END")
    assert spoken and len(spoken) < len(words)
    assert words.startswith(spoken.strip())
    assert received[-1] == "END"
    await synchronizer.aclose()
