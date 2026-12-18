# speko-gateway

Python client and voice-framework integrations for
[Speko Gateway](https://github.com/SpekoAI/gateway), the open-source sidecar
that connects a voice agent to speech providers. The package has LiveKit
Agents and Pipecat classes for speech-to-text (STT), text-to-speech (TTS) and
LLM, a plain asyncio client for the Gateway socket, and clients for the hosted
Speko Router.

## Install

The package needs Python 3.10 to 3.14. It is shipped inside the Gateway image
at `/opt/speko/python`, and it installs from a checkout of the repository:

```bash
pip install "./integrations/python[livekit]"   # or [pipecat]
```

| Extra | Brings | Notes |
| --- | --- | --- |
| `livekit` | `livekit-agents>=1.4.5,<2` | |
| `pipecat` | `pipecat-ai>=1.7,<2` | Python 3.11 or newer |

The voice classes need a running Gateway. See the
[Gateway README](https://github.com/SpekoAI/gateway#quick-start) for how to
start one and how to add it to an agent image.

## What is in the package

| Import | Talks to | Use |
| --- | --- | --- |
| `speko_gateway.livekit`: `STT`, `TTS` | Local Gateway socket | LiveKit Agents voice legs |
| `speko_gateway.livekit`: `LLM` | Speko Router | LiveKit Agents LLM |
| `speko_gateway.pipecat`: `SpekoSTTService`, `SpekoTTSService`, `SpekoLLMService` | Gateway socket, Router | Pipecat services |
| `speko_gateway`: `GatewayClient` | Local Gateway socket | Sessions without a framework |
| `speko_gateway.probe`: `ConversationProbe` | Local Gateway socket | Per-turn latency markers |
| `speko_gateway`: `RelaySpeechClient`, `RelayLLMClient`, `RelayTTSClient`, `RelayEvaluationClient` | Speko Router | See [Speko Router clients](#speko-router-clients) |

## Configuration

| Variable | Read by | Meaning |
| --- | --- | --- |
| `SPEKO_LOCAL_AUTH_TOKEN` (or `_FILE`) | `GatewayClient.from_env()`, and so `STT()`, `TTS()`, `ConversationProbe` | Bearer token of the local Gateway. Required |
| `SPEKO_SOCKET_PATH` | the same | Gateway socket. Default `/run/speko/runtime.sock` |
| `SPEKO_API_KEY` (or `_FILE`) | `LLM()`, `SpekoLLMService`, `RelayEvaluationClient.from_env()` | Speko API key. Also decides `credential_source="auto"` |
| `SPEKO_ROUTER_URL` | the same | Router origin. Default `https://router.speko.dev`. `SPEKO_RELAY_URL` is read as a fallback |

`credential_source` on the voice classes chooses whose provider key is used:

| Value | Meaning |
| --- | --- |
| `"auto"` (default) | Managed when `SPEKO_API_KEY` is set, otherwise BYOK |
| `"byok"` | The provider key configured in the Gateway |
| `"managed"` | Speko's provider credential, billed through Speko |

## LiveKit Agents

```python
from livekit.agents import AgentSession
from livekit.plugins import openai

from speko_gateway.livekit import STT, TTS

session = AgentSession(
    stt=STT(
        language="en",             # default
        provider="auto",           # default. Set it when several BYOK STT keys exist
        model="auto",              # default: the provider's catalog default
        credential_source="auto",  # default
        sample_rate=16_000,        # default
    ),
    llm=openai.LLM(model="gpt-4.1-mini"),  # any LiveKit LLM plugin
    tts=TTS(
        provider="auto",           # default
        model="auto",              # default
        voice="",                  # default: the configured or catalog voice
        language="en",             # default
        sample_rate=24_000,        # default
        credential_source="auto",  # default
    ),
)
```

### STT options

Native STT drops late audio frames after its input ends. On normal end of input, queued audio drains.
A local input failure, such as a full backlog or an invalid input timeline, can end recognition with
queued audio still pending.

```python
stt = STT(
    provider="deepgram",             # pin provider and model when an option is required
    model="nova-3",                  # Deepgram's default, Flux, has no diarization
    diarization=True,                # speaker labels
    keywords=["Speko", "Casey"],     # vocabulary biasing
    provider_options={               # the vendor's own settings
        "deepgram": {"numerals": True, "endpointing": 1200},
        "elevenlabs": {"vad_silence_threshold_secs": 0.7},
    },
)
```

- `diarization`, `keywords` and `noise_reduction` fail closed. A session
  routed to a provider that cannot honor one is refused at create with
  `stt_option_unsupported` and the option named. Deepgram, for example, has
  no `noise_reduction`.
- With `provider="auto"`, routing may pick a provider that refuses the
  option. Pin the provider when an option is a requirement.
- A setting under `provider_options` that the provider's model does not
  allow is refused by name. Settings for a provider the session does not
  reach are ignored.
- Speaker labels arrive on finals as LiveKit `speaker_id`.

ElevenLabs has two realtime Scribe models. `scribe_v2_realtime` is the
default. `model="scribe_v3_live"` adds `diarization=True` and the provider
options `turn_prediction` and `multilang_mode`, which other Scribe models
refuse. With diarization, a final waits up to 0.8 s after its commit for the
speaker labels and is delivered without them when they do not arrive.

### Agent text: Soniox

Soniox `stt-rt-v6` can also hear what the agent says, as context for the
caller's reply: short answers, names and numbers the agent just read out.
Ask for it on the STT and pass its text output to RoomIO:

```python
from livekit.agents import AgentSession, room_io

stt = STT(provider="soniox", model="stt-rt-v6", agent_text=True)
session = AgentSession(stt=stt, llm=..., tts=TTS())
await session.start(
    agent,
    room=ctx.room,
    room_options=room_io.RoomOptions(
        text_output=room_io.TextOutputOptions(next_in_chain=stt.agent_text_output()),
    ),
)
```

- RoomIO's transcript synchronizer releases each word as its audio plays and
  stops at an interruption, so Soniox receives what the caller heard. Each
  agent turn ends at its last played word. Keep `sync_transcription` on
  (the default). Without it, text goes out as the LLM writes it, including
  words that an interruption cut.
- `agent_text_output(next_in_chain)` forwards everything to the output you
  pass, unchanged. The copy sent to Soniox leaves out what the TTS reads
  but does not say: tags such as `<break time="1s"/>`, short bracketed
  cues of words only, such as `[laughs]`, and the URL of a Markdown link,
  whose text stays. `[1234]` is spoken and stays.
- Call `agent_text_output()` in the job entrypoint. The text then reaches
  only streams that job opens. Within a job every open stream of the `STT`
  receives it, so use one `STT` per `AgentSession`. A second
  `agent_text_output()` call raises.
- The Gateway refuses the session at create with `stt_option_unsupported`
  when the route is not Soniox `stt-rt-v6` or goes through the Speko relay.
  `RelaySpeechClient` refuses `agent_text` in the constructor.
- A failure to send agent text is logged and leaves transcription running.
- With managed credentials the Gateway sends at most 25 characters of
  agent text per authorized second of the session and drops the rest.

### TTS options and standby sessions

`TTS(provider_options=...)` passes a vendor's synthesis settings, for example
`{"cartesia": {"normalization": "en-IN"}}` or
`{"elevenlabs": {"stability": 0.4, "similarity_boost": 0.8, "style": 0.2}}`.
`update_options(language=..., voice=..., provider_options=...)` changes them
for the next reply. A setting the routed model cannot honor is refused before
the session opens.

`TTS(speed=..., instructions=...)` are provider-neutral and need a concrete
`provider` and `model`. `speed` is a multiple of the normal rate (1.1 is 10%
faster); `instructions` say how to speak. Each becomes the routed provider's
own setting, from the Gateway's table (`providers/ttsoptions` `Neutral`):

| Provider | `speed` | `instructions` |
| --- | --- | --- |
| Cartesia | `speed`, 0.6 to 1.5, sonic-3 and newer | none |
| ElevenLabs | `speed`, 0.7 to 1.2, not on eleven_v3 or eleven_v4 | none |
| Fish Audio | `speed`, 0.5 to 2 | none |
| MiniMax | `speed`, 0.5 to 2 on T2A WebSocket models | none |
| OpenAI | `speed`, 0.25 to 4 | `instructions`, not on tts-1 or tts-1-hd |
| Palabra | `speed`, 0.5 to 2 | none |
| Smallest | `speed`, 0.5 to 2 | none |
| Gemini | none | `instructions`: the 3.8 models take them as the speech style, the preview as a prefix |

A speed outside the range, zero or below included, becomes the nearest the
provider takes; only a speed that is not a finite number is an error. A
provider or model that takes neither keeps its normal voice; the session is
never refused for them. Explicit `provider_options` win key by key, matched
the way the local Gateway folds names (case and surrounding spaces); the hosted
relay takes only lower-case names with no surrounding spaces. The hosted relay
does not admit `instructions` yet.
`neutral_provider_options(provider, model, speed=..., instructions=...)`
returns the same mapping for a request built by hand, such as a
`RelayTTSClient.synthesize` request's `options.provider_options`.

With the local Gateway, `TTS` keeps one Gateway session open in standby so a
reply's first text does not wait for a session to open.

| Parameter | Default | Meaning |
| --- | --- | --- |
| `standby_sessions` | `1` with `GatewayClient`, `0` with `RelaySpeechClient` | Sessions kept open ahead of the next reply. `0` opens each session at the reply's first text. With `RelaySpeechClient`, `0` keeps one stream for all replies (below); more than `0` opens a stream per reply |
| `max_input_characters` | `10000` | Characters one session is admitted for, about ten minutes of speech. With a session per reply, the Gateway refuses text past it and the reply fails. With one stream for all replies, the stream closes between utterances before it would pass the limit and the reply goes on a new one, so a reply is not cut at it |

- LiveKit calls `prewarm()` when the agent starts, which opens the standby.
  Each reply opens the next one.
- A standby that no reply takes within 3 minutes closes. `update_options`
  replaces a standby that has the old settings.
- LiveKit does not close the `TTS` when the session ends. Call `aclose()` to
  close the standby sooner.
- Each open session counts toward your organization's concurrent-session
  limit and the provider's connection limits: one between replies, two
  during a reply.
- With managed credentials, Speko reserves credit for each open session's
  `max_input_characters`, so a standby holds a second reservation. Lower
  `max_input_characters` to reserve less.

### One TTS stream per call on the native relay

With `RelaySpeechClient` and no `standby_sessions`, `TTS` opens one admitted
relay stream at the first reply's text and sends each later reply as more
utterances on it (`input.commit` per utterance). The relay renews the
stream's lease itself.

- On successful session LLM streams with a request ID and
  `Speko-Reply-Concurrency: 1`, `RelayLLMClient` calls
  `_on_single_reply_lane()` before the first event. A worker can use
  this response-local hint to finish generation before requesting a verdict
  and finish reviews before starting speech. The SDK never grants a place.
- On a TTS WebSocket, only the boolean `prepare_recognition: true` in
  `session.ready` reaches session metadata. A worker with a scripted greeting
  can use it to schedule a separate reserved Nova lookup once it commits
  greeting text. It grants no STT operation. Other streams ignore it.
- On a relay session with `release_after_reply: true`, synthesis shares
  a place with generation and evaluation. The SDK closes the stream when
  the reply releases it, after all its utterances. A barge-in still cancels
  the current utterance. A replacement waits for actual speech text.
  The next open joins the terminal drain. The router enforces the shared
  limit even for clients that ignore the hint.
- Other streams are reused while the options are unchanged. A change through
  `update_options` closes it and the next reply opens a new one.
- A stream that the relay or the provider ended, or that failed while idle,
  is dropped and the next reply opens a new one. A reply that meets a failure
  fails; its text is never sent again.
- A stream idle for 15 seconds closes, before the relay's 30-second
  inactivity timeout would end it as a failed request. The next reply
  reopens it, so a reply that comes within 15 seconds of the previous one
  skips the open and a later one opens a new stream as before.
- Before a reply would pass `max_input_characters` on one stream, the stream
  closes between utterances and the reply continues on a new one.
- When the caller interrupts a reply, the stream closes: the utterance is
  cancelled (`input.cancel`), then `session.close` ends the stream so its
  usage is reported. The next reply opens a new stream. The relay does not
  say when a provider has finished cancelling, so only uninterrupted replies
  share a stream.
- For a replacement reply, call `TTS.prepare_replacement(current, owner=token)`
  and create its stream inside `with bind_tts_reply(token):` from
  `speko_gateway.livekit`. Use a new object per reply and pass that same
  object to both calls. Preparation requires a non-null token. Unrelated
  speech can create streams without a binding.
- Preparation can start while the previous reply is still releasing
  its stream. It waits for release and opens a replacement only if that
  reply was interrupted and its stream has closed. During cleanup, the newest
  eligible reply replaces any pending request. Once admission starts it stays
  with that reply. The SDK checks the owner's predicate and settings before
  and after admission and sends no text.
  An unused stream retains the same 15-second idle limit.
- For an adopted model reply with independent speech capacity, use
  `TTS.prepare_reply(current, owner=token)` with the same owner binding.
  It can prepare the first stream before the speech guards release text.
  It can also request a separate admission while a single stream drains
  its final report. An interrupted stream must have sent `input.cancel`
  then `session.close`. An idle stream with unchanged settings must have
  sent `session.close` without a reply attached. A waiting preparation
  rechecks eligibility as soon as those controls are sent. The old reader has no
  output sink. Its grant and usage report remain separate. The model needs
  its own grant or a funded call covering both routes. Paired streams and ordinary opens
  still wait for closure. Duplicate in-flight requests for the same
  owner do not repeat the admission.
- Only the preparing reply receives a failed open. Another reply can speak
  while the first is still current without consuming that failure. An
  explicit `concurrency_exhausted` refusal without a request ID allows
  the normal open on first text. An uncertain opening is never retried.
- A stream holds its TTS slot until it closes. Ordinary replacements wait
  for that slot after interruption, an idle close, an option change or
  rotation at the character limit. Only the separate admission requested
  by `prepare_reply` can overlap a cancelled stream's terminal report.
- Whitespace alone is sent only with the text that follows it. A reply's
  trailing whitespace is not sent.
- A closing stream waits up to 2 seconds in all for the relay's terminal
  frame, so a slow close ends before an agent worker's own 5-second
  teardown bound. A close that times out drops the connection, loses the
  stream's usage receipt and logs a warning.
- Replies share the stream one at a time. A reply waits for the previous one
  to let go.
- `aclose()` ends the stream with `session.close`. Until then the stream is
  open and holds the organization's TTS slot and its reservation. The
  terminal receipt for the call's speech arrives when the stream closes.

### LiveKit versions

- The classes support `livekit-agents` 1.4.5 and later.
- Before 1.6.5 there is no keyterm capability flag. `STT(keywords=...)` still
  sends the keywords to the provider.
- From 1.8.9, `STT(provider="soniox")` and `STT(provider="omi")` let LiveKit
  flush the stream when the user stops speaking. The Gateway sends the
  provider's `finalize`, so the final transcript arrives sooner than the
  provider's own endpointer would send it. Other providers and
  `provider="auto"` wait for the provider's endpointer.
- This package depends on `httpx` because `livekit-agents` before 1.6.10
  imports it without declaring it.

## Speko LLM

With a Speko API key the LLM can come from Speko too. `LLM()` talks HTTPS to
the Speko Router, not to the local socket, so the conversation history
travels through the Router.

```python
from speko_gateway.livekit import LLM, STT, TTS

session = AgentSession(
    stt=STT(),
    llm=LLM(
        provider="auto",          # default. Set provider and model together to pin
        model="auto",             # default. GET router.speko.dev/v1/models lists models
        objective="balanced",     # default, or "quality", "latency", "cost"
        max_output_tokens=8_192,  # default
        reasoning_effort=None,    # default, or "none" ... "xhigh"
        frequency_penalty=None,   # default, or -2 to 2
        presence_penalty=None,    # default, or -2 to 2
        repetition_penalty=None,  # default, or greater than 0 and at most 2
    ),
    tts=TTS(),
)
```

Function tools are supported. Image and audio content is skipped: only text
is forwarded.

Custom speech pipelines can opt in with `LLM.chat(speech_boundaries=True)`.
A `SpeechBoundary` chunk carries no text, tool or usage. It marks the end of
the first assistant message when its content exactly matches the uninterrupted
text deltas, totals at most 240 characters and ends in `.`, `!` or `?`.
Known abbreviations get no marker. Apply your normal speech filters and keep
reading the stream for later items, errors and terminal usage.

| `reasoning_effort` | Meaning |
| --- | --- |
| `None` | No field is sent. The provider default applies |
| `"none"` | Reasoning off |
| `"minimal"` | The least reasoning the routed model allows |
| `"low"`, `"medium"`, `"high"`, `"xhigh"` | More reasoning |

- Any other value raises `ValueError` when the LLM is built.
- While reasoning is on (any value but `"none"`), the Router refuses
  `temperature` and `top_p`.
- `"none"` is accepted on models that cannot reason, except on older
  Routers, which refuse it there (for example on `gpt-4.1`).
- Four models always reason and refuse `"none"`. Their floor is `"minimal"`:
  Inception `mercury-voice`, `gpt-oss-120b` on Cerebras and on Together, and
  Together `zai-org/GLM-5.3-Flash`.
- Every other value needs a model that can reason. A pinned model that
  cannot is refused with `capability_unsupported`, and auto routing
  considers only models that can.

The three penalties guard against a model that repeats one phrase until
`max_output_tokens`.

| Parameter | Range | Neutral |
| --- | --- | --- |
| `frequency_penalty` | -2 to 2 | 0 |
| `presence_penalty` | -2 to 2 | 0 |
| `repetition_penalty` | greater than 0, at most 2 | 1 |

- A value out of range raises `ValueError`. `None` sends no field.
- The Router applies a non-neutral penalty only on Together and Baseten.
  Auto routing then keeps the request on those models, and a model pinned
  elsewhere is refused with `capability_unsupported`.
- Older Routers ignore all three.

## Pipecat

```python
from speko_gateway.pipecat import SpekoSTTService, SpekoTTSService

stt = SpekoSTTService(provider="auto", model="auto", language="en")
tts = SpekoTTSService(provider="auto", model="auto", language="en")

pipeline = Pipeline(
    [
        transport.input(),
        stt,
        user_aggregator,
        llm,
        tts,
        transport.output(),
        assistant_aggregator,
    ]
)
```

Keep a Pipecat VAD in the pipeline: `VADUserStoppedSpeakingFrame` commits the
current STT utterance. The image setup, `SpekoLLMService` and all options are
in the
[Pipecat guide](https://github.com/SpekoAI/gateway/blob/main/docs/PIPECAT.md).

## Direct client

`GatewayClient` opens Gateway sessions without a framework. This example
writes synthesized speech to a file as 24 kHz mono 16-bit PCM:

```python
import asyncio

from speko_gateway import GatewayClient
from speko_gateway.client import SessionConfig


async def main() -> None:
    client = GatewayClient.from_env()
    session = await client.open(
        SessionConfig(
            kind="tts",
            execution={
                "provider_route": "provider_direct",
                "credential_source": "byok",
                "relay_policy": "forbidden",
            },
            request={
                "provider": "deepgram",
                "language": "en",
                "max_input_characters": 1000,
            },
            media={"encoding": "pcm_s16le", "sample_rate_hz": 24000, "channels": 1},
        )
    )
    await session.append_text("Hello from Speko Gateway.")
    await session.commit_text()
    with open("hello.pcm", "wb") as out:
        async for event in session.events():
            if event.audio:
                out.write(event.audio)
            elif event.type in ("audio.done", "error"):
                break
    await session.aclose()
    await client.aclose()


asyncio.run(main())
```

A session also has `send_audio`, `commit_audio`, `cancel` and `finish`. The
request and event shapes are in the
[protocol document](https://github.com/SpekoAI/gateway/blob/main/docs/PROTOCOL.md).
`client.wait_until_ready()` waits for a Gateway that is still starting.

## Conversation profiler

`ConversationProbe` ties the STT, LLM, TTS and playback of each turn into one
latency trace. It sends timing markers only, never content, and never raises
into the agent. `SPEKO_TELEMETRY_DISABLED=true` on the Gateway suppresses it.

```python
from speko_gateway.probe import ConversationProbe

session = AgentSession(stt=STT(), llm=LLM(), tts=TTS())
probe = ConversationProbe(session)
probe.start()                  # before session.start()

await session.start(...)
...
await probe.aclose()           # during shutdown
```

The marker list is in the
[trust document](https://github.com/SpekoAI/gateway/blob/main/docs/TRUST.md#conversation-turn-markers).

## Speko Router clients

These clients talk to the Speko Router, either at its HTTPS origin or through
a Gateway running in native relay mode (`speko-gateway native`). Speko's own
managed agents use them. Each client carries its own Speko credential.

### Speech: `RelaySpeechClient`

`RelaySpeechClient` streams STT and TTS for one session. It takes the
session's credential, its session ID and the Router origin explicitly. It
never reads `SPEKO_API_KEY` and never shares prefetched plans.

```python
from speko_gateway import RelaySpeechClient
from speko_gateway.livekit import STT, TTS

speech = RelaySpeechClient(
    api_key=model_key,            # starts with sk_speko_
    session_id=spec.session_id,
    base_url=relay_origin,
)
stt = STT(speech, provider=stt_provider, model=stt_model,
          language=stt_language, credential_source="managed", turn_vad=local_vad)
tts = TTS(speech, provider=tts_provider, model=tts_model, voice="",
          language=tts_language, credential_source="managed")
stt.bind_session(session)         # before AgentSession.start()
```

An agent that owns a dedicated relay transport can call
`await speech.open_reserved_nova(config)` to use an existing managed Nova-3
reservation. This requires mono 16 kHz signed PCM and local turn detection.
Omit STT options or supply only `provider_options.deepgram.smart_format` set
to the boolean `true`. The client preserves that setting in the configure
frame. Other options fail before dialing. The call never requests new
capacity or reconnects. Only an explicit first refusal bound to this open's
key returns `None`. In that case the owner can wait for speech and use
ordinary admission with the same options. Treat any
exception as potentially dispatched, including a refusal from an older relay.
Do not retry it as a new request. Check the live claim, lease and funded
duration before sending any audio. Close a returned session with `aclose()`
even if the caller stays silent.

For the native sidecar, pass `socket_path` and `local_auth_token` instead of
`base_url`. `RelayLLMClient` takes the same parameters:

```python
from speko_gateway import RelayLLMClient, RelaySpeechClient

connection = dict(
    api_key=model_key,
    session_id=spec.session_id,
    socket_path="/run/speko/runtime.sock",
    local_auth_token=socket_token,
)
speech = RelaySpeechClient(**connection)
llm_client = RelayLLMClient(**connection)
```

What to supply:

- A concrete `provider` and `model`. For TTS, Palabra names its fixed model
  `"auto"`. Other uses of `"auto"` are refused.
- `credential_source="managed"`.
- `voice=""` for TTS when Speko has configured the session's voice.
- A session ID of 1 to 200 characters: a letter or digit, then letters,
  digits or `._:-`. It is sent unchanged.
- `turn_vad` for LiveKit STT: the worker's local LiveKit VAD, such as
  Silero. Without it the constructor raises `ValueError`. A VAD that reports
  probabilities must expose its `activation_threshold`.
- `stt.bind_session(session)` before the session starts.
  A private screening session can supply `complete_turn` for a local detector.
  Use unfiltered terminal-drained requests with `session_stream=False`,
  local turn taking and preemptive replies disabled. Disable server turn
  detection on the model before binding. Session and agent models are
  checked before the activity starts. The private activity keeps automatic
  replies disabled through STT teardown, including delayed finals. The framework
  commits without an automatic reply. The callback receives the
  committed canonical transcript after the native stream has consumed the
  finals and analyzed audio through the commit attempt. Provider endpoint
  events alone supply no callback.

  `bind_agent(agent)` finds the session when the first stream starts. Code
  that reads the stream itself uses `stream(manual_turns=True)`.
  `recognize()` on a complete buffer needs no binding.
- `await client.prepare_connection()` on `RelayLLMClient`,
  `RelaySpeechClient` or `RelayEvaluationClient` can prepare an idle connection to the configured
  HTTPS relay. It uses the client's own pool and normal certificate checks.
  It sends no HTTP, WebSocket upgrade, credentials or content. It grants no permission to run a
  model. Preparation times out after two seconds. A miss returns `False`
  and leaves the normal request path available. The owner can cancel it.
  If the first request arrives 3.5 seconds or more after preparation
  started, the pool discards the unused socket before writing. Warming
  it again cannot extend the relay's five-second first-header window.
  A connection that has served a request uses ordinary HTTP keepalive.
- `RelayLLMClient.stream_response(request)` sends a fresh UUID as its
  `Idempotency-Key`. Pass `idempotency_key=` when the key carries meaning to
  the relay's cell, such as a model recovery probe's. The key is 1 to 256
  visible ASCII characters, which the relay and the native Gateway socket
  both take; any other is `ValueError` before anything is sent.
- `RelayError.http_status` carries the HTTP status when the relay rejected
  the HTTP request. In-band stream errors and transport failures leave it unset.
  On an LLM stream's HTTP 401 or 429, the SDK preserves the response's
  `Speko-Request-ID` when the error body omits the id.
  For HTTP 429, `RelayError.retry_after_seconds` carries the router's integer
  `Retry-After` delay in seconds. The SDK makes no retry.
  Limits. The redirect guard can reject before the SDK captures the status.
  An ordinary LLM rejection with undecodable text can surface a decoding error.

Commit answers (STT):

- When the relay's `session.ready` has `commit_ids: true`, each
  `commit_audio()` sends `input.commit` with its own `commit_id`.
- With local turn detection on a mono PCM Deepgram Nova-3 stream,
  `RelaySpeechClient.open(..., auto_reconnect=False, nova_commit_coverage=True)`
  uses the `voice-nova-v1:` commit ID prefix. A supporting relay can return
  a stable prefix as an interim final and acknowledge the commit later.
  Accumulate these parts until the matching acknowledgement. A relay that
  only echoes the ID keeps its usual timing. Without ID support the client
  sends no ID. This option does not change configuration or replay audio.
- Deploy relay support for `voice-nova-q128-v1:` before enabling
  `nova_quiet_coverage=True` on the worker. The option defaults to false
  and requires `nova_commit_coverage=True`. Use `commit_quiet_audio()` only
  for an early flush after at least 128 ms of VAD silence in the STT input.
  It sends the quiet prefix with the same per-session counter. Ordinary
  `commit_audio()` keeps `voice-nova-v1:`. An older relay can echo the new ID
  without applying the coverage checks.
  A supporting relay can answer early when a speech endpoint has contiguous
  coverage into the last 96 ms of quiet and no outstanding words.
- Deploy support for `voice-nova-timed-v1:` and
  `voice-nova-timed-q128-v1:` before the parallel LiveKit reader. Only
  its positioned 16 kHz stream opts in from the first commit. The same
  counter covers both forms. Commit snapshots share the PCM writer lock.
  Each boundary advances by whole milliseconds after the prior answer.
  Otherwise the socket falls back to the ordinary prefixes. A delayed
  aligned final has no acknowledgement ID. The reader assigns its words
  to the original interval and keeps corrections out of the next turn.
- The `transcript.final` that answers a commit carries that id in
  `event.data["commit_id"]`. A final the provider sent on its own carries
  none, and an id the session did not send is removed.
- A plain session logs `relay speech final N ms after commit` at the answer
  and `relay speech closed N ms after commit` at the terminal frame. Neither
  line contains transcript text.

Stream continuation (STT):

- `RelaySpeechClient.open`, the LiveKit `STT` and the Pipecat
  `SpekoSTTService` take `auto_reconnect`. It covers live STT on
  `pcm_s16le`, LiveKit `recognize()` included. TTS and other encodings open
  a plain session.
- Not passed (the default): a dropped stream continues only when it is exact,
  that is, a final has carried `covered_ms` before the drop (Deepgram Listen
  on mono PCM, or Soniox on mono PCM without Soniox's own translation). Otherwise the drop fails the stream with its original
  error, as with `auto_reconnect=False`. The continuation ask still goes out
  in `session.configure`, so the relay sends `covered_ms`.
- `auto_reconnect=True` continues every stream, with the limits below for
  streams without `covered_ms`.
- When the socket drops, the client opens a new session that continues the
  old one. It replays the buffered audio (about 15 s) from the last point the
  transcript is known to cover and drops the words it already delivered at
  the seam. Times stay on one timeline.
- The stream emits `session.reconnecting`, then `session.continued` (or
  `session.restarted` when the server does not confirm continuation).
  `session.gap` `{from_ms, to_ms}` marks audio whose transcript cannot be
  trusted: the seam could not be proven, or the audio fell out of the buffer.
  `on_continuation` receives these events.
- Replayed audio is billed again, as audio of the new session.
- Exact seam points (`covered_ms`) come only from Deepgram Listen on mono
  PCM and from Soniox on mono PCM without Soniox's own translation. In such a stream only `covered_ms` moves the replay point; a final
  without it (an empty commit answer included) never does.
- With `auto_reconnect=True` and other providers the replay starts at the
  end of the last timed final, or, for finals without times, about 5 s back,
  with repeated words dropped by matching. `exact` on `session.continued`
  is false then. Known limits there: when finals carry no times, the replay
  point is a guess (5 s before the last final arrived), and a final that
  arrives more than 5 s late can lose speech without a `session.gap`. Empty
  commit answers and out-of-order finals (OpenAI) can move the replay point
  or merge turns across a replay.
- A drop on an idle stream does not open a new session until audio arrives.
  A stream gives up after 3 attempts or 30 s without a session.
- `auto_reconnect=False` keeps a plain session: a drop fails the stream.
- A refused first open raises the relay's own error (status, code,
  request_id), the same as with `auto_reconnect=False`.
- The setting changes the `session.configure` bytes, and the relay ties an
  `idempotency_key` to those bytes. An open that passes its own
  `idempotency_key` and no `auto_reconnect` argument keeps the old default
  (a plain session), so a retry of an open sent before the upgrade matches.
  Pass `auto_reconnect=True` with a key to continue. A retry with the other
  setting gets `idempotency_conflict`: keep the original key and setting. A
  new key is a new request: it starts new billable work and does not resume
  the old one. The LiveKit and Pipecat classes pass no key, so they send the
  continuation ask and continue exact streams by default.

How a relay speech stream closes:

This covers a plain relay STT or TTS session, which is what an agent worker
opens (`auto_reconnect=False`). A continuing STT stream (`auto_reconnect`)
still closes its socket at once, as before.

- `aclose()` ends the stream cleanly. Unless `finish()` already sent
  `session.close`, it sends it, keeps reading what still arrives (a
  trailing final, `speech.ended`, audio) and drops it, and closes the
  socket once the relay sends `session.closed`, an error frame or a normal
  close (1000). The edge settles a report-billed stream from its connector's
  report, and a socket closed before that report loses it.
- The wait is bounded by `RelaySpeechClient(close_timeout=3.5)`, one
  deadline over the send and the read. Past it the socket is closed anyway
  and the stream's receipt may stay pending. The socket close itself is
  bounded at 1 s, so one stream's close takes at most 3.5 + 1 = 4.5 s,
  inside an agent worker's 5 s call teardown.
- A running `events()` reader drops what arrives after the close (it
  never yields a trailing final).
- A closer that is cancelled still closes the socket, and the outcome is
  `abandoned`. So is a connection that drops (1006) before the terminal
  frame.
- After `finish()`, `aclose()` never sends a second `session.close`. If
  the terminal frame has not been read yet (a hang-up cancelled the reader
  that was waiting for it), it reads to it within the same bound.
- `abandon()` closes the socket at once with no `session.close`, for a
  stream this client no longer owns (a takeover's seal). It cuts short a
  clean close already under way. `cancel()` on STT abandons too. The
  LiveKit native TTS stream abandons once its own 2 s close grace is spent,
  so its teardown never stacks a second clean close on the grace.
- Each close logs one line on the `speko_gateway.close` logger, with
  `provider`, `kind`, `close_wait_ms` and `outcome` (`closed` or
  `abandoned`).
- Closing or cancelling the `events()` iterator before the terminal frame
  no longer closes the session: call `aclose()` or `abandon()`, for example
  in an outer `try/finally` around the reader.
- Do not call `aclose()` from inside the stream's own `events()` loop.
  Stop the reader first, as the LiveKit native STT stream does: it cancels
  its receiver before it closes the relay stream
  (`_livekit_native_stt.py`, pinned by a test).

How LiveKit STT behaves:

- The LiveKit stream stays open across turns. Each VAD turn is its own
  Router request.
- At the end of a VAD turn the stream sends `input.commit`, then
  `session.close`.
- Final transcript segments and `END_OF_SPEECH` are emitted when the
  request's terminal frame (`session.closed` with its final usage) arrives.
- The commit's answer does not end the turn. The Router lets any provider
  final that is not interim answer a commit, and another final for the same
  audio can follow it.
- The request's connection then closes in the background. The next turn's
  request opens only after that close. `START_OF_SPEECH` is emitted without
  waiting.
- A connection close that fails or times out after its turn was emitted is
  logged and does not fail the stream.
- Closing the stream while a request's connection is still closing drops
  that connection.
- `speaker_id` values are valid within one request only. The vendor's label
  is in `provider_speaker_id`. The same vendor label in a later request is
  not the same person.

Session mode (`STT(session_stream=True)`, native relay STT, streaming):

- One Router request for the stream's life instead of one per VAD turn. It
  opens at the first speech, and every frame after that goes to the provider,
  silence included, so the provider's own endpointer and speaker labels see
  the whole call. `recognize()` keeps one request per buffer.
- Normally at a VAD end of speech the stream sends `input.commit` and waits for the
  final that answers it (`commit_id`); that commit's finals, with any the
  provider sent on its own since the last turn, form the turn, then
  `END_OF_SPEECH`. The request stays open. The relay must echo commit ids
  (`session.ready` `commit_ids: true`); the Speko Router always does.
- An owner of an opted-in Nova session can expose `nova_flush_overlap=True`
  on its stream wrapper. On the mono local probability VAD with a 250 ms
  end threshold and correlated commits, the stream can send an
  `input.commit` after 128 ms of captured silence. It holds the answer
  until the normal end. If speech resumes, the answer stays in the same
  filtered turn. The next commit covers the remaining speech and waits
  for that first answer before sending. Once the parallel reader has
  retained a single intact, timed quiet result on the original clock,
  it can also send the ordinary follow-up after another 128 ms of
  continuous unpadded quiet. It never waits for the first answer just
  to take this opportunity. If the caller resumes a second time, both
  results stay in the same turn and the next commit waits for the
  normal endpoint. No frame is resent. Close still
  flushes any remaining input. A missing answer or endpoint fails within
  the connection timeout once the other arrives.
  On the parallel timed path, once the original detector confirms that
  endpoint, the writer keeps sending classified quiet windows while the
  final is outstanding. It suspends sending ahead of detection. A possible
  new onset waits for the previous publication before either capture
  position advances. A resumed prefix still waits for its own answer
  before the next commit. Normal input closure drains the pending reply.
  Input can queue up while an answer is outstanding. Before releasing
  another classified frame, the detector waits up to the connection
  timeout for space in the 64-frame sender. It preserves frame order
  and the separate capture backlog limit. A stopped writer fails the wait.
- On sessions with `nova_quiet_coverage=True`, the owner can forward
  `commit_quiet_audio()` to mark that early flush. LiveKit requires 128 ms
  of consecutive quiet from unpadded inference windows. Where LiveKit
  identifies synthetic flush audio or a break in the source timeline,
  the entire quiet suffix must fit one continuous non-synthetic interval.
  On pipelines that provide only PCM, the SDK cannot distinguish silence
  substituted upstream from silence captured at the microphone. A wrapper
  without that method, a padded or known synthetic tail, a resumed turn's
  follow-up and the closing flush all use the ordinary commit. The marker
  adds no audio or request.
- `speaker_id` keeps one scope for the whole request, so the same vendor
  label is the same person across turns.
- Needs `auto_reconnect=False`: a dropped request is not replayed, and the
  stream fails as a per-turn request does.
- The stream's close sends a last `input.commit` and `session.close`; when
  nothing was heard since the last turn, no turn is formed.
- The connection is billed for every second it is open, not only speech.
- With quiet coverage on mono 16 kHz PCM16, the SDK counts successful audio
  writes under the commit lock. The owner preserves this physical clock
  across socket changes. A confirmed local endpoint seals that interval,
  including a regular commit after resumed speech. One reader can collect
  additional finals during the existing VAD wait. It never extends the wait.
  The reader reports ambiguous turn ownership as `Nova turn rejected` with
  a fixed reason. For interval failures it includes proof flags and relative
  window offsets capped at ten seconds. It omits speech, identifiers and
  error details.
  A split needs ordered, non-overlapping word times inside the sent audio
  and an exact match to the canonical text. A whole new result can also
  carry an unambiguous enclosing interval. When formatting changes the
  words, one exact segment must contain all their ordered timestamps.
  Missing or contradictory word bounds cannot authorize a whole segment.
  A retained unaligned prefix cannot extend beyond the seal even when
  a later acknowledgement has no words.
  With no words supplied, two
  consecutive confirmed quiet commits on the same socket may have adjacent
  single-segment results that meet just before the first seal. Both segments
  must match their complete text. The new one must extend past the seal.
  The overlap needs bit-exact zero PCM in the preceding 128 ms of unpadded
  input. A timed quiet commit can also prove an overlap of up to 250 ms
  on the original stream if the detector independently checks the same
  zeros in continuous, unpadded capture as the writer saw on the wire.
  This never advances the endpoint or changes the relay's 96 ms early-answer limit.
  A single intact result can also end up to 128 ms beyond its quiet commit
  on the original parallel stream. The detector must confirm the end and
  the complete excess must be zero PCM on both the written and classified
  timeline. The quiet suffix and excess must be continuous, unpadded source
  audio. The seal stays at the commit. This never splits a segment.
  After a pause, the ordinary timed follow-up can supply the same proof
  locally. It needs at least 128 ms of unpadded quiet at the confirmed
  endpoint. The detector and writer must both prove the entire overlap,
  up to the full 250 ms endpoint. Each retained provisional segment
  must meet its successor exactly within its own 128 ms quiet window.
  The first provisional commit uses the timed quiet prefix. At most
  one more uses the ordinary timed prefix. These parts form a single
  turn. Only the commit confirmed at the endpoint seals it. All segments
  need consecutive IDs on the same clock. The first segment of the next
  turn must be a confirmed quiet commit.
  A word crossing a sealed boundary
  fails the stream. Late words for a published interval go to the owner's
  `correct_nova` callback with the original socket and commit. They cannot
  start another turn. Other providers retain wire order.
- A Scribe v3 Live session owner can supply `scribe_tail_guard` for a
  persistent request with local boundaries and commit IDs. A closing
  flush can repeat the last word of the committed turn. The SDK omits
  the repeated word only on an uninterrupted request with no new onset,
  a single matching word, and up to eight seconds of complete 16 kHz
  mono input with peak magnitude at most 32 PCM counts since the commit.
  This includes the last partial detector window. A new onset, any
  louder sample or a different word preserves the final.
  The closing commit, usage and terminal report are unchanged.
- An admitted Nova-3 owner can expose `drain_short_nova` to settle short
  web questions and interruptions. At the first local VAD endpoint of
  each fresh request, if the request contains at most four seconds of
  16 kHz mono input and has no pending or timed
  flush, the SDK sends `session.close` and waits for the final report.
  The next onset opens a separate request without replaying input.
  A drop still fails the stream. Longer turns retain their connection.
- An owner can offer a funded, ready stream through `prepared_nova` and
  `take_prepared_nova`. After a real quiet window the SDK may claim it
  before speech. A miss leaves the onset path in charge. On streams with
  `parallel_nova`, one bounded sender can write one full window ahead of
  local detection. It checks the detector saw the same PCM and drains before
  every commit. Queue overflow, a write failure or loss of ownership ends the
  attempt. Detector padding never goes to recognition.
- For the first three parallel Nova commits, `native stt Nova input`
  records how much audio follows the detector's speech boundary, the wall
  time between those frame arrivals at the SDK, the detector's wait after
  the last frame, queued audio, writer drain and commit write time.
  Audio durations can overlap elapsed times. Unknown, synthetic or evicted
  arrivals give no delivery measurement. This does not measure microphone
  capture, upstream transport, provider processing or the acoustic end
  of speech. No PCM, words, request or participant IDs enter this record.

The provider's own end of turn (`STT(session_stream=True, stt_turns=True)`):

- Asks the Router for `speech.ended` (`session.configure` `turn_events`).
  When `session.ready` grants it, the stream behaves as LiveKit's own Soniox
  and AssemblyAI plugins (`livekit-plugins-soniox` and
  `livekit-plugins-assemblyai` 1.8.8, `stt.py`) under LiveKit's
  `turn_detection="stt"`:
  - the provider's first words (an interim or a final) open
    `START_OF_SPEECH`, but only words `drop_final` keeps (see below);
  - `speech.ended` publishes the finals before it, then `END_OF_SPEECH` at
    the provider's `audio_end_ms`;
  - a provider end with no words and no open speech sends nothing.
- The local VAD only opens the request at the first speech. Its end of speech
  commits nothing, and its onset bounds nothing. The native commit gate lets
  the framework commit on the provider's `END_OF_SPEECH`, and canonical
  text is kept as in the default mode.
- `drop_final` is applied at `speech.ended`. Frames after it wait, as in
  the plugins' single receive loop. When every final is dropped, the open
  speech still ends.
- Words `drop_final` drops never open speech. Its user is an echo guard,
  so dropped words are the agent's own voice, not the caller's; opening
  speech on them would tell every reader of the caller's state that the
  caller is talking. An interim opens speech only when kept, and its answer
  is immediate. With `drop_final` set, a final's answer can come later,
  so a final opens speech when its turn is published at `speech.ended`
  with kept words, never on arrival. An echo dropped whole sends only an
  empty interim, with no `START_OF_SPEECH` and no `END_OF_SPEECH`.
- When the Router does not grant it for the route, turns end at the VAD as in
  session mode.
- Limit, as in the plugins: words that follow `END_OF_SPEECH` before the
  framework commits the turn merge into it.
- A provider turn is one `FINAL_TRANSCRIPT` with its canonical text. When
  attribution is available, `speaker_segments` carries the original spans
  with their scoped speaker IDs. A whole-turn `speaker_id` is present when
  one scoped speaker accounts for the turn. Separate provider finals within
  a turn are joined with a space, as in the other native modes.
- Limit: a mid-call STT change (the worker's `recover_stt`) closes the old
  stream at once (`aclose`). Finals it holds that no `speech.ended` has
  published are lost, and its open `START_OF_SPEECH` gets no
  `END_OF_SPEECH`, as when LiveKit's own plugin stream is closed. The new
  stream opens a new request at the next speech, and when its route is not
  granted, turns end at the VAD.
- Limit: when the route does not grant it, the first `START_OF_SPEECH`
  waits for `session.ready`.
- A `speech.ended` the Router did not grant fails the stream.
- Limit: inside LiveKit's single-model `FallbackAdapter`, a FINAL that an
  agent's `stt_node` still holds when the closed stream is garbage-collected
  is no longer checked against the provider's text.
- Limit, in every native mode: audio reaches the Router only after the local
  VAD has analysed it. A VAD that does not pad idle input can hold its last
  half window from the provider until more audio arrives.
- `received_ms` on `speech.ended` is the relay's measurement. Turns are
  timed from `audio_end_ms` only.
- The last part of each provider final carries the whole text as
  `canonical_text`.
- `stt.MultiSpeakerAdapter` and a single-model `stt.FallbackAdapter` may
  wrap the STT. A wrapper that rewrites or drops transcripts is refused
  before the request is admitted. Falling back to another model is the
  platform's decision, not the wrapper's.
- Custom audio processing that replaces a frame must keep its userdata and
  duration.
- On an opted-in Nova stream, stable prefixes marked `interim: true` and
  their correlated answer form one final for `drop_final`. The predicate
  receives each window's canonical words once, including when a silent
  tail produces an empty acknowledgement. An early flush waits for the
  local endpoint. If speech resumes, its remaining words join the same
  check. A prefix without its matching answer cannot cross a physical
  stream or close into a completed turn.
- `STT(drop_final=...)` (native relay STT, streaming) drops provider
  transcripts before the turn is formed (an echo guard, for example). It is
  called as `drop_final(text, final=True)` when each provider final arrives,
  so it reads its own state at that moment, and applied when the request
  ends: `True` drops the final, so it never reaches the turn, the framework
  or its commit. It may be async; an exception, no answer within 0.5 seconds
  of the final's arrival, or any other answer keeps the final. Called as
  `drop_final(text, final=False)` for each interim, it must answer at once
  (an awaitable answer keeps the interim); a dropped interim reaches the
  framework empty, so it cannot be promoted to a turn; once a final is
  known dropped, an interim still showing its words is cleared too.
  The 0.5 seconds count the predicate's synchronous part as well.
  Limit: an explicit `commit_user_turn()` whose transcript wait times out
  before a request's finals are decided adds the interim LiveKit still
  holds to the turn's text, as LiveKit does without `drop_final`: those
  words reach the turn even if their final is then dropped (after a caller
  turn still waiting to commit, they join that turn). Whether a reply
  follows is LiveKit's usual rule (none with `skip_reply=True`).
  Limit: after such an explicit commit adds an interim to a caller turn
  still waiting to commit, and that interim's request then has all its
  finals dropped, the turn can be accepted while LiveKit still holds the
  final of a request that continued it. That final then reaches the next
  turn instead.
  Limit: a request whose finals are all dropped still ends its speech for
  the framework (LiveKit's STT end of speech carries no time of its own).
  When a caller turn is still waiting to end, LiveKit measures that turn's
  end from the dropped speech instead: the agent answers the caller later,
  by about the dropped speech's length plus the time it took to end, and a
  caller who starts a new turn meanwhile waits for that one first. It runs
  on the event loop. A guard that reads its state at once and then waits
  (an echo guard's VAD grace, say) is a plain function that takes its
  snapshot and returns an awaitable for finals only: an `async def` starts
  later and answers interims with an awaitable, which keeps them. A node that withholds a final instead leaves the turn waiting for
  words that never come.
- A speech onset that stays unresolved for one second without new VAD output
  fails the stream.

When the `AgentSession` has its own VAD, wrap it so that it keeps processing
buffered audio:

```python
from livekit.agents import AgentSession, inference
from speko_gateway.livekit import DrainingVAD

session = AgentSession(
    stt=stt,
    llm=llm,
    tts=tts,
    vad=DrainingVAD(inference.VAD(model="silero"), flush_mode="reset"),
    turn_handling={
        "turn_detection": inference.TurnDetector(version="v1-mini"),
        "interruption": {"mode": "vad", "enabled": True},
    },
)
stt.bind_session(session)
```

`DrainingVAD` supports the Silero and local-inference VADs. Use
`flush_mode="reset"` for the session's own VAD and `flush_mode="segment"`
for a batch STT `StreamAdapter`, with a separate instance for each.

How LiveKit TTS sends text:

- Text goes out sentence by sentence. A sentence ends at `.` followed by
  whitespace, at `!` or `?`, at a CJK full stop, or at a line break. An
  explicit `flush()` and the end of input send whatever is left.
- A pause alone never completes a word or a number: `Ple` can still become
  `Please`, and `0.` can become `0.05`. Text that stops inside a word waits.
- A period after an abbreviation (`Dr.`, `St.`, `e.g.`) does not end a
  sentence. When whitespace follows and nothing more arrives for 300 ms,
  that text is sent, except a title on its own (`Dr. `, `Capt. `): it waits
  for the next word, a `flush()` or the end of input.
- One utterance holds at most 240 Unicode code points (not bytes, not
  grapheme clusters). Longer text is cut at whitespace. A single unit longer
  than that without whitespace is refused and not retried.
- Every character is sent as given.
- LiveKit's default Markdown transform can hold back a trailing delimiter.
  `AgentSession(..., tts_text_transforms=[])` passes plain text through at
  once.
- Each utterance waits for the previous one's `utterance.done`.

With Pipecat, `SpekoSTTService` and `SpekoTTSService` accept the same client.
Pipecat's own VAD commits turns, and the automatic provider fallback does not
apply.

At the end of the call, close both models and then `await speech.aclose()`.

### Realtime voice models

Speech-to-speech models run on LiveKit's own OpenAI, xAI or GPT-Live plugin.
`realtime_options` points the plugin at the same `RelaySpeechClient`:

```python
from livekit.plugins import openai  # or xai
from speko_gateway.livekit import realtime_options

llm = openai.realtime.RealtimeModel(model="gpt-realtime-2.1", **realtime_options(speech))
# or: openai.realtime.GPTLiveModel(**realtime_options(speech))
```

- This needs LiveKit Agents 1.8 or later with the matching plugin.
- Each connection is a separately admitted and metered Router session.
  Failed connections are not retried.
- The OpenAI realtime plugin replaces its connection every 20 minutes by
  default and replays the conversation into a new session. The xAI and
  GPT-Live plugins do not. Pass `max_session_duration` to change it.
- GPT-Live needs the native sidecar socket. Its plugin always dials
  `/live/sessions`, which only the sidecar maps to the Router's `/v1/live`.
  Its default `responses` delegation runs the backend model on the Router,
  which reserves and meters it with the session.
- Gemini Live is not covered. Google's SDK opens its own socket and cannot
  use the sidecar's Unix socket.

### One-shot speech: `RelayTTSClient`

`RelayTTSClient` sends one `POST /v1/tts/speech` and yields the audio bytes
as they arrive.

Pass `report_failures=True` to `synthesize` to receive a validated pre-audio
relay failure in `RelayError.code` and its correlated `request_id`.
Supported codes are `provider_error`, `provider_unavailable`,
`request_timeout` and `concurrency_exhausted`. A capacity refusal before
admission can have an empty ID. The client still makes one request.

A relay must expose its native pre-audio provider failure as a typed public
error with the request ID. Relays that return `500 relay_error` yield the
generic rejection. On Python 3.10 a timeout while reading the opt-in
error body can surface as `timeout`. The relay emits unique JSON members;
the SDK uses the last value for a duplicate member in a malformed error
envelope.


```python
from speko_gateway import RelayTTSClient

speech = RelayTTSClient(api_key=key, base_url=router_origin, session_id=session_id)
try:
    async for chunk in speech.synthesize(
        {
            "routing": {"mode": "explicit", "provider": provider, "model": model},
            "input": text,
            "language": language,
            "audio": {"encoding": "pcm_s16le", "sample_rate_hz": 24000, "channels": 1},
        },
        idempotency_key=original_request_id,
    ):
        await consume_audio(chunk)
finally:
    await speech.aclose()
```

| Limit | Value |
| --- | --- |
| Request body | 1 MiB |
| Audio | 64 MiB. Lower it with `max_audio_bytes` |
| `io_timeout` | 30 s of waiting for headers and audio. Time your code spends on a chunk does not count |
| `idempotency_key` | Required. Up to 256 UTF-8 bytes |

Pass `work_nonce` and `input_blinder` together as keyword arguments when the
request belongs to registered work. Do not put them in the request
dictionary.

### Evaluations: `RelayEvaluationClient`

```python
from speko_gateway import RelayEvaluationClient

client = RelayEvaluationClient.from_env(session_id="conversation-42")
result = await client.evaluate(
    state={"transcript": "Can I speak to someone?"},
    questions={
        "handoff": {
            "type": "noul",
            "instructions": "Is a human explicitly requested?",
        }
    },
    idempotency_key="conversation-42-turn-7",
)
await client.aclose()
```

`python examples/jev_voice_router.py --fake` runs a framework-independent
example against a local fake server. It reads final transcripts from standard
input, asks three questions in one batch, applies a 500 ms deadline, cancels
superseded turns and calls only allow-listed read-only handlers. Its
confidence thresholds are examples: tune them on your own traffic.

### Registered model requests

`RelayLLMClient.complete_registered_response` and
`stream_registered_response` send a model request that the Speko platform
has prepared and registered for one piece of work. Use the first for a
`stream:false` body and the second for a `stream:true` body.

| Argument | Meaning |
| --- | --- |
| `rendering` | The rendering name the platform gave |
| `request_body` | The exact request string, at most 262144 UTF-8 bytes. It is sent untouched |
| `work_nonce`, `input_blinder` | 64 lowercase hex characters each, from the platform |
| `idempotency_key` | The work's original key |
| `attempt_id` | Lowercase UUID. Required for the attempt renderings: `agent-graph/openai-responses/v2`, `agent-graph/anthropic-messages/v2`, `agent-graph-localize-say/openai-responses/v1`, `agent-graph-localize-say/anthropic-messages/v1`, `agent-graph-collect-ahead/openai-responses/v1`, `agent-graph-collect-ahead/anthropic-messages/v1`, and the chat-completions bodies `agent-graph/chat-completions/v1`, `agent-graph-localize-say/chat-completions/v1` and `agent-graph-collect-ahead/chat-completions/v1`. Refused for other renderings |

- Each call makes one `POST /v1/llm/responses` with
  `Speko-Client-Session-ID`. Invalid input is refused before any HTTP
  request.
- Responses and the cumulative stream are limited to 1 MiB. Duplicate JSON
  keys, non-finite numbers, invalid Unicode and non-object payloads are
  refused.
- The stream yields its success event only after a clean end of the HTTP
  response. An event after the terminal event, an unknown event, or bare CR
  line endings fail the stream.

`RelayEvaluationClient.evaluate_registered` sends a registered evaluation body
the same way, with one `POST /v1/evaluations`. It takes the same arguments.
Use `agent-graph-routing/typesafe-systemone/v1` for graph routing or
`agent-graph-phone/typesafe-systemone/v1` for a graph phone observation.
Both require `attempt_id`. The body must be a
JSON object with no `stream` field. The response is read under the same 1 MiB
and strict JSON rules and must carry `answers`. Redirects are not followed.
`RelayLLMClient` refuses that rendering.

## Rules

- `RelaySpeechClient`, `RelayTTSClient` and the registered-request methods
  never retry, follow redirects or fall back to another provider or
  transport. The one exception is STT stream continuation (`auto_reconnect`;
  by default only for streams with `covered_ms`), which opens a new session
  for the same provider and model after a drop. The same holds for `RelayLLMClient` on the native socket. A
  retry hint, a timeout or a transport error does not prove that the
  provider was not called.
- With `RelaySpeechClient`, the LiveKit classes turn off LiveKit's automatic
  retries for STT and TTS. After a failed native STT or Pipecat native TTS
  instance, build a new instance only once the platform has decided how to
  recover.
- A retry of registered work must reuse the original work, input and key.
  For the attempt renderings, do not reuse an attempt ID after cancellation, a
  restart or an uncertain send, and do not use it as the idempotency key.
- Keep credentials, `input_blinder`, `attempt_id` and registered request
  bodies in memory only. Do not log or store them.
- A response is not a settled charge, and received audio is not proof that
  anyone heard it.
- Only a final usage frame produces `usage.reported`. A lost final frame
  fails the stream.

## Development

```bash
cd integrations/python
uv run --locked --extra dev ruff check .
uv run --locked --extra dev pytest
```

### Voice admission cancellation

For an agent's first streamed LLM or plain STT open with a session, the explicit key
`voice-open-v1:<fresh UUID>` requests a shorter ordinary admission wait after a slot miss.
A pickup STT key retains its outer `pickup-primary-stt:` prefix. A supporting relay can
return a terminal HTTP 504 or initial STT error frame after it commits cancellation
before dispatch. The SDK sets `admission_cancelled` on that exception only for a
nonretryable `request_timeout` without a request ID carrying the matching
`admission_cancelled_sha256`. This is a correlation check on the trusted relay's
response. It neither releases money nor retries. Older relays, disconnects, in-stream
errors and plain timeouts give no such evidence.

### First TTS admission event

On an unkeyed TTS open, pass `on_tts_admission` to request the optional
`session.admission` frame with a fresh `voice-tts-v1:<lowercase UUIDv4>` key.
The callback receives `slot` or `ordinary` once before `on_open_reply`.
The latter still observes the actual configure response. An older relay can
send that response directly. The hint only selects a wait budget. It carries
no lease, cancellation or permission to send text or repeat the request.
