# Trust and data flow

This document says what Speko Gateway can access, where it sends data, and
what changes when `SPEKO_API_KEY` is set. It is for anyone who decides whether
to run the Gateway next to their agent.

## Boundaries

```mermaid
flowchart LR
    A["Agent framework"] -->|"local auth; audio or text"| G["Speko Gateway"]
    G -->|"provider protocol; BYOK or delegated token"| P["Voice provider"]
    G -.->|"setup when SPEKO_API_KEY is set"| C["Speko control plane"]
    G -.->|"content-free usage telemetry"| T["Speko telemetry"]
    G -.->|"managed usage and terminal events"| B["Speko billing"]
```

- The local API is served on an owner-only Unix socket and still requires a
  local bearer token. The container exposes no TCP port.
- Three routes need no token: health, readiness and `GET /v1/models`. The
  model list names no customer and carries no credential.
- On a `provider_direct` route, audio and text flow between the agent, the
  Gateway and the selected provider. They are not proxied through Speko.
- The Python helper sends `User-Agent: speko-gateway/<package version>` on
  its local Gateway requests and on its Speko Router requests. The marker
  holds no account or installation identifier and is not proof of identity.
  A copy without package metadata sends `speko-gateway/unknown`.
- When an agent requests TTS admission timing, the Python helper sends
  a fresh UUIDv4 prefixed with `voice-tts-v1:` as the idempotency key to
  the relay. The prefix advertises support for a timing frame. It carries
  no caller data and grants no authority.
- For a reserved Nova-3 stream the Python client sends the agent's routing,
  language and audio settings in `session.configure.slot_only.v1`. If
  requested, it also sends `provider_options.deepgram.smart_format` as
  boolean `true`. It refuses other recognition options before connecting.
  The relay still requires a funded reservation. The setup sends no audio
  and grants no authority to open another stream.
- For an opted-in short Nova-3 turn, the Python LiveKit client closes the
  request at the local endpoint and waits for its usage report. A later
  turn needs its own admission. No audio is replayed. If the client cannot
  attribute words to a turn, its local warning includes a fixed reason,
  optional timing flags and window offsets capped at ten seconds in either
  direction. It omits audio, text, provider payloads and identifiers.
- The optional Scribe closing-word check uses the local audio buffer.
  It can suppress a repeated final after verified silence without changing
  the provider request or its usage report.
- An opted-in LiveKit reply can request separate speech admission while a
  cancelled or idle stream finishes closing. Preparation sends no text.
  The old stream keeps its own usage report and cannot play into the new
  reply.

## Speech adapter metadata

Fish file transcription sends the admitted model ID in the provider request
and reports the same ID with Fish's measured audio duration. Gradium receives a
normalized language hint or `any` for automatic detection. Norwegian Bokmål
and Nynorsk tags use Gradium's `no` hint. Palabra's text frames carry up to
4,096 Unicode code points per frame.

## Local BYOK

A request uses BYOK when it asks for BYOK credentials, a provider-direct
route (or `auto`, which resolves to provider-direct) and forbids the relay,
and a matching provider key is configured.

- The plan is created and HMAC-signed inside the process.
- The provider key is put into a short-lived adapter request only after the
  local plan has been verified.
- No control-plane plan, fallback or lease request is made.
- Only the configured provider sees the media, the text and its own API key.
- Content-free telemetry is sent anonymously unless it is turned off. It
  carries no Speko API key, account identifier, provider credential or
  stable installation identifier.
- As with any HTTP request, the receiving server can see transport metadata
  such as the source IP address.

## With a Speko key

`SPEKO_API_KEY` turns on setup calls to the Speko control plane for managed
requests. Explicit BYOK requests still use the local planner and never send
their setup metadata or credential to Speko.

For a managed request the Gateway sends a provider-neutral session request
with:

- session kind and protocol revision;
- Gateway version, instance identifier, installed adapters and route support;
- optional integration and framework name and versions;
- route and credential-source constraints;
- requested provider, model, voice, language, region, allow and deny
  constraints, maximum TTS characters, and `objective` when supplied;
- media encoding, sample rate and channel count.

STT, TTS and realtime options, including realtime instructions, are removed
before the request leaves the process.

Do not put prompts, transcripts or user content in `objective`. It is setup
metadata and is sent to Speko.

Speko returns a signed, short-lived session plan. Before the Gateway accepts
media or attaches a credential, it validates the plan's structure, time
bounds, issuer, audience, signature, provider endpoint and adapter.

Credentials:

- When a session requests BYOK, the provider key stays in Gateway memory and
  is not part of the setup request.
- When it requests managed credentials, the plan carries a short-lived,
  provider-specific credential.
- The permanent `SPEKO_API_KEY` is used only for control-plane calls (plans,
  fallback, turn events, instance reports). It is never sent to a provider.
- Fallback and turn-event calls go only to the configured control-plane
  origin, even when a signed plan contains the exchange path.

What the provider receives:

- The requested model and media options and its own authentication material.
  It receives no Speko API key.
- On managed Deepgram STT routes, also the opaque Speko reservation ID in
  Deepgram's `extra` field, so provider usage can be matched to the bill.
- On OpenAI and Gemini TTS routes, the caller's voice direction
  (`provider_options.<provider>.instructions`), when set: OpenAI as the speech
  request's `instructions`, Gemini 3.8 models as the part's
  `speechMetadata.style`, and the Gemini preview model as a prefix of the
  text in the same prompt (`<instructions>:\n"<text>"`). It is never sent
  to Speko's control plane.
- Smallest receives the caller's optional `speed` in each Lightning TTS
  request. Palabra receives it in `voice_options.speed` when the socket opens
  and defaults to 1. Gateway plan requests exclude these options.

### Instance reports

A Gateway with a Speko key reports its process state to the control plane
every 20 seconds by default and when it shuts down. The reports are
content-free: instance ID, runtime name and version, workload type and ID,
start time, session counts, session capacity, dropped-telemetry count,
draining state, a random per-process UUID, a sequence number, and session
counts per provider account, capability and model. Account names are public
registry names, never key values.

- The server must acknowledge each report. The Gateway never falls back to
  an older report format.
- Reports give no execution authority and release no reservations.
- Labels in a report must never contain content or secrets.

See [instances-v2.md](../controlplane/instances-v2.md) and
[instances-v3.md](../controlplane/instances-v3.md).

### Prefetched plans

By default the Gateway fetches plans ahead of demand and holds a small pool
in memory, so opening a session costs no control-plane round trip. This
changes what the process holds:

- Up to `SPEKO_WARM_PLAN_TARGET` unused signed plans per route shape
  (default 4). Each carries a short-lived delegated provider credential and
  a session-scoped telemetry token.
- Those credentials are in process memory from the moment they are fetched,
  not from the moment a session starts. The window is bounded by the plan
  lifetime (5 minutes by default) and the pool size.
- Every plan is validated and its `jti` consumed exactly once before any
  media is accepted, the same as a plan fetched on demand.
- Unused plans are discarded at expiry and settle at zero.
- A request with a caller-selected `client_session_id` bypasses the pool.
  Signed plan identities are never rewritten or shared across requested
  session IDs.

`SPEKO_WARM_PLAN_TARGET=0` turns prefetching off. Sessions then make one
control-plane round trip before the provider socket opens.

### Relay plans (revision 5)

The hosted Speko Router uses a second, isolated plan family. A native
Python SDK Palabra TTS stream sends the explicit route `palabra:auto`
and any configured provider speed in `session.configure`. The relay
must confirm the requested route before the SDK uses the stream.

- Relay plans are compact JWS with protected-header typ
  `speko.relay-plan+jws` and audience `speko-relay`.
- They are signed by a dedicated control-plane key on a dedicated JWKS
  document (`/.well-known/relay-jwks.json`) with its own kid, never the
  session-plan key or kid. Neither family's signature can authorize the
  other's consumer.
- The relay connector (Speko-hosted, one process per provider) is the only
  verifier and the only consumer of a relay plan's single-use JTI.
- It consumes the JTI only after its region, provider, model and endpoint
  self-checks pass.
- It dials providers only at its embedded catalog's endpoint. The endpoint
  in the plan is an assertion to compare.
- It reads its one provider secret only after full verification.

This repository contributes the verifier (`runtime.RelayPlanVerifier`), the
relay-route adapter arms (credential kind `relay_access` beside `bearer`;
BYOK unchanged) and the public `relayapi` wire contract.

- By default (no `auto_reconnect` argument) the Python relay STT client
  continues a dropped stream only when the stream has had `covered_ms`
  (today only the Deepgram Listen adapter sends it, on mono finals). It
  re-sends buffered PCM to a new relay session from `covered_ms`; finals
  without `covered_ms` never move that point. Otherwise a drop fails the
  stream, as with `auto_reconnect=False`.
- `auto_reconnect=True` continues every stream: without `covered_ms` the
  replay starts at the end of the last timed final, else 5 s before a final
  arrived. Replayed audio is billed again.
- The buffer keeps about `log_cap_ms` (15 s by default) of sent audio. It can
  hold more while a new session is being dialled, and it goes only to the
  relay. Audio after the replay point that fell out of it is reported as
  `session.gap` (except what delivered finals already cover), silence or
  not.
- Known limits of `auto_reconnect=True` without `covered_ms`: when a provider
  sends no segment times either, the replay point is a guess (5 s before the
  last final arrived), so a final that arrives more than 5 s late can lose
  speech without a `session.gap`. Empty commit answers and out-of-order
  finals (OpenAI) can move the replay point or merge turns across a replay.
- When the relay says it echoes commit ids, the Python relay STT client
  sends a `commit_id` with each `input.commit`: `speko-c` and a counter that
  starts at 1 in each session. A plain Nova-3 mono PCM session explicitly
  opened with `nova_commit_coverage=True` uses `voice-nova-v1:` followed by
  the same counter. It signals that the client handles partial windows.
  The additional opt-in `nova_quiet_coverage=True` lets an early commit
  signal at least 128 ms of VAD silence in the STT input with
  `voice-nova-q128-v1:` and the same counter. The LiveKit integration
  excludes detector padding and identified synthetic input. It cannot
  detect silence inserted upstream without a source marker. The managed
  16 kHz LiveKit reader with timed turn attribution adds `timed-` after
  `voice-nova-` from the first commit. This allows aligned late words on
  their original interval. An unacknowledged, fractional or repeated
  boundary ends this mode. No commit ID includes caller content or
  grants authority.

## Telemetry and billing

Content-free usage telemetry is on by default for every installation.

- Without a Speko API key, events go to an unauthenticated Speko endpoint and
  are not associated with an account.
- Plans issued after Speko authentication carry a session-scoped endpoint
  and token.

| Event | Content-free payload |
| --- | --- |
| `session.opened` | Provider connection latency in milliseconds |
| `agent.event` | Canonical event type and sequence number |
| `usage.observed` | Optional processed-audio milliseconds. Authenticated events may carry the provider request ID |
| `usage.finalized` | Accepted characters or complete-PCM duration in thousandths of the declared unit, after an opened session ends |
| `usage.reported` | Legacy observation. Never proof of terminal usage |
| `session.closed` | No payload |
| `error` | Error class, source, retryability and provider HTTP status |

`agent.event` covers these timing markers: speech start and end, final
transcript, response start, done and cancel, text done, tool call, and audio
start and done. The markers do not copy the content.

The exporter never sends:

- audio frames;
- transcript text;
- prompts or generated text;
- tool names, arguments or results;
- provider extensions or response payloads;
- Speko or provider credential values.

### Turning telemetry off

`SPEKO_TELEMETRY_DISABLED=true` suppresses anonymous and optional events.

- On a managed-credential route the Gateway still exports `usage.finalized`,
  `usage.observed`, `usage.reported` and the terminal `session.closed` or
  `error`. Those records are needed to meter and consolidate the provider
  charge.
- BYOK routes have no mandatory billing records.

### Destinations and delivery

- Anonymous BYOK events are sent without an authorization header to
  `https://gateway.speko.dev/v1/anonymous-runtime-events`. The Gateway
  replaces session and attempt IDs with opaque values local to its process.
  The receiver rejects unknown event fields and keeps no organization,
  API key, plan, reservation or billing association.
- Managed plan telemetry is sent to the authenticated endpoint in the signed
  plan.
- Delivery is asynchronous and bounded. It never blocks audio or text.
- Each event occurrence has its own ID, including repeated data-free
  provider observations. Delivery retries keep the selected body and IDs.
  Anonymous runtime event IDs use a separate nonce and counter from
  authenticated runtime events.
- When the first attempt gets an explicit schema rejection from an
  anonymous endpoint, the Gateway can retry with the earlier closed
  format. The older runtime format uses IDs derived from anonymous event
  occurrences and a fixed redaction value for the provider request field.
  Processed-audio duration is available in the current format.
- Events can be dropped under pressure or after bounded retries. Counters
  expose that without recording customer content.

### Usage evidence

- A failed provider open emits an error, without terminal zero usage.
- The engine refuses concurrent or repeated successful opens of one issued
  plan, even with a custom signature-only verifier.
- A failed open that acquired no stream releases that local fence. The
  verifier's own replay policy still applies: the stock verifier consumes the
  signed nonce on verification, so a retry with the same verifier is refused.
- Local fences and replay caches do not persist across processes.
- The control plane reserves funds and reconciles final usage. Missing
  telemetry is unknown evidence, never proof of zero consumption.
- Final usage is also omitted when a write is still in flight at termination,
  a write failed with an uncertain outcome, or accepted compressed audio has
  no reliable duration. Session termination does not wait for a stalled
  write.
- Trusted server-side operation evidence can use `provider_cost_usd` when a
  provider reports a completed request's exact USD cost, including request
  minimums and voice fees. Quantities stay exact rational values with bounded
  denominators.
- Customer messages do not set billing observations or charges. Incomplete
  delivery must keep incomplete evidence for reconciliation.

### Conversation turn markers

The optional conversation profiler (`speko_gateway.probe` in the Python
integration) reports timing markers per caller turn over the local socket
(`POST /v1/turn-events`).

- Conversation and turn identifiers are random and opaque. They are never
  derived from room names, participant identities or caller IDs.
- The marker vocabulary is closed. The Gateway rejects any batch with an
  unknown marker type or an unknown data field.
- Every marker carries a monotonic millisecond stamp and a sequence number
  and nothing else beyond the payload below.

| Marker | Content-free payload |
| --- | --- |
| `conversation.started` | Integration name and version. The Gateway adds the configured workload and instance identity and its own version. Callers cannot supply those fields |
| `conversation.ended` | End reason and turn count |
| `turn.started` | Initiator (`user` or `agent`) |
| `turn.completed` | Timing only |
| `user.speech.started`, `user.speech.ended`, `user.transcript.final` | Timing only. Never the transcript |
| `llm.requested`, `llm.first_token` | Timing only |
| `llm.completed` | Success flag only. Never prompts or output |
| `tool.started`, `tool.completed` | 1-based tool index, and a success flag on completion. Never tool names, arguments or results |
| `tts.requested`, `tts.first_audio`, `playback.started` | Timing only |
| `playback.stopped` | Interruption flag and playback position. Never synthesized text or audio |
| `interrupt.detected`, `interrupt.cancel_sent` | Timing only |
| `leg.attached` | The Gateway session and attempt IDs (STT, TTS) or the Router request ID (TTS, LLM, evaluation) already known to Speko, plus optional provider and model names. Identity namespaces are never mixed |

Turn markers are always optional telemetry:

- With a Speko API key they are posted to the configured control-plane
  origin and only there.
- With BYOK they go to
  `https://gateway.speko.dev/v1/anonymous-turn-events` with no authorization
  header. The Gateway replaces the conversation ID with an opaque value
  and drops integration, workload, instance and leg identifiers. An
  anonymous leg marker carries its kind and timing. A retry in the older
  format fills required integration and leg fields with fixed redaction
  values. Evaluation leg markers require the current format.
- `SPEKO_TELEMETRY_DISABLED=true` suppresses them entirely. No turn marker is
  ever required for billing.

## Credential handling

- Secrets come from environment variables or owner-managed files.
- Secret values are never intentionally logged.
- BYOK keys are copied only after plan verification and kept in process
  memory for reuse. Plans and sessions keep no copy.
- Session-plan credentials and telemetry tokens are short-lived and scoped
  by the Speko control plane. Anonymous telemetry has no token.
- A provider URL cannot contain user info, a query string or a fragment
  before the adapter builds the request.
- Production provider WebSockets must use `wss`, the provider's allowed host
  and port 443.
- Environment variables may be visible through container or host inspection.
  Use the `_FILE` variants and a secrets manager in production.

Each adapter follows its provider's public API. The provider-specific
authentication is in the adapter source and tests under `providers/`.

## Limits

- This repository does not contain Speko's hosted control plane, billing or
  relay services. It publishes the relay's wire contract (`relayapi`),
  protocol types, verifier and adapter relay arms that those services
  import.
- The local Gateway image serves provider-direct routes. Traffic through the
  hosted Speko Router (`router.speko.dev`) is a hosted-service surface with
  its own contract in `relayapi`.
- The Python integration's `LLM` class is a client of the Router. When it is
  used, prompts and conversation history travel to the Router, authenticated
  with the Speko API key. A graph worker's registered request (`RelayLLMClient`
  registered responses) sends the Router the prepared provider body with its
  work nonce, input blinder, rendering name and, for the attempt renderings
  (OpenAI Responses, Anthropic Messages and chat-completions graph bodies),
  the invocation's attempt ID. The Router verifies them and forwards only the
  prepared body to the provider.
- Timing events are an observability foundation, not distributed tracing
  across every application component.
- Process memory is not a hardware security boundary. Run the image with
  least privilege, a read-only filesystem and a dedicated workload identity.
- OpenAI realtime transcription: when the caller leaves, the adapter commits the buffered audio and waits for that turn's final. If OpenAI never answers that last commit before teardown, that turn has no charge. When the earlier turns were all charged with usable usage, the report settles one turn short, an under-charge only. When an earlier turn is still charged incomplete (its final had no usable usage), the report stays incomplete and the stream stays pending audit. When there was no earlier turn at all, the report has no operations and the stream stays pending audit.
- OpenAI realtime transcription remembers at most 64 owed turns. If 65 or more commits are acknowledged before a final and an evicted turn's final then has no usage, the whole stream's report stays pending for audit: the turns that were measured are not settled automatically, and the report is never silently short.

## Provider notes

Each note says what one provider receives and what its billing observations
hold. A billing observation is the usage record an adapter emits for one
provider operation.

### Paxa synthesis

- Relay requests send the text, voice, model, language and WAV streaming
  format to the validated Paxa endpoint with its delegated credential.
  Redirects are refused.
- Billing observations hold an opaque operation ID, optional provider
  request ID, model, mode and credit quantity. They hold no synthesis text or
  voice content.
- Billing counts UTF-16 units and the per-synthesis minimum.
- Incomplete audio leaves incomplete billing evidence.
- Caller cancellation interrupts a request stalled on response headers.

### ElevenLabs whole-input speech

- The relay prepares an immutable copy of the vendor JSON and verifies the
  transcript before dispatch. A granted speech request makes one POST to the
  configured ElevenLabs speech or dialogue endpoint, with its key in the
  `xi-api-key` header. Redirects are refused.
- The adapter emits raw mono PCM as it arrives. A framed, complete HTTP audio
  response with whole PCM samples yields the character count of the actual
  vendor payload. An incomplete response leaves the quantity unknown. The
  report may carry the request ID from the vendor's headers for audit.
- Usage evidence carries neither the payload nor the voice ID.

### Hamsa speech

- Realtime transcription sends the API key in the `X-Api-Key` header, never
  the URL, and sends each committed turn as one WAV utterance with the
  language and model.
- Synthesis sends the text, speaker, dialect and PCM sample rate to the
  validated Hamsa endpoint with `Authorization: Token`. Redirects are
  refused.
- Billing observations hold an opaque operation ID, optional provider
  request ID, model, mode, and audio duration rounded up to whole seconds per
  request, which is how Hamsa charges. They hold no transcript, synthesis
  text or voice content.
- Incomplete synthesized audio leaves incomplete billing evidence.

### Rendered graph speech

For a cell-authorized rendered speech leg, the SDK sends the effective text to
the hosted Router with an exact provider, model and style in
`speko_rendered_input`, alongside the work nonce and private blinder. The
router verifies the signed work and strips all three fields before forwarding.
The provider receives the prepared text and its effective style, where
supported. The observation probe receives only the correlated Router request
ID. The cell and Router can retain the nonce and MAC as admission evidence.
Within Speko, the blinder, raw rendered marker and raw request body stay in
request memory and out of durable records and logs.

### Prepared Nari, Hamsa and Gemini speech

- Each preparer captures private vendor JSON before I/O and checks the funded
  model, media and voice before making one POST. The prepared transcript is
  carried in the provider's speech input field. Gemini 3.8 sends voice direction
  separately as part metadata. Credentials are confined to request headers on
  the validated endpoint and redirects are refused.
- Nari reports Unicode code points after the vendor's surrounding-whitespace
  trim, after a framed audio response completes. Hamsa retains its generated
  audio duration report. Gemini retains its provider-reported token counts for
  streaming and unary synthesis. A failed or incomplete response cannot
  supply final usage by falling back to the relay's input count.

### Prepared Inworld, xAI and Speechify speech

- The relay prepares one private JSON body for the exact route and voice.
  Each adapter compares the prepared body with the funded settings before
  sending a single POST to its validated endpoint. The connector key is sent
  in the authorization header. The client refuses redirects and body replay.
- Inworld and Speechify accept plain text only in prepared speech. Inworld
  requires a matching UTF-16 input report, with at most two vendor units per
  Unicode scalar. Speechify receives no markup or pronunciation expansions.
  Speko absorbs any excess vendor units over the scalar count.
- The connector reports sent Unicode scalars only after complete, nonempty,
  framed PCM. A truncated, failed or cancelled response leaves usage
  unknown. Usage evidence does not contain the text or voice identifier.

### Munsit transcription and synthesis

- Requests carry the delegated key in an `x-api-key` header on the validated
  Munsit host. There is no token exchange, so no managed provider-direct
  credential exists.
- The listen socket receives the session's audio plus the model, language,
  sample rate and any caller `endpointing` or `smart_turn` setting.
- Prerecorded uploads send the WAV file, the model and, for `munsit-en-ar`,
  the language.
- Synthesis sends the text, voice, stability and output rate. Redirects are
  refused. A prepared graph request checks its immutable payload against
  the funded settings and sends it once, with body replay disabled.
- A prepared synthesis reports credits only after a fully framed mono PCM16
  response within the output budget. Prepared playback starts after the
  bounded response is verified. The connector retains completion independently of
  playback delivery and carries a valid provider request ID on an accepted
  audio response. Rejected status or format does not have this attribution.
- Billing observations hold an opaque operation ID, the Munsit session or
  transcription ID, model, mode, language and one quantity: billed audio
  seconds for the socket, consumed credits for uploads, and two credits per
  character sent for synthesis. They hold no audio, transcript, synthesis
  text or voice content.
- A socket that ends before its closing Metadata, or a synthesis whose audio
  is cut off, leaves incomplete billing evidence.

### Hopper transcription and synthesis

- Requests carry the delegated key in an `Authorization` bearer header on
  the validated Hopper host, never in the `api_key` query parameter. There is
  no token exchange, so no managed provider-direct credential exists.
- The listen socket receives the session's audio plus the model, sample rate
  and turn detection mode. Prerecorded uploads send the WAV file, model and
  sample rate.
- Synthesis sends the text, voice, model and output format. Redirects are
  refused.
- Hopper reports no usage on the wire. Billing observations hold an opaque
  operation ID, model, mode, language and a duration: the audio bytes sent on
  the socket, the `duration_seconds` an upload returns, or the audio bytes a
  synthesis returned.
- Uploads also hold the USD cost from Hopper's `x-hopper-request-cost-usd`
  header, and socket observations the socket's numeric stream ID.
- Observations hold no audio, transcript, synthesis text or voice content.
- A socket that ends before the server's END reply, or a synthesis whose
  audio is cut off, leaves incomplete billing evidence.

### Omi transcription

- Requests go only to `api.us.omi.health`, which Omi runs in the US (Ohio,
  us-east-2). The adapters accept no other host, so audio is processed in the
  US wherever the session starts.
- There is no token exchange, so no managed provider-direct credential
  exists.
- The realtime socket carries the delegated key inside its first JSON
  `start` frame, as Omi's protocol requires, not in a header or the URL. That
  frame also carries a random session ID, the model, the language, the audio
  format and any caller `silence_ms` endpointing setting. It is never logged,
  attached to events or errors, or echoed anywhere else.
- The socket then receives the session's 16 kHz audio.
- Prerecorded uploads send the WAV file, model, language, the response
  format and, when the caller asked for speaker labels or word timings,
  `diarize`. The key is an `Authorization` bearer, and the `Idempotency-Key`
  is derived from opaque plan identifiers.
- When an upload is accepted as a job, the bearer goes only to poll URLs on
  the same Omi host. A result that Omi returns as a signed storage
  `download_url` is fetched without it.
- Redirects are refused on every request.
- Billing observations hold an opaque operation ID, the Omi session or
  request ID, model, mode and one duration: the `audio_ms` in the socket's
  closing `canonical_record`, or the `duration` an upload returns. They hold
  no audio, transcript or language.
- A socket that ends without its `canonical_record` keeps its observation
  incomplete and carries the audio bytes sent as an estimate. An upload
  without `duration` leaves incomplete evidence.

### Transcript metadata

The relay returns optional provider confidence with transcript text, and
timed words when the adapter has measured both ends. These fields are
transcript content. The relay sends them with the caller's live or
synchronous file results. The hosted relay omits confidence from durable
asynchronous file chunks. Billing observations carry the same usage
evidence as for plain transcripts.

### ElevenLabs Scribe transcription

- Realtime sessions send the audio to the validated ElevenLabs host with the
  model, audio format, language and commit strategy in the connection URL.
  Caller keywords travel as `keyterms` in that URL.
- On `scribe_v3_live`, keywords past the URL's limit of 50 terms of 20
  characters travel as `keyterm_library` inside the first audio message. The
  URL also carries `diarize`, `multilang_mode` or the turn-prediction commit
  strategy when the caller asked for them.
- Prerecorded uploads send the WAV file, model, language, keywords and the
  caller's ElevenLabs settings as form fields. On `scribe_v3` those can
  include `numbers_format` and `secondary_language_codes`. Each accepted
  entry in the caller's secondary-language list becomes a separate field.
  The relay validates the list and the gated values before paying for a
  dispatch. Route resolution and the upload's synchronous-mode check are
  separate from the gated option validation.
- A BYOK or relay key travels in the `xi-api-key` header. A managed
  single-use token travels in the URL, which is never logged.
- Billing observations hold an opaque operation ID, the ElevenLabs session
  or transcription ID, the model, the mode and the audio duration. They hold
  no audio, transcript, keywords or speaker labels.

### OpenAI realtime transcription billing

- The Realtime transcription socket is one provider request. Its OpenAI
  session ID is the stream's request attribution. The adapter sends it on
  `usage.observed` as `provider_request_id` (for `session.created` and again
  for `session.updated`); the hosted relay keeps one copy in its report.
- Each completed item (turn) is one billing observation: an opaque operation
  ID, the model, the mode and the usage OpenAI states for the item (audio
  seconds or input and output tokens). It carries no request ID. Its response
  ID is `<session ID>/<item ID>`, both as OpenAI sent them, or empty when the
  item has no ID. It holds no audio, transcript, prompt or keywords.
- An item that OpenAI delivers twice is charged once. The adapter remembers
  the last 64 items charged with usable usage; an item whose first delivery
  lacked usage can still be completed by a repeat.
- A completion without usable usage is reported as incomplete only for a
  turn the socket still owes: an item OpenAI announced on
  `input_audio_buffer.committed` and not yet charged (at most 64 are kept).
  Any other such completion, such as a late repeat of an item charged earlier,
  is not reported, so it cannot invalidate turns already charged.
- An owed turn pushed out of the full list of 64 is reported as incomplete at that moment, so the report stays incomplete rather than complete without it.

### Soniox usage attribution

- Realtime STT and TTS requests on relay or managed plans include
  `client_reference_id` with the opaque reservation ID, prefixed by
  `speko_reservation:`. Relay batch requests use the same tag.
- The tag lets vendor usage records match a reservation. It holds no media,
  text, provider key or Speko API key.
- BYOK provider-direct realtime requests omit it.
- A tag over the vendor's 256-character limit is omitted on every surface.

### Soniox agent text

- A realtime STT session that asks for `agent_text` also sends Soniox the
  text the caller's client passes with `text.append`: what the voice agent
  says. It travels on the same socket as the caller's audio, as
  `agent_text` messages, and only on direct provider connections.
- Billing observations still count audio only. They hold no agent text.
  With managed credentials a session sends at most 25 characters of agent
  text per authorized second.

### Gemini batch option validation

- Language-hinted batch transcription uses smart mode.
- A language hint combined with diarization or word timestamps travels with
  the verbatim mode those options require. The hint is never dropped to
  satisfy them, because the provider loses speech without it.
- Keywords combined with diarization or word timestamps are rejected locally
  before audio is read or sent. The provider refuses that combination with
  HTTP 400.

### Meta transcription silence padding

The Meta realtime socket receives the caller's audio and, in the gaps, silent
PCM that the adapter writes itself. The service closes a stream whose audio
falls behind real time, and its endpointing ends a turn only while audio
keeps arriving.

- Once the audio written trails the clock by 400 ms, or at once after a
  commit, the adapter fills the gap up to the present with 100 ms frames of
  silence, never more than one frame ahead, until caller audio resumes.
- Each continuous stretch of padding stops after 120 seconds, so a client
  that stays connected and silent cannot keep the session running. The
  service's own idle policy then closes it. Caller audio starts a new
  stretch.
- Nothing is padded after the end of the stream. A catch-up of padding that
  the service does not accept within 2 seconds closes the socket.
- Padding carries no caller content.
- The service processes and charges for the padding, but the caller is never
  billed for it. The adapter maps every position the service reports back
  onto the caller's own audio. Billing observations count only caller audio
  the service has processed, never more than was forwarded.
- The published `audio_end_ms` is a position in the caller's audio, and the
  relay's `stt_duration` budget counts caller audio only.
