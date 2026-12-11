package assemblyai

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/SpekoAI/gateway/internal/upstream"
	"github.com/SpekoAI/gateway/metering"
	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/providers/internal/sttmeta"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
	"github.com/coder/websocket"
)

// AssemblyAI Universal-Streaming v3, spoken over the raw WebSocket protocol.
// Every wire detail below was checked against AssemblyAI's own documentation
// (assemblyai.com/docs, August 2026) rather than inherited from a working
// client, because this vendor IGNORES unrecognized query parameters instead of
// rejecting them: a misspelled parameter is a dead feature that no test can
// see. AssemblyAI documents that trap itself — "unrecognized or misspelled
// query parameters are ignored rather than rejected".
//
//	URL   : wss://streaming.assemblyai.com/v3/ws (plus the us/eu residency
//	        hosts). This is the REALTIME streaming socket, not the batch
//	        /v2/transcript upload-and-poll API: partial transcripts arrive
//	        while audio is still being written.
//	auth  : a permanent API key goes in an `Authorization` request header with
//	        NO "Bearer" prefix; a temporary streaming token goes in the `token`
//	        QUERY PARAMETER. The two are not interchangeable — see Open.
//	send  : raw binary PCM frames. AssemblyAI REJECTS any audio message outside
//	        50-1000 ms and closes the session (code 3007), so this adapter
//	        buffers to ~100 ms messages. See WriteAudio.
//	ctrl  : {"type":"ForceEndpoint"} finalizes the pending turn,
//	        {"type":"Terminate"} ends the session.
//	recv  : Begin, SpeechStarted, Turn, Termination, Heartbeat,
//	        SpeakerRevision, plus an Error frame carrying `error`/`error_code`.
const (
	// AdapterID is the identifier returned by an AssemblyAI STT session plan.
	AdapterID = "assemblyai.stt.v1"
	// DefaultModel is the catalog's default `speech_model`. The adapter never
	// applies it: a session plan must name a concrete model, because an
	// omitted speech_model follows the vendor's own default and can change
	// model under us. AssemblyAI retires realtime universal-3-5-pro on
	// 2027-02-01 and names 3.7 Realtime Agent as its replacement at the same
	// $0.45/hr, so the default is that model. An explicit universal-3-5-pro
	// pin is still accepted until the vendor retires it.
	DefaultModel = RealtimeAgent37Model

	extensionID = "assemblyai.com/v3"

	// officialAPIHost is the global streaming host. The two residency hosts are
	// allowed alongside it because AssemblyAI documents them as first-class
	// endpoints for EU/US data-residency accounts, and a customer pinned to one
	// of them is not using a "custom" deployment.
	officialAPIHost = "streaming.assemblyai.com"
	usResidencyHost = "streaming.us.assemblyai.com"
	euResidencyHost = "streaming.eu.assemblyai.com"

	// endpointPath is the only streaming path. v2 (/v2/realtime/ws) is retired
	// and answers with close code 410.
	endpointPath = "/v3/ws"

	// AssemblyAI's documented audio-message bounds. A message shorter than
	// minAudioMS or longer than maxAudioMS closes the session with 3007
	// ("Input duration violation: <n> ms. Expected between 50 and 1000 ms").
	// The runtime hands this adapter whatever frame size its transport uses —
	// 10-20 ms for a live telephony leg — so batching is mandatory, not an
	// optimization. Sending 10 ms frames straight through kills every session
	// on the first write and the agent goes deaf while the socket looks fine.
	minAudioMS   = 50
	maxAudioMS   = 1000
	batchAudioMS = 100

	// AssemblyAI streaming accepts 8000-96000 Hz. The portable MediaFormat
	// allows up to 192000, so the upper bound has to be re-checked here.
	minSampleRateHz = 8_000
	maxSampleRateHz = 96_000

	bytesPerSample = 2
)

// AssemblyAI's documented WebSocket close codes, reused as the `error_code` of
// the Error frame the server sends before closing. They are NOT HTTP statuses.
const (
	closeUnauthorized   = 1008 // missing/invalid key, or an account-level block
	closeInternalError  = 1011
	closeDeprecatedV2   = 410
	closeServerError    = 3005 // "Session Cancelled: An error occurred"
	closeInvalidMessage = 3006 // bad JSON/type, or inactivity termination
	closeInputDuration  = 3007 // audio message outside 50-1000 ms, or too fast
	closeSessionExpired = 3008
	closeTooManySession = 3009 // concurrency limit
)

// streamingLanguages is AssemblyAI's documented `language_codes` vocabulary.
// An unlisted tag is refused locally instead of being sent: an unusable value
// on a recognized parameter is the same silent failure as a misspelled
// parameter name, except it degrades the transcript instead of doing nothing.
var streamingLanguages = map[string]struct{}{
	"en": {}, "es": {}, "fr": {}, "de": {}, "it": {}, "pt": {},
	"tr": {}, "nl": {}, "sv": {}, "no": {}, "da": {}, "fi": {},
	"hi": {}, "vi": {}, "ar": {}, "he": {}, "ja": {}, "zh": {},
}

// The Universal-3.6 Pro generation serves a wider vocabulary than every other
// model on this socket, so its languages are keyed by model rather than folded
// into the shared set. The vendor does not refuse a code the model cannot
// serve: on 2026-09-30 universal-3-5-pro accepted language_codes=["ru"] and
// returned Russian audio as mixed Cyrillic and Latin gibberish, while
// universal-3-6-pro returned it exactly.
const (
	universal36Model = "universal-3-6-pro"
	// RealtimeAgent37Model is AssemblyAI-STT-3.7-Realtime-Agent (2026-11-17).
	// The vendor's model page lists the same 32 languages as Universal-3.6 Pro
	// and the same parameters.
	RealtimeAgent37Model = "assemblyai-stt-3-7-realtime-agent"
)

// universal36Languages adds the fourteen codes the Universal-3.6 Pro launch
// post names as new (af, ca, et, fa, gl, ko, mr, nn, ro, ru, ur, xh, yue, zu),
// matching the 32 codes the v3 connection parameter table lists for it.
// Catalan stays out of the shared set: the launch post names it new in 3.6
// even though the parameter table places it on 3.5 Pro too.
var universal36Languages = withLanguages(streamingLanguages,
	"af", "ca", "et", "fa", "gl", "ko", "mr", "nn", "ro", "ru", "ur", "xh", "yue", "zu",
)

func withLanguages(base map[string]struct{}, extra ...string) map[string]struct{} {
	languages := make(map[string]struct{}, len(base)+len(extra))
	for code := range base {
		languages[code] = struct{}{}
	}
	for _, code := range extra {
		languages[code] = struct{}{}
	}
	return languages
}

// ModeOption is the provider_options key of the turn-detection preset. It is a
// realtime connection parameter: the async Transcripts API has no such field.
const ModeOption = "mode"

// ValidateMode checks a caller's provider_options.assemblyai.mode against the
// presets AssemblyAI documents (streaming "Optimizing Accuracy and Latency",
// read 2026-11-17): min_latency, balanced and max_accuracy. AssemblyAI answers
// any other value with validation error 3006 after the handshake, so the
// session would open and then die mid-call. An absent mode is valid: the
// adapter then sends defaultMode, or nothing, and the vendor uses balanced.
// settings is the caller's assemblyai provider
// options, so the gateway's and the relay's option types can both pass them.
//
// AssemblyAI's manual mode (3.7 Realtime Agent only) is not offered. A manual
// turn ends only on ForceEndpoint, which a LiveKit plugin session never sends
// at a turn boundary, and speaker_labels silently turns manual off.
func ValidateMode(model string, settings map[string]any) error {
	raw, exists := settings[ModeOption]
	if !exists {
		return nil
	}
	switch text, _ := raw.(string); text {
	case "min_latency", "balanced", "max_accuracy":
		return nil
	}
	return errors.New("assemblyai mode takes min_latency, balanced or max_accuracy")
}

// EndOfTurnConfidenceOption is the Universal-Streaming turn-detection
// threshold. Only some models read it; see readsEndOfTurnConfidence.
const EndOfTurnConfidenceOption = "end_of_turn_confidence_threshold"

// realtime37Model is AssemblyAI-STT-3.7-Realtime. This catalog does not
// offer it, but a plan can name it, and it shares the 3.6 Pro turn detection.
const realtime37Model = "assemblyai-stt-3-7-realtime"

// punctuationTurnModel reports whether the model uses the Universal-3.6 Pro
// turn detection (punctuation-based) and its 32 languages: 3.6 Pro and the
// 3.7 realtime models. One classifier serves languagesFor and
// readsEndOfTurnConfidence.
func punctuationTurnModel(model string) bool {
	return model == universal36Model || model == RealtimeAgent37Model || model == realtime37Model
}

// readsEndOfTurnConfidence reports whether the model's turn detection reads
// end_of_turn_confidence_threshold. AssemblyAI's model page (read
// 2026-11-24) says the parameter does not exist on Universal-3.6 Pro, and the
// 3.7 models follow the 3.6 Pro turn-detection parameters. Universal-3.5 Pro
// and Universal-Streaming read it. streamEndpoint leaves it off the URL for
// the other models instead of refusing it, so callers that send it to
// universal-3-6-pro today keep working.
func readsEndOfTurnConfidence(model string) bool {
	return !punctuationTurnModel(model)
}

// ignoredOptions lists the caller's AssemblyAI settings that the model does not
// read. streamEndpoint leaves them off the URL; the stream reports each one as
// a warning event when the session starts, so the caller can see it.
func ignoredOptions(model string, options protocol.RequestOptions) []string {
	if options.STT == nil || readsEndOfTurnConfidence(strings.TrimSpace(model)) {
		return nil
	}
	if _, set := options.STT.Provider("assemblyai")[EndOfTurnConfidenceOption]; set {
		return []string{EndOfTurnConfidenceOption}
	}
	return nil
}

// turnTimingOptions are the caller settings that tune when a turn ends. A
// caller that sets any of them chose its own turn timing, so defaultMode adds
// no preset. end_of_turn_confidence_threshold stays in this list although 3.7
// does not read it: a caller that sent it before this change got no preset,
// and keeps getting none.
var turnTimingOptions = []string{
	"end_of_turn_confidence_threshold", "min_end_of_turn_silence_when_confident",
	"min_turn_silence", "max_turn_silence",
}

// defaultMode returns the preset to send when the caller chose none. The Speko
// benchmark measured the 3.7 Realtime Agent with min_latency, the preset
// AssemblyAI recommended for it, so 3.7 gets min_latency instead of the vendor
// default balanced, and the served model matches the measured row. A caller who
// sets a mode or tunes turn timing keeps their own settings: a preset under
// partial thresholds would change timing the caller chose.
func defaultMode(model string, settings map[string]any) string {
	if model != RealtimeAgent37Model {
		return ""
	}
	if _, set := settings[ModeOption]; set {
		return ""
	}
	for _, key := range turnTimingOptions {
		if _, set := settings[key]; set {
			return ""
		}
	}
	return "min_latency"
}

// languagesFor returns the language_codes vocabulary of one streaming model.
func languagesFor(model string) map[string]struct{} {
	if punctuationTurnModel(model) {
		return universal36Languages
	}
	return streamingLanguages
}

// Config controls local transport limits. Credentials and provider selection
// always come from the signed session plan, never from this configuration.
type Config struct {
	AdapterID             string
	HTTPClient            *http.Client
	EventBuffer           int
	MaxMessageBytes       int64
	AllowedEndpointHosts  []string
	AllowInsecureEndpoint bool
}

// Adapter implements AssemblyAI's Universal-Streaming v3 WebSocket API.
type Adapter struct {
	id              string
	httpClient      *http.Client
	eventBuffer     int
	maxMessageBytes int64
	endpointPolicy  upstream.WebSocketPolicy
}

// New creates an STT adapter with bounded provider-event buffering.
func New(config Config) (*Adapter, error) {
	if config.AdapterID == "" {
		config.AdapterID = AdapterID
	}
	if config.EventBuffer == 0 {
		config.EventBuffer = 32
	}
	if config.MaxMessageBytes == 0 {
		config.MaxMessageBytes = 1 << 20
	}
	if config.EventBuffer < 1 {
		return nil, errors.New("assemblyai event buffer must be positive")
	}
	if config.MaxMessageBytes < 1 {
		return nil, errors.New("assemblyai maximum message bytes must be positive")
	}
	allowed := append([]string{usResidencyHost, euResidencyHost}, config.AllowedEndpointHosts...)
	endpointPolicy, err := upstream.NewWebSocketPolicy(officialAPIHost, allowed, config.AllowInsecureEndpoint)
	if err != nil {
		return nil, err
	}
	return &Adapter{
		id:              config.AdapterID,
		httpClient:      config.HTTPClient,
		eventBuffer:     config.EventBuffer,
		maxMessageBytes: config.MaxMessageBytes,
		endpointPolicy:  endpointPolicy,
	}, nil
}

func (a *Adapter) ID() string { return a.id }

// Open opens a provider-direct STT stream against Universal-Streaming v3.
func (a *Adapter) Open(ctx context.Context, request runtimepkg.AdapterRequest) (runtimepkg.ProviderStream, error) {
	if request.Kind != protocol.SessionKindSTT {
		return nil, fmt.Errorf("assemblyai supports stt sessions, got %q", request.Kind)
	}
	if request.Plan.Route.Provider != "assemblyai" {
		return nil, fmt.Errorf("assemblyai adapter cannot open provider %q", request.Plan.Route.Provider)
	}
	if request.Plan.Route.Transport != protocol.TransportWebSocket {
		return nil, fmt.Errorf("assemblyai requires websocket transport, got %q", request.Plan.Route.Transport)
	}
	if request.Media == nil {
		return nil, errors.New("assemblyai requires media configuration")
	}
	if err := request.Media.Validate(); err != nil {
		return nil, fmt.Errorf("assemblyai media: %w", err)
	}
	credential := request.Plan.Route.Credential
	if credential == nil || !acceptableCredentialKind(request.Plan.Execution.ProviderRoute, credential.Kind) || strings.TrimSpace(credential.Value) == "" {
		return nil, errors.New("assemblyai requires a bearer credential")
	}
	endpoint, err := streamEndpoint(a.endpointPolicy, request.Plan.Route.Endpoint, request.Plan.Route.Model, request.Options, *request.Media)
	if err != nil {
		return nil, err
	}
	// Two credentials, two channels, and they are NOT interchangeable.
	//
	// A BYOK session carries the customer's permanent API key. AssemblyAI takes
	// that in an `Authorization` header whose value is the bare key — no
	// "Bearer" prefix, which is unusual enough that it is worth stating twice.
	// It must never reach the query string, because a URL reaches access logs.
	//
	// A managed session carries a single-use temporary streaming token minted
	// by the control plane from GET https://streaming.assemblyai.com/v3/token.
	// AssemblyAI accepts that ONLY as the `token` query parameter; it documents
	// the header form for the API key alone. Putting the token in the header
	// fails authentication at the handshake, and no unit test that asserts what
	// our own code emitted would ever notice. Same split as ElevenLabs STT.
	//
	// A relay plan is the exception inside managed: it is managed for billing
	// purposes but carries the connector's permanent AssemblyAI key, which
	// belongs in the bare Authorization header exactly like a BYOK key. The
	// `token` query channel stays reserved for the short-lived tokens of
	// managed provider-direct routes.
	headers := make(http.Header)
	if request.Plan.Execution.ProviderRoute == protocol.RouteSpekoRelay {
		headers.Set("Authorization", credential.Value)
	} else if request.Plan.Execution.CredentialSource == protocol.CredentialsManaged {
		endpoint, err = endpointWithToken(endpoint, credential.Value)
		if err != nil {
			return nil, err
		}
	} else {
		headers.Set("Authorization", credential.Value)
	}
	conn, response, err := websocket.Dial(ctx, endpoint, &websocket.DialOptions{
		HTTPClient: configHTTPClient(a.httpClient),
		HTTPHeader: headers,
	})
	if err != nil {
		status := 0
		if response != nil {
			status = response.StatusCode
		}
		return nil, &runtimepkg.ProviderError{
			Code:           dialErrorCode(status),
			Message:        "AssemblyAI streaming connection could not be established",
			Retryable:      status == 0 || status == http.StatusTooManyRequests || status >= 500,
			ProviderStatus: status,
			Cause:          err,
		}
	}
	conn.SetReadLimit(a.maxMessageBytes)
	streamCtx, cancel := context.WithCancel(context.Background())
	stream := &stream{
		ignoredOptions:  ignoredOptions(request.Plan.Route.Model, request.Options),
		billingModel:    strings.TrimSpace(request.Plan.Route.Model),
		billingFeatures: billingFeatures(request.Options, false),
		diarize:         request.Options.STT.Diarize(),
		conn:            conn,
		ctx:             streamCtx,
		cancel:          cancel,
		events:          make(chan runtimepkg.ProviderEvent, a.eventBuffer),
		minAudioBytes:   audioBytes(request.Media.SampleRateHz, minAudioMS),
		batchAudioBytes: audioBytes(request.Media.SampleRateHz, batchAudioMS),
	}
	go stream.readLoop()
	return stream, nil
}

func configHTTPClient(client *http.Client) *http.Client {
	if client != nil {
		return client
	}
	return http.DefaultClient
}

// acceptableCredentialKind reports whether a delegated credential's kind may
// authenticate the plan's route. Bearer is the norm everywhere; the relay arm
// additionally accepts relay_access, because protocol.SessionPlan validation
// requires relay plans to label their credential relay_access while a relay
// connector that synthesizes the plan and drives this adapter directly — no
// Engine, no SessionPlan.Validate — labels the same permanent AssemblyAI key
// bearer. Both spellings carry a permanent key; the header-versus-query
// channel split keys off the route, not the kind, so nothing else on the
// relay arm changes.
func acceptableCredentialKind(route protocol.ProviderRoute, kind protocol.CredentialKind) bool {
	return kind == protocol.CredentialBearer || (route == protocol.RouteSpekoRelay && kind == protocol.CredentialRelayAccess)
}

// streamEndpoint builds the v3 connect URL. Every parameter name here is
// spelled the way AssemblyAI's connection-parameter table spells it; see the
// per-parameter notes for the ones that are easy to get wrong.
func streamEndpoint(policy upstream.WebSocketPolicy, rawEndpoint, model string, options protocol.RequestOptions, media protocol.MediaFormat) (string, error) {
	endpoint, err := policy.Parse(rawEndpoint)
	if err != nil {
		return "", fmt.Errorf("assemblyai endpoint: %w", err)
	}
	if endpoint.Path != endpointPath {
		return "", fmt.Errorf("assemblyai endpoint path must be %s, got %q", endpointPath, endpoint.Path)
	}
	if strings.TrimSpace(model) == "" || model == "auto" {
		return "", errors.New("assemblyai requires a concrete model in the session plan")
	}
	if err := validateMedia(media); err != nil {
		return "", err
	}
	if err := ValidateMode(model, options.STT.Provider("assemblyai")); err != nil {
		return "", err
	}
	query := endpoint.Query()
	// `speech_model`, not `model`. AssemblyAI echoes the resolved model back on
	// the Begin frame precisely because a misspelling here silently downgrades
	// the session to the account default instead of failing.
	query.Set("speech_model", model)
	query.Set("encoding", media.Encoding)
	query.Set("sample_rate", strconv.Itoa(media.SampleRateHz))
	// Formatted finals: punctuation, casing, and number formatting. AssemblyAI
	// defaults this to FALSE, and the difference is not cosmetic — the platform
	// measured word error rate regress from 2.0% to 5.7% when it consumed the
	// unformatted final instead of the formatted one. Sent unconditionally: the
	// parameter table scopes it to the Universal-Streaming tiers, but an
	// inapplicable parameter is ignored, whereas omitting it where it IS honored
	// costs real accuracy. readLoop depends on the two-final sequence this turns
	// on; see handleTurn.
	query.Set("format_turns", "true")
	// Partial (non-final) turns are how a realtime consumer sees speech before
	// the turn commits. The documented default is already true; it is pinned
	// here so a vendor default flip cannot quietly turn this adapter into a
	// commit-only transcriber.
	query.Set("include_partial_turns", "true")
	if language := strings.TrimSpace(options.Language); language != "" {
		code, err := streamingLanguage(model, language)
		if err != nil {
			return "", err
		}
		// `language_codes` (plural, a JSON array) — there is no `language`
		// parameter on this API at all, so the singular name every other vendor
		// uses would be accepted-and-ignored here.
		encoded, err := json.Marshal([]string{code})
		if err != nil {
			return "", fmt.Errorf("assemblyai language: %w", err)
		}
		query.Set("language_codes", string(encoded))
	}
	if mode := defaultMode(model, options.STT.Provider("assemblyai")); mode != "" {
		query.Set(ModeOption, mode)
	}
	if options.STT.Diarize() {
		// Streaming speaker diarization, spelled exactly as the v3 connection
		// parameter table spells it. Finals then carry their speakers
		// (labelSpeakers).
		query.Set("speaker_labels", "true")
	}
	if options.STT.ReduceNoise() {
		// Voice Focus is AssemblyAI's noise suppression, an enum rather than
		// a flag. near-field is the conversational default (phone or headset
		// mic); a caller who wants far-field sets it as a provider option,
		// which overwrites this value below.
		query.Set("voice_focus", "near-field")
	}
	// `keyterms_prompt` is a JSON-encoded string array (vocabulary biasing),
	// matching how the platform's own AssemblyAI adapter spells it on this
	// same v3 socket.
	if keywords := options.STT.GetKeywords(); len(keywords) > 0 {
		encoded, err := json.Marshal(keywords)
		if err != nil {
			return "", fmt.Errorf("assemblyai keyterms: %w", err)
		}
		query.Set("keyterms_prompt", string(encoded))
	}
	// The caller's own AssemblyAI settings, already allow-listed by the
	// gateway (turn-detection thresholds). Set so a caller value is the only
	// spelling of its key on the URL.
	for _, key := range options.STT.ProviderKeys("assemblyai") {
		if key == EndOfTurnConfidenceOption && !readsEndOfTurnConfidence(model) {
			// The model ignores it (see readsEndOfTurnConfidence); leave it off
			// the URL rather than send a setting with no effect.
			continue
		}
		query.Set(key, protocol.SttOptionString(options.STT.Provider("assemblyai")[key]))
	}
	// Deliberately NOT sent: a Speko reservation marker. Deepgram has an `extra`
	// passthrough parameter for that; AssemblyAI has none, so any invented
	// parameter would be silently dropped and the metering hint would be a lie.
	endpoint.RawQuery = query.Encode()
	return endpoint.String(), nil
}

func validateMedia(media protocol.MediaFormat) error {
	// AssemblyAI's own streaming audio requirements say PCM16 or mu-law, mono,
	// at the declared sample rate. The api-reference table additionally lists
	// compressed containers, but the two sources disagree and the portable
	// MediaFormat only ever offers pcm_s16le or opus — so the intersection that
	// is documented consistently is pcm_s16le, and opus is refused rather than
	// gambled on. Declaring an encoding the vendor does not decode does not
	// fail loudly; it produces a healthy-looking session full of garbage.
	if media.Encoding != "pcm_s16le" {
		return fmt.Errorf("assemblyai requires pcm_s16le, got %q", media.Encoding)
	}
	if media.Channels != 1 {
		return fmt.Errorf("assemblyai requires mono audio, got %d channels", media.Channels)
	}
	if media.SampleRateHz < minSampleRateHz || media.SampleRateHz > maxSampleRateHz {
		return fmt.Errorf("assemblyai sample rate must be between %d and %d Hz, got %d", minSampleRateHz, maxSampleRateHz, media.SampleRateHz)
	}
	return nil
}

// streamingLanguage reduces a portable tag to the primary subtag AssemblyAI
// accepts (`es`, never `es-419`) and refuses anything outside the model's
// documented set.
func streamingLanguage(model, language string) (string, error) {
	lowered := strings.ToLower(strings.TrimSpace(language))
	if index := strings.IndexAny(lowered, "-_"); index > 0 {
		lowered = lowered[:index]
	}
	if _, ok := languagesFor(model)[lowered]; !ok {
		return "", fmt.Errorf("assemblyai streaming model %s does not support language %q", model, language)
	}
	return lowered, nil
}

// endpointWithToken places a minted temporary streaming token in the query
// string. The credential reaches the URL, so this value must never be logged;
// the runtime already treats route endpoints as sensitive for exactly this
// reason. Only a temporary token may travel this way — never an API key.
func endpointWithToken(rawEndpoint, token string) (string, error) {
	endpoint, err := url.Parse(rawEndpoint)
	if err != nil {
		return "", errors.New("assemblyai endpoint could not be prepared")
	}
	query := endpoint.Query()
	query.Set("token", token)
	endpoint.RawQuery = query.Encode()
	return endpoint.String(), nil
}

// audioBytes converts a duration into a sample-aligned byte count, rounding UP
// so a computed "50 ms" buffer is never 49.9 ms at an awkward sample rate —
// AssemblyAI enforces the floor exactly and closes the session below it.
func audioBytes(sampleRateHz, milliseconds int) int {
	total := sampleRateHz*bytesPerSample*milliseconds + 999
	total /= 1_000
	if total%bytesPerSample != 0 {
		total += bytesPerSample - total%bytesPerSample
	}
	return total
}

type stream struct {
	// ignoredOptions are caller settings the model does not read. They are
	// left off the URL and reported once, as a warning event, on Begin.
	ignoredOptions  []string
	billingModel    string
	billingFeatures []string
	// diarize is a session opened with speaker_labels: its finals carry speakers.
	diarize bool
	conn    *websocket.Conn
	ctx     context.Context
	cancel  context.CancelFunc
	events  chan runtimepkg.ProviderEvent

	minAudioBytes   int
	batchAudioBytes int

	writeMu      sync.Mutex
	audioMu      sync.Mutex
	gracefulOnce sync.Once
	abortOnce    sync.Once
	closed       atomic.Bool
	closing      atomic.Bool
	closeErr     error

	// pending holds audio that has not yet reached AssemblyAI's 50 ms floor.
	pending []byte
	// turnPending is true while a turn has been seen whose FORMATTED final has
	// not arrived. Only then does teardown force the endpoint: forcing one with
	// nothing in flight just produces an empty turn.
	turnPending atomic.Bool

	// sessionID is written and read only by readLoop.
	sessionID string
}

func (s *stream) Events() <-chan runtimepkg.ProviderEvent { return s.events }

// WriteAudio buffers PCM and forwards it in ~100 ms binary messages.
//
// This is the one place this adapter deliberately does not write through.
// AssemblyAI rejects any audio message outside 50-1000 ms and terminates the
// session, so a caller feeding 10-20 ms transport frames would kill the stream
// on its first write. Buffering to a batch keeps every message comfortably
// inside the window in both directions and costs at most ~100 ms of added
// latency. The runtime serializes writes for a session, and audioMu additionally
// guards the buffer against a concurrent teardown flush.
func (s *stream) WriteAudio(ctx context.Context, audio []byte) error {
	if len(audio) == 0 {
		return errors.New("assemblyai audio is empty")
	}
	s.audioMu.Lock()
	s.pending = append(s.pending, audio...)
	batchCount := len(s.pending) / s.batchAudioBytes
	batches := make([][]byte, 0, batchCount)
	for index := 0; index < batchCount; index++ {
		batch := make([]byte, s.batchAudioBytes)
		copy(batch, s.pending[index*s.batchAudioBytes:])
		batches = append(batches, batch)
	}
	if batchCount > 0 {
		s.pending = append([]byte(nil), s.pending[batchCount*s.batchAudioBytes:]...)
	}
	s.audioMu.Unlock()
	for _, batch := range batches {
		if err := s.write(ctx, websocket.MessageBinary, batch); err != nil {
			return err
		}
	}
	return nil
}

// CommitAudio flushes the buffered tail and forces the pending turn to
// finalize. AssemblyAI has no "finalize" message: {"type":"ForceEndpoint"} is
// the documented way to make it commit a turn that its own endpointer has not
// closed yet, which is what a push-to-talk or benchmark caller is asking for.
func (s *stream) CommitAudio(ctx context.Context) error {
	if err := s.flushAudio(ctx); err != nil {
		return err
	}
	return s.writeJSON(ctx, map[string]string{"type": "ForceEndpoint"})
}

// UpdateTurnSilence changes the silences after which AssemblyAI ends the
// caller's turn, on the open socket. UpdateConfiguration is AssemblyAI's
// documented mid-session update; min_turn_silence and max_turn_silence are
// integers in milliseconds. billingFeatures reads only the options the
// session opened with, and leaves the turn keys out, so an update never
// changes how the session is priced.
func (s *stream) UpdateTurnSilence(ctx context.Context, minMS, maxMS int64) error {
	return s.writeJSON(ctx, turnSilenceUpdate{Type: "UpdateConfiguration", MinTurnSilence: minMS, MaxTurnSilence: maxMS})
}

type turnSilenceUpdate struct {
	Type           string `json:"type"`
	MinTurnSilence int64  `json:"min_turn_silence"`
	MaxTurnSilence int64  `json:"max_turn_silence"`
}

func (s *stream) AppendText(context.Context, string) error { return runtimepkg.ErrUnsupportedOperation }

func (s *stream) CommitText(context.Context) error { return runtimepkg.ErrUnsupportedOperation }

// Cancel discards the session. There is no cancel command in the protocol, and
// unlike Close this must NOT flush or force a final — the caller no longer
// wants the transcript.
func (s *stream) Cancel(context.Context) error { return s.abort() }

// Abort immediately tears down the socket after a terminal runtime failure.
func (s *stream) Abort(context.Context) error { return s.abort() }

// Close ends the session gracefully: flush the buffered tail, force a still-
// pending turn to commit, then Terminate.
//
// Order matters. Dropping the socket with a turn in flight loses the caller's
// last utterance, which is the single most visible failure a transcriber can
// have. The read loop stays live afterwards so the finals AssemblyAI emits in
// response still reach the consumer; it ends on the Termination frame. Nothing
// here blocks waiting for that reply — AssemblyAI does not reliably send one,
// and a teardown that waits is a teardown that hangs.
func (s *stream) Close(ctx context.Context) error {
	s.gracefulOnce.Do(func() {
		s.closing.Store(true)
		if err := s.flushAudio(ctx); err != nil {
			s.closeErr = err
		}
		if s.closeErr == nil && s.turnPending.Load() {
			if err := s.writeJSON(ctx, map[string]string{"type": "ForceEndpoint"}); err != nil {
				s.closeErr = err
			}
		}
		if s.closeErr == nil {
			if err := s.writeJSON(ctx, map[string]string{"type": "Terminate"}); err != nil {
				s.closeErr = err
			}
		}
		if s.closeErr != nil {
			_ = s.abort()
		}
	})
	return s.closeErr
}

func (s *stream) abort() error {
	s.abortOnce.Do(func() {
		s.closed.Store(true)
		s.cancel()
		if err := s.conn.CloseNow(); err != nil && s.closeErr == nil {
			s.closeErr = err
		}
	})
	return s.closeErr
}

// flushAudio sends whatever is buffered, but only if it clears the 50 ms floor.
// A shorter remainder is dropped: sending it would close the whole session with
// an input-duration violation, which costs the caller every transcript still in
// flight in exchange for under 50 ms of trailing audio.
func (s *stream) flushAudio(ctx context.Context) error {
	s.audioMu.Lock()
	pending := s.pending
	s.pending = nil
	s.audioMu.Unlock()
	if len(pending) < s.minAudioBytes {
		return nil
	}
	return s.write(ctx, websocket.MessageBinary, pending)
}

func (s *stream) writeJSON(ctx context.Context, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return s.write(ctx, websocket.MessageText, payload)
}

func (s *stream) write(ctx context.Context, messageType websocket.MessageType, payload []byte) error {
	if s.closed.Load() {
		return runtimepkg.ErrSessionClosed
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed.Load() {
		return runtimepkg.ErrSessionClosed
	}
	if err := s.conn.Write(ctx, messageType, payload); err != nil {
		return &runtimepkg.ProviderError{
			Code:      "provider_unavailable",
			Message:   "AssemblyAI streaming write failed",
			Retryable: true,
			Cause:     err,
		}
	}
	return nil
}

func (s *stream) readLoop() {
	defer func() {
		s.closed.Store(true)
		s.cancel()
		close(s.events)
	}()
	for {
		messageType, payload, err := s.conn.Read(s.ctx)
		if err != nil {
			if !s.closed.Load() && !s.closing.Load() && s.ctx.Err() == nil && !isNormalClose(err) {
				s.emit(runtimepkg.ProviderEvent{Err: readErrorFor(err)})
			}
			return
		}
		if messageType != websocket.MessageText {
			continue
		}
		done, err := s.handleMessage(payload)
		if err != nil {
			s.emit(runtimepkg.ProviderEvent{Err: err})
			return
		}
		if done {
			_ = s.conn.Close(websocket.StatusNormalClosure, "")
			return
		}
	}
}

func (s *stream) handleMessage(payload []byte) (bool, error) {
	var message inboundMessage
	if err := json.Unmarshal(payload, &message); err != nil {
		return false, &runtimepkg.ProviderError{
			Code:      "provider_unavailable",
			Message:   "AssemblyAI sent malformed streaming JSON",
			Retryable: true,
			Cause:     err,
		}
	}
	raw := json.RawMessage(append([]byte(nil), payload...))
	// The Error frame is matched on either signal. AssemblyAI documents the
	// frame as {"type":"Error","error_code":n,"error":"..."} but omits Error
	// from the server-message list in the API reference, and observed frames
	// have carried `error` without the type — so neither alone is trustworthy.
	if message.Type == "Error" || strings.TrimSpace(message.Error) != "" {
		code, retryable := errorClass(message.ErrorCode, message.Error)
		return false, &runtimepkg.ProviderError{
			Code:      code,
			Message:   errorMessage(message.Error),
			Retryable: retryable,
			// AssemblyAI's error_code is a WebSocket close code, not an HTTP
			// status. It is surfaced here because it is the only machine-readable
			// classification the vendor gives.
			ProviderStatus: message.ErrorCode,
			Extensions:     extension(raw),
		}
	}
	switch message.Type {
	case "Begin":
		billing := metering.Duration("stream", s.billingModel, "streaming", nil, 1000, "session_duration_seconds")
		billing.ProviderRequestID = message.ID
		billing.Features = s.billingFeatures
		// Server-confirmed session start. `id` is the only identifier the
		// session ever gets, so every later event is tagged with it.
		s.sessionID = message.ID
		if err := s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventUsageObserved,
			Data:       marshalData(map[string]any{"provider_request_id": message.ID, "expires_at_unix": message.ExpiresAt}),
			Billing:    billing,
			Extensions: extension(raw),
		}); err != nil {
			return false, err
		}
		for _, option := range s.ignoredOptions {
			if err := s.emit(runtimepkg.ProviderEvent{
				Type: protocol.EventWarning,
				Data: marshalData(map[string]any{
					"provider_request_id": message.ID,
					"ignored_option":      "provider_options.assemblyai." + option,
					"model":               s.billingModel,
					"message":             option + " has no effect on " + s.billingModel + ", which detects turn ends by punctuation; it was not sent. Use min_turn_silence, max_turn_silence or mode to tune turn ends.",
				}),
			}); err != nil {
				return false, err
			}
		}
		return false, nil
	case "SpeechStarted":
		return false, s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventSpeechStarted,
			Data:       marshalData(map[string]any{"audio_start_ms": int64(math.Round(message.Timestamp)), "provider_request_id": s.sessionID}),
			Extensions: extension(raw),
		})
	case "Turn":
		return false, s.handleTurn(message, raw)
	case "Termination":
		billing := metering.Duration("stream", s.billingModel, "streaming", raw, 1000, "session_duration_seconds")
		billing.ProviderRequestID = s.sessionID
		billing.Features = s.billingFeatures
		// The session's own accounting, and the last frame on the socket.
		if err := s.emit(runtimepkg.ProviderEvent{
			Type:    protocol.EventUsageObserved,
			Billing: billing,
			Data: marshalData(map[string]any{
				"provider_request_id": s.sessionID,
				"audio_duration_ms":   milliseconds(message.AudioDurationSeconds),
				"session_duration_ms": milliseconds(message.SessionDurationSeconds),
			}),
			Extensions: extension(raw),
		}); err != nil {
			return false, err
		}
		return true, nil
	default:
		// Heartbeat, SpeakerRevision, LLMGatewayResponse and anything added
		// later. Surfaced rather than dropped so a new frame type is visible.
		return false, s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventWarning,
			Data:       marshalData(map[string]any{"message": "ignored AssemblyAI message type", "provider_type": message.Type}),
			Extensions: extension(raw),
		})
	}
}

// handleTurn maps AssemblyAI's rolling Turn frames onto transcript events.
//
// The de-duplication here is the whole reason format_turns is on. With it,
// AssemblyAI commits a turn TWICE: first a rough `end_of_turn` frame with
// turn_is_formatted=false, then a corrected frame with turn_is_formatted=true
// carrying punctuation, casing and formatted numbers. Emitting both
// double-fires every final; emitting only the first is what regressed the
// platform's word error rate from 2.0% to 5.7%. So the explicitly-unformatted
// final is swallowed and the formatted twin is the one that reaches the runtime.
//
// turn_is_formatted is a *bool on purpose. Some frames omit the flag entirely,
// and a missing flag is NOT the same as false: an absent flag means no
// corrected twin is coming, so that final must be emitted or the turn is lost.
func (s *stream) handleTurn(message inboundMessage, raw json.RawMessage) error {
	text := message.Transcript
	if strings.TrimSpace(text) == "" {
		return nil
	}
	final := message.EndOfTurn
	if final && message.TurnIsFormatted != nil && !*message.TurnIsFormatted {
		s.turnPending.Store(true)
		return nil
	}
	if final && message.TurnIsFormatted != nil && *message.TurnIsFormatted {
		s.turnPending.Store(false)
	} else {
		s.turnPending.Store(true)
	}
	kind := protocol.EventTranscriptDelta
	if final {
		kind = protocol.EventTranscriptFinal
	}
	if err := s.emit(runtimepkg.ProviderEvent{
		Type:       kind,
		Data:       s.transcriptData(message),
		Extensions: extension(raw),
	}); err != nil {
		return err
	}
	if !final {
		return nil
	}
	return s.emit(runtimepkg.ProviderEvent{
		Type: protocol.EventSpeechEnded,
		Data: marshalData(map[string]any{
			"reason":              "end_of_turn",
			"turn_order":          message.TurnOrder,
			"provider_request_id": s.sessionID,
		}),
		Extensions: extension(raw),
	})
}

func (s *stream) transcriptData(message inboundMessage) json.RawMessage {
	data := map[string]any{
		"text":                   message.Transcript,
		"is_final":               message.EndOfTurn,
		"speech_final":           message.EndOfTurn,
		"turn_order":             message.TurnOrder,
		"end_of_turn_confidence": 0,
		"provider_request_id":    s.sessionID,
	}
	turnConfidence := sttmeta.Probability(message.EndOfTurnConfidence)
	if turnConfidence != nil {
		data["end_of_turn_confidence"] = *turnConfidence
	}
	confidence := turnConfidence
	if !message.EndOfTurn || confidence == nil {
		confidence = sttmeta.WordConfidence(message.Words)
	}
	if confidence != nil {
		data["confidence"] = *confidence
	}
	if strings.TrimSpace(message.Utterance) != "" {
		data["utterance"] = message.Utterance
	}
	if strings.TrimSpace(message.LanguageCode) != "" {
		data["language"] = message.LanguageCode
	}
	// Word timings pass through verbatim. A diarized final's words also get the
	// normalized start_ms and end_ms (labelSpeakers); the raw array is kept, and
	// the consumer can read the same frame from Extensions.
	if len(message.Words) > 0 {
		data["words"] = message.Words
	}
	if s.diarize {
		labelSpeakers(data, message)
	}
	return marshalData(data)
}

// pendingSpeaker is AssemblyAI's label for a turn or word it could not yet
// attribute: never a speaker of its own.
const pendingSpeaker = "PENDING"

// unknownSpeaker is the label AssemblyAI's API reference lists for a word it
// could not attribute (read 2026-12-06): like PENDING, never a speaker.
const unknownSpeaker = "UNKNOWN"

// labelSpeakers normalizes the words of a diarized Turn into the shape the other
// diarizing adapters use. Streaming diarization docs (read 2026-12-06): every
// Turn carries speaker_label, each word a speaker that may be absent, and
// "PENDING" marks an unattributed turn or word.
//   - A final's words keep a usable vendor "speaker" (a non-empty string other
//     than "PENDING" or "UNKNOWN"); any other speaker value is removed. The final itself
//     carries "speaker" only when every word names the same usable speaker.
//   - A word that is not an object passes through unchanged and could be
//     anyone's, so the final then carries no top-level speaker.
//   - Only a final with no words falls back to the turn's speaker_label.
//   - A delta carries no speaker: a partial Turn can already hold finalized
//     words, and their labels are removed until the turn ends.
//
// Numbers in a word are kept exactly (json.Number), as AssemblyAI sent them, and a
// final's words also carry start_ms and end_ms (wordMilliseconds).
func labelSpeakers(data map[string]any, message inboundMessage) {
	var entries []json.RawMessage
	if len(message.Words) > 0 && string(message.Words) != "null" {
		if json.Unmarshal(message.Words, &entries) != nil {
			return // not an array: the raw words stay as sent, with no speaker
		}
	}
	if len(entries) == 0 {
		if message.EndOfTurn {
			var label string
			if json.Unmarshal(message.SpeakerLabel, &label) == nil {
				if label = strings.TrimSpace(label); label != "" && label != pendingSpeaker && label != unknownSpeaker {
					data["speaker"] = label
				}
			}
		}
		return
	}
	words := make([]any, len(entries))
	common, known := "", true
	for index, entry := range entries {
		var word map[string]any
		decoder := json.NewDecoder(bytes.NewReader(entry))
		decoder.UseNumber()
		if decoder.Decode(&word) != nil || word == nil {
			words[index] = entry
			known = false
			continue
		}
		speaker, _ := word["speaker"].(string)
		if message.EndOfTurn {
			wordMilliseconds(word)
		}
		if !message.EndOfTurn || speaker == "" || speaker == pendingSpeaker || speaker == unknownSpeaker {
			delete(word, "speaker")
			speaker = ""
		}
		switch {
		case speaker == "":
			known = false
		case common == "":
			common = speaker
		case common != speaker:
			known = false
		}
		words[index] = word
	}
	data["words"] = words
	if message.EndOfTurn && known && common != "" {
		data["speaker"] = common
	}
}

// wordMilliseconds adds the normalized start_ms and end_ms the other diarizing
// adapters send, which consumers read to place each speaker's words. AssemblyAI's
// API reference documents a word's start and end as integer milliseconds from the
// start of the audio stream (read 2026-12-06). A word whose times are not
// plain integers, are negative or are out of order gets neither, rather than a guess.
func wordMilliseconds(word map[string]any) {
	// Only AssemblyAI's own start and end are read: a start_ms or end_ms the
	// word already held is not ours to pass on.
	delete(word, "start_ms")
	delete(word, "end_ms")
	start, okStart := wholeMilliseconds(word["start"])
	end, okEnd := wholeMilliseconds(word["end"])
	if okStart && okEnd && end >= start {
		word["start_ms"] = start
		word["end_ms"] = end
	}
}

func wholeMilliseconds(value any) (int64, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	// AssemblyAI documents both as integers. Anything else, 100.0 or 1e2
	// included, gets no normalized time: a float conversion could round a
	// fraction away and turn a reversed span into a valid one.
	milliseconds, err := number.Int64()
	return milliseconds, err == nil && milliseconds >= 0
}

func (s *stream) emit(event runtimepkg.ProviderEvent) error {
	select {
	case s.events <- event:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func isNormalClose(err error) bool {
	status := websocket.CloseStatus(err)
	return status == websocket.StatusNormalClosure || status == websocket.StatusGoingAway
}

// readErrorFor classifies a read failure. AssemblyAI is documented to send the
// Error frame before closing, so handleMessage usually classifies first — but
// a handshake-time rejection or a dropped frame can leave the close code as the
// only evidence, and collapsing that into "provider unavailable" would hide a
// dead key behind a transient-looking error the runtime would then retry.
func readErrorFor(err error) *runtimepkg.ProviderError {
	status := int(websocket.CloseStatus(err))
	if status < 0 {
		return &runtimepkg.ProviderError{
			Code:      "provider_unavailable",
			Message:   "AssemblyAI streaming read failed",
			Retryable: true,
			Cause:     err,
		}
	}
	code, retryable := errorClass(status, "")
	return &runtimepkg.ProviderError{
		Code:           code,
		Message:        "AssemblyAI closed the streaming session",
		Retryable:      retryable,
		ProviderStatus: status,
		Cause:          err,
	}
}

// errorClass maps an AssemblyAI failure onto the gateway's stable code
// vocabulary, keeping classes the runtime treats differently apart.
//
// The awkward case is 1008. AssemblyAI collapses a rejected key AND an
// exhausted balance onto that single code ("Unauthorized Connection: <reason>"),
// so the reason text is the only thing separating a credential the customer
// must replace from a wallet they must top up. Those are different problems
// with different fixes, and failing over to another key does nothing for one of
// them, so the text is inspected rather than merging the two.
func errorClass(code int, detail string) (string, bool) {
	switch code {
	case closeUnauthorized:
		if mentionsBilling(detail) {
			return "provider_quota_exceeded", false
		}
		return "authentication_failed", false
	case closeTooManySession:
		// Concurrency limit: the same session succeeds once a slot frees up.
		return "provider_rate_limited", true
	case closeInvalidMessage, closeInputDuration, closeDeprecatedV2:
		// Client-side protocol faults (bad JSON, an audio message outside
		// 50-1000 ms, a retired endpoint). Retrying reproduces them exactly.
		return "invalid_request", false
	case closeSessionExpired:
		// The session hit its maximum duration. A fresh session works.
		return "provider_unavailable", true
	case closeServerError, closeInternalError:
		return "provider_unavailable", true
	case 0:
		// An Error frame with no code. Fall back to the reason text.
		switch {
		case mentionsBilling(detail):
			return "provider_quota_exceeded", false
		case containsFold(detail, "unauthorized"), containsFold(detail, "api key"):
			return "authentication_failed", false
		case containsFold(detail, "violation"), containsFold(detail, "invalid"):
			return "invalid_request", false
		}
		return "provider_unavailable", false
	default:
		return "provider_unavailable", false
	}
}

func mentionsBilling(detail string) bool {
	for _, needle := range []string{"balance", "insufficient", "funds", "credit", "quota", "payment", "billing"} {
		if containsFold(detail, needle) {
			return true
		}
	}
	return false
}

func containsFold(haystack, needle string) bool {
	return strings.Contains(strings.ToLower(haystack), needle)
}

func errorMessage(detail string) string {
	if strings.TrimSpace(detail) == "" {
		return "AssemblyAI reported a streaming error"
	}
	return "AssemblyAI reported a streaming error: " + detail
}

func dialErrorCode(status int) string {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return "authentication_failed"
	case http.StatusPaymentRequired:
		return "provider_quota_exceeded"
	case http.StatusTooManyRequests:
		return "provider_rate_limited"
	case http.StatusBadRequest:
		return "invalid_request"
	default:
		return "provider_unavailable"
	}
}

func extension(raw json.RawMessage) map[string]json.RawMessage {
	return map[string]json.RawMessage{extensionID: raw}
}

func marshalData(value any) json.RawMessage {
	payload, err := json.Marshal(value)
	if err != nil {
		return json.RawMessage(`{"code":"internal"}`)
	}
	return payload
}

func milliseconds(seconds float64) int64 { return int64(math.Round(seconds * 1_000)) }

// inboundMessage is the union of every v3 server frame this adapter reads.
// Field names are snake_case exactly as AssemblyAI sends them.
type inboundMessage struct {
	Type string `json:"type"`
	// Begin
	ID        string `json:"id"`
	ExpiresAt int64  `json:"expires_at"`
	// SpeechStarted — documented in milliseconds, unlike most vendors' seconds.
	Timestamp float64 `json:"timestamp"`
	// Turn
	TurnOrder           int             `json:"turn_order"`
	Transcript          string          `json:"transcript"`
	Utterance           string          `json:"utterance"`
	EndOfTurn           bool            `json:"end_of_turn"`
	TurnIsFormatted     *bool           `json:"turn_is_formatted"`
	EndOfTurnConfidence json.RawMessage `json:"end_of_turn_confidence"`
	LanguageCode        string          `json:"language_code"`
	Words               json.RawMessage `json:"words"`
	// SpeakerLabel is the turn's dominant speaker with speaker_labels on: a
	// letter, or "PENDING" for a turn under about a second of audio.
	// Raw, so a value of another type cannot fail the frame's decode; only a
	// diarized final without words reads it (labelSpeakers).
	SpeakerLabel json.RawMessage `json:"speaker_label"`
	// Termination
	AudioDurationSeconds   float64 `json:"audio_duration_seconds"`
	SessionDurationSeconds float64 `json:"session_duration_seconds"`
	// Error
	Error     string `json:"error"`
	ErrorCode int    `json:"error_code"`
}

// Compile-time proof that the stream satisfies both runtime contracts.
var (
	_ runtimepkg.ProviderStream            = (*stream)(nil)
	_ runtimepkg.AbortingProviderStream    = (*stream)(nil)
	_ runtimepkg.TurnSilenceProviderStream = (*stream)(nil)
	_ runtimepkg.Adapter                   = (*Adapter)(nil)
)

// AssemblyAI's upper bound is enforced structurally rather than checked at
// runtime: WriteAudio never emits a message larger than batchAudioMS. These two
// constants fail to compile (unsigned conversion of a negative constant) if the
// batch size is ever tuned outside the vendor's 50-1000 ms window.
const (
	_ = uint(maxAudioMS - batchAudioMS)
	_ = uint(batchAudioMS - minAudioMS)
)
