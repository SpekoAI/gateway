package hamsa

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/SpekoAI/gateway/internal/upstream"
	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

const (
	// TTSAdapterID is the identifier the connector registers this adapter under.
	TTSAdapterID = "hamsa.tts.v1"
	// DefaultTTSModel names Hamsa's one realtime synthesis engine. The API
	// takes no model field, so the id is a catalog label, not a vendor value.
	DefaultTTSModel = "default"
	// DefaultVoice is the Modern Standard Arabic voice the API reference pairs
	// with dialect `msa`, and the catalog default. Hamsa refuses a request
	// without a speaker.
	DefaultVoice = "Salem"

	// minAudioBytes is the body size below which a 200 response is checked for
	// a text failure. Hamsa answers some rejections, such as a speaker given in
	// the form that voice does not resolve by (name or catalog UUID), with
	// HTTP 200 and the 7-byte body "aborted", and charges nothing for them.
	minAudioBytes = 16

	ttsEndpointPath = "/v1/realtime/tts-stream"
	// maxInputCharacters is the documented per-request text ceiling.
	maxInputCharacters = 2_000
	// maxWAVHeaderBytes bounds how much body is buffered while looking for
	// a data chunk, if Hamsa ever prefixes one. Measured 2026-10-07 the body
	// is bare PCM.
	maxWAVHeaderBytes = 4 << 10

	defaultTTSEventBuffer   = 32
	defaultMaxResponseBytes = 64 << 20
	defaultMaxErrorBytes    = 8 << 10
	defaultAudioChunkBytes  = 8 << 10
	defaultCloseIdleTimeout = 30 * time.Second
	defaultHeaderTimeout    = 10 * time.Second
)

var ttsModels = map[string]struct{}{DefaultTTSModel: {}}

// dialectVoices is a native default speaker per dialect, from the voices the
// API reference names per dialect. Salem speaks every dialect but not
// reliably: on 2026-10-07 Salem with `egy` returned 0.08 s, 0.22 s and 0.6 s
// for one short Egyptian phrase that Mariam read at a steady 1.02 s. Each
// entry synthesized a full sentence in its dialect that day. The Qatari and
// English voices resolve only by catalog UUID.
var dialectVoices = map[string]string{
	"msa": DefaultVoice, "egy": "Mariam", "pls": "Amjad", "syr": "Dalal", "irq": "Lyali",
	"jor": "Lana", "leb": "Carla", "ksa": "Hiba", "uae": "Salma", "bah": "Ruba",
	"qat": "758b5aef-83fa-44b5-a759-1263ceaecb29", // Deema
	"kuw": "Mai", "oma": "Jaber",
	"en": "675e2954-d3e9-4b92-900a-18774ed1409b", // Emma
}

// ttsSampleRates maps the PCM rates Hamsa emits to its `sampleRate` values.
// mu-law is not offered: the relay carries PCM only.
var ttsSampleRates = map[int]string{16_000: "16k", 8_000: "8k"}

// ttsDialects maps a session language onto Hamsa's `dialect` code, using the
// BCP-47 table of Hamsa's Voices Catalog API. Bare `ar` is Modern Standard
// Arabic; `ar-SA` is Hamsa's Saudi dialect, not its separate `ar-sa` Gulf
// code, because that is what the catalog tags Saudi voices with.
var ttsDialects = map[string]string{
	"ar": "msa", "ar-sa": "ksa", "ar-eg": "egy", "ar-ps": "pls", "ar-sy": "syr",
	"ar-iq": "irq", "ar-jo": "jor", "ar-lb": "leb", "ar-ae": "uae", "ar-bh": "bah",
	"ar-qa": "qat", "ar-kw": "kuw", "ar-om": "oma", "en": "en",
}

// TTSConfig controls local transport bounds. Provider identity, model, voice,
// and credential always come from the verified plan.
type TTSConfig struct {
	AdapterID        string
	HTTPClient       *http.Client
	EventBuffer      int
	AudioChunkBytes  int
	MaxResponseBytes int64
	MaxErrorBytes    int64
	// GracefulCloseIdleTimeout bounds inactivity after Close begins. It resets
	// whenever response bytes arrive, so progressing synthesis is not capped.
	GracefulCloseIdleTimeout time.Duration
	// HeaderTimeout bounds the wait for the response status line. It does not
	// bound the streamed body, which lasts as long as the utterance.
	HeaderTimeout         time.Duration
	AllowedEndpointHosts  []string
	AllowInsecureEndpoint bool
}

// TTSAdapter implements POST /v1/realtime/tts-stream, a chunked PCM body.
type TTSAdapter struct {
	id                       string
	httpClient               *http.Client
	eventBuffer              int
	audioChunkBytes          int
	maxResponseBytes         int64
	maxErrorBytes            int64
	gracefulCloseIdleTimeout time.Duration
	headerTimeout            time.Duration
	endpointPolicy           upstream.HTTPPolicy
}

// NewTTS validates the configuration and builds the adapter.
func NewTTS(config TTSConfig) (*TTSAdapter, error) {
	if config.AdapterID == "" {
		config.AdapterID = TTSAdapterID
	}
	if config.EventBuffer == 0 {
		config.EventBuffer = defaultTTSEventBuffer
	}
	if config.AudioChunkBytes == 0 {
		config.AudioChunkBytes = defaultAudioChunkBytes
	}
	if config.MaxResponseBytes == 0 {
		config.MaxResponseBytes = defaultMaxResponseBytes
	}
	if config.MaxErrorBytes == 0 {
		config.MaxErrorBytes = defaultMaxErrorBytes
	}
	if config.GracefulCloseIdleTimeout == 0 {
		config.GracefulCloseIdleTimeout = defaultCloseIdleTimeout
	}
	if config.HeaderTimeout == 0 {
		config.HeaderTimeout = defaultHeaderTimeout
	}
	if config.EventBuffer < 1 || config.AudioChunkBytes < 2 || config.MaxResponseBytes < 1 || config.MaxErrorBytes < 1 || config.GracefulCloseIdleTimeout < 0 || config.HeaderTimeout < 0 {
		return nil, errors.New("hamsa tts: event buffer, chunk size, response bounds and timeouts must be positive")
	}
	policy, err := upstream.NewHTTPPolicy(officialAPIHost, config.AllowedEndpointHosts, config.AllowInsecureEndpoint)
	if err != nil {
		return nil, err
	}
	return &TTSAdapter{
		id: config.AdapterID, httpClient: config.HTTPClient, eventBuffer: config.EventBuffer,
		audioChunkBytes: config.AudioChunkBytes, maxResponseBytes: config.MaxResponseBytes, maxErrorBytes: config.MaxErrorBytes,
		gracefulCloseIdleTimeout: config.GracefulCloseIdleTimeout, headerTimeout: config.HeaderTimeout, endpointPolicy: policy,
	}, nil
}

// ID returns the adapter identifier.
func (a *TTSAdapter) ID() string { return a.id }

// Open validates the plan. HTTP has no handshake, so the first request happens
// at CommitText.
func (a *TTSAdapter) Open(_ context.Context, request runtimepkg.AdapterRequest) (runtimepkg.ProviderStream, error) {
	stream, err := a.open(context.Background(), request)
	if err != nil {
		return nil, err
	}
	return stream, nil
}

func hamsaTTSRequest(request runtimepkg.AdapterRequest) (speechRequest, error) {
	if request.Kind != protocol.SessionKindTTS {
		return speechRequest{}, fmt.Errorf("hamsa tts supports tts sessions, got %q", request.Kind)
	}
	if request.Plan.Route.Provider != "hamsa" {
		return speechRequest{}, fmt.Errorf("hamsa tts adapter cannot open provider %q", request.Plan.Route.Provider)
	}
	if request.Plan.Route.Transport != protocol.TransportHTTP {
		return speechRequest{}, fmt.Errorf("hamsa tts requires http transport, got %q", request.Plan.Route.Transport)
	}
	if request.Media == nil {
		return speechRequest{}, errors.New("hamsa tts requires media configuration")
	}
	if err := request.Media.Validate(); err != nil {
		return speechRequest{}, fmt.Errorf("hamsa tts media: %w", err)
	}
	sampleRate, ok := ttsSampleRates[request.Media.SampleRateHz]
	if request.Media.Encoding != "pcm_s16le" || request.Media.Channels != 1 || !ok {
		return speechRequest{}, &runtimepkg.ProviderError{
			Code:    "unsupported_media",
			Message: fmt.Sprintf("Hamsa TTS emits mono pcm_s16le at 16000 or 8000 Hz, got %s/%d Hz/%d channels", request.Media.Encoding, request.Media.SampleRateHz, request.Media.Channels),
			Hint:    "Request mono pcm_s16le output at 16000 or 8000 Hz.",
		}
	}
	model := strings.TrimSpace(request.Plan.Route.Model)
	if _, ok := ttsModels[model]; !ok {
		return speechRequest{}, fmt.Errorf("hamsa tts does not support model %q", model)
	}
	dialect, err := ttsDialect(request.Options.Language)
	if err != nil {
		return speechRequest{}, err
	}
	return speechRequest{Dialect: dialect, SampleRate: sampleRate,
		Speaker: ttsVoice(request.Options.Voice, request.Plan.Route.Voice, dialect)}, nil
}

func (a *TTSAdapter) open(ctx context.Context, request runtimepkg.AdapterRequest) (*ttsStream, error) {
	template, err := hamsaTTSRequest(request)
	if err != nil {
		return nil, err
	}
	credential, err := requireAccountKey(request, "hamsa tts")
	if err != nil {
		return nil, err
	}
	endpoint, err := a.endpointPolicy.Parse(request.Plan.Route.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("hamsa tts endpoint: %w", err)
	}
	if endpoint.Path != ttsEndpointPath {
		return nil, fmt.Errorf("hamsa tts endpoint path must be %s, got %q", ttsEndpointPath, endpoint.Path)
	}
	streamCtx, cancel := context.WithCancel(ctx)
	return &ttsStream{
		beginBilling: request.BeginBilling,
		ctx:          streamCtx, cancel: cancel, events: make(chan runtimepkg.ProviderEvent, a.eventBuffer), responseProgress: make(chan struct{}, 1),
		httpClient: noRedirectClient(a.httpClient), endpoint: endpoint.String(), credential: credential,
		audioChunkBytes: a.audioChunkBytes, maxResponseBytes: a.maxResponseBytes, maxErrorBytes: a.maxErrorBytes,
		gracefulCloseIdleTimeout: a.gracefulCloseIdleTimeout, headerTimeout: a.headerTimeout,
		model: strings.TrimSpace(request.Plan.Route.Model), dialect: template.Dialect, sampleRate: template.SampleRate,
		bytesPerSecond: int64(request.Media.SampleRateHz) * 2, voice: template.Speaker,
	}, nil
}

// ttsDialect maps a session language onto Hamsa's dialect code. An absent
// language is Modern Standard Arabic, the dialect of the default voice.
func ttsDialect(language string) (string, error) {
	tag := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(language), "_", "-"))
	if tag == "" {
		return "msa", nil
	}
	if dialect, ok := ttsDialects[tag]; ok {
		return dialect, nil
	}
	if base, _, _ := strings.Cut(tag, "-"); base == "en" {
		return "en", nil
	}
	return "", &runtimepkg.ProviderError{
		Code:    "unsupported_language",
		Message: fmt.Sprintf("Hamsa TTS speaks Arabic dialects and English, got %q", language),
		Hint:    "Use ar for Modern Standard Arabic, a regional tag such as ar-EG or ar-SA for a dialect, or en.",
	}
}

// ttsVoice prefers the caller's speaker, then the control plane's, then the
// dialect's native voice. A planned voice equal to the catalog default is the
// catalog's fill, not a choice, so a non-MSA session swaps it for its dialect's
// voice. A speaker is a Hamsa voice name or a voice UUID, sent as is.
func ttsVoice(requested, planned, dialect string) string {
	if voice := strings.TrimSpace(requested); voice != "" {
		return voice
	}
	planned = strings.TrimSpace(planned)
	if planned != "" && !strings.EqualFold(planned, DefaultVoice) {
		return planned
	}
	if voice, ok := dialectVoices[dialect]; ok {
		return voice
	}
	return DefaultVoice
}

// noRedirectClient never follows a redirect: a 3xx would replay the key to a
// URL the endpoint policy never checked.
func noRedirectClient(client *http.Client) *http.Client {
	copied := *httpClient(client)
	copied.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &copied
}

type ttsStream struct {
	beginBilling     func(protocol.BillingObservation)
	ctx              context.Context
	cancel           context.CancelFunc
	events           chan runtimepkg.ProviderEvent
	responseProgress chan struct{}

	httpClient               *http.Client
	endpoint                 string
	credential               string
	audioChunkBytes          int
	maxResponseBytes         int64
	maxErrorBytes            int64
	gracefulCloseIdleTimeout time.Duration
	headerTimeout            time.Duration
	model                    string
	dialect                  string
	sampleRate               string
	bytesPerSecond           int64
	voice                    string
	prepared                 bool

	readers         sync.WaitGroup
	closeOnce       sync.Once
	closeErr        error
	stateMu         sync.Mutex
	closed          bool
	pending         strings.Builder
	inFlight        bool
	requestCancel   context.CancelFunc
	requestDone     chan struct{}
	canceled        bool
	billingSequence atomic.Uint64
}

func (s *ttsStream) Events() <-chan runtimepkg.ProviderEvent { return s.events }
func (s *ttsStream) WriteAudio(context.Context, []byte) error {
	return runtimepkg.ErrUnsupportedOperation
}
func (s *ttsStream) CommitAudio(context.Context) error { return runtimepkg.ErrUnsupportedOperation }

// AppendText buffers a fragment: the endpoint takes the whole utterance in
// one request, so the buffer is held to Hamsa's per-request ceiling.
func (s *ttsStream) AppendText(_ context.Context, text string) error {
	if s.prepared {
		return runtimepkg.ErrUnsupportedOperation
	}
	if text == "" {
		return errors.New("hamsa tts text is empty")
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.closed {
		return runtimepkg.ErrSessionClosed
	}
	if s.inFlight {
		return errors.New("hamsa tts previous utterance has not completed")
	}
	if utf8.RuneCountInString(s.pending.String())+utf8.RuneCountInString(text) > maxInputCharacters {
		return &runtimepkg.ProviderError{Code: "input_too_large", Message: "Hamsa TTS input exceeds 2000 characters", ProviderStatus: http.StatusRequestEntityTooLarge}
	}
	s.pending.WriteString(text)
	return nil
}

// speechRequest is the POST /v1/realtime/tts-stream body. mulaw is sent
// explicitly false because the PCM sampleRate cannot be combined with it.
type speechRequest struct {
	Text       string `json:"text"`
	Speaker    string `json:"speaker"`
	Dialect    string `json:"dialect"`
	Mulaw      bool   `json:"mulaw"`
	SampleRate string `json:"sampleRate"`
}

// hamsaError is the ErrorSchema every REST failure carries.
type hamsaError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// CommitText performs the synthesis request. It returns once the status line
// is known, so a rejection surfaces synchronously; audio then streams on
// Events until audio.done.
func (s *ttsStream) CommitText(ctx context.Context) error {
	if s.prepared {
		return runtimepkg.ErrUnsupportedOperation
	}
	return s.commitText(ctx, nil)
}

func (s *ttsStream) commitText(ctx context.Context, input *preparedTTSInput) error {
	text, requestCtx, requestCancel, done, err := s.beginRequest(input)
	if err != nil {
		return err
	}
	// Cancel a stalled header request when CommitText's caller cancels. Stop
	// the hook when this call returns so its scope does not own the audio body.
	stopCallerCancel := context.AfterFunc(ctx, requestCancel)
	defer stopCallerCancel()
	var payload []byte
	if input != nil {
		payload = []byte(input.payload)
	} else {
		payload, err = json.Marshal(speechRequest{Text: text, Speaker: s.voice, Dialect: s.dialect, SampleRate: s.sampleRate})
		if err != nil {
			s.abandonRequest(requestCancel, done)
			return err
		}
	}
	request, err := http.NewRequestWithContext(requestCtx, http.MethodPost, s.endpoint, bytes.NewReader(payload))
	if err != nil {
		s.abandonRequest(requestCancel, done)
		return err
	}
	request.Header.Set("Authorization", "Token "+s.credential)
	request.Header.Set("Content-Type", "application/json")
	if input != nil || s.beginBilling != nil {
		request.GetBody = nil
		request.Header.Set("Accept-Encoding", "identity")
	}
	// The runtime holds its provider lock across CommitText, so a vendor that
	// accepts the connection but never answers would wedge the session.
	var headerTimedOut atomic.Bool
	headerTimer := time.AfterFunc(s.headerTimeout, func() {
		headerTimedOut.Store(true)
		requestCancel()
	})
	billing := &protocol.BillingObservation{
		OperationID: fmt.Sprintf("synthesis-%d", s.billingSequence.Add(1)), Model: s.model,
		Mode: "streaming", Quantities: map[string]int64{"duration_seconds": 0},
	}
	if s.beginBilling != nil {
		s.beginBilling(billing.Clone())
	}
	response, err := s.httpClient.Do(request)
	// Stop reporting false means the callback ran or is running, so the
	// request context is cancelled even if headers arrived: that context also
	// carries the audio body, so the response cannot be used.
	if !headerTimer.Stop() {
		headerTimedOut.Store(true)
		if err == nil {
			_ = response.Body.Close()
			err = context.Canceled
		}
	}
	if err != nil {
		s.abandonRequest(requestCancel, done)
		if headerTimedOut.Load() {
			return &runtimepkg.ProviderError{Code: "request_timeout", Message: fmt.Sprintf("Hamsa TTS sent no response headers within %s", s.headerTimeout), Retryable: true, Cause: err}
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Hamsa TTS request could not be sent", Retryable: true, Cause: err}
	}
	billing.ProviderRequestID = strings.TrimSpace(response.Header.Get("X-Request-Id"))
	if s.beginBilling != nil && billing.ProviderRequestID != "" {
		if len(billing.ProviderRequestID) > 512 || len(response.Header.Values("X-Request-Id")) != 1 {
			_ = response.Body.Close()
			s.abandonRequest(requestCancel, done)
			return &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Hamsa returned an invalid request ID"}
		}
		s.beginBilling(billing.Clone())
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		providerErr := s.statusError(response, requestCancel)
		_ = response.Body.Close()
		s.abandonRequest(requestCancel, done)
		return providerErr
	}
	mediaType, params, mediaErr := mime.ParseMediaType(response.Header.Get("Content-Type"))
	fullPCM := input == nil && s.beginBilling == nil || upstream.FullIdentityResponse(response) && len(response.Header.Values("Content-Type")) == 1 &&
		slices.Contains([]string{"audio/pcm", "audio/wav", "audio/wave", "audio/x-wav"}, mediaType)
	if s.beginBilling != nil && !pcmParameters(params, s.bytesPerSecond/2) {
		fullPCM = false
	}
	if mediaErr != nil || !strings.HasPrefix(strings.ToLower(mediaType), "audio/") || !fullPCM {
		_ = response.Body.Close()
		s.abandonRequest(requestCancel, done)
		return &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Hamsa TTS returned an unexpected success content type", Retryable: true, ProviderStatus: response.StatusCode}
	}
	s.readers.Add(1)
	go s.readResponse(requestCtx, response, requestCancel, done, billing)
	return nil
}

// Bare media types are common. For declared parameters, qualify only the
// sample format the request can actually play and measure.
func pcmParameters(params map[string]string, rate int64) bool {
	for key, value := range params {
		switch key {
		case "rate":
			if value != strconv.FormatInt(rate, 10) {
				return false
			}
		case "codec":
			if !strings.EqualFold(value, "pcm16") && !strings.EqualFold(value, "pcm_s16le") {
				return false
			}
		case "channels":
			if value != "1" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// statusError reads the error body under the header timeout: the runtime holds
// its provider lock across CommitText, so a body that never finishes would
// wedge the session the same way missing headers would.
func (s *ttsStream) statusError(response *http.Response, requestCancel context.CancelFunc) error {
	bodyTimer := time.AfterFunc(s.headerTimeout, requestCancel)
	body, _ := io.ReadAll(io.LimitReader(response.Body, s.maxErrorBytes))
	bodyTimer.Stop()
	var detail hamsaError
	_ = json.Unmarshal(body, &detail)
	code, retryable := classifyStatus(response.StatusCode, detail.Message)
	message := fmt.Sprintf("Hamsa TTS rejected the synthesis request with status %d", response.StatusCode)
	if detail.Message != "" {
		message += ": " + detail.Message
	}
	providerErr := &runtimepkg.ProviderError{Code: code, Message: message, Retryable: retryable, ProviderStatus: response.StatusCode}
	if json.Valid(body) {
		providerErr.Extensions = extension(json.RawMessage(body))
	}
	return providerErr
}

// classifyStatus reads the message before the status: Hamsa answers an
// exhausted plan allowance with 429 and "usage limit", which is a quota no
// retry will clear, not a rate limit.
func classifyStatus(status int, message string) (string, bool) {
	if code, retryable := classifyErrorMessage(message); code != "provider_unavailable" {
		return code, retryable
	}
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return "authentication_failed", false
	case status == http.StatusPaymentRequired:
		return "provider_quota_exceeded", false
	case status == http.StatusTooManyRequests:
		return "provider_rate_limited", true
	case status >= 400 && status < 500:
		return "invalid_request", false
	default:
		return "provider_unavailable", true
	}
}

func (s *ttsStream) beginRequest(input *preparedTTSInput) (string, context.Context, context.CancelFunc, chan struct{}, error) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.closed {
		return "", nil, nil, nil, runtimepkg.ErrSessionClosed
	}
	if s.inFlight {
		return "", nil, nil, nil, errors.New("hamsa tts previous utterance has not completed")
	}
	text := s.pending.String()
	if input != nil {
		text = input.text
	}
	if strings.TrimSpace(text) == "" {
		return "", nil, nil, nil, errors.New("hamsa tts has no buffered text to synthesize")
	}
	requestCtx, requestCancel := context.WithCancel(s.ctx)
	done := make(chan struct{})
	s.pending.Reset()
	s.inFlight = true
	s.requestCancel = requestCancel
	s.requestDone = done
	s.canceled = false
	return text, requestCtx, requestCancel, done, nil
}

func (s *ttsStream) abandonRequest(cancel context.CancelFunc, done chan struct{}) {
	cancel()
	s.finishRequest(done)
	close(done)
}

// markIdle lets the next utterance begin while this request's reader is still
// publishing audio.done, so a caller that appends on audio.done is not
// refused. The request's cancel and done stay registered until its reader
// exits, so a graceful Close still waits for that final event.
func (s *ttsStream) markIdle(done chan struct{}) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.requestDone == done {
		s.inFlight = false
	}
}

// finishRequest clears the request identified by done, and only that one: a
// next utterance may already have replaced it.
func (s *ttsStream) finishRequest(done chan struct{}) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.requestDone != done {
		return
	}
	s.inFlight = false
	s.requestCancel = nil
	s.requestDone = nil
}

func (s *ttsStream) wasCanceled() bool {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	return s.canceled
}

// billedMilliseconds is the delivered audio at Hamsa's grain: whole seconds,
// rounded up per request.
func (s *ttsStream) billedMilliseconds(pcmBytes int64) int64 {
	milliseconds := (pcmBytes*1000 + s.bytesPerSecond - 1) / s.bytesPerSecond
	return (milliseconds + billingIncrementMS - 1) / billingIncrementMS * billingIncrementMS
}

// readResponse slices the chunked PCM body into sample-aligned audio frames as
// it arrives. Hamsa's chunk boundaries do not respect samples (an 8 kHz body
// measured 185,850 bytes), so an odd trailing byte is carried to the next read.
func (s *ttsStream) readResponse(requestCtx context.Context, response *http.Response, requestCancel context.CancelFunc, done chan struct{}, billing *protocol.BillingObservation) {
	defer func() {
		requestCancel()
		_ = response.Body.Close()
		s.finishRequest(done)
		close(done)
		s.readers.Done()
	}()
	snapshot := func(pcmBytes int64, complete bool) *protocol.BillingObservation {
		next := billing.Clone()
		next.Quantities["duration_seconds"] = s.billedMilliseconds(pcmBytes)
		next.Complete = complete
		return &next
	}
	reader := &io.LimitedReader{R: response.Body, N: s.maxResponseBytes + 1}
	buffer := make([]byte, s.audioChunkBytes)
	var header wavStripper
	if s.prepared || s.beginBilling != nil {
		header.preparedRate = uint32(s.bytesPerSecond / 2)
	}
	var carry []byte
	started := false
	var total, delivered int64
	// deliver emits the sample-aligned part of audio and carries an odd
	// trailing byte to the next read.
	deliver := func(audio []byte) bool {
		audio = append(carry, audio...)
		aligned := len(audio) &^ 1
		carry = append([]byte(nil), audio[aligned:]...)
		if aligned == 0 {
			return true
		}
		if !started {
			started = true
			if !s.emit(requestCtx, runtimepkg.ProviderEvent{Type: protocol.EventAudioStarted, Billing: snapshot(0, false)}) {
				return false
			}
		}
		delivered += int64(aligned)
		// Each frame carries the running snapshot, so a synthesis cancelled
		// mid-stream still leaves the duration Hamsa generated for it.
		return s.emit(requestCtx, runtimepkg.ProviderEvent{Type: protocol.EventAudioFrame, Audio: audio[:aligned], Billing: snapshot(delivered, false)})
	}
	for {
		count, err := reader.Read(buffer)
		if count > 0 {
			s.reportResponseProgress()
			total += int64(count)
			if total > s.maxResponseBytes {
				s.emit(requestCtx, runtimepkg.ProviderEvent{Billing: snapshot(delivered, false), Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Hamsa TTS response exceeded the configured limit", Retryable: true}})
				return
			}
			audio, headerErr := header.write(buffer[:count])
			if headerErr != nil {
				s.emit(requestCtx, runtimepkg.ProviderEvent{Billing: snapshot(delivered, false), Err: headerErr})
				return
			}
			if !deliver(audio) {
				return
			}
		}
		if err == nil {
			continue
		}
		if s.wasCanceled() || s.ctx.Err() != nil {
			return
		}
		if !errors.Is(err, io.EOF) {
			// A failure after the status line just cuts the chunked body, so a
			// torn read is a failed synthesis, never a short utterance.
			s.emit(requestCtx, runtimepkg.ProviderEvent{Billing: snapshot(delivered, false), Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Hamsa TTS audio stream ended unexpectedly", Retryable: true, Cause: err}})
			return
		}
		// A short body that reads as text is a rejection Hamsa sent with a 200
		// and did not charge for, never audio.
		if total < minAudioBytes && !started && textBody(header.header) {
			if s.beginBilling != nil && (!bytes.Equal(header.header, []byte("aborted")) || !upstream.CompleteBody(response, total)) {
				s.emit(requestCtx, runtimepkg.ProviderEvent{Billing: snapshot(0, false), Err: malformedWAV("Hamsa returned an unconfirmed synthesis response")})
				return
			}
			reason := strings.TrimSpace(string(header.header))
			s.emit(requestCtx, runtimepkg.ProviderEvent{Billing: snapshot(0, true), Err: &runtimepkg.ProviderError{Code: "invalid_request", Message: fmt.Sprintf("Hamsa TTS returned %q instead of audio; check that the speaker exists in the form given (voice name or catalog UUID)", reason)}})
			return
		}
		// A body shorter than a RIFF preamble is bare PCM still held by the
		// stripper; a RIFF container that never reached its data chunk is a
		// failure, never audio.
		tail, headerErr := header.flush()
		if headerErr != nil {
			s.emit(requestCtx, runtimepkg.ProviderEvent{Billing: snapshot(delivered, false), Err: headerErr})
			return
		}
		if !deliver(tail) {
			return
		}
		if !started {
			s.emit(requestCtx, runtimepkg.ProviderEvent{Billing: snapshot(0, false), Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Hamsa TTS completed without returning audio", Retryable: true}})
			return
		}
		if (s.prepared || s.beginBilling != nil) && (len(carry) != 0 || !header.complete(total) || !upstream.CompleteBody(response, total)) {
			s.emit(requestCtx, runtimepkg.ProviderEvent{Billing: snapshot(delivered, false), Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Hamsa TTS returned incomplete PCM audio", Retryable: true}})
			return
		}
		// Direct streams without native billing retain their historical byte handling.
		s.markIdle(done)
		s.emit(requestCtx, runtimepkg.ProviderEvent{Type: protocol.EventAudioDone, Billing: snapshot(delivered, true)})
		return
	}
}

func (s *ttsStream) reportResponseProgress() {
	select {
	case s.responseProgress <- struct{}{}:
	default:
	}
}

// emit does not let Close interrupt a blocked send: a runtime still draining
// events must receive every frame and audio.done. The graceful-close idle
// timer cancels s.ctx if the consumer is abandoned; Cancel interrupts just
// this request through requestCtx.
func (s *ttsStream) emit(requestCtx context.Context, event runtimepkg.ProviderEvent) bool {
	select {
	case s.events <- event:
		s.reportResponseProgress()
		return true
	case <-requestCtx.Done():
		return false
	case <-s.ctx.Done():
		return false
	}
}

// Cancel discards buffered text and aborts an in-flight synthesis. HTTP has no
// cancel message; dropping the request is the only way to stop generation.
func (s *ttsStream) Cancel(ctx context.Context) error {
	s.stateMu.Lock()
	s.pending.Reset()
	closed := s.closed
	cancel, done := s.requestCancel, s.requestDone
	if cancel != nil {
		s.canceled = true
	}
	s.stateMu.Unlock()
	if cancel == nil {
		if closed {
			return runtimepkg.ErrSessionClosed
		}
		return nil
	}
	cancel()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.ctx.Done():
		return nil
	}
}

// Close lets an in-flight synthesis finish so its audio is delivered, then
// releases the stream.
func (s *ttsStream) Close(ctx context.Context) error { return s.shutdown(ctx, true) }

// Abort tears the stream down immediately after a terminal runtime failure.
func (s *ttsStream) Abort(context.Context) error { return s.shutdown(context.Background(), false) }

func (s *ttsStream) shutdown(ctx context.Context, graceful bool) error {
	s.closeOnce.Do(func() {
		s.stateMu.Lock()
		s.closed = true
		s.pending.Reset()
		done := s.requestDone
		s.stateMu.Unlock()
		if graceful && done != nil {
			s.closeErr = s.waitForRequest(ctx, done)
		}
		s.cancel()
		s.readers.Wait()
		close(s.events)
	})
	return s.closeErr
}

func (s *ttsStream) waitForRequest(ctx context.Context, done <-chan struct{}) error {
	timer := time.NewTimer(s.gracefulCloseIdleTimeout)
	defer timer.Stop()
	for {
		select {
		case <-done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-s.responseProgress:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(s.gracefulCloseIdleTimeout)
		case <-timer.C:
			select {
			case <-done:
				return nil
			default:
			}
			return &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Hamsa TTS response stalled during graceful close", Retryable: true, Cause: context.DeadlineExceeded}
		}
	}
}

// wavStripper passes bare PCM through and removes a RIFF/WAVE container if
// one leads the body. The API reference contradicts itself (its prose says no
// header, its sample shows `RIFF` with 0xFFFFFFFF sizes); live responses on
// 2026-10-07 were bare PCM, so the header is tolerated, never required.
type wavStripper struct {
	header        []byte
	decided       bool
	preparedRate  uint32
	containerEnd  int64
	dataRemaining int64
	finiteData    bool
	trailer       wavTrailer
}

func (w *wavStripper) write(chunk []byte) ([]byte, *runtimepkg.ProviderError) {
	if w.decided {
		return w.audio(chunk)
	}
	w.header = append(w.header, chunk...)
	// Hold minAudioBytes, not just the 12-byte RIFF preamble, so a short text
	// rejection such as "aborted" is still whole when the body ends.
	if len(w.header) < minAudioBytes {
		return nil, nil
	}
	if string(w.header[0:4]) != "RIFF" || string(w.header[8:12]) != "WAVE" {
		if w.preparedRate != 0 && unsupportedAudioContainer(w.header) {
			return nil, malformedWAV("Hamsa TTS returned a malformed WAV container")
		}
		w.decided = true
		payload := w.header
		w.header = nil
		return payload, nil
	}
	cursor := 12
	sawFormat := false
	for {
		if cursor+8 > len(w.header) {
			if cursor+8 > maxWAVHeaderBytes {
				return nil, malformedWAV("Hamsa TTS returned a WAV header with no data chunk")
			}
			return nil, nil
		}
		id := string(w.header[cursor : cursor+4])
		size := int64(binary.LittleEndian.Uint32(w.header[cursor+4 : cursor+8]))
		body := cursor + 8
		if id == "data" {
			if w.preparedRate != 0 {
				if !sawFormat || !w.prepareData(body, size) {
					return nil, malformedWAV("Hamsa TTS returned invalid prepared WAV lengths")
				}
			}
			w.decided = true
			payload := w.header[body:]
			w.header = nil
			return w.audio(payload)
		}
		// RIFF chunks are word aligned: an odd size is followed by a pad byte.
		next := int64(body) + size + (size & 1)
		if next > maxWAVHeaderBytes {
			return nil, malformedWAV("Hamsa TTS returned a malformed WAV header")
		}
		if w.preparedRate != 0 && id == "fmt " {
			if sawFormat || size < 16 {
				return nil, malformedWAV("Hamsa TTS returned an invalid WAV format chunk")
			}
			if body+16 > len(w.header) {
				return nil, nil
			}
			if !monoPCM16(w.header[body:body+16], w.preparedRate) {
				return nil, malformedWAV("Hamsa TTS returned an incompatible WAV format")
			}
			sawFormat = true
		}
		cursor = int(next)
	}
}

// These file signatures denote containers whose bytes are not raw PCM.
func unsupportedAudioContainer(b []byte) bool {
	if len(b) < 4 {
		return false
	}
	switch string(b[:4]) {
	case "RIFF", "RIFX", "RF64", "BW64", "FORM", "OggS", "fLaC", ".snd", "caff":
		return true
	}
	return bytes.HasPrefix(b, []byte("ID3")) || len(b) >= 8 && string(b[4:8]) == "ftyp"
}

func monoPCM16(format []byte, sampleRate uint32) bool {
	return binary.LittleEndian.Uint16(format[0:2]) == 1 &&
		binary.LittleEndian.Uint16(format[2:4]) == 1 &&
		binary.LittleEndian.Uint32(format[4:8]) == sampleRate &&
		binary.LittleEndian.Uint32(format[8:12]) == sampleRate*2 &&
		binary.LittleEndian.Uint16(format[12:14]) == 2 &&
		binary.LittleEndian.Uint16(format[14:16]) == 16
}

func (w *wavStripper) prepareData(offset int, size int64) bool {
	const streamingSize = 0xffffffff
	riffSize := int64(binary.LittleEndian.Uint32(w.header[4:8]))
	if riffSize != streamingSize {
		w.containerEnd = riffSize + 8
	}
	// Hamsa documents all-ones sizes for streaming. A finite container
	// cannot honestly contain an unbounded data chunk.
	if size == streamingSize {
		return w.containerEnd == 0
	}
	if size == 0 || size&1 != 0 || w.containerEnd != 0 && int64(offset)+size > w.containerEnd {
		return false
	}
	w.finiteData = true
	w.dataRemaining = size
	return true
}

func (w *wavStripper) audio(chunk []byte) ([]byte, *runtimepkg.ProviderError) {
	if !w.finiteData {
		return chunk, nil
	}
	n := min(int64(len(chunk)), w.dataRemaining)
	w.dataRemaining -= n
	if !w.trailer.consume(chunk[n:]) {
		return nil, malformedWAV("Hamsa TTS returned malformed trailing WAV chunks")
	}
	return chunk[:n], nil
}

func (w *wavStripper) complete(bytesRead int64) bool {
	return w.dataRemaining == 0 && w.trailer.complete() && (w.containerEnd == 0 || bytesRead == w.containerEnd)
}

// wavTrailer checks RIFF framing after finite audio without buffering metadata.
type wavTrailer struct {
	header    [8]byte
	used      int
	remaining int64
}

func (w *wavTrailer) consume(chunk []byte) bool {
	for len(chunk) > 0 {
		if w.remaining > 0 {
			n := min(int64(len(chunk)), w.remaining)
			w.remaining -= n
			chunk = chunk[n:]
			continue
		}
		n := copy(w.header[w.used:], chunk)
		chunk = chunk[n:]
		w.used += n
		if w.used < len(w.header) {
			continue
		}
		id := w.header[:4]
		for _, character := range id {
			if character < ' ' || character > '~' {
				return false
			}
		}
		if string(id) == "data" || string(id) == "fmt " {
			return false
		}
		size := int64(binary.LittleEndian.Uint32(w.header[4:]))
		w.remaining = size + (size & 1)
		w.used = 0
	}
	return true
}

func (w *wavTrailer) complete() bool {
	return w.used == 0 && w.remaining == 0
}

// flush returns bytes still held while undecided. Only a body that ended
// before minAudioBytes can leave them as PCM; anything longer was a RIFF
// container that ended before its data chunk.
func (w *wavStripper) flush() ([]byte, *runtimepkg.ProviderError) {
	if w.decided {
		return nil, nil
	}
	w.decided = true
	payload := w.header
	w.header = nil
	if len(payload) >= minAudioBytes || bytes.HasPrefix(payload, []byte("RIFF")) || w.preparedRate != 0 && unsupportedAudioContainer(payload) {
		return nil, malformedWAV("Hamsa TTS returned a WAV header with no data chunk")
	}
	return payload, nil
}

// textBody reports whether a short body is printable text rather than PCM.
func textBody(body []byte) bool {
	if len(body) == 0 || !utf8.Valid(body) {
		return false
	}
	for _, r := range string(body) {
		if r < 0x20 && r != '\n' && r != '\r' && r != '\t' {
			return false
		}
	}
	return true
}

func malformedWAV(message string) *runtimepkg.ProviderError {
	return &runtimepkg.ProviderError{Code: "provider_unavailable", Message: message, Retryable: true}
}
