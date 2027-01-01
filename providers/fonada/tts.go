package fonada

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"mime/multipart"
	"net/http"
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
	// TTSAdapterID identifies the Klone v3 Flash streaming implementation.
	TTSAdapterID = "fonada.tts.v1"
	// TTSEndpoint is the chunked HTTP synthesis endpoint.
	TTSEndpoint = "https://api.fonada.ai/v1/text-to-speech/stream"
	// TTSModel is the only model the stream endpoint serves.
	TTSModel = "klone_v3_flash"
	// DefaultVoice is Ashutosh, a male Hindi voice. share_id is required on
	// every request, so it fills in when neither the caller nor the plan names
	// a voice.
	DefaultVoice = "oWtnGZeg"
	// DefaultLanguage fills in when the caller names no language. The field is
	// required and FonadaLabs does not detect the language.
	DefaultLanguage = "hi"

	ttsPath        = "/v1/text-to-speech/stream"
	ttsExtensionID = "api.fonada.ai/v1/text-to-speech"
	// maxInputRunes is the documented cap on text, in characters.
	maxInputRunes   = 5_000
	ttsSampleRateHz = 24_000
	// creditsPerCharacter is the charge for a 1x voice: INR 6, or 500 credits,
	// per 10,000 characters.
	creditsPerCharacter = 0.05

	defaultTTSEventBuffer         = 32
	defaultTTSAudioChunkBytes     = 8 << 10
	defaultTTSMaxResponseBytes    = 64 << 20
	defaultTTSMaxErrorBytes       = 8 << 10
	defaultTTSHeaderTimeout       = 10 * time.Second
	defaultTTSResponseIdleTimeout = 10 * time.Second
	defaultTTSCloseIdleTimeout    = 30 * time.Second
	maxRetryAfterSeconds          = 3600
)

// ttsLanguages are the twelve documented codes (read 2027-01-01). FonadaLabs
// answers any other with 400 invalid_language.
var ttsLanguages = map[string]struct{}{
	"bn": {}, "en": {}, "gu": {}, "hi": {}, "kn": {}, "ml": {},
	"mr": {}, "or": {}, "pa": {}, "ta": {}, "te": {}, "ur": {},
}

// managedVoices are the voices confirmed to cost the 1x rate. A paid Voice
// Arena voice multiplies the price per character and no endpoint reports the
// multiplier before a charge, so a managed session takes these only. A caller
// on its own key pays FonadaLabs directly and may send any share_id.
var managedVoices = map[string]struct{}{
	DefaultVoice: {}, "HPSMcrsw": {}, "tIzUupQH": {}, "C7PG7ACq": {},
}

// TTSConfig controls local transport bounds. Provider identity, model, voice
// and credential always come from the verified plan.
type TTSConfig struct {
	AdapterID        string
	HTTPClient       *http.Client
	EventBuffer      int
	AudioChunkBytes  int
	MaxResponseBytes int64
	MaxErrorBytes    int64
	// HeaderTimeout bounds the wait for the response status line.
	HeaderTimeout time.Duration
	// ResponseIdleTimeout bounds each read of the audio body, so a body that
	// stalls fails the utterance instead of holding it open.
	ResponseIdleTimeout time.Duration
	// GracefulCloseIdleTimeout bounds inactivity after Close begins. It resets
	// whenever audio arrives or an event is delivered.
	GracefulCloseIdleTimeout time.Duration
	AllowedEndpointHosts     []string
	AllowInsecureEndpoint    bool
}

// TTSAdapter implements POST /v1/text-to-speech/stream: one multipart request
// per utterance, answered with chunked headerless PCM.
type TTSAdapter struct {
	config         TTSConfig
	endpointPolicy upstream.HTTPPolicy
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
		config.AudioChunkBytes = defaultTTSAudioChunkBytes
	}
	if config.MaxResponseBytes == 0 {
		config.MaxResponseBytes = defaultTTSMaxResponseBytes
	}
	if config.MaxErrorBytes == 0 {
		config.MaxErrorBytes = defaultTTSMaxErrorBytes
	}
	if config.HeaderTimeout == 0 {
		config.HeaderTimeout = defaultTTSHeaderTimeout
	}
	if config.ResponseIdleTimeout == 0 {
		config.ResponseIdleTimeout = defaultTTSResponseIdleTimeout
	}
	if config.GracefulCloseIdleTimeout == 0 {
		config.GracefulCloseIdleTimeout = defaultTTSCloseIdleTimeout
	}
	if config.EventBuffer < 1 || config.AudioChunkBytes < 1 || config.MaxResponseBytes < 1 || config.MaxErrorBytes < 1 ||
		config.HeaderTimeout < 0 || config.ResponseIdleTimeout < 0 || config.GracefulCloseIdleTimeout < 0 {
		return nil, errors.New("fonada tts: event buffer, chunk size, response bounds and timeouts must be positive")
	}
	policy, err := upstream.NewHTTPPolicy(officialAPIHost, config.AllowedEndpointHosts, config.AllowInsecureEndpoint)
	if err != nil {
		return nil, err
	}
	// A redirect would replay the API key to a URL the endpoint policy never
	// checked, so none is followed.
	client := http.Client{}
	if config.HTTPClient != nil {
		client = *config.HTTPClient
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	config.HTTPClient = &client
	return &TTSAdapter{config: config, endpointPolicy: policy}, nil
}

// ID returns the adapter identifier.
func (a *TTSAdapter) ID() string { return a.config.AdapterID }

// Open validates the plan. HTTP has no handshake, so the first request happens
// at CommitText.
func (a *TTSAdapter) Open(_ context.Context, request runtimepkg.AdapterRequest) (runtimepkg.ProviderStream, error) {
	route := request.Plan.Route
	if request.Kind != protocol.SessionKindTTS {
		return nil, fmt.Errorf("fonada tts supports tts sessions, got %q", request.Kind)
	}
	if route.Provider != ProviderName {
		return nil, fmt.Errorf("fonada tts adapter cannot open provider %q", route.Provider)
	}
	if route.Transport != protocol.TransportHTTP {
		return nil, fmt.Errorf("fonada tts requires http transport, got %q", route.Transport)
	}
	if request.Media == nil {
		return nil, errors.New("fonada tts requires media configuration")
	}
	if err := request.Media.Validate(); err != nil {
		return nil, fmt.Errorf("fonada tts media: %w", err)
	}
	if request.Media.Encoding != "pcm_s16le" || request.Media.Channels != 1 || request.Media.SampleRateHz != ttsSampleRateHz {
		return nil, &runtimepkg.ProviderError{
			Code:    "unsupported_media",
			Message: fmt.Sprintf("FonadaLabs TTS emits mono pcm_s16le at %d Hz, got %s/%d Hz/%d channels", ttsSampleRateHz, request.Media.Encoding, request.Media.SampleRateHz, request.Media.Channels),
			Hint:    "Request mono pcm_s16le output at 24000 Hz.",
		}
	}
	if model := strings.TrimSpace(route.Model); model != TTSModel {
		return nil, fmt.Errorf("fonada tts does not support model %q", model)
	}
	language, err := ttsLanguage(request.Options.Language)
	if err != nil {
		return nil, err
	}
	managed := request.Plan.Execution.CredentialSource != protocol.CredentialsBYOK
	voice, err := ttsVoice(request.Options.Voice, route.Voice, managed)
	if err != nil {
		return nil, err
	}
	credential := route.Credential
	if credential == nil || strings.TrimSpace(credential.Value) == "" ||
		(credential.Kind != protocol.CredentialBearer && !(request.Plan.Execution.ProviderRoute == protocol.RouteSpekoRelay && credential.Kind == protocol.CredentialRelayAccess)) {
		return nil, errors.New("fonada tts requires an api key credential")
	}
	endpoint, err := a.endpointPolicy.Parse(route.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("fonada tts endpoint: %w", err)
	}
	if endpoint.Path != ttsPath {
		return nil, fmt.Errorf("fonada tts endpoint path must be %s, got %q", ttsPath, endpoint.Path)
	}
	streamCtx, cancel := context.WithCancel(context.Background())
	return &ttsStream{
		ctx: streamCtx, cancel: cancel, config: a.config,
		events: make(chan runtimepkg.ProviderEvent, a.config.EventBuffer), progress: make(chan struct{}, 1),
		endpoint: endpoint.String(), credential: strings.TrimSpace(credential.Value),
		voice: voice, language: language, managed: managed,
	}, nil
}

// ttsLanguage maps a BCP-47 tag to a documented code. An empty tag or "auto"
// becomes DefaultLanguage.
func ttsLanguage(language string) (string, error) {
	tag := strings.ToLower(strings.TrimSpace(language))
	if tag == "" || tag == "auto" {
		return DefaultLanguage, nil
	}
	base, _, _ := strings.Cut(strings.ReplaceAll(tag, "_", "-"), "-")
	if _, ok := ttsLanguages[base]; ok {
		return base, nil
	}
	return "", &runtimepkg.ProviderError{
		Code:    "unsupported_language",
		Message: fmt.Sprintf("FonadaLabs Klone v3 Flash does not speak %q", strings.TrimSpace(language)),
		Hint:    "Send one of bn, en, gu, hi, kn, ml, mr, or, pa, ta, te or ur, or route the text to another provider.",
	}
}

// ttsVoice prefers the caller's choice, then the control plane's, then the
// package default, and holds a managed session to the 1x voices.
func ttsVoice(requested, planned string, managed bool) (string, error) {
	voice := strings.TrimSpace(requested)
	if voice == "" {
		voice = strings.TrimSpace(planned)
	}
	if voice == "" {
		voice = DefaultVoice
	}
	if _, ok := managedVoices[voice]; managed && !ok {
		return "", &runtimepkg.ProviderError{
			Code:    "invalid_request",
			Message: fmt.Sprintf("FonadaLabs voice %q is not available on Speko's account", voice),
			Hint:    "Use voice oWtnGZeg, HPSMcrsw, tIzUupQH or C7PG7ACq, or bring your own FonadaLabs key to use another voice.",
		}
	}
	return voice, nil
}

type ttsStream struct {
	ctx      context.Context
	cancel   context.CancelFunc
	config   TTSConfig
	events   chan runtimepkg.ProviderEvent
	progress chan struct{}

	endpoint   string
	credential string
	voice      string
	language   string
	managed    bool

	readers         sync.WaitGroup
	closeOnce       sync.Once
	closeErr        error
	billingSequence atomic.Uint64

	stateMu       sync.Mutex
	closed        bool
	pending       strings.Builder
	pendingRunes  int
	inFlight      bool
	requestCancel context.CancelFunc
	requestDone   chan struct{}
	canceled      bool
}

func (s *ttsStream) Events() <-chan runtimepkg.ProviderEvent { return s.events }
func (s *ttsStream) WriteAudio(context.Context, []byte) error {
	return runtimepkg.ErrUnsupportedOperation
}
func (s *ttsStream) CommitAudio(context.Context) error { return runtimepkg.ErrUnsupportedOperation }

// AppendText buffers a fragment: the endpoint takes the whole utterance in one
// request. Text past the cap is refused rather than split, because a cut
// mid-sentence would be voiced as two utterances.
func (s *ttsStream) AppendText(_ context.Context, text string) error {
	if text == "" {
		return errors.New("fonada tts text is empty")
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.closed {
		return runtimepkg.ErrSessionClosed
	}
	if s.inFlight {
		return errors.New("fonada tts previous utterance has not completed")
	}
	runes := utf8.RuneCountInString(text)
	if s.pendingRunes+runes > maxInputRunes {
		return &runtimepkg.ProviderError{
			Code: "input_too_large", Message: fmt.Sprintf("FonadaLabs TTS input exceeds %d characters", maxInputRunes),
			Hint:           "Commit the text in utterances of at most 5000 characters, for example one sentence or paragraph at a time.",
			ProviderStatus: http.StatusRequestEntityTooLarge,
		}
	}
	s.pending.WriteString(text)
	s.pendingRunes += runes
	return nil
}

// ttsRequest is one utterance in flight. ctx ends when the utterance is
// cancelled and bounds its events. httpCtx is its child and bounds the HTTP
// exchange, so a timeout can stop the exchange and still report its error.
type ttsRequest struct {
	ctx        context.Context
	cancel     context.CancelFunc
	httpCtx    context.Context
	httpCancel context.CancelFunc
	done       chan struct{}
	text       string
	characters int64
	billing    protocol.BillingObservation
}

// observation is the request's billing evidence. FonadaLabs bills the input
// characters once audio starts and refunds a request that fails before, so the
// count appears only when one of the two is known.
func (r *ttsRequest) observation(characters int64, complete bool) *protocol.BillingObservation {
	observation := r.billing.Clone()
	observation.Quantities = map[string]int64{"characters": characters * 1000}
	observation.Complete = complete
	return &observation
}

// pendingObservation is the evidence while the charge is unknown.
func (r *ttsRequest) pendingObservation() *protocol.BillingObservation {
	observation := r.billing.Clone()
	return &observation
}

// CommitText performs the synthesis request. It returns once the response
// headers are known, so a rejection surfaces synchronously; audio then streams
// on Events until audio.done.
func (s *ttsStream) CommitText(ctx context.Context) error {
	request, err := s.beginRequest()
	if err != nil {
		return err
	}
	// Until the audio body takes over, the caller's cancel stops the request.
	stopCallerCancel := context.AfterFunc(ctx, request.httpCancel)
	defer stopCallerCancel()
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	for _, field := range [][2]string{
		{"text", request.text}, {"model", TTSModel}, {"language", s.language},
		{"share_id", s.voice}, {"output_audio_codec", "pcm"},
	} {
		if err := form.WriteField(field[0], field[1]); err != nil {
			s.abandonRequest(request)
			return err
		}
	}
	if err := form.Close(); err != nil {
		s.abandonRequest(request)
		return err
	}
	httpRequest, err := http.NewRequestWithContext(request.httpCtx, http.MethodPost, s.endpoint, &body)
	if err != nil {
		s.abandonRequest(request)
		return err
	}
	httpRequest.Header.Set("Authorization", "Bearer "+s.credential)
	httpRequest.Header.Set("Content-Type", form.FormDataContentType())
	httpRequest.Header.Set("Accept", "audio/pcm, application/json")
	// The operation is registered before the POST, so a dispatched request is
	// never missing from the billing report.
	if !s.emitBilling(request, request.pendingObservation()) {
		s.abandonRequest(request)
		return runtimepkg.ErrSessionClosed
	}
	// The runtime holds its provider lock across CommitText, so a vendor that
	// accepts the connection but never answers would wedge the session.
	var headerTimedOut atomic.Bool
	headerTimer := time.AfterFunc(s.config.HeaderTimeout, func() {
		headerTimedOut.Store(true)
		request.httpCancel()
	})
	response, err := s.config.HTTPClient.Do(httpRequest)
	// Stop reporting false means the exchange's context is cancelled even if the
	// headers arrived: it also carries the audio body, so the response cannot
	// be used.
	if !headerTimer.Stop() {
		headerTimedOut.Store(true)
		if err == nil {
			_ = response.Body.Close()
			err = context.Canceled
		}
	}
	if err != nil {
		s.abandonRequest(request)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if headerTimedOut.Load() {
			return &runtimepkg.ProviderError{Code: "request_timeout", Message: fmt.Sprintf("FonadaLabs TTS sent no response headers within %s", s.config.HeaderTimeout), Retryable: true, Cause: err}
		}
		return &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "FonadaLabs TTS request could not be sent", Retryable: true, Cause: err}
	}
	request.billing.ProviderRequestID = strings.TrimSpace(response.Header.Get("X-Request-Id"))
	if response.StatusCode < 200 || response.StatusCode > 299 {
		// The header timer has stopped, so the error body gets its own bound. A
		// body cut off by it still classifies from the status.
		bodyTimer := time.AfterFunc(s.config.HeaderTimeout, request.httpCancel)
		raw, _ := io.ReadAll(io.LimitReader(response.Body, s.config.MaxErrorBytes))
		bodyTimer.Stop()
		_ = response.Body.Close()
		// An error before audio is refunded, so a refusal is a verified zero.
		s.emitBilling(request, request.observation(0, true))
		s.abandonRequest(request)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return ttsStatusError(response.StatusCode, raw)
	}
	s.emitBilling(request, request.pendingObservation())
	if err := validateTTSResponse(response); err != nil {
		_ = response.Body.Close()
		s.abandonRequest(request)
		return err
	}
	if !stopCallerCancel() {
		// The caller cancelled as the headers arrived, and with it the exchange
		// that carries the audio body.
		_ = response.Body.Close()
		s.abandonRequest(request)
		return ctx.Err()
	}
	s.readers.Add(1)
	go s.readResponse(request, response)
	return nil
}

func (s *ttsStream) beginRequest() (*ttsRequest, error) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.closed {
		return nil, runtimepkg.ErrSessionClosed
	}
	if s.inFlight {
		return nil, errors.New("fonada tts previous utterance has not completed")
	}
	if s.pendingRunes == 0 {
		return nil, fmt.Errorf("fonada tts has no buffered text to synthesize: %w", runtimepkg.ErrNothingToCommit)
	}
	requestCtx, cancel := context.WithCancel(s.ctx)
	httpCtx, httpCancel := context.WithCancel(requestCtx)
	request := &ttsRequest{
		ctx: requestCtx, cancel: cancel, httpCtx: httpCtx, httpCancel: httpCancel, done: make(chan struct{}),
		text: s.pending.String(), characters: int64(s.pendingRunes),
		billing: protocol.BillingObservation{
			OperationID: fmt.Sprintf("synthesis-%d", s.billingSequence.Add(1)), Model: TTSModel, Mode: "streaming",
			Quantities: map[string]int64{},
		},
	}
	s.resetPending()
	s.inFlight = true
	s.requestCancel = cancel
	s.requestDone = request.done
	s.canceled = false
	return request, nil
}

// resetPending drops the buffered text. The caller holds stateMu.
func (s *ttsStream) resetPending() {
	s.pending.Reset()
	s.pendingRunes = 0
}

func (s *ttsStream) abandonRequest(request *ttsRequest) {
	request.cancel()
	s.releaseRequest(request.done)
	close(request.done)
}

// freeSlot lets the next utterance start while the request that owns done
// still sends its last event. The request's cancel function stays reachable
// until releaseRequest, so a Cancel that arrives while that send waits on a
// full event channel still stops the request and its last event.
func (s *ttsStream) freeSlot(done chan struct{}) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.requestDone == done {
		s.inFlight = false
	}
}

// releaseRequest clears the request that owns done, once its reader has
// stopped. It leaves a newer request alone, so the deferred cleanup can run
// after the caller has started the next utterance.
func (s *ttsStream) releaseRequest(done chan struct{}) {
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

// readResponse slices the streamed PCM into audio frames as it arrives. Frames
// carry whole samples: an odd byte left by a chunk boundary waits for the next
// read.
func (s *ttsStream) readResponse(request *ttsRequest, response *http.Response) {
	defer func() {
		request.cancel()
		_ = response.Body.Close()
		s.releaseRequest(request.done)
		close(request.done)
		s.readers.Done()
	}()
	started := false
	// finish publishes the request's last event. The slot is freed first: a
	// caller that reacts to audio.done by starting the next utterance must not
	// find this one still in flight.
	finish := func(event runtimepkg.ProviderEvent) {
		s.freeSlot(request.done)
		s.emit(request.ctx, event)
	}
	fail := func(code, message string, cause error) {
		billing := request.pendingObservation()
		if started {
			billing = request.observation(request.characters, false)
		}
		finish(runtimepkg.ProviderEvent{Billing: billing, Err: &runtimepkg.ProviderError{Code: code, Message: message, Retryable: true, Cause: cause}})
	}
	data, _ := json.Marshal(map[string]any{"provider_request_id": request.billing.ProviderRequestID, "sample_rate_hz": ttsSampleRateHz})
	buffer := make([]byte, s.config.AudioChunkBytes)
	var carry []byte
	var total int64
	for {
		var stalled atomic.Bool
		timer := time.AfterFunc(s.config.ResponseIdleTimeout, func() {
			stalled.Store(true)
			request.httpCancel()
		})
		count, err := response.Body.Read(buffer)
		if !timer.Stop() {
			stalled.Store(true)
		}
		if s.wasCanceled() || s.ctx.Err() != nil {
			return
		}
		if stalled.Load() {
			fail("request_timeout", fmt.Sprintf("FonadaLabs TTS audio stalled for %s", s.config.ResponseIdleTimeout), context.DeadlineExceeded)
			return
		}
		if count > 0 {
			s.reportProgress()
			total += int64(count)
			if total > s.config.MaxResponseBytes {
				fail("provider_unavailable", "FonadaLabs TTS response exceeded the configured limit", nil)
				return
			}
			audio := append(carry, buffer[:count]...)
			carry = nil
			if len(audio)%2 == 1 {
				carry = []byte{audio[len(audio)-1]}
				audio = audio[:len(audio)-1]
			}
			if len(audio) > 0 {
				if !started {
					started = true
					if !s.emit(request.ctx, runtimepkg.ProviderEvent{Type: protocol.EventAudioStarted, Data: data, Billing: request.observation(request.characters, false)}) {
						return
					}
				}
				if !s.emit(request.ctx, runtimepkg.ProviderEvent{Type: protocol.EventAudioFrame, Data: data, Audio: audio}) {
					return
				}
			}
		}
		switch {
		case err == nil:
			continue
		case !errors.Is(err, io.EOF):
			// An error after audio starts ends the stream early, so a torn read
			// is a failed synthesis, never a short utterance.
			fail("provider_unavailable", "FonadaLabs TTS audio stream ended unexpectedly", err)
		case !started:
			fail("provider_unavailable", "FonadaLabs TTS completed without returning audio", nil)
		case len(carry) > 0:
			fail("provider_unavailable", "FonadaLabs TTS audio ended mid-sample", nil)
		default:
			finish(runtimepkg.ProviderEvent{Type: protocol.EventAudioDone, Data: data, Billing: request.observation(request.characters, !s.overcharged(response, request.characters))})
		}
		return
	}
}

// overcharged reports a managed request that cost more credits than its
// characters at the 1x rate: a paid voice or a price change. Its evidence stays
// incomplete, so the difference reaches reconciliation instead of settling as
// an exact cost.
func (s *ttsStream) overcharged(response *http.Response, characters int64) bool {
	credits, err := strconv.ParseFloat(strings.TrimSpace(response.Header.Get("X-Credits-Used")), 64)
	return s.managed && err == nil && credits > float64(characters)*creditsPerCharacter+0.01
}

func (s *ttsStream) reportProgress() {
	select {
	case s.progress <- struct{}{}:
	default:
	}
}

// emitBilling publishes billing evidence outside the audio events, with the
// vendor's request ID once the headers have named one.
func (s *ttsStream) emitBilling(request *ttsRequest, billing *protocol.BillingObservation) bool {
	event := runtimepkg.ProviderEvent{Type: protocol.EventUsageObserved, Billing: billing}
	if billing.ProviderRequestID != "" {
		event.Data, _ = json.Marshal(map[string]any{"provider_request_id": billing.ProviderRequestID})
	}
	return s.emit(request.ctx, event)
}

// emit does not let Close interrupt a blocked send: a runtime still draining
// events must receive every frame and audio.done. The graceful-close idle timer
// cancels s.ctx if the consumer is abandoned; Cancel interrupts just this
// request through its context.
func (s *ttsStream) emit(ctx context.Context, event runtimepkg.ProviderEvent) bool {
	select {
	case s.events <- event:
		s.reportProgress()
		return true
	case <-ctx.Done():
		return false
	case <-s.ctx.Done():
		return false
	}
}

// Cancel discards buffered text and aborts an in-flight synthesis. HTTP has no
// cancel message; dropping the request is the only way to stop generation.
func (s *ttsStream) Cancel(ctx context.Context) error {
	s.stateMu.Lock()
	s.resetPending()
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

// Close lets every reader finish so its audio and audio.done are delivered,
// then releases the stream.
func (s *ttsStream) Close(ctx context.Context) error { return s.shutdown(ctx, true) }

// Abort tears the stream down immediately after a terminal runtime failure. It
// cancels first, so a graceful Close already waiting does not hold it.
func (s *ttsStream) Abort(context.Context) error {
	s.cancel()
	return s.shutdown(context.Background(), false)
}

func (s *ttsStream) shutdown(ctx context.Context, graceful bool) error {
	s.closeOnce.Do(func() {
		s.stateMu.Lock()
		s.closed = true
		s.resetPending()
		s.stateMu.Unlock()
		// CommitText refuses once closed is set, and the runtime never runs it
		// beside Close, so no reader is added while this waits.
		idle := make(chan struct{})
		go func() {
			s.readers.Wait()
			close(idle)
		}()
		if graceful {
			s.closeErr = s.waitForReaders(ctx, idle)
		}
		s.cancel()
		<-idle
		close(s.events)
	})
	return s.closeErr
}

func (s *ttsStream) waitForReaders(ctx context.Context, idle <-chan struct{}) error {
	timer := time.NewTimer(s.config.GracefulCloseIdleTimeout)
	defer timer.Stop()
	for {
		select {
		case <-idle:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-s.ctx.Done():
			return nil
		case <-s.progress:
			timer.Reset(s.config.GracefulCloseIdleTimeout)
		case <-timer.C:
			return &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "FonadaLabs TTS response stalled during graceful close", Retryable: true, Cause: context.DeadlineExceeded}
		}
	}
}

// validateTTSResponse refuses a success that is not 24 kHz mono PCM from the
// requested model. A missing X- header is accepted; a wrong one is not.
func validateTTSResponse(response *http.Response) error {
	refuse := func(message string) error {
		return &runtimepkg.ProviderError{Code: "provider_unavailable", Message: message, ProviderStatus: response.StatusCode}
	}
	if mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type")); err != nil || !strings.EqualFold(mediaType, "audio/pcm") {
		return refuse("FonadaLabs TTS returned an unexpected success content type")
	}
	for _, check := range [][2]string{{"X-Model", TTSModel}, {"X-Sample-Rate", strconv.Itoa(ttsSampleRateHz)}, {"X-Channels", "1"}} {
		if value := strings.TrimSpace(response.Header.Get(check[0])); value != "" && value != check[1] {
			return refuse(fmt.Sprintf("FonadaLabs TTS returned an unexpected %s, not %s", check[0], check[1]))
		}
	}
	return nil
}

// rateLimitedError is a 429 that carries the delay FonadaLabs asked for. The
// relay connector reads RetryAfterSeconds through errors.As.
type rateLimitedError struct {
	*runtimepkg.ProviderError
	retryAfter int32
}

func (e *rateLimitedError) RetryAfterSeconds() int32 { return e.retryAfter }
func (e *rateLimitedError) Unwrap() error            { return e.ProviderError }

// ttsErrorDetail is the object form of `detail`. A 401 carries a plain string
// there and a 422 a list, so those two classify from the status alone.
type ttsErrorDetail struct {
	Error             string  `json:"error"`
	RetryAfterSeconds float64 `json:"retry_after_seconds"`
	Details           struct {
		RetryAfterSeconds float64 `json:"retry_after_seconds"`
	} `json:"details"`
}

// ttsStatusError maps a refusal onto the closed code set. The vendor's message
// stays in the extension; only its code reaches the caller-facing text.
func ttsStatusError(status int, raw []byte) error {
	var envelope struct {
		Detail json.RawMessage `json:"detail"`
	}
	var detail ttsErrorDetail
	if json.Unmarshal(raw, &envelope) == nil {
		_ = json.Unmarshal(envelope.Detail, &detail)
	}
	code := runtimepkg.SanitizeProviderCode(strings.TrimSpace(detail.Error))
	providerErr := &runtimepkg.ProviderError{
		Message: fmt.Sprintf("FonadaLabs TTS rejected the synthesis request with status %d", status), ProviderStatus: status, ProviderCode: code,
	}
	if code != "" {
		providerErr.Message += " (" + code + ")"
	}
	if code == "credits_exhausted" {
		// The account has no credits: a fault of the account, not of the
		// request, and no retry helps until an operator tops it up. The body
		// quotes the account's balance, so it is not attached.
		providerErr.Code = "provider_unavailable"
		return providerErr
	}
	if json.Valid(raw) {
		providerErr.Extensions = map[string]json.RawMessage{ttsExtensionID: append(json.RawMessage(nil), raw...)}
	}
	switch {
	case status == http.StatusTooManyRequests:
		providerErr.Code, providerErr.Retryable = "provider_rate_limited", true
		seconds := math.Max(detail.Details.RetryAfterSeconds, detail.RetryAfterSeconds)
		return &rateLimitedError{ProviderError: providerErr, retryAfter: int32(math.Ceil(math.Min(math.Max(seconds, 0), maxRetryAfterSeconds)))}
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		providerErr.Code = "authentication_failed"
	case code == "text_too_long" || status == http.StatusRequestEntityTooLarge:
		providerErr.Code = "input_too_large"
	case code == "invalid_language":
		providerErr.Code = "unsupported_language"
	case status == http.StatusRequestTimeout || status == http.StatusGatewayTimeout:
		providerErr.Code, providerErr.Retryable = "request_timeout", true
	case status >= 400 && status < 500:
		providerErr.Code = "invalid_request"
	default:
		providerErr.Code, providerErr.Retryable = "provider_unavailable", status >= 500
	}
	return providerErr
}
