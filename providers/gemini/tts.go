package gemini

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/SpekoAI/gateway/internal/upstream"
	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

const (
	// TTSAdapterID identifies the AI Studio speech-generation implementation.
	TTSAdapterID = "gemini.tts.v1"

	// TTSEndpoint is the models collection both synthesis arms hang off. The
	// model id and the arm (":streamGenerateContent" or ":generateContent")
	// ride the path per request, so the catalog pins only the collection.
	TTSEndpoint = "https://generativelanguage.googleapis.com/v1beta/models"

	// TTSModel is the default model: the preview the boards have measured.
	TTSModel = "gemini-3.1-flash-tts-preview"

	// TTSModelFlash38 and TTSModelFlashLite38 are the stable Gemini 3.8 pair.
	// They take the same generateContent body and prebuilt voice roster as the
	// preview; the one wire difference is that a unary response now defaults
	// to audio/wav (see ttsPCM).
	TTSModelFlash38     = "gemini-3.8-flash-tts"
	TTSModelFlashLite38 = "gemini-3.8-flash-lite-tts"

	// TTSDefaultVoice matches the platform adapter's default so a bare relay
	// request and a bare provider-direct request speak with the same voice.
	TTSDefaultVoice = "Aoede"

	// ttsOutputSampleRateHz is the only rate the service generates: raw 16-bit
	// mono PCM at 24 kHz, base64-inlined in the response JSON.
	ttsOutputSampleRateHz = 24_000

	// ttsStreamMaxChars selects the arm. The SSE ":streamGenerateContent"
	// endpoint intermittently truncates audio and finishes with a non-STOP
	// finishReason on HTTP 200 once a single generation exceeds ~60s of
	// speech, while ":generateContent" returns the full clip. ~14 chars/s of
	// speech puts 60s near 840 characters; 700 keeps a margin. Voice-agent
	// turns are almost always under it, so they stream (lower time-to-first-
	// audio) and only long text pays the blob's latency.
	ttsStreamMaxChars = 700

	// ttsMaxInputCharacters bounds one utterance. It is a transport bound of
	// this adapter (the vendor documents no character ceiling for the
	// preview), sized to the same 20k the other HTTP TTS adapters carry.
	ttsMaxInputCharacters = 20_000

	ttsExtensionID = "generativelanguage.googleapis.com/v1beta/models"

	defaultTTSMaxResponseBytes  = 128 << 20
	defaultTTSCloseIdleTimeout  = 30 * time.Second
	defaultTTSEventBuffer       = 32
	ttsMaxErrorBodyBytes        = 64 << 10
	sseDataPrefix               = "data:"
	finishReasonStop            = "STOP"
	responseModalityAudio       = "AUDIO"
	streamGenerateContentSuffix = ":streamGenerateContent"
	generateContentSuffix       = ":generateContent"
)

// ttsModels are the model ids this adapter serves.
var ttsModels = map[string]struct{}{
	TTSModel:            {},
	TTSModelFlash38:     {},
	TTSModelFlashLite38: {},
}

// TTSConfig controls local transport bounds. Provider identity, model,
// credential and endpoint always come from the verified plan, never from here.
type TTSConfig struct {
	AdapterID        string
	HTTPClient       *http.Client
	EventBuffer      int
	MaxResponseBytes int64
	// GracefulCloseIdleTimeout bounds inactivity after Close begins. It resets
	// whenever response bytes arrive, so progressing synthesis is not capped.
	GracefulCloseIdleTimeout time.Duration
	// PreparedStartupTimeout bounds the wait for headers and error bodies
	// before a prepared call returns a provider stream.
	PreparedStartupTimeout time.Duration
	AllowedEndpointHosts   []string
	AllowInsecureEndpoint  bool
	// CredentialHeader selects where the plan's credential is placed. Empty
	// means APIKeyHeader, which is what the AI Studio surface takes — the
	// same choice, for the same reason, as the STT adapter above.
	CredentialHeader string
}

// TTSAdapter opens Gemini speech-generation sessions.
type TTSAdapter struct {
	id                       string
	httpClient               *http.Client
	eventBuffer              int
	maxResponseBytes         int64
	gracefulCloseIdleTimeout time.Duration
	preparedStartupTimeout   time.Duration
	credentialHeader         string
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
	if config.MaxResponseBytes == 0 {
		config.MaxResponseBytes = defaultTTSMaxResponseBytes
	}
	if config.GracefulCloseIdleTimeout == 0 {
		config.GracefulCloseIdleTimeout = defaultTTSCloseIdleTimeout
	}
	if config.PreparedStartupTimeout == 0 {
		config.PreparedStartupTimeout = defaultTTSCloseIdleTimeout
	}
	if config.CredentialHeader == "" {
		config.CredentialHeader = APIKeyHeader
	}
	if config.EventBuffer < 1 || config.MaxResponseBytes < 1 || config.GracefulCloseIdleTimeout <= 0 || config.PreparedStartupTimeout <= 0 {
		return nil, errors.New("gemini tts: event buffer, response bound and close timeout must be positive")
	}
	if config.CredentialHeader != APIKeyHeader && config.CredentialHeader != "authorization" {
		return nil, fmt.Errorf("gemini tts: credential header must be %s or authorization, got %q", APIKeyHeader, config.CredentialHeader)
	}
	policy, err := upstream.NewHTTPPolicy(officialHost, config.AllowedEndpointHosts, config.AllowInsecureEndpoint)
	if err != nil {
		return nil, err
	}
	return &TTSAdapter{
		id: config.AdapterID, httpClient: config.HTTPClient, eventBuffer: config.EventBuffer,
		maxResponseBytes: config.MaxResponseBytes, gracefulCloseIdleTimeout: config.GracefulCloseIdleTimeout,
		preparedStartupTimeout: config.PreparedStartupTimeout,
		credentialHeader:       config.CredentialHeader,
		endpointPolicy:         policy,
	}, nil
}

// ID returns the adapter identifier.
func (a *TTSAdapter) ID() string { return a.id }

// Open validates the plan and returns a stream ready for AppendText/CommitText.
func (a *TTSAdapter) Open(_ context.Context, request runtimepkg.AdapterRequest) (runtimepkg.ProviderStream, error) {
	stream, err := a.openTTS(context.Background(), request)
	if err != nil {
		return nil, err
	}
	return stream, nil
}

type ttsInputSettings struct {
	model        string
	voice        string
	languageCode string
	instructions string
}

func geminiTTSSettings(request runtimepkg.AdapterRequest) (ttsInputSettings, error) {
	if request.Kind != protocol.SessionKindTTS {
		return ttsInputSettings{}, fmt.Errorf("gemini tts supports tts sessions, got %q", request.Kind)
	}
	if request.Plan.Route.Provider != ProviderName {
		return ttsInputSettings{}, fmt.Errorf("gemini tts adapter cannot open provider %q", request.Plan.Route.Provider)
	}
	if request.Plan.Route.Transport != protocol.TransportHTTP {
		return ttsInputSettings{}, fmt.Errorf("gemini tts requires http transport, got %q", request.Plan.Route.Transport)
	}
	model := strings.TrimSpace(request.Plan.Route.Model)
	if _, ok := ttsModels[model]; !ok {
		return ttsInputSettings{}, fmt.Errorf("gemini tts does not support model %q", model)
	}
	instructions, err := ttsInstructions(request.Options.TTS.Provider(ProviderName))
	if err != nil {
		return ttsInputSettings{}, err
	}
	if request.Media == nil {
		return ttsInputSettings{}, errors.New("gemini tts requires media configuration")
	}
	if err := request.Media.Validate(); err != nil {
		return ttsInputSettings{}, fmt.Errorf("gemini tts media: %w", err)
	}
	if request.Media.Encoding != "pcm_s16le" || request.Media.Channels != 1 || request.Media.SampleRateHz != ttsOutputSampleRateHz {
		return ttsInputSettings{}, fmt.Errorf("gemini tts generates mono pcm_s16le at %d Hz only", ttsOutputSampleRateHz)
	}
	voice := strings.TrimSpace(request.Options.Voice)
	if voice == "" {
		voice = strings.TrimSpace(request.Plan.Route.Voice)
	}
	if voice == "" {
		voice = TTSDefaultVoice
	}
	return ttsInputSettings{model: model, voice: voice, languageCode: ttsLanguageCode(request.Options.Language), instructions: instructions}, nil
}

func (a *TTSAdapter) openTTS(ctx context.Context, request runtimepkg.AdapterRequest) (*ttsStream, error) {
	settings, err := geminiTTSSettings(request)
	if err != nil {
		return nil, err
	}
	credential := request.Plan.Route.Credential
	if credential == nil || strings.TrimSpace(credential.Value) == "" ||
		(credential.Kind != protocol.CredentialBearer && !(request.Plan.Execution.ProviderRoute == protocol.RouteSpekoRelay && credential.Kind == protocol.CredentialRelayAccess)) {
		return nil, errors.New("gemini tts requires a bearer credential")
	}
	endpoint, err := a.parseEndpoint(request.Plan.Route.Endpoint)
	if err != nil {
		return nil, err
	}
	client := a.httpClient
	if client == nil {
		client = http.DefaultClient
	}
	streamCtx, cancel := context.WithCancel(ctx)
	return &ttsStream{
		ctx: streamCtx, cancel: cancel,
		events: make(chan runtimepkg.ProviderEvent, a.eventBuffer), responseProgress: make(chan struct{}, 1),
		httpClient: client, endpoint: endpoint, credential: credential.Value, credentialHeader: a.credentialHeader,
		maxResponseBytes: a.maxResponseBytes, gracefulCloseIdleTimeout: a.gracefulCloseIdleTimeout,
		preparedStartupTimeout: a.preparedStartupTimeout,
		ttsInputSettings:       settings,
	}, nil
}

// ttsLanguageTag is the shape Gemini accepts as speechConfig.languageCode. The
// service parses the tag and answers 400 "Invalid language_code" for one it
// cannot (probed 2026-11-01: uz, uz-UZ, fil, yue, sw-KE accepted; xx-XX
// refused), so anything outside this shape is left off and the model detects
// the language from the text.
var ttsLanguageTag = regexp.MustCompile(`^[a-z]{2,3}(-[A-Z]{2})?$`)

// ttsLanguageCode is the request language as Gemini's languageCode, or empty.
func ttsLanguageCode(language string) string {
	language = strings.TrimSpace(language)
	if !ttsLanguageTag.MatchString(language) {
		return ""
	}
	return language
}

// parseEndpoint validates the plan's endpoint as the bare models collection.
// The per-request model id and arm are appended locally, so the digest-pinned
// catalog value never varies per model and the policy has already vetted the
// host before anything is added.
func (a *TTSAdapter) parseEndpoint(raw string) (*url.URL, error) {
	endpoint, err := a.endpointPolicy.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("gemini tts endpoint: %w", err)
	}
	if endpoint.Path != "/v1beta/models" {
		return nil, fmt.Errorf("gemini tts endpoint path must be /v1beta/models, got %q", endpoint.Path)
	}
	return endpoint, nil
}

type ttsStream struct {
	billingSequence  uint64
	billing          *protocol.BillingObservation
	billingInvalid   bool
	billingValid     bool
	ctx              context.Context
	cancel           context.CancelFunc
	events           chan runtimepkg.ProviderEvent
	responseProgress chan struct{}

	httpClient               *http.Client
	endpoint                 *url.URL
	credential               string
	credentialHeader         string
	maxResponseBytes         int64
	gracefulCloseIdleTimeout time.Duration
	preparedStartupTimeout   time.Duration
	ttsInputSettings
	prepared bool

	readers       sync.WaitGroup
	closeOnce     sync.Once
	closeErr      error
	stateMu       sync.Mutex
	closed        bool
	pending       strings.Builder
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

func (s *ttsStream) AppendText(_ context.Context, text string) error {
	if s.prepared {
		return runtimepkg.ErrUnsupportedOperation
	}
	if text == "" {
		return errors.New("gemini tts text is empty")
	}
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.closed {
		return runtimepkg.ErrSessionClosed
	}
	if s.inFlight {
		return errors.New("gemini tts previous utterance has not completed")
	}
	if utf8.RuneCountInString(s.pending.String())+utf8.RuneCountInString(text) > ttsMaxInputCharacters {
		return &runtimepkg.ProviderError{Code: "input_too_large", Message: fmt.Sprintf("Gemini TTS input exceeds %d characters", ttsMaxInputCharacters), Retryable: false, ProviderStatus: http.StatusRequestEntityTooLarge}
	}
	s.pending.WriteString(text)
	return nil
}

// CommitText synthesizes the buffered utterance. Short text streams over SSE
// for lower time-to-first-audio; text long enough to risk the streaming arm's
// >60s truncation takes the non-streaming arm and arrives as one clip (see
// ttsStreamMaxChars).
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
	streaming := utf8.RuneCountInString(text) <= ttsStreamMaxChars
	s.stateMu.Lock()
	s.billingSequence++
	mode := "sync"
	if streaming {
		mode = "streaming"
	}
	s.billing = &protocol.BillingObservation{OperationID: fmt.Sprintf("generation-%d", s.billingSequence), Model: s.model, Mode: mode, Quantities: map[string]int64{}}
	s.billingValid = false
	s.billingInvalid = false
	s.stateMu.Unlock()
	s.emit(requestCtx, runtimepkg.ProviderEvent{Type: protocol.EventUsageObserved, Billing: s.billingSnapshot(false)})
	var body []byte
	if input != nil {
		body = []byte(input.payload)
	} else {
		body, err = geminiTTSBody(s.ttsInputSettings, ttsPart(s.model, s.instructions, text))
		if err != nil {
			s.abandonRequest(requestCancel, done)
			return err
		}
	}
	requestURL := *s.endpoint
	if streaming {
		requestURL.Path += "/" + s.model + streamGenerateContentSuffix
		requestURL.RawQuery = "alt=sse"
	} else {
		requestURL.Path += "/" + s.model + generateContentSuffix
	}
	request, err := http.NewRequestWithContext(requestCtx, http.MethodPost, requestURL.String(), bytes.NewReader(body))
	if err != nil {
		s.abandonRequest(requestCancel, done)
		return err
	}
	request.Header.Set("Content-Type", "application/json")
	if input != nil {
		request.GetBody = nil
		request.Header.Set("Accept-Encoding", "identity")
	}
	if s.credentialHeader == "authorization" {
		request.Header.Set("Authorization", "Bearer "+s.credential)
	} else {
		request.Header.Set(APIKeyHeader, s.credential)
	}
	var startupTimer *time.Timer
	if input != nil {
		startupTimer = time.AfterFunc(s.preparedStartupTimeout, requestCancel)
	}
	response, err := s.httpClient.Do(request)
	var refusal error
	if err == nil && startupTimer != nil && (response.StatusCode < 200 || response.StatusCode > 299) {
		refusal = ttsStatusError(response)
	}
	if startupTimer != nil && !startupTimer.Stop() {
		requestCancel()
		if response != nil {
			_ = response.Body.Close()
		}
		s.abandonRequest(requestCancel, done)
		return &runtimepkg.ProviderError{Code: "request_timeout", Message: "Gemini TTS response startup timed out", Retryable: true}
	}
	if err != nil {
		s.abandonRequest(requestCancel, done)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS request could not be sent", Retryable: true, Cause: err}
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		if refusal == nil {
			refusal = ttsStatusError(response)
		}
		_ = response.Body.Close()
		s.abandonRequest(requestCancel, done)
		return refusal
	}
	if input != nil && !upstream.FullIdentityResponse(response) {
		_ = response.Body.Close()
		s.abandonRequest(requestCancel, done)
		return &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS did not return a full synthesis response", Retryable: true}
	}
	s.readers.Add(1)
	go s.readResponse(requestCtx, response, requestCancel, done, streaming)
	return nil
}

func (s *ttsStream) beginRequest(input *preparedTTSInput) (string, context.Context, context.CancelFunc, chan struct{}, error) {
	s.stateMu.Lock()
	defer s.stateMu.Unlock()
	if s.closed {
		return "", nil, nil, nil, runtimepkg.ErrSessionClosed
	}
	if s.inFlight {
		return "", nil, nil, nil, errors.New("gemini tts previous utterance has not completed")
	}
	text := s.pending.String()
	if input != nil {
		text = input.text
	}
	if text == "" {
		return "", nil, nil, nil, errors.New("gemini tts has no buffered text to synthesize")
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
	s.releaseRequest(done)
	close(done)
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
// stopped. It is idempotent and leaves a newer request alone, so the deferred
// cleanup can run after the caller has started the next utterance.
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

// ttsPayload is the subset of a generateContent response either arm reads.
type ttsPayload struct {
	Candidates []struct {
		Content struct {
			Parts []struct {
				InlineData struct {
					Data string `json:"data"`
				} `json:"inlineData"`
			} `json:"parts"`
		} `json:"content"`
		FinishReason string `json:"finishReason"`
	} `json:"candidates"`
	Error *struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
	} `json:"error"`
}

func (s *ttsStream) readResponse(requestCtx context.Context, response *http.Response, requestCancel context.CancelFunc, done chan struct{}, streaming bool) {
	defer func() {
		requestCancel()
		_ = response.Body.Close()
		s.releaseRequest(done)
		close(done)
		s.readers.Done()
	}()
	if streaming {
		s.readSSE(requestCtx, done, response.Body)
		return
	}
	s.readBlob(requestCtx, done, response.Body)
}

// readSSE decodes each `data:` frame's inline PCM and emits it as its own
// audio frame. The known >60s truncation surfaces as a non-STOP finishReason
// on a 200 stream; whatever audio arrived is kept and the utterance completes,
// with the reason recorded on the AudioDone event so the runtime can see the
// clip may be cut short.
func (s *ttsStream) readSSE(requestCtx context.Context, done chan struct{}, body io.Reader) {
	limited := &io.LimitedReader{R: body, N: s.maxResponseBytes + 1}
	reader := bufio.NewReaderSize(limited, 64<<10)
	started := false
	finishReason := ""
	for {
		line, err := reader.ReadString('\n')
		if line != "" {
			s.reportResponseProgress()
			if limited.N <= 0 {
				s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS response exceeded the configured limit", Retryable: true}})
				return
			}
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, sseDataPrefix) {
				frame := strings.TrimSpace(strings.TrimPrefix(trimmed, sseDataPrefix))
				if frame != "" && frame != "[DONE]" {
					var payload ttsPayload
					if decodeErr := json.Unmarshal([]byte(frame), &payload); decodeErr != nil {
						s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS returned an undecodable stream frame", Retryable: true, Cause: decodeErr}})
						return
					}
					s.observeTTSBilling(requestCtx, []byte(frame))
					if payload.Error != nil {
						s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: payloadError(payload, []byte(frame))})
						return
					}
					audio, finish, decodeErr := payloadAudio(payload)
					if decodeErr != nil {
						s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS returned undecodable audio", Retryable: true, Cause: decodeErr}})
						return
					}
					if finish != "" {
						finishReason = finish
					}
					if len(audio) > 0 {
						if !started {
							started = true
							if !s.emit(requestCtx, runtimepkg.ProviderEvent{Type: protocol.EventAudioStarted}) {
								return
							}
						}
						if !s.emit(requestCtx, runtimepkg.ProviderEvent{Type: protocol.EventAudioFrame, Audio: audio}) {
							return
						}
					}
				}
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if s.wasCanceled() || s.ctx.Err() != nil {
					return
				}
				if !started {
					s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS returned no audio", Retryable: true}})
					return
				}
				s.finish(requestCtx, done, runtimepkg.ProviderEvent{Type: protocol.EventAudioDone, Data: doneData(finishReason), Billing: s.billingSnapshot(finishReason != "")})
				return
			}
			if !s.wasCanceled() && s.ctx.Err() == nil {
				s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS response stream failed", Retryable: true, Cause: err}})
			}
			return
		}
	}
}

// readBlob decodes the non-streaming arm's single JSON body and emits its
// whole clip as one audio frame.
func (s *ttsStream) readBlob(requestCtx context.Context, done chan struct{}, body io.Reader) {
	raw, err := io.ReadAll(io.LimitReader(body, s.maxResponseBytes+1))
	if err != nil {
		if !s.wasCanceled() && s.ctx.Err() == nil {
			s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS response could not be read", Retryable: true, Cause: err}})
		}
		return
	}
	s.reportResponseProgress()
	if int64(len(raw)) > s.maxResponseBytes {
		s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS response exceeded the configured limit", Retryable: true}})
		return
	}
	var payload ttsPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS returned an undecodable response", Retryable: true, Cause: err}})
		return
	}
	s.observeTTSBilling(requestCtx, raw)
	if payload.Error != nil {
		s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: payloadError(payload, raw)})
		return
	}
	audio, finishReason, decodeErr := payloadAudio(payload)
	if decodeErr != nil {
		s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS returned undecodable audio", Retryable: true, Cause: decodeErr}})
		return
	}
	if len(audio) == 0 {
		s.finish(requestCtx, done, runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{Code: "provider_unavailable", Message: "Gemini TTS returned no audio", Retryable: true}})
		return
	}
	if !s.emit(requestCtx, runtimepkg.ProviderEvent{Type: protocol.EventAudioStarted}) {
		return
	}
	if !s.emit(requestCtx, runtimepkg.ProviderEvent{Type: protocol.EventAudioFrame, Audio: audio}) {
		return
	}
	s.finish(requestCtx, done, runtimepkg.ProviderEvent{Type: protocol.EventAudioDone, Data: doneData(finishReason)})
}

// payloadAudio concatenates every inline part's PCM and reports the last
// non-empty finishReason. The SSE arm delivers one part per frame in
// practice; tolerating several keeps a multi-part blob response whole. An
// undecodable part fails the whole payload: dropping it would splice the
// surrounding audio together and report the gapped clip as a success.
func payloadAudio(payload ttsPayload) ([]byte, string, error) {
	var audio []byte
	finish := ""
	for _, candidate := range payload.Candidates {
		for _, part := range candidate.Content.Parts {
			if part.InlineData.Data == "" {
				continue
			}
			decoded, err := base64.StdEncoding.DecodeString(part.InlineData.Data)
			if err != nil {
				return nil, "", fmt.Errorf("undecodable inline audio: %w", err)
			}
			pcm, err := ttsPCM(decoded)
			if err != nil {
				return nil, "", err
			}
			audio = append(audio, pcm...)
		}
		if candidate.FinishReason != "" {
			finish = candidate.FinishReason
		}
	}
	return audio, finish, nil
}

// ttsPCM returns the raw pcm_s16le inside one decoded inline part. The
// preview answers with headerless audio/L16 on both arms, and so does a 3.8
// stream. A 3.8 unary response is a RIFF/WAVE container, and a header spliced
// into the canonical stream is an audible click. A headerless part passes
// through untouched, which also covers a stream that headers only its first
// part. The fmt chunk is checked because a container is the one place the
// service can say it produced something other than the 24 kHz the plan pinned.
func ttsPCM(audio []byte) ([]byte, error) {
	if len(audio) < 12 || string(audio[0:4]) != "RIFF" || string(audio[8:12]) != "WAVE" {
		return audio, nil
	}
	for offset := 12; offset+8 <= len(audio); {
		size := int(binary.LittleEndian.Uint32(audio[offset+4 : offset+8]))
		body := offset + 8
		switch string(audio[offset : offset+4]) {
		case "fmt ":
			if size < 16 || body+16 > len(audio) {
				return nil, errors.New("inline WAV audio has a truncated fmt chunk")
			}
			format := binary.LittleEndian.Uint16(audio[body:])
			channels := binary.LittleEndian.Uint16(audio[body+2:])
			rate := binary.LittleEndian.Uint32(audio[body+4:])
			bits := binary.LittleEndian.Uint16(audio[body+14:])
			// Plain PCM only. Gemini sends format 1 (observed 2026-09-24).
			// WAVE_FORMAT_EXTENSIBLE would need its SubFormat GUID checked
			// before it could be trusted as PCM.
			if format != 1 || channels != 1 || rate != ttsOutputSampleRateHz || bits != 16 {
				return nil, fmt.Errorf("inline WAV audio is format %d, %d channel(s), %d Hz, %d-bit; want mono 16-bit PCM at %d Hz", format, channels, rate, bits, ttsOutputSampleRateHz)
			}
		case "data":
			// A complete container is not over at its samples: Gemini 3.8
			// appends a C2PA provenance chunk after data (observed
			// 2026-09-24), so a declared length that fits is honored. A length
			// that overruns the part is a streaming placeholder, and the
			// samples then run to the end.
			if size <= len(audio)-body {
				return audio[body : body+size], nil
			}
			return audio[body:], nil
		}
		offset = body + size + size&1
	}
	return nil, errors.New("inline WAV audio has no data chunk")
}

// doneData records a truncated generation on the AudioDone event. A STOP (or
// absent) finish is the normal end and carries no payload.
func doneData(finishReason string) json.RawMessage {
	if finishReason == "" || finishReason == finishReasonStop {
		return nil
	}
	data, _ := json.Marshal(map[string]any{"finish_reason": finishReason})
	return data
}

// payloadError keeps the in-band error payload so SafeProviderCode can name
// Google's status (RESOURCE_EXHAUSTED, ...).
func payloadError(payload ttsPayload, raw []byte) *runtimepkg.ProviderError {
	message := "Gemini TTS reported an error"
	status := 0
	if payload.Error != nil {
		if payload.Error.Message != "" {
			message = "Gemini TTS: " + payload.Error.Message
		}
		status = payload.Error.Code
	}
	code := "provider_rejected_request"
	retryable := false
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		code = "provider_authentication_failed"
	case status == http.StatusTooManyRequests:
		code, retryable = "provider_rate_limited", true
	case status >= 500:
		code, retryable = "provider_unavailable", true
	}
	return &runtimepkg.ProviderError{
		Code: code, Message: message, Retryable: retryable, ProviderStatus: status,
		Extensions: map[string]json.RawMessage{ttsExtensionID: append(json.RawMessage(nil), raw...)},
	}
}

// finish publishes the request's last event. The slot is freed first: a
// caller that reacts to audio.done by starting the next utterance must not
// find this one still in flight. The billing snapshot is taken before the
// release, while the observation is still this request's.
func (s *ttsStream) finish(requestCtx context.Context, done chan struct{}, event runtimepkg.ProviderEvent) {
	if event.Billing == nil {
		event.Billing = s.billingSnapshot(event.Type == protocol.EventAudioDone)
	}
	s.freeSlot(done)
	s.emit(requestCtx, event)
}

func (s *ttsStream) reportResponseProgress() {
	select {
	case s.responseProgress <- struct{}{}:
	default:
	}
}

func (s *ttsStream) emit(requestCtx context.Context, event runtimepkg.ProviderEvent) bool {
	if event.Billing == nil && (event.Type == protocol.EventAudioDone || event.Err != nil) {
		event.Billing = s.billingSnapshot(event.Type == protocol.EventAudioDone)
	}
	// Close deliberately does not interrupt a blocked send: a runtime that is
	// still draining events must receive every audio frame and AudioDone. The
	// graceful-close idle timer cancels s.ctx if the consumer is abandoned;
	// Cancel interrupts just this request through requestCtx.
	select {
	case s.events <- event:
		s.reportResponseProgress()
		return true
	default:
	}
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

func (s *ttsStream) Cancel(ctx context.Context) error {
	s.stateMu.Lock()
	hadPending := s.pending.Len() > 0
	s.pending.Reset()
	cancel, done := s.requestCancel, s.requestDone
	if cancel != nil {
		s.canceled = true
	}
	s.stateMu.Unlock()
	if cancel == nil {
		if hadPending {
			return nil
		}
		return runtimepkg.ErrSessionClosed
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

func (s *ttsStream) Close(ctx context.Context) error { return s.shutdown(ctx, true) }
func (s *ttsStream) Abort(context.Context) error     { return s.shutdown(context.Background(), false) }

func (s *ttsStream) shutdown(ctx context.Context, graceful bool) error {
	s.closeOnce.Do(func() {
		s.stateMu.Lock()
		s.closed = true
		s.pending.Reset()
		s.stateMu.Unlock()
		// Wait on the readers rather than the in-flight slot, which a reader
		// frees just before its last event. CommitText refuses once closed is
		// set, and the runtime never runs it beside Close, so no reader is
		// added while this waits.
		idle := make(chan struct{})
		go func() {
			s.readers.Wait()
			close(idle)
		}()
		if graceful {
			s.closeErr = s.waitForRequest(ctx, idle)
		}
		s.cancel()
		<-idle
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
			return &runtimepkg.ProviderError{
				Code: "provider_unavailable", Message: "Gemini TTS response stalled during graceful close",
				Retryable: true, Cause: context.DeadlineExceeded,
			}
		}
	}
}

// ttsStatusError maps a non-2xx HTTP status onto the canonical provider error
// vocabulary and preserves a JSON body as a raw extension for diagnosis.
func ttsStatusError(response *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(response.Body, ttsMaxErrorBodyBytes))
	code := "provider_rejected_request"
	retryable := false
	switch {
	case response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden:
		code = "provider_authentication_failed"
	case response.StatusCode == http.StatusTooManyRequests:
		code, retryable = "provider_rate_limited", true
	case response.StatusCode >= 500:
		code, retryable = "provider_unavailable", true
	}
	providerErr := &runtimepkg.ProviderError{
		Code: code, Message: fmt.Sprintf("Gemini TTS rejected the synthesis request with status %d", response.StatusCode),
		Retryable: retryable, ProviderStatus: response.StatusCode,
	}
	if json.Valid(body) {
		providerErr.Extensions = map[string]json.RawMessage{ttsExtensionID: append(json.RawMessage(nil), body...)}
	}
	return providerErr
}
