package deepgram

import (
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
	"time"

	"github.com/SpekoAI/gateway/internal/upstream"
	"github.com/SpekoAI/gateway/metering"
	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/providers/internal/sttmeta"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
	"github.com/coder/websocket"
)

const (
	// AdapterID is the identifier returned by a Deepgram STT session plan.
	AdapterID                = "deepgram.stt.v1"
	extensionID              = "deepgram.com/v1"
	fluxExtensionID          = "deepgram.com/v2"
	officialAPIHost          = "api.deepgram.com"
	fluxEnglishModel         = "flux-general-en"
	fluxMultilingual         = "flux-general-multi"
	defaultKeepAliveInterval = 5 * time.Second
)

// Config controls local transport limits. Credentials and provider selection
// always come from the signed session plan, never from this configuration.
type Config struct {
	AdapterID             string
	HTTPClient            *http.Client
	EventBuffer           int
	MaxMessageBytes       int64
	AllowedEndpointHosts  []string
	AllowInsecureEndpoint bool
	// KeepAliveInterval bounds silence on /v1/listen before sending a Deepgram
	// KeepAlive frame so idle persistent streams avoid NET-0001 timeouts.
	// Zero uses defaultKeepAliveInterval (5s); negative disables keepalives.
	KeepAliveInterval time.Duration
}

// Adapter implements Deepgram's /v1/listen transcription API and the
// turn-aware Flux /v2/listen API. The two paths share authentication and audio
// framing but deliberately keep separate query and event mappings.
type Adapter struct {
	id                string
	httpClient        *http.Client
	eventBuffer       int
	maxMessageBytes   int64
	endpointPolicy    upstream.WebSocketPolicy
	keepAliveInterval time.Duration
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
		return nil, errors.New("deepgram event buffer must be positive")
	}
	if config.MaxMessageBytes < 1 {
		return nil, errors.New("deepgram maximum message bytes must be positive")
	}
	endpointPolicy, err := upstream.NewWebSocketPolicy(officialAPIHost, config.AllowedEndpointHosts, config.AllowInsecureEndpoint)
	if err != nil {
		return nil, err
	}
	keepAliveInterval := config.KeepAliveInterval
	if keepAliveInterval == 0 {
		keepAliveInterval = defaultKeepAliveInterval
	}
	return &Adapter{
		id:                config.AdapterID,
		httpClient:        config.HTTPClient,
		eventBuffer:       config.EventBuffer,
		maxMessageBytes:   config.MaxMessageBytes,
		endpointPolicy:    endpointPolicy,
		keepAliveInterval: keepAliveInterval,
	}, nil
}

func (a *Adapter) ID() string { return a.id }

// Open opens a provider-direct STT stream. It maps the portable media format
// and plan selection into Deepgram's documented listen query parameters.
func (a *Adapter) Open(ctx context.Context, request runtimepkg.AdapterRequest) (runtimepkg.ProviderStream, error) {
	if request.Kind != protocol.SessionKindSTT {
		return nil, fmt.Errorf("deepgram supports stt sessions, got %q", request.Kind)
	}
	if request.Plan.Route.Provider != "deepgram" {
		return nil, fmt.Errorf("deepgram adapter cannot open provider %q", request.Plan.Route.Provider)
	}
	if request.Plan.Route.Transport != protocol.TransportWebSocket {
		return nil, fmt.Errorf("deepgram requires websocket transport, got %q", request.Plan.Route.Transport)
	}
	if request.Media == nil {
		return nil, errors.New("deepgram requires media configuration")
	}
	if err := request.Media.Validate(); err != nil {
		return nil, fmt.Errorf("deepgram media: %w", err)
	}
	credential := request.Plan.Route.Credential
	if credential == nil || !acceptableCredentialKind(request.Plan.Execution.ProviderRoute, credential.Kind) || strings.TrimSpace(credential.Value) == "" {
		return nil, errors.New("deepgram requires a bearer credential")
	}
	reservationID := ""
	// Reservation tagging follows the plan's billing authority, not its credential
	// placement: a relay plan settles against a Speko reservation exactly like a
	// managed provider-direct plan, so both must bind provider-side usage to it.
	spekoKey := spekoPaidKey(request.Plan.Execution)
	if spekoKey {
		reservationID = request.Plan.Reservation.ID
	}
	endpoint, err := listenEndpoint(a.endpointPolicy, request.Plan.Route.Endpoint, request.Plan.Route.Model, request.Options, *request.Media, request.Delivery, reservationID, spekoKey)
	if err != nil {
		return nil, err
	}
	headers := make(http.Header)
	authorizationScheme := "Bearer"
	if request.Plan.Execution.CredentialSource == protocol.CredentialsBYOK {
		authorizationScheme = "Token"
	}
	// A relay plan is managed for billing purposes but carries the connector's
	// permanent Deepgram key, which authenticates with the Token scheme exactly
	// like a customer-owned key. Bearer stays reserved for the short-lived tokens
	// the control plane mints on managed provider-direct routes.
	if request.Plan.Execution.ProviderRoute == protocol.RouteSpekoRelay {
		authorizationScheme = "Token"
	}
	headers.Set("Authorization", authorizationScheme+" "+credential.Value)
	handshake := newSTTHandshakeObserver(configHTTPClient(a.httpClient))
	conn, response, err := websocket.Dial(ctx, endpoint, &websocket.DialOptions{
		HTTPClient: handshake.client,
		HTTPHeader: headers,
	})
	if err != nil {
		status := 0
		if response != nil {
			status = response.StatusCode
		}
		failure := &runtimepkg.ProviderError{
			Code:           dialErrorCode(status),
			Message:        "Deepgram streaming connection could not be established",
			Retryable:      status == 0 || status == http.StatusTooManyRequests || status >= 500,
			ProviderStatus: status,
			Cause:          err,
		}
		if refusedAt, ok := handshake.capacityRefusedAt(response); ok {
			return nil, &sttCapacityRefusal{failure: failure, refusedAt: refusedAt}
		}
		return nil, failure
	}
	conn.SetReadLimit(a.maxMessageBytes)
	streamCtx, cancel := context.WithCancel(context.Background())
	stream := &stream{
		conn:           conn,
		ctx:            streamCtx,
		cancel:         cancel,
		events:         make(chan runtimepkg.ProviderEvent, a.eventBuffer),
		flux:           isFluxModel(request.Plan.Route.Model),
		extension:      extensionID,
		mono:           request.Media.Channels == 1,
		silentCoverage: request.SilentCoverage && !isFluxModel(request.Plan.Route.Model),
		// Opus frames carry no fixed byte rate, so an Opus stream cannot
		// bound covered_ms by the audio sent and never carries it.
		pcmBytesPerSecond: pcmBytesPerSecond(*request.Media),
		// The Listen model is what Deepgram bills under; Flux (/v2) reports
		// no processed duration at all, so it stays unmetered here.
		billingModel: request.Plan.Route.Model,
	}
	if parsed, parseErr := url.Parse(endpoint); parseErr == nil {
		stream.billingLanguage, stream.billingFeatures = billingDimensions(parsed.Query(), streamingBaseQueryKeys)
	}
	stream.lastWriteUnixNano.Store(time.Now().UnixNano())
	if stream.flux {
		stream.extension = fluxExtensionID
	} else if a.keepAliveInterval > 0 {
		go stream.keepAliveLoop(a.keepAliveInterval)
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
// Engine, no SessionPlan.Validate — labels the same permanent Deepgram key
// bearer. Both spellings carry a permanent key; scheme selection and
// reservation tagging key off the route, not the kind, so nothing else on
// the relay arm changes.
func acceptableCredentialKind(route protocol.ProviderRoute, kind protocol.CredentialKind) bool {
	return kind == protocol.CredentialBearer || (route == protocol.RouteSpekoRelay && kind == protocol.CredentialRelayAccess)
}

func listenEndpoint(policy upstream.WebSocketPolicy, rawEndpoint, model string, options protocol.RequestOptions, media protocol.MediaFormat, delivery runtimepkg.AudioDeliveryMode, reservationID string, mipOptOut bool) (string, error) {
	endpoint, err := policy.Parse(rawEndpoint)
	if err != nil {
		return "", fmt.Errorf("deepgram endpoint: %w", err)
	}
	if strings.TrimSpace(model) == "" || model == "auto" {
		return "", errors.New("deepgram requires a concrete model in the session plan")
	}
	flux := isFluxModel(model)
	switch endpoint.Path {
	case "/v1/listen":
		if flux {
			return "", errors.New("deepgram Flux models require the /v2/listen endpoint")
		}
	case "/v2/listen":
		if !flux {
			return "", errors.New("deepgram /v2/listen requires flux-general-en or flux-general-multi")
		}
	default:
		return "", fmt.Errorf("deepgram endpoint path must be /v1/listen or /v2/listen, got %q", endpoint.Path)
	}
	encoding, err := deepgramEncoding(media.Encoding)
	if err != nil {
		return "", err
	}
	query := endpoint.Query()
	query.Set("model", model)
	query.Set("encoding", encoding)
	query.Set("sample_rate", strconv.Itoa(media.SampleRateHz))
	if flux {
		// Flux owns turn detection, so the v1 endpointing/interim controls are not
		// valid here. Its multilingual model accepts repeatable language_hint;
		// RequestOptions currently exposes one preferred language.
		if language := strings.TrimSpace(options.Language); language != "" && model == fluxMultilingual {
			query.Add("language_hint", deepgramLanguage(model, language))
		}
		if strings.TrimSpace(reservationID) != "" {
			query.Add("tag", "speko_reservation:"+reservationID)
		}
	} else {
		query.Set("channels", strconv.Itoa(media.Channels))
		query.Set("interim_results", "true")
		// The framework owns VAD/turn detection for live Listen streams. Buffered
		// uploads need Deepgram's default endpointing, however: disabling it makes
		// nova-2-meeting finalize the short complete upload with an empty result.
		if delivery != runtimepkg.AudioDeliveryBuffered {
			query.Set("endpointing", "false")
		}
		if language := strings.TrimSpace(options.Language); language != "" {
			query.Set("language", deepgramLanguage(model, language))
		}
		if options.STT.Diarize() {
			// Per-word speaker labels ride the same transcript frames; the
			// gateway's support table has already refused this ask on Flux.
			query.Set("diarize", "true")
		}
		if strings.TrimSpace(reservationID) != "" {
			query.Set("extra", "speko_reservation:"+reservationID)
		}
	}
	// Vocabulary biasing is spelled by model family: nova-3 and Flux take the
	// repeatable `keyterm`, every earlier model takes repeatable `keywords`.
	// Sending the wrong one is accepted-and-ignored by the vendor, which is
	// exactly the silent no-op these options must never become.
	if keywords := options.STT.GetKeywords(); len(keywords) > 0 {
		name := "keywords"
		if flux || strings.HasPrefix(model, "nova-3") {
			name = "keyterm"
		}
		for _, keyword := range keywords {
			query.Add(name, keyword)
		}
	}
	// The caller's own Deepgram settings, already allow-listed by the gateway.
	// Set (not Add) so a caller value replaces a gateway default above rather
	// than arriving twice — the keys that reach here are all vendor-owned;
	// gateway-owned ones (model, encoding, interim_results…) are reserved at
	// validation and can never appear.
	for _, key := range options.STT.ProviderKeys("deepgram") {
		query.Set(key, protocol.SttOptionString(options.STT.Provider("deepgram")[key]))
	}
	// After the caller's options, so a caller value cannot turn it off.
	if mipOptOut {
		query.Set(mipOptOutParam, "true")
	}
	endpoint.RawQuery = query.Encode()
	return endpoint.String(), nil
}

func isFluxModel(model string) bool {
	return model == fluxEnglishModel || model == fluxMultilingual
}

func deepgramEncoding(encoding string) (string, error) {
	switch encoding {
	case "pcm_s16le":
		return "linear16", nil
	case "opus":
		return "opus", nil
	default:
		return "", fmt.Errorf("deepgram does not support media encoding %q", encoding)
	}
}

type stream struct {
	conn     *websocket.Conn
	ctx      context.Context
	cancel   context.CancelFunc
	events   chan runtimepkg.ProviderEvent
	liveness runtimepkg.STTLiveness

	writeMu           sync.Mutex
	gracefulOnce      sync.Once
	abortOnce         sync.Once
	closed            atomic.Bool
	closeErr          error
	lastWriteUnixNano atomic.Int64

	requestID string
	flux      bool
	extension string

	// mono gates covered_ms: Deepgram finalizes each channel on its own, so
	// one channel's final proves nothing about the others. coveredEnd is the
	// raw end, in the vendor's seconds, of the chain of is_final windows from
	// 0, so the value never goes backwards; only the
	// read loop touches it. pcmBytesPerSecond is the byte rate of the PCM
	// sent (0 when it has none, which turns covered_ms off). attemptedBytes
	// counts audio handed to the connection, including a write in flight,
	// and bounds which vendor windows are believable; sentBytes counts only
	// audio whose write succeeded and bounds what covered_ms publishes.
	mono              bool
	silentCoverage    bool
	coveredEnd        float64
	pcmBytesPerSecond int64
	attemptedBytes    atomic.Int64
	sentBytes         atomic.Int64

	// Only an opted-in Listen final ahead of the sent count needs a
	// rendezvous. The reader owns all events, including close. The writer
	// only wakes it after accounting for the current write.
	coverageMu    sync.Mutex
	coverageReady chan struct{}

	// billingModel, billingLanguage and billingFeatures are the frozen
	// identity of the request that was actually dispatched. They are read
	// back off the built endpoint so a dimension a caller set through the
	// provider-key passthrough is recorded, not the one the options asked
	// for.
	billingModel    string
	billingLanguage string
	billingFeatures []string
}

func (s *stream) Events() <-chan runtimepkg.ProviderEvent { return s.events }

func (s *stream) STTLiveness() *runtimepkg.STTLiveness { return &s.liveness }

func (s *stream) WriteAudio(ctx context.Context, audio []byte) error {
	if len(audio) == 0 {
		return errors.New("deepgram audio is empty")
	}
	size := int64(len(audio))
	// Attempted before the write, so a final for audio still in flight is a
	// believable window and extends the chain; a failed write takes it back.
	s.attemptedBytes.Add(size)
	err := s.write(ctx, websocket.MessageBinary, audio)
	s.finishAudioWrite(size, err)
	return err
}

func (s *stream) finishAudioWrite(size int64, err error) {
	if err != nil {
		s.attemptedBytes.Add(-size)
	} else {
		s.sentBytes.Add(size)
	}
	if s.silentCoverage {
		s.coverageMu.Lock()
		if s.coverageReady != nil {
			close(s.coverageReady)
			s.coverageReady = nil
		}
		s.coverageMu.Unlock()
	}
}

// A final can arrive after the peer received the audio but before its
// WriteAudio returned. Resolve that one write before publishing the final
// so no duplicate result or subsequent window is needed. Never wait for
// future audio. No lock spans socket I/O, waiting or event delivery.
func (s *stream) awaitCoveredWrite() error {
	s.coverageMu.Lock()
	sent := s.sentBytes.Load()
	if s.attemptedBytes.Load() <= sent || floorMilliseconds(s.coveredEnd) <= sent*1000/s.pcmBytesPerSecond {
		s.coverageMu.Unlock()
		return nil
	}
	ready := make(chan struct{})
	s.coverageReady = ready
	s.coverageMu.Unlock()
	select {
	case <-ready:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *stream) CommitAudio(ctx context.Context) error {
	// Flux exposes no Finalize control message. Turn completion is part of the
	// model and CloseStream is reserved for ending the whole session.
	if s.flux {
		return nil
	}
	return s.writeJSON(ctx, map[string]string{"type": "Finalize"})
}

func (s *stream) AppendText(context.Context, string) error { return runtimepkg.ErrUnsupportedOperation }

func (s *stream) CommitText(context.Context) error { return runtimepkg.ErrUnsupportedOperation }

// Cancel closes the STT stream because the documented listen protocol has no
// distinct cancel command. It aborts rather than waiting for a final result.
func (s *stream) Cancel(ctx context.Context) error {
	if err := s.Close(ctx); err != nil {
		return err
	}
	return s.abort()
}

// Abort immediately tears down the socket after a runtime terminal failure.
func (s *stream) Abort(context.Context) error { return s.abort() }

func (s *stream) Close(ctx context.Context) error {
	s.liveness.End()
	s.gracefulOnce.Do(func() {
		s.closed.Store(true)
		s.writeMu.Lock()
		if err := writeControl(ctx, s.conn, map[string]string{"type": "CloseStream"}); err != nil {
			s.closeErr = err
		}
		s.writeMu.Unlock()
		if s.closeErr != nil {
			_ = s.abort()
		}
	})
	return s.closeErr
}

func (s *stream) abort() error {
	s.liveness.End()
	s.abortOnce.Do(func() {
		s.cancel()
		if err := s.conn.CloseNow(); err != nil && s.closeErr == nil {
			s.closeErr = err
		}
	})
	return s.closeErr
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
			Message:   "Deepgram streaming write failed",
			Retryable: true,
			Cause:     err,
		}
	}
	s.lastWriteUnixNano.Store(time.Now().UnixNano())
	return nil
}

// keepAliveLoop sends Deepgram's /v1/listen KeepAlive control frame whenever no
// audio or control frame has been sent for interval, preventing NET-0001 idle
// disconnects on persistent session streams (e.g., mute, hold, or quiet turns).
func (s *stream) keepAliveLoop(interval time.Duration) {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case now := <-timer.C:
			if s.closed.Load() {
				return
			}
			elapsed := now.Sub(time.Unix(0, s.lastWriteUnixNano.Load()))
			if elapsed < interval {
				timer.Reset(interval - elapsed)
				continue
			}
			writeTimeout := max(interval, defaultKeepAliveInterval)
			writeCtx, cancel := context.WithTimeout(s.ctx, writeTimeout)
			err := s.writeJSON(writeCtx, map[string]string{"type": "KeepAlive"})
			cancel()
			if err != nil {
				return
			}
			timer.Reset(interval)
		}
	}
}

func writeControl(ctx context.Context, conn *websocket.Conn, value any) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	return conn.Write(ctx, websocket.MessageText, payload)
}

func (s *stream) readLoop() {
	defer s.cancel()
	defer close(s.events)
	defer s.liveness.End()
	for {
		messageType, payload, err := s.conn.Read(s.ctx)
		receivedAt := time.Now()
		if err != nil {
			s.liveness.End()
			if !s.closed.Load() && !isNormalClose(err) && s.ctx.Err() == nil {
				s.emit(runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{
					Code:      "provider_unavailable",
					Message:   "Deepgram streaming read failed",
					Retryable: true,
					Cause:     err,
				}})
			}
			return
		}
		if messageType != websocket.MessageText {
			continue
		}
		if err := s.handleMessage(payload, receivedAt); err != nil {
			s.liveness.End()
			s.emit(runtimepkg.ProviderEvent{Err: err})
			return
		}
	}
}

func (s *stream) handleMessage(payload []byte, receivedAt time.Time) error {
	var message inboundMessage
	if err := json.Unmarshal(payload, &message); err != nil {
		return &runtimepkg.ProviderError{
			Code:      "provider_unavailable",
			Message:   "Deepgram sent malformed streaming JSON",
			Retryable: true,
			Cause:     err,
		}
	}
	// A terminal envelope seals the probe before any output is offered.
	if message.Type == "" || message.Type == "Error" || (!s.flux && message.Type == "Metadata") {
		s.liveness.End()
	}
	raw := json.RawMessage(append([]byte(nil), payload...))
	if s.flux {
		err := s.handleFluxMessage(message, raw)
		if err == nil && message.Type == "TurnInfo" && message.AudioWindowEnd > 0 {
			switch message.Event {
			case "StartOfTurn", "Update", "EndOfTurn", "EagerEndOfTurn", "TurnResumed":
				s.liveness.Observe(receivedAt)
			}
		}
		return err
	}
	switch message.Type {
	case "Metadata":
		// The terminal Metadata frame spells request_id at the top level;
		// only the per-result frames nest it under `metadata`. Accept both
		// so the billed operation carries a provider id to reconcile with.
		requestID := message.Metadata.RequestID
		if requestID == "" {
			requestID = message.RequestID
		}
		s.setRequestID(requestID)
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventUsageObserved,
			Data:       usageData(s.currentRequestID()),
			Billing:    s.durationObservation(raw),
			Extensions: extension(raw),
		})
	case "SpeechStarted":
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventSpeechStarted,
			Data:       speechStartedData(message.Timestamp),
			Extensions: extension(raw),
		})
	case "UtteranceEnd":
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventSpeechEnded,
			Data:       utteranceEndData(message.LastWordEnd),
			Extensions: extension(raw),
		})
	case "Results":
		alternatives := message.Channel.Alternatives
		// An explicit empty transcript is a valid silence result.
		valid := len(alternatives) > 0 && alternatives[0].Transcript != nil
		if !valid {
			s.liveness.End()
		}
		err := s.emitResults(message, raw)
		if valid && err == nil {
			s.liveness.Observe(receivedAt)
		}
		return err
	case "Error":
		return &runtimepkg.ProviderError{
			Code:       "provider_unavailable",
			Message:    deepgramErrorMessage(message.Description),
			Retryable:  false,
			Extensions: extension(raw),
		}
	default:
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventWarning,
			Data:       warningData(message.Type),
			Extensions: extension(raw),
		})
	}
}

func (s *stream) handleFluxMessage(message inboundMessage, raw json.RawMessage) error {
	if message.RequestID != "" && s.setRequestID(message.RequestID) {
		if err := s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventUsageObserved,
			Data:       usageData(message.RequestID),
			Extensions: s.extensionPayload(raw),
		}); err != nil {
			return err
		}
	}
	switch message.Type {
	case "Connected":
		return nil
	case "TurnInfo":
		return s.emitFluxTurn(message, raw)
	case "ConfigureSuccess", "ConfigureFailure":
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventWarning,
			Data:       warningData(message.Type),
			Extensions: s.extensionPayload(raw),
		})
	case "Error":
		return &runtimepkg.ProviderError{
			Code:       "provider_unavailable",
			Message:    deepgramErrorMessage(message.Description),
			Retryable:  false,
			Extensions: s.extensionPayload(raw),
		}
	default:
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventWarning,
			Data:       warningData(message.Type),
			Extensions: s.extensionPayload(raw),
		})
	}
}

func (s *stream) emitFluxTurn(message inboundMessage, raw json.RawMessage) error {
	extensions := s.extensionPayload(raw)
	switch message.Event {
	case "StartOfTurn":
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventSpeechStarted,
			Data:       speechStartedData(message.AudioWindowStart),
			Extensions: extensions,
		})
	case "Update":
		if message.Transcript == "" {
			return nil
		}
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventTranscriptDelta,
			Data:       fluxTranscriptData(message, false, s.currentRequestID()),
			Extensions: extensions,
		})
	case "EndOfTurn":
		if message.Transcript != "" {
			if err := s.emit(runtimepkg.ProviderEvent{
				Type:       protocol.EventTranscriptFinal,
				Data:       fluxTranscriptData(message, true, s.currentRequestID()),
				Extensions: extensions,
			}); err != nil {
				return err
			}
		}
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventSpeechEnded,
			Data:       marshalData(map[string]any{"audio_end_ms": milliseconds(message.AudioWindowEnd), "reason": "end_of_turn"}),
			Extensions: extensions,
		})
	case "EagerEndOfTurn", "TurnResumed":
		// These are speculative lifecycle signals. The portable protocol has no
		// cancellable transcript/LLM-draft primitive, so preserve them as a warning
		// and in the raw extension instead of falsely finalizing a transcript.
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventWarning,
			Data:       marshalData(map[string]any{"message": "Deepgram Flux speculative turn event", "provider_event": message.Event}),
			Extensions: extensions,
		})
	default:
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventWarning,
			Data:       marshalData(map[string]any{"message": "ignored Deepgram Flux turn event", "provider_event": message.Event}),
			Extensions: extensions,
		})
	}
}

func (s *stream) emitResults(message inboundMessage, raw json.RawMessage) error {
	if message.Metadata.RequestID != "" && s.setRequestID(message.Metadata.RequestID) {
		if err := s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventUsageObserved,
			Data:       usageData(message.Metadata.RequestID),
			Extensions: extension(raw),
		}); err != nil {
			return err
		}
	}
	alternatives := message.Channel.Alternatives
	if len(alternatives) == 0 || alternatives[0].Transcript == nil {
		// A missing transcript cannot prove that a window was silent.
		return nil
	}
	previous := s.coveredEnd
	s.extendCovered(message, raw)
	if s.silentCoverage && s.coveredEnd > previous {
		if err := s.awaitCoveredWrite(); err != nil {
			return err
		}
	}
	transcript := *alternatives[0].Transcript
	if transcript == "" {
		// Keep silence in order with words. A separately polled watermark
		// could run ahead of a transcript still queued in Events.
		if s.silentCoverage && s.coveredEnd > previous {
			return s.emit(runtimepkg.ProviderEvent{
				Type: runtimepkg.EventSTTSilentCoverage,
				Data: marshalData(map[string]any{
					"audio_start_ms": milliseconds(message.Start),
					"audio_end_ms":   milliseconds(s.coveredEnd),
					"covered_ms":     s.covered(message),
				}),
			})
		}
		return nil
	}
	kind := protocol.EventTranscriptDelta
	if message.IsFinal {
		kind = protocol.EventTranscriptFinal
	}
	data := transcriptData(transcript, message, s.currentRequestID(), s.covered(message))
	if err := s.emit(runtimepkg.ProviderEvent{
		Type:       kind,
		Data:       data,
		Extensions: extension(raw),
	}); err != nil {
		return err
	}
	if message.IsFinal && message.SpeechFinal {
		return s.emit(runtimepkg.ProviderEvent{
			Type:       protocol.EventSpeechEnded,
			Data:       speechFinalData(message.Start + message.Duration),
			Extensions: extension(raw),
		})
	}
	return nil
}

// coveredJoinTolerance is how far, in seconds, an is_final window may start
// past the chain's raw end and still join it. It absorbs float error in the
// vendor's start + duration arithmetic, not a gap in the audio: Deepgram's
// times carry millisecond precision at best.
const coveredJoinTolerance = 0.001

// coveredSentSlack is how far, in seconds, an is_final window may end past
// the audio handed to the connection and still move the chain. A real final
// never ends past that audio; a window further ahead is not audio Deepgram
// heard and is ignored.
const coveredSentSlack = 1.0

// extendCovered moves covered_ms along the chain of is_final windows.
// Deepgram: "When Deepgram reaches maximum accuracy for a segment, it sends a
// finalized transcript with is_final: true", and "start" and "duration" give
// that segment's window in seconds from the start of the stream's audio
// (https://developers.deepgram.com/docs/interim-results). A finalized window
// is never revised, so audio inside a chain of finalized windows that starts
// at 0 and has no holes is reflected in finals already sent. The docs show the
// windows tiling the audio but do not promise it, so a window that starts
// after a hole leaves covered_ms where it is: the hole is not proven. Interim
// results never move it, the end is rounded down, and it never goes backwards.
//
// A final moves the chain only when it carries both "start" and "duration",
// finite and not negative (a missing field would otherwise read as 0). The
// chain follows the vendor's windows alone; covered bounds what is published
// by the audio sent. A window ending more than coveredSentSlack past the
// audio attempted (sent or in flight) cannot be real and moves nothing; a
// final for audio still being written is accepted.
func (s *stream) extendCovered(message inboundMessage, raw json.RawMessage) {
	if !message.IsFinal || !s.coveredEnabled() {
		return
	}
	var window struct {
		Start    *float64 `json:"start"`
		Duration *float64 `json:"duration"`
	}
	if err := json.Unmarshal(raw, &window); err != nil || window.Start == nil || window.Duration == nil {
		return
	}
	start, duration := *window.Start, *window.Duration
	if !finiteNonNegative(start) || !finiteNonNegative(duration) {
		return
	}
	end := start + duration
	if !finiteNonNegative(end) {
		return
	}
	attempted := float64(s.attemptedBytes.Load()) / float64(s.pcmBytesPerSecond)
	if end > attempted+coveredSentSlack {
		return
	}
	if start <= s.coveredEnd+coveredJoinTolerance && end > s.coveredEnd {
		s.coveredEnd = end
	}
}

// sentMilliseconds is the audio this connection has successfully sent, in
// whole milliseconds rounded down. Integer math, so a rate like 48001 Hz
// cannot round 0.99998 ms up to 1.
func (s *stream) sentMilliseconds() int64 {
	return s.sentBytes.Load() * 1_000 / s.pcmBytesPerSecond
}

func (s *stream) coveredEnabled() bool {
	return s.mono && s.pcmBytesPerSecond > 0
}

func finiteNonNegative(value float64) bool {
	return value >= 0 && !math.IsInf(value, 1)
}

// pcmBytesPerSecond is the byte rate of 16-bit PCM in media, or 0 when the
// encoding has no fixed byte rate.
func pcmBytesPerSecond(media protocol.MediaFormat) int64 {
	if media.Encoding != "pcm_s16le" || media.SampleRateHz <= 0 || media.Channels <= 0 {
		return 0
	}
	return int64(media.SampleRateHz) * 2 * int64(media.Channels)
}

// covered returns the covered_ms to put on a Listen result, or nil: the
// chain's end, never past the audio this connection has successfully sent.
// Both only grow, so the published value never goes backwards.
func (s *stream) covered(message inboundMessage) *int64 {
	if !message.IsFinal || !s.coveredEnabled() {
		return nil
	}
	covered := min(floorMilliseconds(s.coveredEnd), s.sentMilliseconds())
	return &covered
}

func (s *stream) emit(event runtimepkg.ProviderEvent) error {
	select {
	case s.events <- event:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	default:
		// The reader cannot know what arrived while this send was blocked.
		// Preserve the event for the caller and retire only the optional proof.
		s.liveness.End()
	}
	select {
	case s.events <- event:
		return nil
	case <-s.ctx.Done():
		return s.ctx.Err()
	}
}

func (s *stream) extensionPayload(raw json.RawMessage) map[string]json.RawMessage {
	return map[string]json.RawMessage{s.extension: raw}
}

func (s *stream) setRequestID(value string) bool {
	if value == "" || s.requestID == value {
		return false
	}
	s.requestID = value
	return true
}

func (s *stream) currentRequestID() string { return s.requestID }

// durationObservation reports the total audio duration Deepgram says it
// processed, which is the one billable quantity a Listen stream returns. It is
// the vendor's own number, so it holds for Opus exactly as it does for PCM —
// the relay's PCM byte count, which sizes nothing for a compressed stream, is
// never a substitute. A Metadata frame without a duration yields an
// incomplete observation on purpose: the attempt then settles as unresolved
// rather than as free audio.
func (s *stream) durationObservation(raw json.RawMessage) *protocol.BillingObservation {
	if s.flux || strings.TrimSpace(s.billingModel) == "" {
		return nil
	}
	observation := metering.Duration("stream", s.billingModel, "streaming", raw, 1000, "duration")
	observation.ProviderRequestID = s.currentRequestID()
	observation.Language = s.billingLanguage
	observation.Features = s.billingFeatures
	return observation
}

func isNormalClose(err error) bool {
	status := websocket.CloseStatus(err)
	return status == websocket.StatusNormalClosure || status == websocket.StatusGoingAway
}

func dialErrorCode(status int) string {
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		return "authentication_failed"
	case http.StatusTooManyRequests:
		return "provider_rate_limited"
	default:
		return "provider_unavailable"
	}
}

func extension(raw json.RawMessage) map[string]json.RawMessage {
	return map[string]json.RawMessage{extensionID: raw}
}

func usageData(requestID string) json.RawMessage {
	return marshalData(map[string]any{"provider_request_id": requestID})
}

func speechStartedData(timestamp float64) json.RawMessage {
	return marshalData(map[string]any{"audio_start_ms": milliseconds(timestamp)})
}

func utteranceEndData(lastWordEnd float64) json.RawMessage {
	return marshalData(map[string]any{"audio_end_ms": milliseconds(lastWordEnd)})
}

func speechFinalData(end float64) json.RawMessage {
	return marshalData(map[string]any{"audio_end_ms": milliseconds(end), "reason": "speech_final"})
}

func transcriptData(text string, message inboundMessage, requestID string, coveredMS *int64) json.RawMessage {
	data := map[string]any{
		"text":                text,
		"is_final":            message.IsFinal,
		"speech_final":        message.SpeechFinal,
		"audio_start_ms":      milliseconds(message.Start),
		"audio_end_ms":        milliseconds(message.Start + message.Duration),
		"provider_request_id": requestID,
	}
	if coveredMS != nil {
		data["covered_ms"] = *coveredMS
	}
	if len(message.Channel.Alternatives) > 0 {
		alternative := message.Channel.Alternatives[0]
		if confidence := sttmeta.Probability(alternative.Confidence); confidence != nil {
			data["confidence"] = *confidence
		}
		if words := sttmeta.SecondsWords(alternative.Words); len(words) > 0 {
			data["words"] = words
		}
	}
	return marshalData(data)
}

func fluxTranscriptData(message inboundMessage, final bool, requestID string) json.RawMessage {
	data := map[string]any{
		"text":                   message.Transcript,
		"is_final":               final,
		"speech_final":           final,
		"audio_start_ms":         milliseconds(message.AudioWindowStart),
		"audio_end_ms":           milliseconds(message.AudioWindowEnd),
		"provider_request_id":    requestID,
		"turn_index":             message.TurnIndex,
		"end_of_turn_confidence": message.EndOfTurnConfidence,
	}
	if confidence := sttmeta.WordConfidence(message.Words); confidence != nil {
		data["confidence"] = *confidence
	}
	return marshalData(data)
}

func warningData(messageType string) json.RawMessage {
	return marshalData(map[string]any{"message": "ignored Deepgram message type", "provider_type": messageType})
}

func marshalData(value any) json.RawMessage {
	payload, err := json.Marshal(value)
	if err != nil {
		return json.RawMessage(`{"code":"internal"}`)
	}
	return payload
}

func milliseconds(seconds float64) int64 {
	return int64(math.Round(seconds * 1_000))
}

// floorMilliseconds rounds a boundary down to whole milliseconds, so it never
// claims audio past what the vendor finalized. It first rounds to whole
// microseconds, the vendor's decimal value, which undoes float error
// (2.3 s * 1000 is 2299.9999999999995) and cannot exceed that value by more
// than half a microsecond; Deepgram's times have no digits that fine.
// extendCovered bounds the value by the audio sent, so the conversion fits;
// a value it would overflow, or a NaN, reads as 0 rather than wrapping.
func floorMilliseconds(seconds float64) int64 {
	microseconds := math.Round(seconds * 1_000_000)
	if !(microseconds > 0) || microseconds >= math.MaxInt64 {
		return 0
	}
	return int64(microseconds) / 1_000
}

func deepgramErrorMessage(description string) string {
	if strings.TrimSpace(description) == "" {
		return "Deepgram reported a streaming error"
	}
	return "Deepgram reported a streaming error: " + description
}

type inboundMessage struct {
	Type                string          `json:"type"`
	Description         string          `json:"description"`
	RequestID           string          `json:"request_id"`
	Event               string          `json:"event"`
	Transcript          string          `json:"transcript"`
	TurnIndex           int             `json:"turn_index"`
	AudioWindowStart    float64         `json:"audio_window_start"`
	AudioWindowEnd      float64         `json:"audio_window_end"`
	EndOfTurnConfidence float64         `json:"end_of_turn_confidence"`
	Words               json.RawMessage `json:"words"`
	IsFinal             bool            `json:"is_final"`
	SpeechFinal         bool            `json:"speech_final"`
	Start               float64         `json:"start"`
	Duration            float64         `json:"duration"`
	Timestamp           float64         `json:"timestamp"`
	LastWordEnd         float64         `json:"last_word_end"`
	Channel             struct {
		Alternatives []struct {
			Transcript *string         `json:"transcript"`
			Confidence json.RawMessage `json:"confidence"`
			Words      json.RawMessage `json:"words"`
		} `json:"alternatives"`
	} `json:"channel"`
	Metadata struct {
		RequestID string `json:"request_id"`
	} `json:"metadata"`
}
