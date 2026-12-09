package ttshttp

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/SpekoAI/gateway/internal/upstream"
	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

var requestIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/-]*$`)

// Scalars counts the actual text sent to the vendor. PlainText also excludes
// XML markup and encoded markup introducers before an auto-detecting API.
func Scalars(text string, ceiling, maximum int64, plainText bool) (int64, error) {
	if !utf8.ValidString(text) || strings.TrimSpace(text) == "" ||
		plainText && (strings.ContainsRune(text, '<') || strings.Contains(text, "&lt;") || strings.Contains(text, "&#")) {
		return 0, errors.New("tts: invalid prepared text")
	}
	count := int64(utf8.RuneCountInString(text))
	if count > maximum || ceiling < 0 || ceiling > 0 && count > ceiling {
		return 0, errors.New("tts: prepared text exceeds character limit")
	}
	return count, nil
}

// RelayCredential validates the credential vended by the connector. It is
// attached only after the adapter has validated the granted endpoint.
func RelayCredential(plan protocol.SessionPlan) (string, error) {
	credential := plan.Route.Credential
	if plan.Execution.ProviderRoute != protocol.RouteSpekoRelay ||
		plan.Execution.CredentialSource != protocol.CredentialsManaged && plan.Execution.CredentialSource != protocol.CredentialsBYOK ||
		credential == nil ||
		credential.Kind != protocol.CredentialBearer && credential.Kind != protocol.CredentialRelayAccess ||
		strings.TrimSpace(credential.Value) == "" ||
		!credential.ExpiresAt.IsZero() && !time.Now().Before(credential.ExpiresAt) {
		return "", errors.New("tts: missing prepared relay credential")
	}
	return credential.Value, nil
}

// Config controls the existing bounded, no-redirect HTTP transport.
type Config struct {
	Client           *http.Client
	MaxResponseBytes int64
	Timeout          time.Duration
}

// Request contains a validated endpoint and the immutable prepared JSON.
type Request struct {
	Endpoint         *url.URL
	Payload          string
	Headers          http.Header
	Model            string
	SampleRate       int
	Characters       int64
	RequestIDHeaders []string
	ValidateResponse func(*http.Response) bool
	// ReadAudio decodes a framed provider response. A nil reader uses raw PCM.
	ReadAudio func(io.Reader, func([]byte) bool) error
}

// Open issues exactly one prepared POST with no redirect or body replay.
// Only a complete HTTP representation with nonempty PCM can emit a receipt.
func Open(ctx context.Context, config Config, input Request) (runtimepkg.ProviderStream, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if config.MaxResponseBytes == 0 {
		config.MaxResponseBytes = 64 << 20
	}
	if config.Timeout == 0 {
		config.Timeout = 30 * time.Second
	}
	if config.MaxResponseBytes < 1 || config.MaxResponseBytes > 128<<20 ||
		config.Timeout < 0 || config.Timeout > time.Minute {
		return nil, errors.New("tts: invalid prepared transport bounds")
	}
	client := http.DefaultClient
	if config.Client != nil {
		client = config.Client
	}
	boundedClient := *client
	boundedClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	work, cancel := context.WithCancel(ctx)
	requestWork, stopRequest := context.WithCancel(work)
	post, err := http.NewRequestWithContext(requestWork, http.MethodPost, input.Endpoint.String(), strings.NewReader(input.Payload))
	if err != nil {
		stopRequest()
		cancel()
		return nil, errors.New("tts: unable to prepare POST")
	}
	post.GetBody = nil
	post.Header = input.Headers.Clone()
	post.Header.Set("Content-Type", "application/json")
	post.Header.Set("Accept-Encoding", "identity")
	result := &stream{ctx: work, cancel: cancel, events: make(chan runtimepkg.ProviderEvent, 16), done: make(chan struct{})}
	go result.run(config, &boundedClient, post, input, stopRequest)
	return result, nil
}

type stream struct {
	ctx    context.Context
	cancel context.CancelFunc
	events chan runtimepkg.ProviderEvent
	done   chan struct{}
}

func (s *stream) Events() <-chan runtimepkg.ProviderEvent { return s.events }
func (*stream) WriteAudio(context.Context, []byte) error  { return runtimepkg.ErrUnsupportedOperation }
func (*stream) CommitAudio(context.Context) error         { return runtimepkg.ErrUnsupportedOperation }
func (*stream) AppendText(context.Context, string) error  { return runtimepkg.ErrUnsupportedOperation }
func (*stream) CommitText(context.Context) error          { return runtimepkg.ErrUnsupportedOperation }
func (s *stream) Interrupt()                              { s.cancel() }
func (s *stream) Cancel(ctx context.Context) error        { return s.Abort(ctx) }
func (s *stream) Abort(ctx context.Context) error {
	s.Interrupt()
	return s.Close(ctx)
}
func (s *stream) Close(ctx context.Context) error {
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		s.Interrupt()
		return ctx.Err()
	}
}

func (s *stream) emit(event runtimepkg.ProviderEvent) bool {
	if s.ctx.Err() != nil {
		return false
	}
	select {
	case s.events <- event:
		return true
	case <-s.ctx.Done():
		return false
	}
}

func (s *stream) fail(status int, message string) {
	code := "provider_unavailable"
	switch status {
	case http.StatusUnauthorized, http.StatusForbidden:
		code = "provider_authentication_failed"
	case http.StatusTooManyRequests:
		code = "provider_rate_limited"
	default:
		if status >= 400 && status < 500 {
			code = "provider_rejected_request"
		}
	}
	s.emit(runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{
		Code: code, Message: message, ProviderStatus: status,
		Retryable: status == 0 || status == http.StatusTooManyRequests || status >= 500,
	}})
}

func (s *stream) run(config Config, client *http.Client, post *http.Request, input Request, stopRequest context.CancelFunc) {
	defer close(s.done)
	defer close(s.events)
	defer s.cancel()
	defer stopRequest()

	observation := protocol.BillingObservation{OperationID: "synthesis", Model: input.Model, Mode: "streaming", Quantities: map[string]int64{}}
	initial := observation
	if !s.emit(runtimepkg.ProviderEvent{Type: protocol.EventUsageObserved, Billing: &initial}) {
		return
	}
	timer := time.AfterFunc(config.Timeout, stopRequest)
	response, err := client.Do(post)
	beforeTimeout := timer.Stop()
	if response != nil {
		defer response.Body.Close()
	}
	if err != nil || !beforeTimeout {
		s.fail(0, "TTS response headers unavailable")
		return
	}
	for _, header := range input.RequestIDHeaders {
		if ids := response.Header.Values(header); len(ids) == 1 && len(ids[0]) <= 200 && requestIDPattern.MatchString(ids[0]) {
			observation.ProviderRequestID = ids[0]
			correlated := observation
			if !s.emit(runtimepkg.ProviderEvent{Type: protocol.EventUsageObserved, Billing: &correlated}) {
				return
			}
			break
		}
	}
	if !upstream.FullIdentityResponse(response) || !input.ValidateResponse(response) {
		status := response.StatusCode
		if status == http.StatusOK {
			status = 0
		}
		s.fail(status, "TTS response status or media is unsupported")
		return
	}
	if response.ContentLength < 0 && response.ProtoMajor < 2 && !slices.Contains(response.TransferEncoding, "chunked") {
		s.fail(0, "TTS response has no completion framing")
		return
	}
	reader := &bodyReader{body: response.Body, maximum: config.MaxResponseBytes, timeout: config.Timeout, stop: stopRequest}
	audio := pcmOutput{stream: s}
	audio.data, _ = json.Marshal(map[string]int{"sample_rate_hz": input.SampleRate})
	readAudio := input.ReadAudio
	if readAudio == nil {
		readAudio = readPCM
	}
	if err := readAudio(reader, audio.write); err != nil || !reader.eof ||
		response.ContentLength >= 0 && reader.total != response.ContentLength || !audio.finish() {
		s.fail(0, "TTS response did not complete with valid PCM")
		return
	}
	observation.Complete = true
	observation.Quantities = map[string]int64{"characters": input.Characters * 1000}
	s.emit(runtimepkg.ProviderEvent{Type: protocol.EventAudioDone, Billing: &observation})
}

type bodyReader struct {
	body    io.Reader
	maximum int64
	total   int64
	timeout time.Duration
	stop    context.CancelFunc
	eof     bool
}

func (r *bodyReader) Read(p []byte) (int, error) {
	if int64(len(p)) > r.maximum-r.total+1 {
		p = p[:r.maximum-r.total+1]
	}
	timer := time.AfterFunc(r.timeout, r.stop)
	n, err := r.body.Read(p)
	r.total += int64(n)
	if !timer.Stop() || r.total > r.maximum {
		return 0, errors.New("tts: response exceeded transport bounds")
	}
	if n == 0 && err == nil {
		return 0, io.ErrNoProgress
	}
	r.eof = errors.Is(err, io.EOF)
	return n, err
}

func readPCM(reader io.Reader, emit func([]byte) bool) error {
	buffer := make([]byte, 8<<10)
	for {
		n, err := reader.Read(buffer)
		if n > 0 && !emit(buffer[:n]) {
			return context.Canceled
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

type pcmOutput struct {
	stream  *stream
	data    json.RawMessage
	prefix  []byte
	tail    []byte
	started bool
}

// IsWAVEContainer identifies a WAVE form in a raw PCM response prefix.
func IsWAVEContainer(audio []byte) bool {
	if len(audio) < 12 || string(audio[8:12]) != "WAVE" {
		return false
	}
	switch string(audio[:4]) {
	case "RIFF", "RIFX", "RF64":
		return true
	}
	return false
}

func (o *pcmOutput) write(chunk []byte) bool {
	if !o.started {
		if len(o.prefix) != 0 {
			chunk = append(o.prefix, chunk...)
		}
		if len(chunk) < 12 {
			o.prefix = slices.Clone(chunk)
			return true
		}
		o.prefix = nil
		if IsWAVEContainer(chunk) {
			return false
		}
	}
	return o.writeSamples(chunk)
}

func (o *pcmOutput) finish() bool {
	return o.writeSamples(o.prefix) && o.started && len(o.tail) == 0
}

func (o *pcmOutput) writeSamples(chunk []byte) bool {
	if len(chunk) == 0 {
		return true
	}
	if len(o.tail) != 0 {
		chunk = append(o.tail, chunk...)
	}
	aligned := len(chunk) &^ 1
	o.tail = slices.Clone(chunk[aligned:])
	if aligned == 0 {
		return true
	}
	if !o.started {
		o.started = true
		if !o.stream.emit(runtimepkg.ProviderEvent{Type: protocol.EventAudioStarted, Data: o.data}) {
			return false
		}
	}
	return o.stream.emit(runtimepkg.ProviderEvent{Type: protocol.EventAudioFrame, Audio: slices.Clone(chunk[:aligned]), Data: o.data})
}
