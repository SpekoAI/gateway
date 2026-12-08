package elevenlabs

import (
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/SpekoAI/gateway/internal/upstream"
	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

var (
	bytesVoiceID   = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	bytesRequestID = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:/-]*$`)
)

type BytesTTSConfig struct {
	HTTPClient            *http.Client
	MaxInputBytes         int
	MaxResponseBytes      int64
	HeaderTimeout         time.Duration
	ResponseIdleTimeout   time.Duration
	AllowedEndpointHosts  []string
	AllowInsecureEndpoint bool
}

// BytesTTSAdapter executes one prepared synthesis for a relay-granted route.
type BytesTTSAdapter struct {
	config BytesTTSConfig
	client http.Client
	policy upstream.HTTPPolicy
}

func NewBytesTTS(config BytesTTSConfig) (*BytesTTSAdapter, error) {
	if config.MaxInputBytes == 0 {
		config.MaxInputBytes = 64 << 10
	}
	if config.MaxResponseBytes == 0 {
		config.MaxResponseBytes = 64 << 20
	}
	if config.HeaderTimeout == 0 {
		config.HeaderTimeout = 10 * time.Second
	}
	if config.ResponseIdleTimeout == 0 {
		config.ResponseIdleTimeout = 30 * time.Second
	}
	if config.MaxInputBytes < 1 || config.MaxInputBytes > 1<<20 ||
		config.MaxResponseBytes < 1 || config.MaxResponseBytes > 64<<20 ||
		config.HeaderTimeout < 0 || config.HeaderTimeout > time.Minute ||
		config.ResponseIdleTimeout < 0 || config.ResponseIdleTimeout > time.Minute {
		return nil, errors.New("elevenlabs bytes tts: invalid transport bounds")
	}
	policy, err := upstream.NewHTTPPolicy(officialAPIHost, config.AllowedEndpointHosts, config.AllowInsecureEndpoint)
	if err != nil {
		return nil, err
	}
	client := http.DefaultClient
	if config.HTTPClient != nil {
		client = config.HTTPClient
	}
	boundedClient := *client
	boundedClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	config.HTTPClient, config.AllowedEndpointHosts = nil, nil
	return &BytesTTSAdapter{config: config, client: boundedClient, policy: policy}, nil
}

func (*BytesTTSAdapter) ID() string { return BytesTTSAdapterID }

func (*BytesTTSAdapter) Open(context.Context, runtimepkg.AdapterRequest) (runtimepkg.ProviderStream, error) {
	return nil, runtimepkg.ErrUnsupportedOperation
}

// OpenPrepared checks the funded settings and performs a single HTTP POST with
// the prepared body. The stream does not accept any additional input.
func (a *BytesTTSAdapter) OpenPrepared(ctx context.Context, request runtimepkg.AdapterRequest, input PreparedBytesTTSInput) (runtimepkg.ProviderStream, error) {
	prepared, ok := input.(preparedBytesTTSInput)
	if !ok || prepared.payload == "" || prepared.voice == "" {
		return nil, errors.New("elevenlabs bytes tts: missing prepared input or voice")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	actual, err := a.PrepareInput(request, prepared.text)
	if err != nil || actual != prepared {
		return nil, errors.New("elevenlabs bytes tts: prepared input differs from funded settings")
	}
	route := request.Plan.Route
	credential := route.Credential
	if request.Plan.Execution.ProviderRoute != protocol.RouteSpekoRelay || credential == nil ||
		!acceptableCredentialKind(protocol.RouteSpekoRelay, credential.Kind) ||
		strings.TrimSpace(credential.Value) == "" || !credential.ExpiresAt.IsZero() && !time.Now().Before(credential.ExpiresAt) {
		return nil, errors.New("elevenlabs bytes tts: missing relay credential")
	}
	endpoint, err := a.policy.Parse(route.Endpoint)
	if err != nil {
		return nil, err
	}
	switch {
	case ServesModel(prepared.model) && endpoint.EscapedPath() == bytesDialoguePath:
	case !ServesModel(prepared.model) && endpoint.EscapedPath() == bytesSpeechPath:
		endpoint.Path = bytesSpeechPath + "/" + prepared.voice + "/stream"
	default:
		return nil, errors.New("elevenlabs bytes tts: endpoint does not serve model")
	}
	query := endpoint.Query()
	query.Set("output_format", "pcm_"+strconv.Itoa(prepared.sampleRate))
	endpoint.RawQuery = query.Encode()
	work, cancel := context.WithCancel(ctx)
	upstreamWork, stopUpstream := context.WithCancel(work)
	post, err := http.NewRequestWithContext(upstreamWork, http.MethodPost, endpoint.String(), strings.NewReader(prepared.payload))
	if err != nil {
		stopUpstream()
		cancel()
		return nil, errors.New("elevenlabs bytes tts: could not prepare POST")
	}
	post.GetBody = nil
	post.Header.Set("xi-api-key", credential.Value)
	post.Header.Set("Content-Type", "application/json")
	post.Header.Set("Accept", "audio/pcm, application/octet-stream")
	post.Header.Set("Accept-Encoding", "identity")
	stream := &bytesTTSStream{events: make(chan runtimepkg.ProviderEvent, 16), done: make(chan struct{}), ctx: work, cancel: cancel}
	go a.performBytesTTS(stream, post, prepared, stopUpstream)
	return stream, nil
}

type bytesTTSStream struct {
	events chan runtimepkg.ProviderEvent
	done   chan struct{}
	ctx    context.Context
	cancel context.CancelFunc
}

func (s *bytesTTSStream) Events() <-chan runtimepkg.ProviderEvent { return s.events }
func (*bytesTTSStream) WriteAudio(context.Context, []byte) error {
	return runtimepkg.ErrUnsupportedOperation
}
func (*bytesTTSStream) CommitAudio(context.Context) error { return runtimepkg.ErrUnsupportedOperation }
func (*bytesTTSStream) AppendText(context.Context, string) error {
	return runtimepkg.ErrUnsupportedOperation
}
func (*bytesTTSStream) CommitText(context.Context) error   { return runtimepkg.ErrUnsupportedOperation }
func (s *bytesTTSStream) Interrupt()                       { s.cancel() }
func (s *bytesTTSStream) Cancel(ctx context.Context) error { return s.Abort(ctx) }

func (s *bytesTTSStream) Abort(ctx context.Context) error {
	s.Interrupt()
	return s.Close(ctx)
}

func (s *bytesTTSStream) Close(ctx context.Context) error {
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		s.Interrupt()
		return ctx.Err()
	}
}

func (s *bytesTTSStream) emit(event runtimepkg.ProviderEvent) bool {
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

func (s *bytesTTSStream) fail(status int, message string) {
	s.emit(runtimepkg.ProviderEvent{Err: &runtimepkg.ProviderError{
		Code: dialErrorCode(status), Message: message,
		ProviderStatus: status, Retryable: status == 0 || status == 429 || status >= 500,
	}})
}

func (a *BytesTTSAdapter) performBytesTTS(stream *bytesTTSStream, post *http.Request, prepared preparedBytesTTSInput, stopUpstream context.CancelFunc) {
	defer close(stream.done)
	defer close(stream.events)
	defer stream.cancel()
	defer stopUpstream()
	base := protocol.BillingObservation{OperationID: "synthesis", Model: prepared.model, Mode: "streaming", Quantities: map[string]int64{}}
	if !stream.emit(runtimepkg.ProviderEvent{Type: protocol.EventUsageObserved, Billing: &base}) {
		return
	}
	headerTimeout := time.AfterFunc(a.config.HeaderTimeout, stopUpstream)
	response, err := a.client.Do(post)
	beforeTimeout := headerTimeout.Stop()
	if response != nil {
		defer response.Body.Close()
	}
	if err != nil || !beforeTimeout {
		stream.fail(0, "ElevenLabs speech response headers unavailable")
		return
	}
	observation := base
	if ids := response.Header.Values("request-id"); len(ids) == 1 && len(ids[0]) <= 200 && bytesRequestID.MatchString(ids[0]) {
		observation.ProviderRequestID = ids[0]
		if !stream.emit(runtimepkg.ProviderEvent{Type: protocol.EventUsageObserved, Billing: &observation}) {
			return
		}
	}
	if response.StatusCode != http.StatusOK {
		stream.fail(response.StatusCode, "ElevenLabs rejected the synthesis request")
		return
	}
	contentType, _, typeErr := mime.ParseMediaType(response.Header.Get("Content-Type"))
	encoding := response.Header.Get("Content-Encoding")
	if typeErr != nil || contentType != "audio/pcm" && contentType != "application/octet-stream" ||
		len(response.Header.Values("Content-Type")) != 1 || len(response.Header.Values("Content-Encoding")) > 1 ||
		response.Uncompressed || encoding != "" && !strings.EqualFold(encoding, "identity") {
		stream.fail(0, "ElevenLabs returned unsupported audio metadata")
		return
	}
	if !a.readBytesTTSAudio(stream, response, prepared.sampleRate, stopUpstream) {
		stream.fail(0, "ElevenLabs returned incomplete PCM audio")
		return
	}
	terminal := observation
	terminal.Complete = true
	terminal.Quantities = map[string]int64{"characters": prepared.characters * 1000}
	stream.emit(runtimepkg.ProviderEvent{Type: protocol.EventAudioDone, Billing: &terminal})
}

func (a *BytesTTSAdapter) readBytesTTSAudio(stream *bytesTTSStream, response *http.Response, sampleRate int, stopUpstream context.CancelFunc) bool {
	// A connection close by itself cannot distinguish full audio from a cut-off
	// HTTP/1 response. Require length, the last chunk, or an HTTP/2+ stream end.
	framed := response.ContentLength >= 0 || slices.Contains(response.TransferEncoding, "chunked") || response.ProtoMajor >= 2
	reader := &io.LimitedReader{R: response.Body, N: a.config.MaxResponseBytes + 1}
	buffer := make([]byte, 8<<10)
	data := marshalData(map[string]int{"sample_rate_hz": sampleRate})
	var total int64
	carry := 0
	started := false
	for {
		idle := time.AfterFunc(a.config.ResponseIdleTimeout, stopUpstream)
		n, err := reader.Read(buffer[carry:])
		if !idle.Stop() || stream.ctx.Err() != nil {
			return false
		}
		total += int64(n)
		if total > a.config.MaxResponseBytes {
			return false
		}
		length := carry + n
		aligned := length &^ 1
		if aligned > 0 {
			if !started {
				started = true
				if !stream.emit(runtimepkg.ProviderEvent{Type: protocol.EventAudioStarted, Data: data}) {
					return false
				}
			}
			if !stream.emit(runtimepkg.ProviderEvent{Type: protocol.EventAudioFrame, Audio: slices.Clone(buffer[:aligned]), Data: data}) {
				return false
			}
		}
		carry = length - aligned
		if carry != 0 {
			buffer[0] = buffer[aligned]
		}
		if err != nil {
			return errors.Is(err, io.EOF) && framed && started && carry == 0 &&
				(response.ContentLength < 0 || total == response.ContentLength)
		}
	}
}
