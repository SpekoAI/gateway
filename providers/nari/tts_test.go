package nari

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	goruntime "runtime"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

func ttsRequest(endpoint, model string) runtimepkg.AdapterRequest {
	return runtimepkg.AdapterRequest{
		Kind: protocol.SessionKindTTS,
		Plan: protocol.SessionPlan{
			Execution: protocol.Execution{ProviderRoute: protocol.RouteSpekoRelay, CredentialSource: protocol.CredentialsManaged},
			Route: protocol.PlanRoute{Provider: ProviderName, Model: model, Adapter: TTSAdapterID, Transport: protocol.TransportHTTP, Endpoint: endpoint,
				Credential: &protocol.DelegatedCredential{Kind: protocol.CredentialRelayAccess, Value: "nari-key", ExpiresAt: time.Now().Add(time.Minute)}},
		},
		Media:   &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1},
		Options: protocol.RequestOptions{Language: "es"},
	}
}

func openTTS(t *testing.T, server *httptest.Server, model string) runtimepkg.ProviderStream {
	t.Helper()
	parsed, _ := url.Parse(server.URL)
	adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{parsed.Hostname()}, AllowInsecureEndpoint: true, AudioChunkBytes: 4})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsRequest(server.URL+speechPath, model))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = stream.(runtimepkg.AbortingProviderStream).Abort(context.Background()) })
	return stream
}

func nextEvent(t *testing.T, stream runtimepkg.ProviderStream) runtimepkg.ProviderEvent {
	t.Helper()
	select {
	case event := <-stream.Events():
		return event
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for an event")
		return runtimepkg.ProviderEvent{}
	}
}

func TestCommitTextSendsTheDocumentedRequestAndStreamsPCM(t *testing.T) {
	t.Parallel()
	bodies := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != speechPath || request.Header.Get("Authorization") != "Bearer nari-key" {
			t.Errorf("request = %s %s %v", request.Method, request.URL.Path, request.Header)
		}
		raw, _ := io.ReadAll(request.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		bodies <- body
		writer.Header().Set("Content-Type", "audio/pcm")
		writer.Header().Set(requestIDHeader, "req-tts")
		_, _ = writer.Write([]byte{1, 2, 3, 4, 5, 6})
	}))
	t.Cleanup(server.Close)
	stream := openTTS(t, server, "qwen3-tts")
	if err := stream.AppendText(context.Background(), "Hi, this is "); err != nil {
		t.Fatal(err)
	}
	if err := stream.AppendText(context.Background(), "Claire."); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatalf("CommitText: %v", err)
	}
	body := <-bodies
	want := map[string]any{"model": "qwen3-tts", "input": "Hi, this is Claire.", "voice": DefaultVoice, "stream": true, "response_format": "pcm"}
	if len(body) != len(want) {
		t.Fatalf("body = %#v; language must never be sent", body)
	}
	for key, value := range want {
		if body[key] != value {
			t.Fatalf("body[%s] = %#v, want %#v", key, body[key], value)
		}
	}
	var audio []byte
	for _, wantType := range []protocol.EventType{protocol.EventUsageObserved, protocol.EventAudioStarted, protocol.EventAudioFrame, protocol.EventAudioFrame, protocol.EventAudioDone} {
		event := nextEvent(t, stream)
		if event.Err != nil || event.Type != wantType {
			t.Fatalf("event = %s %v, want %s", event.Type, event.Err, wantType)
		}
		if wantType == protocol.EventUsageObserved && !strings.Contains(string(event.Data), `"req-tts"`) {
			t.Fatalf("usage data = %s", event.Data)
		}
		audio = append(audio, event.Audio...)
	}
	if string(audio) != string([]byte{1, 2, 3, 4, 5, 6}) {
		t.Fatalf("audio = %v", audio)
	}
}

func TestSynthesisRejectionsKeepTheirClassification(t *testing.T) {
	t.Parallel()
	cases := []struct {
		status    int
		code      string
		want      string
		retryable bool
	}{
		{status: http.StatusUnauthorized, code: "INVALID_API_KEY", want: "authentication_failed"},
		{status: http.StatusPaymentRequired, code: "INSUFFICIENT_CREDITS", want: "provider_quota_exceeded"},
		{status: http.StatusBadRequest, code: "INVALID_VOICE", want: "invalid_request"},
		{status: http.StatusTooManyRequests, code: "CONCURRENCY_LIMIT_EXCEEDED", want: "provider_rate_limited", retryable: true},
		{status: http.StatusTooManyRequests, code: "UPSTREAM_RATE_LIMITED", want: "provider_rate_limited", retryable: true},
		{status: http.StatusServiceUnavailable, code: "SERVER_AT_CAPACITY", want: "provider_unavailable", retryable: true},
		{status: http.StatusBadGateway, code: "", want: "provider_unavailable", retryable: true},
	}
	for _, tc := range cases {
		t.Run(tc.code+"/"+http.StatusText(tc.status), func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				writer.Header().Set("Content-Type", "application/json")
				writer.WriteHeader(tc.status)
				_, _ = writer.Write([]byte(`{"error":{"code":"` + tc.code + `","message":"nope","requestId":"req-err"}}`))
			}))
			t.Cleanup(server.Close)
			stream := openTTS(t, server, DefaultTTSModel)
			_ = stream.AppendText(context.Background(), "hello")
			err := stream.CommitText(context.Background())
			var providerErr *runtimepkg.ProviderError
			if !errors.As(err, &providerErr) || providerErr.Code != tc.want || providerErr.Retryable != tc.retryable || providerErr.ProviderStatus != tc.status || providerErr.SafeProviderCode() != tc.code {
				t.Fatalf("CommitText error = %#v, want %s retryable=%v", err, tc.want, tc.retryable)
			}
		})
	}
}

func TestSuccessWithoutAudioIsARetryableFailure(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "audio/pcm")
	}))
	t.Cleanup(server.Close)
	stream := openTTS(t, server, DefaultTTSModel)
	_ = stream.AppendText(context.Background(), "hello")
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatal(err)
	}
	event := nextEvent(t, stream)
	var providerErr *runtimepkg.ProviderError
	if !errors.As(event.Err, &providerErr) || providerErr.Code != "provider_unavailable" || !providerErr.Retryable {
		t.Fatalf("event = %+v, want a retryable failure", event)
	}
}

// A failure after the status line cuts the body with no JSON error. The
// audio already delivered must not be followed by audio.done.
func TestTruncatedStreamIsAFailureNotAShortUtterance(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "audio/pcm")
		writer.Header().Set("Content-Length", "1000")
		_, _ = writer.Write([]byte{1, 2, 3, 4})
		writer.(http.Flusher).Flush()
		conn, _, err := writer.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	t.Cleanup(server.Close)
	stream := openTTS(t, server, DefaultTTSModel)
	_ = stream.AppendText(context.Background(), "hello")
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatal(err)
	}
	for {
		event := nextEvent(t, stream)
		if event.Type == protocol.EventAudioDone {
			t.Fatal("a torn stream reported audio.done")
		}
		if event.Err != nil {
			var providerErr *runtimepkg.ProviderError
			if !errors.As(event.Err, &providerErr) || providerErr.Code != "provider_unavailable" || !providerErr.Retryable {
				t.Fatalf("error = %v", event.Err)
			}
			return
		}
	}
}

func TestInputLimitCountsTrimmedCodePoints(t *testing.T) {
	t.Parallel()
	adapter, err := NewTTS(TTSConfig{})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsRequest("https://api.narilabs.com/v1/audio/speech", DefaultTTSModel))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.(runtimepkg.AbortingProviderStream).Abort(context.Background()) }()
	// Nari trims surrounding whitespace before counting, so padding around
	// 2048 code points still fits.
	if err := stream.AppendText(context.Background(), "  "+strings.Repeat("é", maxInputCodePoints)+"\n"); err != nil {
		t.Fatalf("2048 code points with surrounding whitespace must fit: %v", err)
	}
	var providerErr *runtimepkg.ProviderError
	if err := stream.AppendText(context.Background(), "x"); !errors.As(err, &providerErr) || providerErr.Code != "input_too_large" {
		t.Fatalf("AppendText error = %v, want input_too_large", err)
	}
}

// Whitespace the vendor would trim still counts toward the byte bound, so a
// client cannot grow the buffer without limit.
func TestWhitespaceFloodIsBounded(t *testing.T) {
	t.Parallel()
	adapter, err := NewTTS(TTSConfig{})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsRequest("https://api.narilabs.com/v1/audio/speech", DefaultTTSModel))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.(runtimepkg.AbortingProviderStream).Abort(context.Background()) }()
	chunk := strings.Repeat(" ", 1<<10)
	appends := maxEncodedInputBytes / (len(chunk) + 2)
	var providerErr *runtimepkg.ProviderError
	for i := 0; i <= appends; i++ {
		err := stream.AppendText(context.Background(), chunk)
		if err == nil {
			continue
		}
		if !errors.As(err, &providerErr) || providerErr.Code != "input_too_large" || i != appends {
			t.Fatalf("append %d: error = %v, want input_too_large at %d", i, err, appends)
		}
		return
	}
	t.Fatal("whitespace appends past the byte bound were accepted")
}

// JSON escaping doubles a newline, so the bound is measured on the encoded
// body: raw bytes under the limit can still encode past Nari's 64 KiB.
func TestEscapedInputIsMeasuredEncoded(t *testing.T) {
	t.Parallel()
	adapter, err := NewTTS(TTSConfig{})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsRequest("https://api.narilabs.com/v1/audio/speech", DefaultTTSModel))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.(runtimepkg.AbortingProviderStream).Abort(context.Background()) }()
	var providerErr *runtimepkg.ProviderError
	if err := stream.AppendText(context.Background(), strings.Repeat("\n", 40_000)+"Hello."); !errors.As(err, &providerErr) || providerErr.Code != "input_too_large" {
		t.Fatalf("AppendText error = %v, want input_too_large", err)
	}
}

// A vendor that accepts the connection but never answers must not hold
// CommitText, and with it the runtime's provider lock, indefinitely.
func TestCommitTextBoundsTheWaitForResponseHeaders(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		select {
		case <-release:
		case <-request.Context().Done():
		}
	}))
	defer server.Close()
	defer close(release)
	parsed, _ := url.Parse(server.URL)
	adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{parsed.Hostname()}, AllowInsecureEndpoint: true, HeaderTimeout: 50 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsRequest(server.URL+speechPath, DefaultTTSModel))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.(runtimepkg.AbortingProviderStream).Abort(context.Background()) }()
	if err := stream.AppendText(context.Background(), "Hello."); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	err = stream.CommitText(context.Background())
	var providerErr *runtimepkg.ProviderError
	if !errors.As(err, &providerErr) || providerErr.Code != "request_timeout" || !providerErr.Retryable {
		t.Fatalf("CommitText error = %v, want retryable request_timeout", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("CommitText took %s, want it bounded by the header timeout", elapsed)
	}
}

func TestOpenAcceptsBothServingClassesOnly(t *testing.T) {
	t.Parallel()
	adapter, err := NewTTS(TTSConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for _, model := range []string{"qwen3-tts", "qwen3-tts-fast"} {
		stream, err := adapter.Open(context.Background(), ttsRequest("https://api.narilabs.com/v1/audio/speech", model))
		if err != nil {
			t.Errorf("%s: %v", model, err)
			continue
		}
		_ = stream.Close(context.Background())
	}
	for name, request := range map[string]runtimepkg.AdapterRequest{
		"model": ttsRequest("https://api.narilabs.com/v1/audio/speech", "qwen3-tts-flash"),
		"path":  ttsRequest("https://api.narilabs.com/v1/audio/stream", DefaultTTSModel),
		"host":  ttsRequest("https://api.example.com/v1/audio/speech", DefaultTTSModel),
	} {
		if _, err := adapter.Open(context.Background(), request); err == nil {
			t.Errorf("%s: Open succeeded, want refusal", name)
		}
	}
}

// A caller that sends its next text as soon as it reads audio.done must not
// find the finished utterance still in flight. Holding the body's Close keeps
// the reader's deferred cleanup from running, so the test fails if the slot is
// freed only there, after audio.done.
func TestTextAppendedRightAfterAudioDoneIsAccepted(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "audio/pcm")
		_, _ = writer.Write([]byte{1, 2, 3, 4})
	}))
	t.Cleanup(server.Close)
	release := make(chan struct{})
	parsed, _ := url.Parse(server.URL)
	adapter, err := NewTTS(TTSConfig{
		AllowedEndpointHosts: []string{parsed.Hostname()}, AllowInsecureEndpoint: true,
		HTTPClient: &http.Client{Transport: heldCloseTransport{release: release}},
	})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsRequest(server.URL+speechPath, "qwen3-tts"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = stream.Close(context.Background()) }()
	defer close(release)
	if err := stream.AppendText(context.Background(), "Hola."); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatalf("CommitText: %v", err)
	}
	for {
		select {
		case event, ok := <-stream.Events():
			if !ok {
				t.Fatal("events closed before audio.done")
			}
			if event.Err != nil {
				t.Fatalf("event error: %v", event.Err)
			}
			if event.Type != protocol.EventAudioDone {
				continue
			}
			// The reader's deferred cleanup is still blocked in Close, so the
			// slot must already be free when audio.done arrives.
			if err := stream.AppendText(context.Background(), "Adiós."); err != nil {
				t.Fatalf("AppendText right after audio.done: %v", err)
			}
			return
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for audio.done")
		}
	}
}

// heldCloseTransport hands out response bodies whose Close blocks until
// release is closed. The reader closes the body in its deferred cleanup, so
// while the test holds Close, a slot that is only freed by that cleanup stays
// taken.
type heldCloseTransport struct{ release <-chan struct{} }

func (h heldCloseTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := http.DefaultTransport.RoundTrip(request)
	if err != nil {
		return nil, err
	}
	response.Body = heldCloseBody{ReadCloser: response.Body, release: h.release}
	return response, nil
}

type heldCloseBody struct {
	io.ReadCloser
	release <-chan struct{}
}

func (b heldCloseBody) Close() error {
	<-b.release
	return b.ReadCloser.Close()
}

// A reader that has freed its slot can still be blocked sending audio.done on
// a full event channel. A Cancel then must stop that request: it must not
// fail, the old audio.done must never arrive, and the next utterance must run.
func TestCancelWhileAudioDoneWaitsStopsTheUtterance(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "audio/pcm")
		_, _ = writer.Write([]byte{1, 2, 3, 4})
	}))
	t.Cleanup(server.Close)
	parsed, _ := url.Parse(server.URL)
	adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{parsed.Hostname()}, AllowInsecureEndpoint: true, EventBuffer: 1})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsRequest(server.URL+speechPath, "qwen3-tts"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = stream.Close(context.Background()) }()
	if err := stream.AppendText(context.Background(), "Hola."); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatalf("CommitText: %v", err)
	}
	first := requestDoneOf(stream)
	// With a one-event buffer, reading up to audio.started lets the audio
	// frame fill the buffer, so audio.done then waits behind it.
	for {
		event := blockedSendEvent(t, stream)
		if event.Type == protocol.EventAudioStarted {
			break
		}
	}
	// The slot is freed just before audio.done is sent, so this append
	// succeeds only once the reader is in, or about to enter, that send.
	deadline := time.Now().Add(2 * time.Second)
	for stream.AppendText(context.Background(), "Adiós.") != nil {
		if time.Now().After(deadline) {
			t.Fatal("the slot was never freed")
		}
		goruntime.Gosched()
	}
	if err := stream.Cancel(context.Background()); err != nil {
		t.Fatalf("Cancel while audio.done waits: %v", err)
	}
	// Cancel must stop the first reader before it returns. A Cancel that missed
	// it returns at once, while that reader still waits to send audio.done.
	select {
	case <-first:
	default:
		t.Fatal("Cancel returned while the cancelled utterance's reader still ran")
	}
	// Cancel returned once the reader stopped, so all it sent is buffered.
drain:
	for {
		select {
		case event := <-stream.Events():
			if event.Err != nil || event.Type == protocol.EventAudioDone {
				t.Fatalf("cancelled utterance sent %s %v", event.Type, event.Err)
			}
		default:
			break drain
		}
	}
	if err := stream.AppendText(context.Background(), "Otra vez."); err != nil {
		t.Fatalf("AppendText after Cancel: %v", err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatalf("CommitText after Cancel: %v", err)
	}
	started := false
	for {
		event := blockedSendEvent(t, stream)
		switch event.Type {
		case protocol.EventAudioStarted:
			started = true
		case protocol.EventAudioDone:
			if !started {
				t.Fatal("the cancelled utterance's audio.done arrived")
			}
			return
		}
	}
}

// blockedSendEvent reads one event, failing on an error or a stall.
func blockedSendEvent(t *testing.T, stream runtimepkg.ProviderStream) runtimepkg.ProviderEvent {
	t.Helper()
	select {
	case event, ok := <-stream.Events():
		if !ok {
			t.Fatal("events closed")
		}
		if event.Err != nil {
			t.Fatalf("event error: %v", event.Err)
		}
		return event
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for an event")
		return runtimepkg.ProviderEvent{}
	}
}

// requestDoneOf is the done channel of the stream's request in flight.
func requestDoneOf(provider runtimepkg.ProviderStream) chan struct{} {
	tts := provider.(*ttsStream)
	tts.stateMu.Lock()
	defer tts.stateMu.Unlock()
	return tts.requestDone
}

func TestPreparedTTSReportsOnlyTheTrimmedVendorCountAfterCleanAudio(t *testing.T) {
	const line = "  Hé 漢🙂  "
	const vendorCharacters = 5
	for _, complete := range []bool{true, false} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body speechRequest
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Input != line || body.Voice != "diana" || !body.Stream {
				t.Errorf("unexpected request: %+v, %v", body, err)
			}
			w.Header().Set("Content-Type", "audio/pcm")
			w.Header().Set(requestIDHeader, "test-nari-request")
			if !complete {
				w.Header().Set("Content-Length", "8")
			}
			_, _ = w.Write([]byte{1, 2, 3, 4})
		}))
		t.Cleanup(server.Close)
		adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true})
		if err != nil {
			t.Fatal(err)
		}
		request := ttsRequest(server.URL+speechPath, "qwen3-tts-fast")
		request.Options.Voice = "diana"
		prepared, err := adapter.PrepareInput(request, line)
		if err != nil || prepared.Text() != line {
			t.Fatalf("prepare: %v", err)
		}
		stream, err := adapter.OpenPrepared(context.Background(), request, prepared)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = stream.(runtimepkg.AbortingProviderStream).Abort(context.Background()) })
		for {
			event := nextEvent(t, stream)
			if event.Err != nil {
				if complete {
					t.Fatal(event.Err)
				}
				break
			}
			if event.Type == protocol.EventAudioDone {
				if !complete || event.Billing == nil || !event.Billing.Complete ||
					event.Billing.ProviderRequestID != "test-nari-request" ||
					event.Billing.Quantities["characters"] != vendorCharacters*1000 {
					t.Fatalf("wrong final character report: %+v", event.Billing)
				}
				break
			}
			if event.Billing != nil && (event.Billing.Complete || len(event.Billing.Quantities) != 0) {
				t.Fatalf("premature character report: %+v", event.Billing)
			}
		}
	}
}

func TestPreparedTTSRejectsPartialAndEncodedRepresentations(t *testing.T) {
	for _, tc := range []struct {
		name     string
		status   int
		encoding string
	}{
		{"partial", http.StatusPartialContent, ""},
		{"encoded", http.StatusOK, "gzip"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "audio/pcm")
				if tc.encoding != "" {
					w.Header().Set("Content-Encoding", tc.encoding)
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte{1, 2, 3, 4})
			}))
			defer server.Close()
			adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true})
			if err != nil {
				t.Fatal(err)
			}
			request := ttsRequest(server.URL+speechPath, "qwen3-tts-fast")
			request.Options.Voice = "diana"
			prepared, err := adapter.PrepareInput(request, "synthetic source")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if stream, err := adapter.OpenPrepared(ctx, request, prepared); stream != nil || err == nil {
				t.Fatalf("invalid represented audio was accepted: %v", err)
			}
		})
	}
}

func TestPreparedTTSBoundsAStalledProviderError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
			return
		}
		<-r.Context().Done()
	}))
	defer server.Close()
	adapter, err := NewTTS(TTSConfig{
		AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true, HeaderTimeout: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	request := ttsRequest(server.URL+speechPath, "qwen3-tts-fast")
	prepared, err := adapter.PrepareInput(request, "synthetic source")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := adapter.OpenPrepared(ctx, request, prepared)
	var failure *runtimepkg.ProviderError
	if stream != nil || !errors.As(err, &failure) || failure.Code != "request_timeout" || ctx.Err() != nil {
		t.Fatalf("expected a startup timeout before the caller deadline, got %v", err)
	}
}
