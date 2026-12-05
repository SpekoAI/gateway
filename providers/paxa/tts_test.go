package paxa

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	goruntime "runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

const testEndpoint = "https://api.paxalabs.com/v1/tts"

func ttsRequest(endpoint, language string) runtimepkg.AdapterRequest {
	return runtimepkg.AdapterRequest{
		Kind: protocol.SessionKindTTS,
		Plan: protocol.SessionPlan{
			Execution: protocol.Execution{ProviderRoute: protocol.RouteSpekoRelay, CredentialSource: protocol.CredentialsManaged},
			Route: protocol.PlanRoute{Provider: ProviderName, Model: DefaultTTSModel, Adapter: TTSAdapterID, Transport: protocol.TransportHTTP, Endpoint: endpoint,
				Credential: &protocol.DelegatedCredential{Kind: protocol.CredentialRelayAccess, Value: "paxa-key", ExpiresAt: time.Now().Add(time.Minute)}},
		},
		Media:   &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1},
		Options: protocol.RequestOptions{Language: language},
	}
}

// wavHeader is the 44-byte streaming header Paxa sends: RIFF and data sizes
// are the 0xFFFFFFFF placeholder.
func wavHeader(rate uint32, channels uint16) []byte {
	header := make([]byte, 44)
	copy(header[0:], "RIFF")
	binary.LittleEndian.PutUint32(header[4:], 0xFFFFFFFF)
	copy(header[8:], "WAVE")
	copy(header[12:], "fmt ")
	binary.LittleEndian.PutUint32(header[16:], 16)
	binary.LittleEndian.PutUint16(header[20:], 1)
	binary.LittleEndian.PutUint16(header[22:], channels)
	binary.LittleEndian.PutUint32(header[24:], rate)
	binary.LittleEndian.PutUint32(header[28:], rate*uint32(channels)*2)
	binary.LittleEndian.PutUint16(header[32:], channels*2)
	binary.LittleEndian.PutUint16(header[34:], 16)
	copy(header[36:], "data")
	binary.LittleEndian.PutUint32(header[40:], 0xFFFFFFFF)
	return header
}

func openTTS(t *testing.T, server *httptest.Server, language string) runtimepkg.ProviderStream {
	t.Helper()
	return openTTSModel(t, server, DefaultTTSModel, language)
}

func openTTSModel(t *testing.T, server *httptest.Server, model, language string) runtimepkg.ProviderStream {
	t.Helper()
	parsed, _ := url.Parse(server.URL)
	// A 5-byte read size splits the 44-byte header across reads.
	adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{parsed.Hostname()}, AllowInsecureEndpoint: true, AudioChunkBytes: 5})
	if err != nil {
		t.Fatal(err)
	}
	request := ttsRequest(server.URL+speechPath, language)
	request.Plan.Route.Model = model
	stream, err := adapter.Open(context.Background(), request)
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

// drain collects audio until audio.done, failing on an error event.
func drain(t *testing.T, stream runtimepkg.ProviderStream) []byte {
	t.Helper()
	var audio []byte
	for {
		event := nextEvent(t, stream)
		if event.Err != nil {
			t.Fatalf("event error: %v", event.Err)
		}
		audio = append(audio, event.Audio...)
		if event.Type == protocol.EventAudioDone {
			return audio
		}
	}
}

func TestCommitTextSendsTheDocumentedRequestAndStripsTheWAVHeader(t *testing.T) {
	t.Parallel()
	pcm := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}
	bodies := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != speechPath || request.Header.Get("Authorization") != "Bearer paxa-key" {
			t.Errorf("request = %s %s %v", request.Method, request.URL.Path, request.Header)
		}
		raw, _ := io.ReadAll(request.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		bodies <- body
		writer.Header().Set("Content-Type", "audio/wav")
		writer.Header().Set(requestIDHeader, "req-tts")
		_, _ = writer.Write(append(wavHeader(24_000, 1), pcm...))
	}))
	t.Cleanup(server.Close)
	stream := openTTS(t, server, "th-TH")
	if err := stream.AppendText(context.Background(), "สวัสดีค่ะ "); err != nil {
		t.Fatal(err)
	}
	if err := stream.AppendText(context.Background(), "ยินดีต้อนรับ"); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatalf("CommitText: %v", err)
	}
	body := <-bodies
	want := map[string]any{"text": "สวัสดีค่ะ ยินดีต้อนรับ", "voice": DefaultVoice, "model": DefaultTTSModel, "format": "wav", "stream": true, "language": "th"}
	if len(body) != len(want) {
		t.Fatalf("body = %#v, want %#v", body, want)
	}
	for key, value := range want {
		if body[key] != value {
			t.Fatalf("body[%s] = %#v, want %#v", key, body[key], value)
		}
	}
	usage := nextEvent(t, stream)
	if usage.Type != protocol.EventUsageObserved || !strings.Contains(string(usage.Data), `"req-tts"`) {
		t.Fatalf("first event = %s %s", usage.Type, usage.Data)
	}
	if started := nextEvent(t, stream); started.Type != protocol.EventAudioStarted {
		t.Fatalf("second event = %s, want audio.started", started.Type)
	}
	if audio := drain(t, stream); string(audio) != string(pcm) {
		t.Fatalf("audio = %v, want only the PCM after the header", audio)
	}
}

// v2 reads Mandarin and direction tags; both travel as sent, with the model
// the plan named.
func TestFlashV2SendsItsModelMandarinAndTagsVerbatim(t *testing.T) {
	t.Parallel()
	bodies := make(chan map[string]any, 1)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		raw, _ := io.ReadAll(request.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		bodies <- body
		writer.Header().Set("Content-Type", "audio/wav")
		_, _ = writer.Write(append(wavHeader(24_000, 1), 1, 2, 3, 4))
	}))
	t.Cleanup(server.Close)
	stream := openTTSModel(t, server, FlashV2TTSModel, "zh-CN")
	text := "[亲切的客服语气] 您好，<emph>航班</emph>已改为TG628。"
	if err := stream.AppendText(context.Background(), text); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatalf("CommitText: %v", err)
	}
	body := <-bodies
	want := map[string]any{"text": text, "voice": DefaultMandarinVoice, "model": FlashV2TTSModel, "format": "wav", "stream": true, "language": "zh"}
	for key, value := range want {
		if body[key] != value {
			t.Fatalf("body[%s] = %#v, want %#v", key, body[key], value)
		}
	}
	if audio := drain(t, stream); !bytes.Equal(audio, []byte{1, 2, 3, 4}) {
		t.Fatalf("audio = %v", audio)
	}
}

func TestIdleCancelKeepsTheStreamOpen(t *testing.T) {
	pcm := []byte{1, 2, 3, 4}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/wav")
		_, _ = w.Write(append(wavHeader(24000, 1), pcm...))
	}))
	t.Cleanup(server.Close)
	stream := openTTS(t, server, "en")
	if err := stream.Cancel(context.Background()); err != nil {
		t.Fatalf("idle cancellation closed a live session: %v", err)
	}
	if err := stream.AppendText(context.Background(), "next turn"); err != nil {
		t.Fatalf("session unusable after idle cancel: %v", err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatalf("next turn commit: %v", err)
	}
	if audio := drain(t, stream); string(audio) != string(pcm) {
		t.Fatalf("next turn audio=%v, want %v", audio, pcm)
	}
	if err := stream.Cancel(context.Background()); err != nil {
		t.Fatalf("completed turn cancellation: %v", err)
	}
	if err := stream.AppendText(context.Background(), "discard this buffered turn"); err != nil {
		t.Fatal(err)
	}
	if err := stream.Cancel(context.Background()); err != nil {
		t.Fatalf("buffered text cancellation: %v", err)
	}
	if err := stream.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := stream.Cancel(context.Background()); !errors.Is(err, runtimepkg.ErrSessionClosed) {
		t.Fatalf("closed session cancel=%v", err)
	}
}

func TestLanguagePicksTheVoiceAndTheReadingLanguage(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name, model, language, requested, planned string
		wantVoice, wantLanguage                   string
	}{
		{name: "english session takes the english voice", language: "en-US", wantVoice: DefaultEnglishVoice, wantLanguage: "en"},
		{name: "english session replaces the catalog fill", language: "en", planned: DefaultVoice, wantVoice: DefaultEnglishVoice, wantLanguage: "en"},
		{name: "explicit thai voice on an english session is honored", language: "en", requested: DefaultVoice, planned: DefaultVoice, wantVoice: DefaultVoice, wantLanguage: "en"},
		{name: "english session keeps a planned choice", language: "en", planned: "toast", wantVoice: "toast", wantLanguage: "en"},
		{name: "caller voice wins", language: "en", requested: "nomyen", wantVoice: "nomyen", wantLanguage: "en"},
		{name: "thai session", language: "th", wantVoice: DefaultVoice, wantLanguage: "th"},
		{name: "no language is auto", language: "", planned: "tako", wantVoice: "tako", wantLanguage: "auto"},
		{name: "v2 mandarin session takes the mandarin voice", model: FlashV2TTSModel, language: "zh-CN", wantVoice: DefaultMandarinVoice, wantLanguage: "zh"},
		{name: "v2 mandarin session replaces the catalog fill", model: FlashV2TTSModel, language: "zh", planned: DefaultVoice, wantVoice: DefaultMandarinVoice, wantLanguage: "zh"},
		{name: "v2 mandarin session keeps a planned choice", model: FlashV2TTSModel, language: "zh", planned: "saku", wantVoice: "saku", wantLanguage: "zh"},
		{name: "v2 english session", model: FlashV2TTSModel, language: "en", wantVoice: DefaultEnglishVoice, wantLanguage: "en"},
		{name: "v2 thai session", model: FlashV2TTSModel, language: "th", wantVoice: DefaultVoice, wantLanguage: "th"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			adapter, err := NewTTS(TTSConfig{})
			if err != nil {
				t.Fatal(err)
			}
			request := ttsRequest(testEndpoint, tc.language)
			if tc.model != "" {
				request.Plan.Route.Model = tc.model
			}
			request.Options.Voice = tc.requested
			request.Plan.Route.Voice = tc.planned
			stream, err := adapter.Open(context.Background(), request)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = stream.(runtimepkg.AbortingProviderStream).Abort(context.Background()) }()
			got := stream.(*ttsStream)
			if got.voice != tc.wantVoice || got.language != tc.wantLanguage {
				t.Fatalf("voice, language = %q, %q; want %q, %q", got.voice, got.language, tc.wantVoice, tc.wantLanguage)
			}
		})
	}
}

func TestOpenRefusesLanguagesPaxaIsNotRoutedFor(t *testing.T) {
	t.Parallel()
	adapter, err := NewTTS(TTSConfig{})
	if err != nil {
		t.Fatal(err)
	}
	refused := map[string][]string{
		DefaultTTSModel: {"zh", "zh-CN", "ja", "auto"},
		FlashV2TTSModel: {"ja", "ko", "auto"},
	}
	for model, languages := range refused {
		for _, language := range languages {
			request := ttsRequest(testEndpoint, language)
			request.Plan.Route.Model = model
			_, err := adapter.Open(context.Background(), request)
			var providerErr *runtimepkg.ProviderError
			if !errors.As(err, &providerErr) || providerErr.Code != "unsupported_language" || !strings.Contains(providerErr.Message, model) {
				t.Errorf("%s %s: Open error = %v, want unsupported_language naming the model", model, language, err)
			}
		}
	}
}

// A rate other than the pinned 24 kHz would play at the wrong pitch with no
// error, so the fmt chunk is checked before any audio is emitted.
func TestUnexpectedWAVFormatIsAFailureNotAudio(t *testing.T) {
	t.Parallel()
	for name, header := range map[string][]byte{
		"rate":     wavHeader(22_050, 1),
		"channels": wavHeader(24_000, 2),
		"not wav":  []byte("ID3\x04\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				writer.Header().Set("Content-Type", "audio/wav")
				_, _ = writer.Write(append(header, 1, 2, 3, 4))
			}))
			t.Cleanup(server.Close)
			stream := openTTS(t, server, "en")
			_ = stream.AppendText(context.Background(), "hello")
			if err := stream.CommitText(context.Background()); err != nil {
				t.Fatal(err)
			}
			event := nextEvent(t, stream)
			var providerErr *runtimepkg.ProviderError
			if !errors.As(event.Err, &providerErr) || providerErr.Code != "provider_unavailable" || !providerErr.Retryable {
				t.Fatalf("event = %s %v, want a retryable failure before any audio", event.Type, event.Err)
			}
		})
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
		{status: http.StatusUnauthorized, code: "unauthorized", want: "authentication_failed"},
		{status: http.StatusPaymentRequired, code: "insufficient_credits", want: "provider_quota_exceeded"},
		{status: http.StatusForbidden, code: "key_limit", want: "provider_quota_exceeded"},
		{status: http.StatusBadRequest, code: "unknown_voice", want: "invalid_request"},
		{status: http.StatusBadRequest, code: "text_too_long", want: "input_too_large"},
		{status: http.StatusBadRequest, code: "tag_invalid", want: "invalid_request"},
		{status: http.StatusUnprocessableEntity, code: "unspeakable_text", want: "invalid_request"},
		{status: http.StatusTooManyRequests, code: "rate_limited", want: "provider_rate_limited", retryable: true},
		{status: http.StatusTooManyRequests, code: "concurrency_limited", want: "provider_rate_limited", retryable: true},
		{status: http.StatusBadGateway, code: "provider_error", want: "provider_unavailable", retryable: true},
		{status: http.StatusServiceUnavailable, code: "provider_unavailable", want: "provider_unavailable", retryable: true},
		{status: http.StatusBadGateway, code: "", want: "provider_unavailable", retryable: true},
	}
	for _, tc := range cases {
		t.Run(tc.code+"/"+http.StatusText(tc.status), func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				writer.Header().Set("Content-Type", "application/problem+json")
				writer.WriteHeader(tc.status)
				_, _ = writer.Write([]byte(`{"title":"` + tc.code + `","status":` + strconv.Itoa(tc.status) + `}`))
			}))
			t.Cleanup(server.Close)
			stream := openTTS(t, server, "en")
			_ = stream.AppendText(context.Background(), "hello")
			err := stream.CommitText(context.Background())
			var providerErr *runtimepkg.ProviderError
			if !errors.As(err, &providerErr) || providerErr.Code != tc.want || providerErr.Retryable != tc.retryable || providerErr.ProviderStatus != tc.status || providerErr.SafeProviderCode() != tc.code {
				t.Fatalf("CommitText error = %#v, want %s retryable=%v with vendor code %q", err, tc.want, tc.retryable, tc.code)
			}
		})
	}
}

func TestSuccessWithoutAudioIsARetryableFailure(t *testing.T) {
	t.Parallel()
	for name, body := range map[string][]byte{"empty": nil, "header only": wavHeader(24_000, 1)} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				writer.Header().Set("Content-Type", "audio/wav")
				_, _ = writer.Write(body)
			}))
			t.Cleanup(server.Close)
			stream := openTTS(t, server, "en")
			_ = stream.AppendText(context.Background(), "hello")
			if err := stream.CommitText(context.Background()); err != nil {
				t.Fatal(err)
			}
			event := nextEvent(t, stream)
			var providerErr *runtimepkg.ProviderError
			if !errors.As(event.Err, &providerErr) || providerErr.Code != "provider_unavailable" || !providerErr.Retryable {
				t.Fatalf("event = %+v, want a retryable failure", event)
			}
		})
	}
}

// A failure after the first byte cuts the body with no trailer. The audio
// already delivered must not be followed by audio.done.
func TestTruncatedStreamIsAFailureNotAShortUtterance(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "audio/wav")
		writer.Header().Set("Content-Length", "1000")
		_, _ = writer.Write(append(wavHeader(24_000, 1), 1, 2, 3, 4))
		writer.(http.Flusher).Flush()
		conn, _, err := writer.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	}))
	t.Cleanup(server.Close)
	stream := openTTS(t, server, "en")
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

// Paxa counts UTF-16 code units, so a supplementary character counts twice.
func TestInputLimitCountsUTF16Units(t *testing.T) {
	t.Parallel()
	adapter, err := NewTTS(TTSConfig{})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsRequest(testEndpoint, "th"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stream.(runtimepkg.AbortingProviderStream).Abort(context.Background()) }()
	if err := stream.AppendText(context.Background(), strings.Repeat("ก", maxInputUnits-2)); err != nil {
		t.Fatalf("text under the ceiling must fit: %v", err)
	}
	var providerErr *runtimepkg.ProviderError
	if err := stream.AppendText(context.Background(), "😀x"); !errors.As(err, &providerErr) || providerErr.Code != "input_too_large" {
		t.Fatalf("AppendText error = %v, want input_too_large for 5001 units", err)
	}
	if err := stream.AppendText(context.Background(), "😀"); err != nil {
		t.Fatalf("exactly 5000 units must fit: %v", err)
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
	stream, err := adapter.Open(context.Background(), ttsRequest(server.URL+speechPath, "en"))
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

func TestOpenAcceptsTheFlashModelsAndNativeEndpointOnly(t *testing.T) {
	t.Parallel()
	adapter, err := NewTTS(TTSConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for _, model := range []string{DefaultTTSModel, FlashV2TTSModel} {
		request := ttsRequest(testEndpoint, "en")
		request.Plan.Route.Model = model
		stream, err := adapter.Open(context.Background(), request)
		if err != nil {
			t.Fatalf("%s: %v", model, err)
		}
		_ = stream.Close(context.Background())
	}
	model := ttsRequest(testEndpoint, "en")
	model.Plan.Route.Model = "paxa-tts-pro-v1"
	media := ttsRequest(testEndpoint, "en")
	media.Media.SampleRateHz = 16_000
	for name, request := range map[string]runtimepkg.AdapterRequest{
		"model": model,
		"media": media,
		"path":  ttsRequest("https://api.paxalabs.com/v1/audio/speech", "en"),
		"host":  ttsRequest("https://api.example.com/v1/tts", "en"),
	} {
		if _, err := adapter.Open(context.Background(), request); err == nil {
			t.Errorf("%s: Open succeeded, want refusal", name)
		}
	}
}

// A 3xx must not replay the bearer key to a URL the endpoint policy never
// checked; it surfaces as a rejection instead.
func TestCommitTextDoesNotFollowRedirects(t *testing.T) {
	t.Parallel()
	followed := make(chan struct{}, 1)
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed <- struct{}{} }))
	t.Cleanup(target.Close)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, target.URL+speechPath, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(server.Close)
	stream := openTTS(t, server, "en")
	_ = stream.AppendText(context.Background(), "hello")
	err := stream.CommitText(context.Background())
	var providerErr *runtimepkg.ProviderError
	if !errors.As(err, &providerErr) || providerErr.ProviderStatus != http.StatusTemporaryRedirect {
		t.Fatalf("CommitText error = %v, want the redirect surfaced as a rejection", err)
	}
	select {
	case <-followed:
		t.Fatal("the redirect was followed")
	default:
	}
}

func TestCommitTextCancellationInterruptsResponseHeaders(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)
	stream := openTTS(t, server, "en")
	if err := stream.AppendText(context.Background(), "hello"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- stream.CommitText(ctx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("request did not start")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("caller cancellation did not interrupt headers")
	}
}

func TestSynthesisReportsCreditsPerUtterance(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/wav")
		_, _ = w.Write(append(wavHeader(24000, 1), []byte{1, 0, 2, 0}...))
	}))
	defer server.Close()
	stream := openTTS(t, server, "en")
	textStream := stream
	var previous string
	for _, tc := range []struct {
		text    string
		credits int64
	}{{"a", 100}, {"Hi 👋", 100}, {strings.Repeat("👋", 10), 200}} {
		if err := textStream.AppendText(context.Background(), tc.text); err != nil {
			t.Fatal(err)
		}
		if err := textStream.CommitText(context.Background()); err != nil {
			t.Fatal(err)
		}
		for {
			event := <-stream.Events()
			if event.Err != nil {
				t.Fatal(event.Err)
			}
			if event.Type != protocol.EventAudioDone {
				continue
			}
			if event.Billing == nil || !event.Billing.Complete || event.Billing.OperationID == previous || event.Billing.Quantities["credits"] != tc.credits {
				t.Fatalf("billing = %+v, want credits %d", event.Billing, tc.credits)
			}
			if err := event.Billing.Validate(); err != nil {
				t.Fatal(err)
			}
			previous = event.Billing.OperationID
			break
		}
		// audio.done can reach the consumer just before the reader releases its
		// in-flight marker; Close is intentionally avoided between utterances.
		s := stream.(*ttsStream)
		s.stateMu.Lock()
		done := s.requestDone
		s.stateMu.Unlock()
		if done != nil {
			<-done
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
		writer.Header().Set("Content-Type", "audio/wav")
		_, _ = writer.Write(append(wavHeader(24_000, 1), 1, 2, 3, 4))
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
	stream, err := adapter.Open(context.Background(), ttsRequest(server.URL+speechPath, "th-TH"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = stream.Close(context.Background()) }()
	defer close(release)
	if err := stream.AppendText(context.Background(), "สวัสดีค่ะ"); err != nil {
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
			if err := stream.AppendText(context.Background(), "ยินดีต้อนรับ"); err != nil {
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
		writer.Header().Set("Content-Type", "audio/wav")
		_, _ = writer.Write(append(wavHeader(24_000, 1), 1, 2, 3, 4))
	}))
	t.Cleanup(server.Close)
	parsed, _ := url.Parse(server.URL)
	adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{parsed.Hostname()}, AllowInsecureEndpoint: true, EventBuffer: 1})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsRequest(server.URL+speechPath, "th-TH"))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = stream.Close(context.Background()) }()
	if err := stream.AppendText(context.Background(), "สวัสดีค่ะ"); err != nil {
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
	for stream.AppendText(context.Background(), "ยินดีต้อนรับ") != nil {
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
	if err := stream.AppendText(context.Background(), "ขอบคุณค่ะ"); err != nil {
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
