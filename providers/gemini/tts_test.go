package gemini

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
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

func ttsAdapterRequest(endpoint, model, voice string) runtimepkg.AdapterRequest {
	return runtimepkg.AdapterRequest{
		Kind: protocol.SessionKindTTS,
		Plan: protocol.SessionPlan{
			Execution: protocol.Execution{ProviderRoute: protocol.RouteProviderDirect, CredentialSource: protocol.CredentialsBYOK},
			Route: protocol.PlanRoute{
				Provider: "gemini", Model: model, Voice: voice, Adapter: TTSAdapterID,
				Transport: protocol.TransportHTTP, Endpoint: endpoint,
				Credential: &protocol.DelegatedCredential{Kind: protocol.CredentialBearer, Value: "aistudio-key"},
			},
		},
		Media: &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1},
	}
}

func ttsEventWithin(t *testing.T, events <-chan runtimepkg.ProviderEvent) runtimepkg.ProviderEvent {
	t.Helper()
	select {
	case event, ok := <-events:
		if !ok {
			t.Fatal("events closed")
		}
		if event.Type == protocol.EventUsageObserved && event.Billing != nil && len(event.Data) == 0 {
			return ttsEventWithin(t, events)
		}
		if event.Err != nil {
			t.Fatalf("provider event error: %v", event.Err)
		}
		return event
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event")
		return runtimepkg.ProviderEvent{}
	}
}

func ttsErrorWithin(t *testing.T, events <-chan runtimepkg.ProviderEvent) *runtimepkg.ProviderError {
	t.Helper()
	select {
	case event, ok := <-events:
		if !ok {
			t.Fatal("events closed before an error event")
		}
		if event.Type == protocol.EventUsageObserved && event.Billing != nil && len(event.Data) == 0 {
			return ttsErrorWithin(t, events)
		}
		if event.Err == nil {
			t.Fatalf("event = %q, want an error event", event.Type)
		}
		var providerErr *runtimepkg.ProviderError
		if !errors.As(event.Err, &providerErr) {
			t.Fatalf("error = %v, want a ProviderError", event.Err)
		}
		return providerErr
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for an error event")
		return nil
	}
}

func sseFrame(t *testing.T, audio []byte, finishReason string) string {
	t.Helper()
	part := map[string]any{}
	if audio != nil {
		part["inlineData"] = map[string]any{"mimeType": "audio/L16;rate=24000", "data": base64.StdEncoding.EncodeToString(audio)}
	}
	candidate := map[string]any{"content": map[string]any{"parts": []any{part}}}
	if finishReason != "" {
		candidate["finishReason"] = finishReason
	}
	payload, err := json.Marshal(map[string]any{"candidates": []any{candidate}})
	if err != nil {
		t.Fatal(err)
	}
	return "data: " + string(payload) + "\n\n"
}

func newTTSFixture(t *testing.T, handler http.HandlerFunc) (runtimepkg.ProviderStream, func()) {
	t.Helper()
	return newTTSFixtureFor(t, TTSModel, handler)
}

func newTTSFixtureFor(t *testing.T, model string, handler http.HandlerFunc) (runtimepkg.ProviderStream, func()) {
	t.Helper()
	server := httptest.NewServer(handler)
	parsed, _ := url.Parse(server.URL)
	adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{parsed.Hostname()}, AllowInsecureEndpoint: true})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsAdapterRequest(server.URL+"/v1beta/models", model, ""))
	if err != nil {
		server.Close()
		t.Fatalf("open: %v", err)
	}
	return stream, func() {
		_ = stream.Close(context.Background())
		server.Close()
	}
}

func TestCommitTextStreamsSSEAudio(t *testing.T) {
	requestSeen := make(chan *http.Request, 1)
	bodySeen := make(chan map[string]any, 1)
	stream, cleanup := newTTSFixture(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var decoded map[string]any
		_ = json.Unmarshal(body, &decoded)
		bodySeen <- decoded
		requestSeen <- r
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseFrame(t, []byte{1, 2}, ""))
		_, _ = io.WriteString(w, sseFrame(t, []byte{3, 4}, finishReasonStop))
	})
	defer cleanup()

	if err := stream.AppendText(context.Background(), "hello "); err != nil {
		t.Fatal(err)
	}
	if err := stream.AppendText(context.Background(), "world"); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatalf("commit: %v", err)
	}

	request := <-requestSeen
	wantPath := "/v1beta/models/" + TTSModel + streamGenerateContentSuffix
	if request.Method != http.MethodPost || request.URL.Path != wantPath || request.URL.RawQuery != "alt=sse" {
		t.Fatalf("request = %s %s?%s, want POST %s?alt=sse", request.Method, request.URL.Path, request.URL.RawQuery, wantPath)
	}
	if request.Header.Get(APIKeyHeader) != "aistudio-key" || request.Header.Get("Authorization") != "" {
		t.Fatalf("credential headers = %v, want the AI Studio key header only", request.Header)
	}
	body := <-bodySeen
	payload, _ := json.Marshal(body)
	if !strings.Contains(string(payload), `"text":"hello world"`) ||
		!strings.Contains(string(payload), `"voiceName":"Aoede"`) ||
		!strings.Contains(string(payload), `"responseModalities":["AUDIO"]`) {
		t.Fatalf("body = %s", payload)
	}

	if event := ttsEventWithin(t, stream.Events()); event.Type != protocol.EventAudioStarted {
		t.Fatalf("event = %q, want audio started", event.Type)
	}
	first := ttsEventWithin(t, stream.Events())
	second := ttsEventWithin(t, stream.Events())
	if string(first.Audio) != string([]byte{1, 2}) || string(second.Audio) != string([]byte{3, 4}) {
		t.Fatalf("audio frames = %v, %v", first.Audio, second.Audio)
	}
	done := ttsEventWithin(t, stream.Events())
	if done.Type != protocol.EventAudioDone || done.Data != nil {
		t.Fatalf("done = %q data %s, want a bare AudioDone for a STOP finish", done.Type, done.Data)
	}
}

func TestLongTextTakesTheNonStreamingArm(t *testing.T) {
	requestSeen := make(chan *http.Request, 1)
	audio := []byte{9, 8, 7, 6}
	stream, cleanup := newTTSFixture(t, func(w http.ResponseWriter, r *http.Request) {
		requestSeen <- r
		w.Header().Set("Content-Type", "application/json")
		payload, _ := json.Marshal(map[string]any{"candidates": []any{map[string]any{
			"content":      map[string]any{"parts": []any{map[string]any{"inlineData": map[string]any{"data": base64.StdEncoding.EncodeToString(audio)}}}},
			"finishReason": finishReasonStop,
		}}})
		_, _ = w.Write(payload)
	})
	defer cleanup()

	long := strings.Repeat("a long sentence. ", ttsStreamMaxChars/16+1)
	if err := stream.AppendText(context.Background(), long); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatalf("commit: %v", err)
	}
	request := <-requestSeen
	wantPath := "/v1beta/models/" + TTSModel + generateContentSuffix
	if request.URL.Path != wantPath || request.URL.RawQuery != "" {
		t.Fatalf("request = %s?%s, want the non-streaming arm %s", request.URL.Path, request.URL.RawQuery, wantPath)
	}
	wantTypes := []protocol.EventType{protocol.EventAudioStarted, protocol.EventAudioFrame, protocol.EventAudioDone}
	for _, want := range wantTypes {
		event := ttsEventWithin(t, stream.Events())
		if event.Type != want {
			t.Fatalf("event = %q, want %q", event.Type, want)
		}
		if want == protocol.EventAudioFrame && string(event.Audio) != string(audio) {
			t.Fatalf("audio = %v", event.Audio)
		}
	}
}

func TestTruncatedStreamCompletesAndRecordsTheFinishReason(t *testing.T) {
	stream, cleanup := newTTSFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseFrame(t, []byte{5, 5}, "OTHER"))
	})
	defer cleanup()
	if err := stream.AppendText(context.Background(), "hello"); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatal(err)
	}
	if event := ttsEventWithin(t, stream.Events()); event.Type != protocol.EventAudioStarted {
		t.Fatalf("event = %q", event.Type)
	}
	if event := ttsEventWithin(t, stream.Events()); event.Type != protocol.EventAudioFrame {
		t.Fatalf("event = %q", event.Type)
	}
	done := ttsEventWithin(t, stream.Events())
	if done.Type != protocol.EventAudioDone || !strings.Contains(string(done.Data), `"finish_reason":"OTHER"`) {
		t.Fatalf("done = %q data %s, want the truncation recorded", done.Type, done.Data)
	}
}

func TestStreamWithNoAudioIsAnErrorEvent(t *testing.T) {
	stream, cleanup := newTTSFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseFrame(t, nil, finishReasonStop))
	})
	defer cleanup()
	if err := stream.AppendText(context.Background(), "hello"); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatal(err)
	}
	if providerErr := ttsErrorWithin(t, stream.Events()); providerErr.Code != "provider_unavailable" || !providerErr.Retryable {
		t.Fatalf("error = %+v, want retryable provider_unavailable", providerErr)
	}
}

func TestInBandErrorPayloadMapsToTheCanonicalVocabulary(t *testing.T) {
	stream, cleanup := newTTSFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, `data: {"error":{"code":429,"message":"quota exhausted","status":"RESOURCE_EXHAUSTED"}}`+"\n\n")
	})
	defer cleanup()
	if err := stream.AppendText(context.Background(), "hello"); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatal(err)
	}
	providerErr := ttsErrorWithin(t, stream.Events())
	if providerErr.Code != "provider_rate_limited" || !providerErr.Retryable || !strings.Contains(providerErr.Message, "quota exhausted") {
		t.Fatalf("error = %+v, want provider_rate_limited carrying the vendor message", providerErr)
	}
	if got := providerErr.SafeProviderCode(); got != "RESOURCE_EXHAUSTED" {
		t.Fatalf("SafeProviderCode = %q, want RESOURCE_EXHAUSTED", got)
	}
}

func TestHTTPStatusesMapToTheCanonicalVocabulary(t *testing.T) {
	for status, want := range map[int]string{
		http.StatusUnauthorized:        "provider_authentication_failed",
		http.StatusTooManyRequests:     "provider_rate_limited",
		http.StatusInternalServerError: "provider_unavailable",
		http.StatusBadRequest:          "provider_rejected_request",
	} {
		stream, cleanup := newTTSFixture(t, func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = fmt.Fprintf(w, `{"error":{"code":%d}}`, status)
		})
		if err := stream.AppendText(context.Background(), "hello"); err != nil {
			t.Fatal(err)
		}
		err := stream.CommitText(context.Background())
		var providerErr *runtimepkg.ProviderError
		if !errors.As(err, &providerErr) || providerErr.Code != want || providerErr.ProviderStatus != status {
			t.Fatalf("status %d: error = %v, want %s", status, err, want)
		}
		cleanup()
	}
}

func TestOpenValidatesPlanAndMedia(t *testing.T) {
	adapter, err := NewTTS(TTSConfig{})
	if err != nil {
		t.Fatal(err)
	}
	valid := func() runtimepkg.AdapterRequest { return ttsAdapterRequest(TTSEndpoint, TTSModel, "") }

	if stream, err := adapter.Open(context.Background(), valid()); err != nil {
		t.Fatalf("valid request refused: %v", err)
	} else {
		_ = stream.Close(context.Background())
	}

	wrongKind := valid()
	wrongKind.Kind = protocol.SessionKindSTT
	wrongProvider := valid()
	wrongProvider.Plan.Route.Provider = "google"
	wrongTransport := valid()
	wrongTransport.Plan.Route.Transport = protocol.TransportWebSocket
	wrongModel := valid()
	wrongModel.Plan.Route.Model = "gemini-3.5-transcribe-live"
	wrongRate := valid()
	wrongRate.Media = &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 16_000, Channels: 1}
	noCredential := valid()
	noCredential.Plan.Route.Credential = nil
	wrongPath := valid()
	wrongPath.Plan.Route.Endpoint = "https://generativelanguage.googleapis.com/v1beta/interactions"
	wrongHost := valid()
	wrongHost.Plan.Route.Endpoint = "https://example.com/v1beta/models"

	for name, request := range map[string]runtimepkg.AdapterRequest{
		"kind": wrongKind, "provider": wrongProvider, "transport": wrongTransport, "model": wrongModel,
		"rate": wrongRate, "credential": noCredential, "path": wrongPath, "host": wrongHost,
	} {
		if _, err := adapter.Open(context.Background(), request); err == nil {
			t.Errorf("invalid %s request was accepted", name)
		}
	}
}

func TestVoicePrecedenceIsOptionsThenRouteThenDefault(t *testing.T) {
	voices := make(chan string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var decoded struct {
			GenerationConfig struct {
				SpeechConfig struct {
					VoiceConfig struct {
						PrebuiltVoiceConfig struct {
							VoiceName string `json:"voiceName"`
						} `json:"prebuiltVoiceConfig"`
					} `json:"voiceConfig"`
				} `json:"speechConfig"`
			} `json:"generationConfig"`
		}
		_ = json.Unmarshal(body, &decoded)
		voices <- decoded.GenerationConfig.SpeechConfig.VoiceConfig.PrebuiltVoiceConfig.VoiceName
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseFrame(t, []byte{1}, finishReasonStop))
	}))
	defer server.Close()
	parsed, _ := url.Parse(server.URL)
	adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{parsed.Hostname()}, AllowInsecureEndpoint: true})
	if err != nil {
		t.Fatal(err)
	}

	for _, testCase := range []struct {
		optionsVoice string
		routeVoice   string
		want         string
	}{
		{optionsVoice: "Puck", routeVoice: "Kore", want: "Puck"},
		{optionsVoice: "", routeVoice: "Kore", want: "Kore"},
		{optionsVoice: "", routeVoice: "", want: TTSDefaultVoice},
	} {
		request := ttsAdapterRequest(server.URL+"/v1beta/models", TTSModel, testCase.routeVoice)
		request.Options.Voice = testCase.optionsVoice
		stream, err := adapter.Open(context.Background(), request)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.AppendText(context.Background(), "hi"); err != nil {
			t.Fatal(err)
		}
		if err := stream.CommitText(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := <-voices; got != testCase.want {
			t.Fatalf("voice = %q, want %q", got, testCase.want)
		}
		_ = stream.Close(context.Background())
	}
}

// TestLanguageRidesSpeechConfig pins RequestOptions.Language onto
// speechConfig.languageCode. It used to be dropped, so non-English text was
// left to the model's detection with no hint.
func TestLanguageRidesSpeechConfig(t *testing.T) {
	codes := make(chan *string, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var decoded struct {
			GenerationConfig struct {
				SpeechConfig struct {
					LanguageCode *string `json:"languageCode"`
				} `json:"speechConfig"`
			} `json:"generationConfig"`
		}
		_ = json.Unmarshal(body, &decoded)
		codes <- decoded.GenerationConfig.SpeechConfig.LanguageCode
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseFrame(t, []byte{1}, finishReasonStop))
	}))
	defer server.Close()
	parsed, _ := url.Parse(server.URL)
	adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{parsed.Hostname()}, AllowInsecureEndpoint: true})
	if err != nil {
		t.Fatal(err)
	}

	for _, testCase := range []struct {
		language string
		want     string
	}{
		{language: "uz", want: "uz"},
		{language: "es-MX", want: "es-MX"},
		{language: "", want: ""},
		{language: "en_US", want: ""},
	} {
		request := ttsAdapterRequest(server.URL+"/v1beta/models", TTSModel, "Kore")
		request.Options.Language = testCase.language
		stream, err := adapter.Open(context.Background(), request)
		if err != nil {
			t.Fatal(err)
		}
		if err := stream.AppendText(context.Background(), "salom"); err != nil {
			t.Fatal(err)
		}
		if err := stream.CommitText(context.Background()); err != nil {
			t.Fatal(err)
		}
		got := ""
		if code := <-codes; code != nil {
			got = *code
		}
		if got != testCase.want {
			t.Fatalf("language %q: languageCode = %q, want %q", testCase.language, got, testCase.want)
		}
		_ = stream.Close(context.Background())
	}
}

func TestCancelInterruptsAnInFlightUtterance(t *testing.T) {
	release := make(chan struct{})
	stream, cleanup := newTTSFixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseFrame(t, []byte{1, 2}, ""))
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	defer cleanup()
	defer close(release)
	if err := stream.AppendText(context.Background(), "hello"); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatal(err)
	}
	if event := ttsEventWithin(t, stream.Events()); event.Type != protocol.EventAudioStarted {
		t.Fatalf("event = %q", event.Type)
	}
	if event := ttsEventWithin(t, stream.Events()); event.Type != protocol.EventAudioFrame {
		t.Fatalf("event = %q", event.Type)
	}
	cancelCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := stream.Cancel(cancelCtx); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	// A canceled utterance emits no error and no AudioDone; the next
	// utterance is accepted immediately.
	if err := stream.AppendText(context.Background(), "again"); err != nil {
		t.Fatalf("append after cancel: %v", err)
	}
}

func TestInputCapIsEnforcedBeforeTheRequest(t *testing.T) {
	stream, cleanup := newTTSFixture(t, func(http.ResponseWriter, *http.Request) {
		t.Error("no request should be sent")
	})
	defer cleanup()
	err := stream.AppendText(context.Background(), strings.Repeat("a", ttsMaxInputCharacters+1))
	var providerErr *runtimepkg.ProviderError
	if !errors.As(err, &providerErr) || providerErr.Code != "input_too_large" {
		t.Fatalf("error = %v, want input_too_large", err)
	}
}

func TestUndecodableAudioFailsTheUtterance(t *testing.T) {
	stream, cleanup := newTTSFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseFrame(t, []byte{1, 2}, ""))
		_, _ = io.WriteString(w, `data: {"candidates":[{"content":{"parts":[{"inlineData":{"data":"%%not-base64%%"}}]}}]}`+"\n\n")
	})
	defer cleanup()
	if err := stream.AppendText(context.Background(), "hello"); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatal(err)
	}
	if event := ttsEventWithin(t, stream.Events()); event.Type != protocol.EventAudioStarted {
		t.Fatalf("event = %q", event.Type)
	}
	if event := ttsEventWithin(t, stream.Events()); event.Type != protocol.EventAudioFrame {
		t.Fatalf("event = %q", event.Type)
	}
	// The corrupt frame fails the utterance rather than splicing a gap into
	// the audio and reporting the clip complete.
	if providerErr := ttsErrorWithin(t, stream.Events()); providerErr.Code != "provider_unavailable" {
		t.Fatalf("error = %+v, want provider_unavailable", providerErr)
	}
}

func TestUndecodableBlobAudioIsAnError(t *testing.T) {
	stream, cleanup := newTTSFixture(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"candidates":[{"content":{"parts":[{"inlineData":{"data":"%%not-base64%%"}}]},"finishReason":"STOP"}]}`)
	})
	defer cleanup()
	long := strings.Repeat("a long sentence. ", ttsStreamMaxChars/16+1)
	if err := stream.AppendText(context.Background(), long); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatal(err)
	}
	if providerErr := ttsErrorWithin(t, stream.Events()); providerErr.Code != "provider_unavailable" {
		t.Fatalf("error = %+v, want provider_unavailable", providerErr)
	}
}

// wavClip wraps pcm in the RIFF/WAVE container the 3.8 models return for a
// unary request: a LIST chunk ahead of data, so the walk cannot assume the
// canonical 44-byte layout, and the C2PA provenance chunk Gemini appends after
// data, which must never reach the stream as samples.
func wavClip(pcm []byte, sampleRate uint32) []byte {
	return wavClipFormat(pcm, sampleRate, 1)
}

func wavClipFormat(pcm []byte, sampleRate uint32, formatTag uint16) []byte {
	var chunks bytes.Buffer
	chunk := func(id string, body []byte) {
		chunks.WriteString(id)
		_ = binary.Write(&chunks, binary.LittleEndian, uint32(len(body)))
		chunks.Write(body)
		if len(body)%2 == 1 {
			chunks.WriteByte(0)
		}
	}
	format := make([]byte, 16)
	binary.LittleEndian.PutUint16(format[0:], formatTag)
	binary.LittleEndian.PutUint16(format[2:], 1) // mono
	binary.LittleEndian.PutUint32(format[4:], sampleRate)
	binary.LittleEndian.PutUint32(format[8:], sampleRate*2)
	binary.LittleEndian.PutUint16(format[12:], 2)
	binary.LittleEndian.PutUint16(format[14:], 16)
	chunk("fmt ", format)
	chunk("LIST", []byte("INFOx"))
	chunk("data", pcm)
	chunk("C2PA", bytes.Repeat([]byte{0xC2}, 33))
	var clip bytes.Buffer
	clip.WriteString("RIFF")
	_ = binary.Write(&clip, binary.LittleEndian, uint32(4+chunks.Len()))
	clip.WriteString("WAVE")
	clip.Write(chunks.Bytes())
	return clip.Bytes()
}

func blobResponse(t *testing.T, mimeType string, audio []byte) []byte {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"candidates": []any{map[string]any{
		"content":      map[string]any{"parts": []any{map[string]any{"inlineData": map[string]any{"mimeType": mimeType, "data": base64.StdEncoding.EncodeToString(audio)}}}},
		"finishReason": finishReasonStop,
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func TestGemini38ModelsDialTheirOwnModelPath(t *testing.T) {
	for _, model := range []string{TTSModelFlash38, TTSModelFlashLite38} {
		t.Run(model, func(t *testing.T) {
			paths := make(chan string, 1)
			stream, cleanup := newTTSFixtureFor(t, model, func(w http.ResponseWriter, r *http.Request) {
				paths <- r.URL.Path
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, sseFrame(t, []byte{1, 2}, finishReasonStop))
			})
			defer cleanup()
			if err := stream.AppendText(context.Background(), "hello"); err != nil {
				t.Fatal(err)
			}
			if err := stream.CommitText(context.Background()); err != nil {
				t.Fatal(err)
			}
			if got, want := <-paths, "/v1beta/models/"+model+streamGenerateContentSuffix; got != want {
				t.Fatalf("path = %q, want %q", got, want)
			}
			if event := ttsEventWithin(t, stream.Events()); event.Type != protocol.EventAudioStarted {
				t.Fatalf("event = %q", event.Type)
			}
			if event := ttsEventWithin(t, stream.Events()); string(event.Audio) != string([]byte{1, 2}) {
				t.Fatalf("audio = %v", event.Audio)
			}
		})
	}
}

// A unary 3.8 response is audio/wav by default. Only the samples may reach the
// canonical pcm_s16le stream; the header would play as a click.
func TestWAVWrappedBlobIsStrippedToPCM(t *testing.T) {
	pcm := []byte{9, 8, 7, 6, 5, 4}
	stream, cleanup := newTTSFixtureFor(t, TTSModelFlash38, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(blobResponse(t, "audio/wav", wavClip(pcm, ttsOutputSampleRateHz)))
	})
	defer cleanup()
	long := strings.Repeat("a long sentence. ", ttsStreamMaxChars/16+1)
	if err := stream.AppendText(context.Background(), long); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatal(err)
	}
	if event := ttsEventWithin(t, stream.Events()); event.Type != protocol.EventAudioStarted {
		t.Fatalf("event = %q", event.Type)
	}
	if event := ttsEventWithin(t, stream.Events()); event.Type != protocol.EventAudioFrame || string(event.Audio) != string(pcm) {
		t.Fatalf("frame = %q %v, want the bare samples %v", event.Type, event.Audio, pcm)
	}
	if event := ttsEventWithin(t, stream.Events()); event.Type != protocol.EventAudioDone {
		t.Fatalf("event = %q", event.Type)
	}
}

func TestWAVAtAnotherRateFailsTheUtterance(t *testing.T) {
	stream, cleanup := newTTSFixtureFor(t, TTSModelFlashLite38, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(blobResponse(t, "audio/wav", wavClip([]byte{1, 2}, 16_000)))
	})
	defer cleanup()
	long := strings.Repeat("a long sentence. ", ttsStreamMaxChars/16+1)
	if err := stream.AppendText(context.Background(), long); err != nil {
		t.Fatal(err)
	}
	if err := stream.CommitText(context.Background()); err != nil {
		t.Fatal(err)
	}
	if providerErr := ttsErrorWithin(t, stream.Events()); providerErr.Code != "provider_unavailable" {
		t.Fatalf("error = %+v, want provider_unavailable", providerErr)
	}
}

func TestTTSPCMPassesHeaderlessAudioAndRejectsAHollowContainer(t *testing.T) {
	raw := []byte{1, 2, 3, 4}
	if got, err := ttsPCM(raw); err != nil || string(got) != string(raw) {
		t.Fatalf("headerless = %v, %v; want it unchanged", got, err)
	}
	full := wavClip(nil, ttsOutputSampleRateHz)
	dataAt := bytes.Index(full, []byte("data"))
	if _, err := ttsPCM(full[:dataAt]); err == nil {
		t.Fatal("a container with no data chunk was accepted")
	}
}

// A placeholder length (a streamed container that could not know its size)
// runs past the part, so the samples are everything after the chunk header.
func TestTTSPCMTreatsAnOverrunningDataLengthAsAPlaceholder(t *testing.T) {
	pcm := []byte{1, 2, 3, 4}
	clip := wavClip(pcm, ttsOutputSampleRateHz)
	dataAt := bytes.Index(clip, []byte("data"))
	clip = clip[:dataAt+8+len(pcm)] // no trailing chunk
	binary.LittleEndian.PutUint32(clip[dataAt+4:], 0xFFFFFFFF)
	if got, err := ttsPCM(clip); err != nil || string(got) != string(pcm) {
		t.Fatalf("placeholder = %v, %v; want %v", got, err, pcm)
	}
}

func TestTTSPCMRejectsAnExtensibleContainer(t *testing.T) {
	if _, err := ttsPCM(wavClipFormat([]byte{1, 2}, ttsOutputSampleRateHz, 0xFFFE)); err == nil {
		t.Fatal("a WAVE_FORMAT_EXTENSIBLE container was accepted as plain PCM")
	}
}

// A caller that sends its next text as soon as it reads audio.done must not
// find the finished utterance still in flight. Holding the body's Close keeps
// the reader's deferred cleanup from running, so the test fails if the slot is
// freed only there, after audio.done.
func TestTextAppendedRightAfterAudioDoneIsAccepted(t *testing.T) {
	for name, text := range map[string]string{
		"streaming":     "hello",
		"non-streaming": strings.Repeat("a long sentence. ", ttsStreamMaxChars/16+1),
	} {
		t.Run(name, func(t *testing.T) {
			audio := []byte{1, 2, 3, 4}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, streamGenerateContentSuffix) {
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, sseFrame(t, audio, finishReasonStop))
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(blobResponse(t, "audio/L16;rate=24000", audio))
			}))
			defer server.Close()
			release := make(chan struct{})
			parsed, _ := url.Parse(server.URL)
			adapter, err := NewTTS(TTSConfig{
				AllowedEndpointHosts: []string{parsed.Hostname()}, AllowInsecureEndpoint: true,
				HTTPClient: &http.Client{Transport: heldCloseTransport{release: release}},
			})
			if err != nil {
				t.Fatal(err)
			}
			stream, err := adapter.Open(context.Background(), ttsAdapterRequest(server.URL+"/v1beta/models", TTSModel, ""))
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer func() { _ = stream.Close(context.Background()) }()
			defer close(release)
			if err := stream.AppendText(context.Background(), text); err != nil {
				t.Fatal(err)
			}
			if err := stream.CommitText(context.Background()); err != nil {
				t.Fatalf("commit: %v", err)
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
					if err := stream.AppendText(context.Background(), "next"); err != nil {
						t.Fatalf("AppendText right after audio.done: %v", err)
					}
					return
				case <-time.After(2 * time.Second):
					t.Fatal("timed out waiting for audio.done")
				}
			}
		})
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
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseFrame(t, []byte{1, 2, 3, 4}, finishReasonStop))
	}))
	defer server.Close()
	parsed, _ := url.Parse(server.URL)
	adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{parsed.Hostname()}, AllowInsecureEndpoint: true, EventBuffer: 1})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsAdapterRequest(server.URL+"/v1beta/models", TTSModel, ""))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = stream.Close(context.Background()) }()
	if err := stream.AppendText(context.Background(), "hello"); err != nil {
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
	for stream.AppendText(context.Background(), "next") != nil {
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
	if err := stream.AppendText(context.Background(), "again"); err != nil {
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

func TestPreparedTTSPreservesTheTranscriptAndExistingTokenReport(t *testing.T) {
	const line = "  Hé 漢🙂  "
	const style = "Speak softly."
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Contents []struct {
				Parts []struct {
					Text           string
					SpeechMetadata struct{ Style string }
				}
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Contents) != 1 ||
			len(body.Contents[0].Parts) != 1 || body.Contents[0].Parts[0].Text != line ||
			body.Contents[0].Parts[0].SpeechMetadata.Style != style || r.URL.RawQuery != "alt=sse" {
			t.Errorf("wrong Gemini payload: %+v, %v", body, err)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, sseFrame(t, []byte{1, 2}, ""))
		_, _ = io.WriteString(w, "data: {\"candidates\":[{\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":3,\"candidatesTokenCount\":7,\"candidatesTokensDetails\":[{\"modality\":\"AUDIO\",\"tokenCount\":7}]}}\n\n")
	}))
	t.Cleanup(server.Close)
	adapter, err := NewTTS(TTSConfig{AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true})
	if err != nil {
		t.Fatal(err)
	}
	request := ttsAdapterRequest(server.URL+"/v1beta/models", TTSModelFlash38, "Aoede")
	request.Options.TTS = &protocol.TtsOptions{ProviderOptions: map[string]map[string]any{"gemini": {"instructions": style}}}
	prepared, err := adapter.PrepareInput(request, line)
	if err != nil || prepared.Text() != line || prepared.Style() != style {
		t.Fatalf("prepare: %v", err)
	}
	stream, err := adapter.OpenPrepared(context.Background(), request, prepared)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stream.(runtimepkg.AbortingProviderStream).Abort(context.Background()) })
	for {
		event := ttsEventWithin(t, stream.Events())
		if event.Type != protocol.EventAudioDone {
			continue
		}
		if event.Billing == nil || !event.Billing.Complete || event.Billing.Mode != "streaming" ||
			event.Billing.Quantities["input_tokens"] != 3000 || event.Billing.Quantities["output_audio_tokens"] != 7000 {
			t.Fatalf("wrong final Gemini report: %+v", event.Billing)
		}
		return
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
		AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true, PreparedStartupTimeout: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	request := ttsAdapterRequest(server.URL+"/v1beta/models", TTSModelFlash38, "Aoede")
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
