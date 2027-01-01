package fonada

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

func ttsPlanRequest(endpoint string) runtimepkg.AdapterRequest {
	return runtimepkg.AdapterRequest{
		Kind: protocol.SessionKindTTS,
		Plan: protocol.SessionPlan{
			Execution: protocol.Execution{ProviderRoute: protocol.RouteSpekoRelay, CredentialSource: protocol.CredentialsManaged},
			Route: protocol.PlanRoute{
				Provider: ProviderName, Model: TTSModel, Adapter: TTSAdapterID, Transport: protocol.TransportHTTP, Endpoint: endpoint,
				Credential: &protocol.DelegatedCredential{Kind: protocol.CredentialRelayAccess, Value: "fonada-key", ExpiresAt: time.Now().Add(time.Minute)},
			},
		},
		Media: &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1},
	}
}

// pcmHeaders are the documented headers of a pcm stream.
func pcmHeaders(w http.ResponseWriter, credits string) {
	w.Header().Set("Content-Type", "audio/pcm")
	w.Header().Set("X-Model", TTSModel)
	w.Header().Set("X-Request-Id", "req-1")
	w.Header().Set("X-Sample-Rate", "24000")
	w.Header().Set("X-Channels", "1")
	if credits != "" {
		w.Header().Set("X-Credits-Used", credits)
	}
}

func openTTS(t *testing.T, config TTSConfig, edit func(*runtimepkg.AdapterRequest), handler http.HandlerFunc) runtimepkg.ProviderStream {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	config.AllowedEndpointHosts, config.AllowInsecureEndpoint = []string{"127.0.0.1"}, true
	if config.AudioChunkBytes == 0 {
		config.AudioChunkBytes = 3 // An odd read size splits samples across reads.
	}
	adapter, err := NewTTS(config)
	if err != nil {
		t.Fatal(err)
	}
	request := ttsPlanRequest(server.URL + ttsPath)
	if edit != nil {
		edit(&request)
	}
	stream, err := adapter.Open(context.Background(), request)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = stream.(runtimepkg.AbortingProviderStream).Abort(context.Background()) })
	return stream
}

func say(t *testing.T, stream runtimepkg.ProviderStream, text string) error {
	t.Helper()
	if err := stream.AppendText(context.Background(), text); err != nil {
		t.Fatalf("AppendText: %v", err)
	}
	return stream.CommitText(context.Background())
}

type outcome struct {
	audio   []byte
	done    bool
	err     error
	billing protocol.BillingObservation
}

// collect reads events until audio.done or an error and folds the billing
// evidence the way the runtime does.
func collect(t *testing.T, stream runtimepkg.ProviderStream) outcome {
	t.Helper()
	var result outcome
	for {
		select {
		case event := <-stream.Events():
			if event.Billing != nil {
				result.merge(t, event.Billing)
			}
			if len(event.Audio)%2 != 0 {
				t.Fatalf("frame of %d bytes splits a sample", len(event.Audio))
			}
			result.audio = append(result.audio, event.Audio...)
			if event.Err != nil || event.Type == protocol.EventAudioDone {
				result.err, result.done = event.Err, event.Type == protocol.EventAudioDone
				return result
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for an event")
		}
	}
}

func (o *outcome) merge(t *testing.T, next *protocol.BillingObservation) {
	t.Helper()
	merged, err := protocol.MergeBillingObservation(o.billing, *next)
	if err != nil {
		t.Fatalf("billing evidence does not merge: %v", err)
	}
	o.billing = merged
}

// buffered folds the billing evidence a failed CommitText left on Events.
func buffered(t *testing.T, stream runtimepkg.ProviderStream) protocol.BillingObservation {
	t.Helper()
	var result outcome
	for len(stream.Events()) > 0 {
		if event := <-stream.Events(); event.Billing != nil {
			result.merge(t, event.Billing)
		}
	}
	return result.billing
}

func characters(observation protocol.BillingObservation) (int64, bool) {
	count, ok := observation.Quantities["characters"]
	return count, ok
}

func wantProviderError(t *testing.T, err error, code string, retryable bool) *runtimepkg.ProviderError {
	t.Helper()
	var providerErr *runtimepkg.ProviderError
	if !errors.As(err, &providerErr) || providerErr.Code != code || providerErr.Retryable != retryable {
		t.Fatalf("error = %#v, want %s retryable=%v", err, code, retryable)
	}
	return providerErr
}

func TestTTSSendsTheDocumentedFormAndBillsCharacters(t *testing.T) {
	t.Parallel()
	pcm := []byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}
	forms := make(chan map[string][]string, 2)
	stream := openTTS(t, TTSConfig{}, nil, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != ttsPath || r.Header.Get("Authorization") != "Bearer fonada-key" {
			t.Errorf("request = %s %s %v", r.Method, r.URL.Path, r.Header)
		}
		if err := r.ParseMultipartForm(1 << 20); err != nil {
			t.Errorf("multipart: %v", err)
			return
		}
		forms <- r.MultipartForm.Value
		pcmHeaders(w, "0.3")
		_, _ = w.Write(pcm)
	})
	// Six code points, eighteen UTF-8 bytes. The caller names no language.
	if err := say(t, stream, "नमस्ते"); err != nil {
		t.Fatalf("CommitText: %v", err)
	}
	form := <-forms
	want := map[string]string{"text": "नमस्ते", "model": "klone_v3_flash", "language": "hi", "share_id": "oWtnGZeg", "output_audio_codec": "pcm"}
	if len(form) != len(want) {
		t.Fatalf("form = %v, want %v", form, want)
	}
	for key, value := range want {
		if len(form[key]) != 1 || form[key][0] != value {
			t.Fatalf("form[%s] = %q, want %q", key, form[key], value)
		}
	}
	got := collect(t, stream)
	if !got.done || !bytes.Equal(got.audio, pcm) {
		t.Fatalf("outcome = %+v, want all audio and audio.done", got)
	}
	if count, _ := characters(got.billing); count != 6_000 || !got.billing.Complete || got.billing.ProviderRequestID != "req-1" || got.billing.Model != TTSModel {
		t.Fatalf("billing = %+v, want six characters, complete", got.billing)
	}
	// The slot is free as soon as audio.done is published.
	if err := say(t, stream, "ठीक है"); err != nil {
		t.Fatalf("second utterance: %v", err)
	}
	if second := collect(t, stream); !second.done || second.billing.OperationID == got.billing.OperationID {
		t.Fatalf("second outcome = %+v, want its own operation", second)
	}
}

func TestTTSLanguage(t *testing.T) {
	t.Parallel()
	for tag, want := range map[string]string{"": "hi", "auto": "hi", "hi-IN": "hi", "EN_in": "en", " ur ": "ur", "or": "or"} {
		if got, err := ttsLanguage(tag); err != nil || got != want {
			t.Errorf("ttsLanguage(%q) = %q, %v, want %q", tag, got, err, want)
		}
	}
	for _, tag := range []string{"as", "fr-FR", "hin", "ory"} {
		_, err := ttsLanguage(tag)
		if providerErr := wantProviderError(t, err, "unsupported_language", false); providerErr.Hint == "" {
			t.Errorf("%s: no hint", tag)
		}
	}
}

func TestTTSVoice(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		requested, planned string
		managed            bool
		want               string
	}{
		{managed: true, want: DefaultVoice},
		{planned: "HPSMcrsw", managed: true, want: "HPSMcrsw"},
		{requested: " tIzUupQH ", planned: "HPSMcrsw", managed: true, want: "tIzUupQH"},
		{requested: "AbCd1234", managed: false, want: "AbCd1234"},
	} {
		if got, err := ttsVoice(tc.requested, tc.planned, tc.managed); err != nil || got != tc.want {
			t.Errorf("ttsVoice(%q, %q, %v) = %q, %v, want %q", tc.requested, tc.planned, tc.managed, got, err, tc.want)
		}
	}
	// A voice whose price multiplier is unknown must not run on Speko's account.
	_, err := ttsVoice("AbCd1234", "", true)
	wantProviderError(t, err, "invalid_request", false)
}

func TestTTSOpenRefusesWhatTheEndpointCannotServe(t *testing.T) {
	t.Parallel()
	adapter, err := NewTTS(TTSConfig{})
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), ttsPlanRequest(TTSEndpoint))
	if err != nil {
		t.Fatal(err)
	}
	_ = stream.Close(context.Background())
	for name, edit := range map[string]func(*runtimepkg.AdapterRequest){
		"kind":                func(r *runtimepkg.AdapterRequest) { r.Kind = protocol.SessionKindSTT },
		"provider":            func(r *runtimepkg.AdapterRequest) { r.Plan.Route.Provider = "airy" },
		"model":               func(r *runtimepkg.AdapterRequest) { r.Plan.Route.Model = "klone_v2_pro" },
		"transport":           func(r *runtimepkg.AdapterRequest) { r.Plan.Route.Transport = protocol.TransportWebSocket },
		"rate":                func(r *runtimepkg.AdapterRequest) { r.Media.SampleRateHz = 16_000 },
		"stereo":              func(r *runtimepkg.AdapterRequest) { r.Media.Channels = 2 },
		"language":            func(r *runtimepkg.AdapterRequest) { r.Options.Language = "ja" },
		"no credential":       func(r *runtimepkg.AdapterRequest) { r.Plan.Route.Credential = nil },
		"relay key off relay": func(r *runtimepkg.AdapterRequest) { r.Plan.Execution.ProviderRoute = protocol.RouteProviderDirect },
		"path":                func(r *runtimepkg.AdapterRequest) { r.Plan.Route.Endpoint = "https://api.fonada.ai/v1/text-to-speech" },
		"host":                func(r *runtimepkg.AdapterRequest) { r.Plan.Route.Endpoint = "https://api.example.com" + ttsPath },
		"scheme":              func(r *runtimepkg.AdapterRequest) { r.Plan.Route.Endpoint = "http://api.fonada.ai" + ttsPath },
	} {
		request := ttsPlanRequest(TTSEndpoint)
		edit(&request)
		if _, err := adapter.Open(context.Background(), request); err == nil {
			t.Errorf("%s: Open succeeded, want refusal", name)
		}
	}
}

func TestTTSCapCountsCodePointsAcrossAppends(t *testing.T) {
	t.Parallel()
	stream := openTTS(t, TTSConfig{}, nil, func(http.ResponseWriter, *http.Request) { t.Error("unexpected request") })
	if err := stream.CommitText(context.Background()); !errors.Is(err, runtimepkg.ErrNothingToCommit) {
		t.Fatalf("empty commit = %v, want ErrNothingToCommit", err)
	}
	if err := stream.AppendText(context.Background(), strings.Repeat("न", 5_000)); err != nil {
		t.Fatalf("5000 code points: %v", err)
	}
	wantProviderError(t, stream.AppendText(context.Background(), "न"), "input_too_large", false)
}

func TestTTSRejectionsKeepTheirMeaning(t *testing.T) {
	t.Parallel()
	coded := func(code, details string) string {
		return fmt.Sprintf(`{"detail":{"error":%q,"message":"vendor text","details":%s}}`, code, details)
	}
	for name, tc := range map[string]struct {
		status     int
		body, want string
		retryable  bool
		retryAfter int32
	}{
		"rate limit":           {status: 429, body: coded("rate_limit_exceeded", `{"retry_after_seconds":36.2}`), want: "provider_rate_limited", retryable: true, retryAfter: 37},
		"rate limit flat":      {status: 429, body: `{"detail":{"error":"rate_limit_exceeded","retry_after_seconds":5}}`, want: "provider_rate_limited", retryable: true, retryAfter: 5},
		"rate limit, no body":  {status: 429, body: `slow down`, want: "provider_rate_limited", retryable: true},
		"empty balance":        {status: 429, body: coded("credits_exhausted", `{"current_balance":0.5,"estimated_cost":4}`), want: "provider_unavailable"},
		"bad key":              {status: 401, body: `{"detail":"Invalid API key"}`, want: "authentication_failed"},
		"inactive key":         {status: 403, body: coded("inactive_api_key", `{}`), want: "authentication_failed"},
		"unknown voice":        {status: 404, body: coded("voice_not_found", `{}`), want: "invalid_request"},
		"validation list":      {status: 422, body: `{"detail":[{"loc":["body","text"],"msg":"bad"}]}`, want: "invalid_request"},
		"too long":             {status: 400, body: coded("text_too_long", `{}`), want: "input_too_large"},
		"language":             {status: 400, body: coded("invalid_language", `{}`), want: "unsupported_language"},
		"upstream":             {status: 502, body: coded("upstream_error", `{}`), want: "provider_unavailable", retryable: true},
		"redirect is not ours": {status: 302, body: ``, want: "provider_unavailable"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stream := openTTS(t, TTSConfig{}, nil, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", "/elsewhere")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			})
			err := say(t, stream, "hello")
			providerErr := wantProviderError(t, err, tc.want, tc.retryable)
			if providerErr.ProviderStatus != tc.status || strings.Contains(providerErr.Message, "vendor text") {
				t.Fatalf("error = %#v", providerErr)
			}
			var limited interface{ RetryAfterSeconds() int32 }
			if errors.As(err, &limited) != (tc.want == "provider_rate_limited") || (limited != nil && limited.RetryAfterSeconds() != tc.retryAfter) {
				t.Fatalf("retry after = %v, want %d", limited, tc.retryAfter)
			}
			// The account balance must not reach an event.
			if raw, _ := json.Marshal(providerErr.Extensions); strings.Contains(string(raw), "current_balance") {
				t.Fatalf("extensions quote the balance: %s", raw)
			}
			billing := buffered(t, stream)
			if count, ok := characters(billing); !ok || count != 0 || !billing.Complete {
				t.Fatalf("billing = %+v, want a complete zero", billing)
			}
		})
	}
}

func TestTTSRefusesASuccessThatIsNotTheRequestedAudio(t *testing.T) {
	t.Parallel()
	for header, value := range map[string]string{"Content-Type": "audio/wav", "X-Model": "klone_v2_pro", "X-Sample-Rate": "8000", "X-Channels": "2"} {
		t.Run(header, func(t *testing.T) {
			t.Parallel()
			stream := openTTS(t, TTSConfig{}, nil, func(w http.ResponseWriter, _ *http.Request) {
				pcmHeaders(w, "")
				w.Header().Set(header, value)
				_, _ = w.Write([]byte{1, 2})
			})
			wantProviderError(t, say(t, stream, "hello"), "provider_unavailable", false)
			// The vendor may still charge, so the outcome stays open.
			if billing := buffered(t, stream); billing.Complete || len(billing.Quantities) != 0 || billing.ProviderRequestID != "req-1" {
				t.Fatalf("billing = %+v, want an open operation", billing)
			}
		})
	}
}

func TestTTSBrokenStreamsFailWithTheKnownCharge(t *testing.T) {
	t.Parallel()
	write := func(w http.ResponseWriter, body []byte) {
		pcmHeaders(w, "")
		_, _ = w.Write(body)
		w.(http.Flusher).Flush()
	}
	for name, tc := range map[string]struct {
		handler http.HandlerFunc
		code    string
		charged bool
	}{
		"no audio":   {handler: func(w http.ResponseWriter, _ *http.Request) { write(w, nil) }, code: "provider_unavailable"},
		"odd byte":   {handler: func(w http.ResponseWriter, _ *http.Request) { write(w, []byte{1, 2, 3}) }, code: "provider_unavailable", charged: true},
		"torn":       {handler: func(w http.ResponseWriter, _ *http.Request) { write(w, []byte{1, 2}); panic(http.ErrAbortHandler) }, code: "provider_unavailable", charged: true},
		"stall":      {handler: func(w http.ResponseWriter, r *http.Request) { write(w, []byte{1, 2}); <-r.Context().Done() }, code: "request_timeout", charged: true},
		"no headers": {handler: func(_ http.ResponseWriter, r *http.Request) { _, _ = io.Copy(io.Discard, r.Body); <-r.Context().Done() }, code: "request_timeout"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			stream := openTTS(t, TTSConfig{HeaderTimeout: 300 * time.Millisecond, ResponseIdleTimeout: 300 * time.Millisecond}, nil, tc.handler)
			var got outcome
			if err := say(t, stream, "hello"); err != nil {
				got.err, got.billing = err, buffered(t, stream)
			} else {
				got = collect(t, stream)
			}
			wantProviderError(t, got.err, tc.code, true)
			count, ok := characters(got.billing)
			if got.billing.OperationID == "" || got.billing.Complete || ok != tc.charged || (tc.charged && count != 5_000) {
				t.Fatalf("billing = %+v, want incomplete, charged=%v", got.billing, tc.charged)
			}
		})
	}
}

// A charge above the 1x rate means a paid voice or a new price. The audio is
// good, but the evidence must not settle as exact. A caller's own key may use a
// paid voice, so its evidence is not held open.
func TestTTSOverchargeLeavesManagedEvidenceOpen(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		credits  string
		byok     bool
		complete bool
	}{{"0.25", false, true}, {"", false, true}, {"0.5", false, false}, {"0.5", true, true}} {
		stream := openTTS(t, TTSConfig{}, func(r *runtimepkg.AdapterRequest) {
			if tc.byok {
				r.Plan.Execution.CredentialSource = protocol.CredentialsBYOK
				r.Options.Voice = "AbCd1234"
			}
		}, func(w http.ResponseWriter, _ *http.Request) {
			pcmHeaders(w, tc.credits)
			_, _ = w.Write([]byte{1, 2})
		})
		if err := say(t, stream, "hello"); err != nil {
			t.Fatal(err)
		}
		if got := collect(t, stream); !got.done || got.billing.Complete != tc.complete {
			t.Errorf("credits %q byok %v: done=%v complete=%v, want complete=%v", tc.credits, tc.byok, got.done, got.billing.Complete, tc.complete)
		}
	}
}

func TestTTSCancelStopsTheRequestAndKeepsTheSession(t *testing.T) {
	t.Parallel()
	stopped := make(chan struct{}, 1)
	first := true
	stream := openTTS(t, TTSConfig{}, nil, func(w http.ResponseWriter, r *http.Request) {
		pcmHeaders(w, "")
		_, _ = w.Write([]byte{1, 2})
		if first {
			first = false
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			stopped <- struct{}{}
		}
	})
	if err := say(t, stream, "first"); err != nil {
		t.Fatal(err)
	}
	for event := range stream.Events() {
		if event.Type == protocol.EventAudioFrame {
			break
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := stream.(interface{ Cancel(context.Context) error }).Cancel(ctx); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("the vendor request is still open after Cancel")
	}
	if err := say(t, stream, "second"); err != nil {
		t.Fatal(err)
	}
	if got := collect(t, stream); !got.done {
		t.Fatalf("outcome after cancel = %+v", got)
	}
}

func TestTTSCallerCancelStopsAnUnansweredCommit(t *testing.T) {
	t.Parallel()
	stream := openTTS(t, TTSConfig{}, nil, func(_ http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		<-r.Context().Done()
	})
	_ = stream.AppendText(context.Background(), "hello")
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := stream.CommitText(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CommitText = %v, want the caller's deadline", err)
	}
}

func TestTTSCloseDeliversAudioInFlight(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	stream := openTTS(t, TTSConfig{}, nil, func(w http.ResponseWriter, _ *http.Request) {
		pcmHeaders(w, "")
		w.(http.Flusher).Flush()
		<-release
		_, _ = w.Write([]byte{1, 2, 3, 4})
	})
	if err := say(t, stream, "bye"); err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- stream.Close(context.Background()) }()
	close(release)
	if got := collect(t, stream); !got.done || len(got.audio) != 4 {
		t.Fatalf("outcome = %+v, want the full utterance", got)
	}
	if err := <-closed; err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := stream.AppendText(context.Background(), "late"); !errors.Is(err, runtimepkg.ErrSessionClosed) {
		t.Fatalf("AppendText after Close = %v", err)
	}
}
