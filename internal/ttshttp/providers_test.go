package ttshttp_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/providers/inworld"
	"github.com/SpekoAI/gateway/providers/speechify"
	"github.com/SpekoAI/gateway/providers/xai"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

type preparedInput interface{ Text() string }

type adapter[Input preparedInput] interface {
	PrepareInput(runtimepkg.AdapterRequest, string) (Input, error)
	OpenPrepared(context.Context, runtimepkg.AdapterRequest, Input) (runtimepkg.ProviderStream, error)
}

type checkProvider struct {
	name, model, path, textField, voiceField, authorization, contentType, audio string
	start                                                                       func(*testing.T, runtimepkg.AdapterRequest, string) (runtimepkg.ProviderStream, error)
}

func exercise[Input preparedInput](t *testing.T, a adapter[Input], request runtimepkg.AdapterRequest, text string) (runtimepkg.ProviderStream, error) {
	t.Helper()
	input, err := a.PrepareInput(request, text)
	if err != nil {
		return nil, err
	}
	if input.Text() != text {
		t.Fatal("prepared text changed")
	}
	changed := request
	changed.Options.Voice = "different-voice"
	if stream, err := a.OpenPrepared(t.Context(), changed, input); err == nil {
		_ = stream.Cancel(t.Context())
		t.Fatal("changed granted voice was accepted")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return a.OpenPrepared(ctx, request, input)
}

func fixtures() []checkProvider {
	return []checkProvider{
		{name: "inworld", model: "inworld-tts-2", path: "/tts/v1/voice:stream", textField: "text", voiceField: "voiceId",
			authorization: "Basic test-key", contentType: "application/json",
			audio: `{"result":{"audioContent":"AQIDBA==","usage":{"processedCharactersCount":8,"modelId":"inworld-tts-2"}}}`,
			start: func(t *testing.T, request runtimepkg.AdapterRequest, text string) (runtimepkg.ProviderStream, error) {
				a, err := inworld.New(inworld.Config{AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true})
				if err != nil {
					t.Fatal(err)
				}
				return exercise(t, a, request, text)
			}},
		{name: "xai", model: "grok-tts", path: "/v1/tts", textField: "text", voiceField: "voice_id",
			authorization: "Bearer test-key", contentType: "audio/pcm", audio: "\x01\x02\x03\x04",
			start: func(t *testing.T, request runtimepkg.AdapterRequest, text string) (runtimepkg.ProviderStream, error) {
				a, err := xai.New(xai.Config{AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true})
				if err != nil {
					t.Fatal(err)
				}
				return exercise(t, a, request, text)
			}},
		{name: "speechify", model: "simba-3.5", path: "/v1/audio/stream", textField: "input", voiceField: "voice_id",
			authorization: "Bearer test-key", contentType: "audio/L16;rate=24000;channels=1", audio: "\x01\x02\x03\x04",
			start: func(t *testing.T, request runtimepkg.AdapterRequest, text string) (runtimepkg.ProviderStream, error) {
				a, err := speechify.New(speechify.Config{AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true})
				if err != nil {
					t.Fatal(err)
				}
				return exercise(t, a, request, text)
			}},
	}
}

func (p checkProvider) request(endpoint string) runtimepkg.AdapterRequest {
	return runtimepkg.AdapterRequest{
		Kind:    protocol.SessionKindTTS,
		Media:   &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1},
		Options: protocol.RequestOptions{Voice: "granted-voice", Language: "en-US", MaxInputCharacters: 7},
		Plan: protocol.SessionPlan{
			Execution: protocol.Execution{ProviderRoute: protocol.RouteSpekoRelay, CredentialSource: protocol.CredentialsManaged},
			Route: protocol.PlanRoute{Provider: p.name, Model: p.model, Endpoint: endpoint, Transport: protocol.TransportHTTP,
				Credential: &protocol.DelegatedCredential{Kind: protocol.CredentialBearer, Value: "test-key"}},
		},
	}
}

func TestPreparedProvidersReportSentScalarsOnlyOnCleanCompletion(t *testing.T) {
	const text = " A😀é! " // Seven scalars, eight UTF-16 units.
	const wavHeader = "RIFF\x04\x00\x00\x00WAVE"
	for _, provider := range fixtures() {
		t.Run(provider.name, func(t *testing.T) {
			type responseCase struct {
				name, contentType, body string
				truncate, complete      bool
				forbidAudio             bool
			}
			cases := []responseCase{
				{name: "clean", contentType: provider.contentType, body: provider.audio, complete: true},
				{name: "truncated", contentType: provider.contentType, body: provider.audio, truncate: true},
				{name: "empty", contentType: provider.contentType},
				{name: "wrong type", contentType: "text/html", body: provider.audio},
			}
			if provider.name == "inworld" {
				partial := strings.Replace(provider.audio, ":8,", ":4,", 1)
				wav := base64.StdEncoding.EncodeToString([]byte(wavHeader))
				first := base64.StdEncoding.EncodeToString([]byte(wavHeader[:6]))
				last := base64.StdEncoding.EncodeToString([]byte(wavHeader[6:]))
				splitWAV := strings.Replace(provider.audio, "AQIDBA==", first, 1) + "\n" +
					fmt.Sprintf(`{"result":{"audioContent":%q}}`, last)
				cases = append(cases,
					responseCase{name: "late provider error", contentType: provider.contentType, body: provider.audio + "\n" + `{"error":{"code":13}}`},
					responseCase{name: "vendor unit mismatch", contentType: provider.contentType, body: strings.Replace(provider.audio, ":8,", ":16,", 1)},
					responseCase{name: "fragmented counts", contentType: provider.contentType, body: partial + "\n" + partial},
					responseCase{name: "repeated positive count", contentType: provider.contentType, body: provider.audio + "\n" + provider.audio},
					responseCase{name: "zero follow-up count", contentType: provider.contentType, body: provider.audio + "\n" + `{"result":{"usage":{"processedCharactersCount":0}}}`, complete: true},
					responseCase{name: "WAV header only", contentType: provider.contentType, body: strings.Replace(provider.audio, "AQIDBA==", wav, 1), forbidAudio: true},
					responseCase{name: "split WAV header", contentType: provider.contentType, body: splitWAV, forbidAudio: true},
					responseCase{name: "duplicate count field", contentType: provider.contentType, body: strings.Replace(provider.audio, `"processedCharactersCount":8`, `"processedCharactersCount":99,"processedCharactersCount":8`, 1), forbidAudio: true},
					responseCase{name: "count field alias", contentType: provider.contentType, body: strings.Replace(provider.audio, `"processedCharactersCount":8`, `"ProcessedCharactersCount":8`, 1), forbidAudio: true},
					responseCase{name: "duplicate result", contentType: provider.contentType, body: `{"result":{"usage":{"processedCharactersCount":99}},` + provider.audio[1:], forbidAudio: true},
				)
			} else {
				cases = append(cases, responseCase{name: "WAV mislabeled as PCM", contentType: provider.contentType, body: wavHeader, forbidAudio: true})
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
						var body map[string]any
						err := json.NewDecoder(req.Body).Decode(&body)
						if err != nil || req.Method != http.MethodPost || req.URL.Path != provider.path ||
							req.Header.Get("Authorization") != provider.authorization || body[provider.textField] != text ||
							body[provider.voiceField] != "granted-voice" || body["language"] != "en-US" {
							t.Errorf("unexpected prepared POST: path=%s method=%s error=%v", req.URL.Path, req.Method, err)
						}
						if provider.name == "inworld" {
							audio, ok := body["audioConfig"].(map[string]any)
							if !ok || audio["audioEncoding"] != "PCM" || audio["sampleRateHertz"] != float64(24000) || body["modelId"] != provider.model {
								t.Error("wrong Inworld PCM or model settings")
							}
						}
						w.Header().Set("Content-Type", tc.contentType)
						w.Header().Set("X-Request-Id", "synthetic-request-1")
						if tc.truncate {
							w.Header().Set("Content-Length", fmt.Sprint(len(tc.body)+2))
						}
						_, _ = io.WriteString(w, tc.body)
					}))
					defer server.Close()
					stream, err := provider.start(t, provider.request(server.URL+provider.path), text)
					if err != nil {
						t.Fatal(err)
					}
					var complete int
					for event := range stream.Events() {
						if tc.forbidAudio && (event.Type == protocol.EventAudioStarted || event.Type == protocol.EventAudioFrame) {
							t.Fatal("invalid response emitted PCM")
						}
						if event.Billing != nil && event.Billing.Complete {
							complete++
							if event.Type != protocol.EventAudioDone || event.Billing.Quantities["characters"] != 7_000 ||
								event.Billing.Model != provider.model || event.Billing.ProviderRequestID != "synthetic-request-1" {
								t.Fatalf("wrong terminal report: %+v", event.Billing)
							}
						}
					}
					if tc.complete && complete != 1 || !tc.complete && complete != 0 {
						t.Fatalf("got %d terminal reports (want complete=%v)", complete, tc.complete)
					}
				})
			}
		})
	}
}

func TestPreparedPlainTextRoutesRefuseMarkupAndOversizedUTF16(t *testing.T) {
	for _, provider := range fixtures() {
		if provider.name == "xai" {
			continue
		}
		t.Run(provider.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				t.Error("unsafe text reached the provider")
				w.WriteHeader(http.StatusBadRequest)
			}))
			defer server.Close()
			request := provider.request(server.URL + provider.path)
			request.Options.MaxInputCharacters = 20_000
			inputs := []string{`<speak><sub alias="longer">x</sub></speak>`, "&lt;sub&gt;", "&#60;sub>"}
			if provider.name == "inworld" {
				inputs = append(inputs, strings.Repeat("😀", 2_001))
			}
			for _, input := range inputs {
				if stream, err := provider.start(t, request, input); err == nil {
					_ = stream.Cancel(t.Context())
					t.Fatal("unsafe text was accepted")
				}
			}
		})
	}
}

func TestPreparedProviderCancellationKeepsPartialSpeechPending(t *testing.T) {
	for _, provider := range fixtures() {
		if provider.name != "xai" {
			continue
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			w.Header().Set("Content-Type", "audio/pcm")
			_, _ = w.Write([]byte{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12})
			_ = http.NewResponseController(w).Flush()
			<-request.Context().Done()
		}))
		defer server.Close()
		stream, err := provider.start(t, provider.request(server.URL+provider.path), "Hello")
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		sawAudio := false
		for event := range stream.Events() {
			if event.Billing != nil && event.Billing.Complete {
				t.Fatal("cancellation produced a final character report")
			}
			if event.Type == protocol.EventAudioFrame {
				sawAudio = true
				if err := stream.Cancel(ctx); err != nil {
					t.Fatal(err)
				}
			}
		}
		if !sawAudio {
			t.Fatal("test did not observe partial audio")
		}
	}
}
