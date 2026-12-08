package elevenlabs

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

func bytesTestRequest(model, endpoint string) runtimepkg.AdapterRequest {
	return runtimepkg.AdapterRequest{
		Kind: protocol.SessionKindTTS,
		Plan: protocol.SessionPlan{
			Route: protocol.PlanRoute{Provider: "elevenlabs", Model: model, Transport: protocol.TransportHTTP, Endpoint: endpoint,
				Credential: &protocol.DelegatedCredential{Kind: protocol.CredentialBearer, Value: "test-key"}},
			Execution: protocol.Execution{ProviderRoute: protocol.RouteSpekoRelay},
		},
		Media:   &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1},
		Options: protocol.RequestOptions{Voice: "frozen-voice", Language: "nb-NO"},
	}
}

func bytesTestAdapter(t *testing.T, server *httptest.Server) *BytesTTSAdapter {
	t.Helper()
	adapter, err := NewBytesTTS(BytesTTSConfig{
		HTTPClient: server.Client(), AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return adapter
}

func TestBytesTTSPreparedWire(t *testing.T) {
	for _, model := range []string{"eleven_flash_v2", "eleven_flash_v2_5", "eleven_multilingual_v2", "eleven_v3", "eleven_v3_conversational", "eleven_v4", "eleven_v4_turbo"} {
		t.Run(model, func(t *testing.T) {
			const line = "  [laughs] Hé & <漢> 🙂\n"
			dialogue := ServesModel(model)
			language, wireLanguage := "nb-NO", "no"
			if model == "eleven_flash_v2" || model == "eleven_v4" {
				language, wireLanguage = "nor-NO", ""
			} else if model == "eleven_multilingual_v2" {
				wireLanguage = ""
			}
			base, path := bytesSpeechPath, bytesSpeechPath+"/frozen-voice/stream"
			if dialogue {
				base, path = bytesDialoguePath, bytesDialoguePath
			}

			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != path || r.URL.RawQuery != "output_format=pcm_24000" || r.Header.Get("xi-api-key") != "test-key" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL)
				}
				if dialogue {
					var body bytesDialogueBody
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != model || body.Language != wireLanguage ||
						len(body.Inputs) != 1 || body.Inputs[0].Text != line || body.Inputs[0].Voice != "frozen-voice" ||
						len(body.Settings) != 1 || body.Settings["stability"] != 0.5 {
						t.Errorf("unexpected dialogue input: %+v, %v", body, err)
					}
				} else {
					var body bytesSpeechBody
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Model != model || body.Language != wireLanguage || body.Text != line ||
						len(body.VoiceSettings) != 2 || body.VoiceSettings["stability"] != 0.5 || body.VoiceSettings["speed"] != 1.1 {
						t.Errorf("unexpected speech input: %+v, %v", body, err)
					}
				}
				w.Header().Set("Content-Type", "audio/pcm")
				w.Header().Set("request-id", "vendor-request-42")
				w.Header().Set("character-cost", "777")
				_, _ = w.Write([]byte{0, 1, 2, 3})
			}))
			defer server.Close()
			adapter := bytesTestAdapter(t, server)
			request := bytesTestRequest(model, server.URL+base)
			request.Options.Language = language
			settings := map[string]any{"stability": 0.5}
			if !dialogue {
				settings["speed"] = 1.1
			}
			request.Options.TTS = &protocol.TtsOptions{ProviderOptions: map[string]map[string]any{"elevenlabs": settings}}
			prepared, err := adapter.PrepareInput(request, line)
			if err != nil || prepared.Text() != line {
				t.Fatalf("prepare input: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			stream, err := adapter.OpenPrepared(ctx, request, prepared)
			if err != nil {
				t.Fatal(err)
			}
			if err := stream.AppendText(ctx, "second input"); err != runtimepkg.ErrUnsupportedOperation {
				t.Fatalf("extra append: %v", err)
			}
			var audio []byte
			var terminal *protocol.BillingObservation
			for event := range stream.Events() {
				if event.Err != nil {
					t.Fatal(event.Err)
				}
				audio = append(audio, event.Audio...)
				if event.Billing != nil && event.Billing.Complete {
					if terminal != nil || event.Type != protocol.EventAudioDone {
						t.Fatalf("unexpected final operation report: %+v", event)
					}
					terminal = event.Billing
				} else if event.Billing != nil && len(event.Billing.Quantities) != 0 {
					t.Fatalf("premature usage: %+v", event.Billing)
				}
			}
			if string(audio) != "\x00\x01\x02\x03" || terminal == nil || terminal.Model != model ||
				terminal.ProviderRequestID != "vendor-request-42" || terminal.Quantities["characters"] != int64(utf8.RuneCountInString(line))*1000 {
				t.Fatalf("audio %v, terminal %+v", audio, terminal)
			}
		})
	}
}

func TestBytesTTSAmbiguousResponseHasNoTerminalUsage(t *testing.T) {
	for _, tc := range []struct {
		name, response string
	}{
		{"short content length", "Content-Length: 8\r\n\r\n1234"},
		{"no final chunk", "Transfer-Encoding: chunked\r\n\r\n4\r\n1234\r\n"},
		{"close delimited", "Connection: close\r\n\r\n1234"},
		{"odd PCM", "Content-Length: 3\r\n\r\n123"},
		{"no audio", "Content-Length: 0\r\n\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				hijacker, ok := w.(http.Hijacker)
				if !ok {
					t.Error("test server must expose HTTP/1")
					return
				}
				conn, buffer, err := hijacker.Hijack()
				if err != nil {
					t.Error(err)
					return
				}
				defer conn.Close()
				_, _ = io.WriteString(buffer, "HTTP/1.1 200 OK\r\nContent-Type: audio/pcm\r\nRequest-Id: audit-key\r\n"+tc.response)
				_ = buffer.Flush()
			}))
			defer server.Close()
			adapter := bytesTestAdapter(t, server)
			request := bytesTestRequest("eleven_flash_v2_5", server.URL+bytesSpeechPath)
			prepared, err := adapter.PrepareInput(request, "exact text")
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			stream, err := adapter.OpenPrepared(ctx, request, prepared)
			if err != nil {
				t.Fatal(err)
			}
			refused, identified := false, false
			for event := range stream.Events() {
				if event.Type == protocol.EventAudioDone || event.Billing != nil && (event.Billing.Complete || len(event.Billing.Quantities) != 0) {
					t.Fatalf("ambiguous outcome was treated as complete: %+v", event)
				}
				refused = refused || event.Err != nil
				identified = identified || event.Billing != nil && event.Billing.ProviderRequestID == "audit-key"
			}
			if !refused || !identified {
				t.Fatalf("failure %v, audit identity %v", refused, identified)
			}
		})
	}
}

func TestBytesTTSStreamsPCMBeforeCompletion(t *testing.T) {
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/pcm")
		_, _ = io.WriteString(w, "12")
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
			return
		}
		select {
		case <-release:
			_, _ = io.WriteString(w, "34")
		case <-r.Context().Done():
		}
	}))
	defer server.Close()
	adapter := bytesTestAdapter(t, server)
	request := bytesTestRequest("eleven_flash_v2_5", server.URL+bytesSpeechPath)
	prepared, err := adapter.PrepareInput(request, "exact text")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, err := adapter.OpenPrepared(ctx, request, prepared)
	if err != nil {
		t.Fatal(err)
	}
	var received strings.Builder
	var first, finished bool
	for event := range stream.Events() {
		if event.Err != nil {
			t.Fatal(event.Err)
		}
		if event.Type == protocol.EventAudioFrame {
			if !first {
				first = true
				close(release)
			}
			received.Write(event.Audio)
		}
		finished = finished || event.Type == protocol.EventAudioDone
	}
	if received.String() != "1234" || !finished {
		t.Fatalf("audio %q, finished %v", received.String(), finished)
	}
}

func TestBytesTTSRefusesChangedFundedSettingsAndUnsafeVoice(t *testing.T) {
	adapter, err := NewBytesTTS(BytesTTSConfig{})
	if err != nil {
		t.Fatal(err)
	}
	request := bytesTestRequest("eleven_flash_v2_5", BytesTTSEndpoint)
	prepared, err := adapter.PrepareInput(request, "same text")
	if err != nil {
		t.Fatal(err)
	}
	request.Options.Voice = "another-voice"
	if stream, err := adapter.OpenPrepared(context.Background(), request, prepared); stream != nil || err == nil {
		t.Fatal("changed voice was permitted")
	}
	request.Options.Voice = "id/../../untrusted"
	if prepared, err := adapter.PrepareInput(request, "same text"); prepared != nil || err == nil {
		t.Fatal("unsafe voice was permitted")
	}
}
