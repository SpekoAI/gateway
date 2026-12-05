package meta

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
	"github.com/coder/websocket"
)

// fakeRealtime is a stand-in for wss://api.meta.ai/v1/asr/realtime: it
// captures the handshake, acknowledges it, and replays scripted events.
type fakeRealtime struct {
	t *testing.T
	// replies are written after the first binary audio frame arrives.
	replies []string
	// closingReplies are written after the client's endStream, before the
	// server closes the socket normally.
	closingReplies []string
	// ackWith overrides the acknowledgement frame when non-empty.
	ackWith string
	// holdOpenAfterEndStream keeps the socket open after the closing replies
	// until the client closes it, like a service that never hangs up.
	holdOpenAfterEndStream bool
	// closeStatus overrides the close code sent after the closing replies.
	closeStatus websocket.StatusCode
	server      *httptest.Server

	mu        sync.Mutex
	handshake map[string]any
	audio     [][]byte
	endStream bool
	// audioAfterEndStream counts binary frames that arrived after endStream
	// (holdOpenAfterEndStream only).
	audioAfterEndStream int
}

func newFakeRealtime(t *testing.T, replies ...string) *fakeRealtime {
	fake := &fakeRealtime{t: t, replies: replies}
	mux := http.NewServeMux()
	mux.HandleFunc(socketPath, fake.handle)
	fake.server = httptest.NewServer(mux)
	t.Cleanup(fake.server.Close)
	return fake
}

func (f *fakeRealtime) endpoint() string {
	return "ws" + strings.TrimPrefix(f.server.URL, "http") + socketPath
}

func (f *fakeRealtime) host() string {
	parsed, _ := url.Parse(f.server.URL)
	return parsed.Hostname()
}

func (f *fakeRealtime) handle(writer http.ResponseWriter, request *http.Request) {
	conn, err := websocket.Accept(writer, request, nil)
	if err != nil {
		return
	}
	defer conn.CloseNow()
	ctx := request.Context()
	kind, payload, err := conn.Read(ctx)
	if err != nil {
		return
	}
	if kind != websocket.MessageText {
		f.t.Errorf("handshake must be a text frame, got %v", kind)
		return
	}
	var handshake map[string]any
	if json.Unmarshal(payload, &handshake) != nil || handshake["authorization"] == nil {
		f.t.Errorf("first frame was not the handshake: %s", payload)
		return
	}
	f.mu.Lock()
	f.handshake = handshake
	f.mu.Unlock()
	ack := f.ackWith
	if ack == "" {
		ack = `{"sessionId":"sess-1"}`
	}
	if conn.Write(ctx, websocket.MessageText, []byte(ack)) != nil {
		return
	}
	repliesSent := false
	for {
		kind, payload, err := conn.Read(ctx)
		if err != nil {
			return
		}
		if kind == websocket.MessageBinary {
			f.mu.Lock()
			f.audio = append(f.audio, append([]byte(nil), payload...))
			f.mu.Unlock()
			if !repliesSent {
				repliesSent = true
				for _, message := range f.replies {
					if conn.Write(ctx, websocket.MessageText, []byte(message)) != nil {
						return
					}
				}
			}
			continue
		}
		var control struct {
			Type string `json:"type"`
		}
		if json.Unmarshal(payload, &control) != nil || control.Type != clientEndStream {
			f.t.Errorf("unexpected text frame from client: %s", payload)
			continue
		}
		f.mu.Lock()
		f.endStream = true
		f.mu.Unlock()
		for _, message := range f.closingReplies {
			if conn.Write(ctx, websocket.MessageText, []byte(message)) != nil {
				return
			}
		}
		if f.holdOpenAfterEndStream {
			for {
				kind, _, err := conn.Read(ctx)
				if err != nil {
					return
				}
				if kind == websocket.MessageBinary {
					f.mu.Lock()
					f.audioAfterEndStream++
					f.mu.Unlock()
				}
			}
		}
		status := f.closeStatus
		if status == 0 {
			status = websocket.StatusNormalClosure
		}
		_ = conn.Close(status, "")
		return
	}
}

func realtimeRequest(endpoint string) runtimepkg.AdapterRequest {
	return runtimepkg.AdapterRequest{
		Kind: protocol.SessionKindSTT,
		Plan: protocol.SessionPlan{
			Execution: protocol.Execution{ProviderRoute: protocol.RouteSpekoRelay, CredentialSource: protocol.CredentialsManaged},
			Route: protocol.PlanRoute{Provider: ProviderName, Model: DefaultModel, Adapter: STTAdapterID, Transport: protocol.TransportWebSocket, Endpoint: endpoint,
				Credential: &protocol.DelegatedCredential{Kind: protocol.CredentialBearer, Value: "test-api-key", ExpiresAt: time.Now().Add(time.Minute)}},
		},
		Media:   &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1},
		Options: protocol.RequestOptions{},
	}
}

func openRealtime(t *testing.T, fake *fakeRealtime, request runtimepkg.AdapterRequest) (runtimepkg.ProviderStream, context.Context) {
	t.Helper()
	adapter, err := NewSTT(STTConfig{AllowedEndpointHosts: []string{fake.host()}, AllowInsecureEndpoint: true, SetupTimeout: 5 * time.Second, CloseDrainTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewSTT: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	stream, err := adapter.Open(ctx, request)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { stream.Close(context.Background()) })
	return stream, ctx
}

func expectEvents(t *testing.T, stream runtimepkg.ProviderStream, ctx context.Context, want []protocol.EventType) []runtimepkg.ProviderEvent {
	t.Helper()
	got := make([]runtimepkg.ProviderEvent, 0, len(want))
	for index := 0; index < len(want); {
		wantType := want[index]
		select {
		case event := <-stream.Events():
			if event.Billing != nil && len(event.Data) == 0 && event.Err == nil {
				continue
			}
			index++
			if event.Err != nil {
				t.Fatalf("event %d failed: %v, want %q", index, event.Err, wantType)
			}
			if event.Type != wantType {
				t.Fatalf("event %d = %q, want %q", index, event.Type, wantType)
			}
			got = append(got, event)
		case <-ctx.Done():
			t.Fatalf("timed out waiting for event %d (%s)", index, wantType)
		}
	}
	return got
}

func eventData(t *testing.T, event runtimepkg.ProviderEvent) map[string]any {
	t.Helper()
	var data map[string]any
	if err := json.Unmarshal(event.Data, &data); err != nil {
		t.Fatalf("event data: %v", err)
	}
	return data
}

// Cumulative partials are published as deltas and speechComplete as the
// turn's final. Meta's speechEnd comes before speechComplete on the wire, but
// speech.ended follows the turn's final, still at speechEnd's position: a
// client that ends its turn on speech.ended takes the finals before it.
func TestTranscribeStreamsPartialsThenTurnFinal(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		`{"type":"speechStart","turnId":1,"audioProcessedMs":1200}`,
		`{"type":"transcript","transcript":"how is","final":false,"audioProcessedMs":2000}`,
		`{"type":"transcript","transcript":"how is the weather","final":false,"audioProcessedMs":2400}`,
		`{"type":"speechEnd","turnId":1,"audioProcessedMs":3400}`,
		`{"type":"speechComplete","turnId":1,"transcript":"How is the weather?","audioProcessedMs":3600}`,
	)
	request := realtimeRequest(fake.endpoint())
	request.Options.Language = "en-US"
	request.Options.STT = &protocol.SttOptions{Keywords: []string{"Speko", "  ", "relay"}}
	stream, ctx := openRealtime(t, fake, request)

	// 4 s of caller audio in 0.5 s frames, so every position the fake
	// reports lies inside the caller's audio and is published unchanged.
	callerPCM := bytes.Repeat([]byte("caller-pcm"), bytesPerSecond24k/20)
	for range 8 {
		if err := stream.WriteAudio(ctx, callerPCM); err != nil {
			t.Fatalf("WriteAudio: %v", err)
		}
	}
	if err := stream.CommitAudio(ctx); err != nil {
		t.Fatalf("CommitAudio: %v", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{
		protocol.EventSessionReady, protocol.EventUsageObserved,
		protocol.EventSpeechStarted,
		protocol.EventTranscriptDelta, protocol.EventTranscriptDelta,
		protocol.EventTranscriptFinal,
		protocol.EventSpeechEnded,
	})
	if data := eventData(t, events[0]); data["provider_request_id"] != "sess-1" {
		t.Fatalf("session.ready = %v, want the acknowledged sessionId", data)
	}
	if data := eventData(t, events[2]); data["turn_id"] != float64(1) || data["audio_end_ms"] != float64(1200) {
		t.Fatalf("speech.started = %v", data)
	}
	if data := eventData(t, events[3]); data["text"] != "how is" || data["is_final"] != false {
		t.Fatalf("first delta = %v", data)
	}
	if data := eventData(t, events[4]); data["text"] != "how is the weather" {
		t.Fatalf("second delta = %v, want the cumulative partial as sent", data)
	}
	if data := eventData(t, events[6]); data["reason"] != "end_of_turn" || data["turn_id"] != float64(1) || data["audio_end_ms"] != float64(3400) {
		t.Fatalf("speech.ended = %v, want turn 1 at speechEnd's position", data)
	}
	final := eventData(t, events[5])
	if final["speech_final"] != true || final["text"] != "How is the weather?" || final["is_final"] != true || final["turn_id"] != float64(1) || final["provider_request_id"] != "sess-1" {
		t.Fatalf("final = %v, want the cleaned speechComplete text", final)
	}
	if _, present := final["speaker"]; present {
		t.Fatalf("final = %v, want no speaker outside diarization", final)
	}
	if _, present := events[5].Extensions[extensionID]; !present {
		t.Fatal("final carries no raw vendor frame under the extension id")
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	authorization, _ := fake.handshake["authorization"].(map[string]any)
	if authorization["accessToken"] != "Bearer test-api-key" {
		t.Fatalf("authorization = %v, want the bearer inside the handshake", fake.handshake["authorization"])
	}
	if fake.handshake["audioEncoding"] != encoding24k {
		t.Fatalf("audioEncoding = %v for 24 kHz media", fake.handshake["audioEncoding"])
	}
	if fake.handshake["model"] != DefaultModel {
		t.Fatalf("model = %v", fake.handshake["model"])
	}
	if fake.handshake["mode"] != modeEndpointing {
		t.Fatalf("mode = %v, want the service to detect turns", fake.handshake["mode"])
	}
	if fake.handshake["partialMode"] != partialCumulative {
		t.Fatalf("partialMode = %v", fake.handshake["partialMode"])
	}
	if fake.handshake["emitAudioProgress"] != true {
		t.Fatalf("emitAudioProgress = %v", fake.handshake["emitAudioProgress"])
	}
	if bias, _ := fake.handshake["languageBias"].([]any); len(bias) != 1 || bias[0] != "English" {
		t.Fatalf("languageBias = %v, want the BCP-47 tag translated to the documented name", fake.handshake["languageBias"])
	}
	if keywords, _ := fake.handshake["keywords"].([]any); len(keywords) != 2 || keywords[0] != "Speko" || keywords[1] != "relay" {
		t.Fatalf("keywords = %v, want blank keywords dropped", fake.handshake["keywords"])
	}
	// The commit starts silence padding once the caller's audio has played
	// out, so any frame after the caller's is padding.
	if len(fake.audio) == 0 || !bytes.Equal(fake.audio[0], callerPCM) {
		t.Fatalf("first audio frame = %.20q, want the PCM forwarded as one binary frame", firstFrame(fake.audio))
	}
	callerFrames := 0
	for index, frame := range fake.audio {
		switch {
		case bytes.Equal(frame, callerPCM) && callerFrames == index:
			callerFrames++
		case !isPadFrame(frame, bytesPerSecond24k):
			t.Fatalf("audio frame %d is %d bytes, want the caller's PCM or, after it, a 100 ms frame of silence", index, len(frame))
		}
	}
	if fake.endStream {
		t.Fatal("endStream was sent before Close")
	}
}

// A diarization ask selects the DIARIZATION mode and the speaker label rides
// the turn's transcript events.
func TestTranscribeDiarizationCarriesTheSpeakerLabel(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		`{"type":"speechStart","turnId":1,"audioProcessedMs":100}`,
		`{"type":"speaker","label":"A","audioProcessedMs":480}`,
		`{"type":"transcript","transcript":"hello","final":false,"audioProcessedMs":600}`,
		`{"type":"speechComplete","turnId":1,"transcript":"Hello.","audioProcessedMs":900}`,
		`{"type":"speechStart","turnId":2,"audioProcessedMs":1500}`,
		`{"type":"speechComplete","turnId":2,"transcript":"Hi there.","audioProcessedMs":2200}`,
	)
	request := realtimeRequest(fake.endpoint())
	request.Media.SampleRateHz = 16_000
	diarize := true
	request.Options.STT = &protocol.SttOptions{Diarization: &diarize}
	stream, ctx := openRealtime(t, fake, request)
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{
		protocol.EventSessionReady, protocol.EventUsageObserved,
		protocol.EventSpeechStarted, protocol.EventTranscriptDelta, protocol.EventTranscriptFinal,
		protocol.EventSpeechStarted, protocol.EventTranscriptFinal,
	})
	if data := eventData(t, events[3]); data["speaker"] != "A" {
		t.Fatalf("delta = %v, want speaker A", data)
	}
	if data := eventData(t, events[4]); data["speaker"] != "A" || data["text"] != "Hello." {
		t.Fatalf("final = %v", data)
	}
	if data := eventData(t, events[6]); data["turn_id"] != float64(2) {
		t.Fatalf("second final = %v", data)
	}
	if _, present := eventData(t, events[6])["speaker"]; present {
		t.Fatalf("second final = %v, want the label cleared between turns", eventData(t, events[6]))
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if fake.handshake["mode"] != modeDiarization {
		t.Fatalf("mode = %v", fake.handshake["mode"])
	}
	if fake.handshake["audioEncoding"] != encoding16k {
		t.Fatalf("audioEncoding = %v for 16 kHz media", fake.handshake["audioEncoding"])
	}
	if _, present := fake.handshake["languageBias"]; present {
		t.Fatalf("languageBias = %v, want absent without a language ask", fake.handshake["languageBias"])
	}
}

// A diarized turn that ends without text still releases its speaker label, so
// the next turn is not attributed to the previous speaker.
func TestTranscribeSilentDiarizedTurnReleasesTheSpeaker(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		`{"type":"speechStart","turnId":1,"audioProcessedMs":100}`,
		`{"type":"speaker","label":"A","audioProcessedMs":200}`,
		`{"type":"speechComplete","turnId":1,"transcript":"","audioProcessedMs":400}`,
		`{"type":"speechStart","turnId":2,"audioProcessedMs":900}`,
		`{"type":"transcript","transcript":"hi","final":false,"audioProcessedMs":1100}`,
		`{"type":"speechComplete","turnId":2,"transcript":"Hi.","audioProcessedMs":1300}`,
	)
	request := realtimeRequest(fake.endpoint())
	diarize := true
	request.Options.STT = &protocol.SttOptions{Diarization: &diarize}
	stream, ctx := openRealtime(t, fake, request)
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{
		protocol.EventSessionReady, protocol.EventUsageObserved,
		protocol.EventSpeechStarted, protocol.EventSpeechStarted,
		protocol.EventTranscriptDelta, protocol.EventTranscriptFinal,
	})
	for _, event := range events[4:] {
		if data := eventData(t, event); data["speaker"] != nil {
			t.Fatalf("event %s = %v, want no speaker carried over from the silent turn", event.Type, data)
		}
	}
}

// A turn whose speechComplete arrives empty falls back to its last partial;
// a turn that carried no text at all publishes no final.
func TestTranscribeFallsBackToTheLastPartialAndSuppressesEmptyTurns(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		`{"type":"speechStart","turnId":1,"audioProcessedMs":100}`,
		`{"type":"speechEnd","turnId":1,"audioProcessedMs":300}`,
		`{"type":"speechComplete","turnId":1,"transcript":"","audioProcessedMs":300}`,
		`{"type":"speechStart","turnId":2,"audioProcessedMs":500}`,
		`{"type":"transcript","transcript":"okay then","final":false,"audioProcessedMs":800}`,
		`{"type":"speechComplete","turnId":2,"transcript":"  ","audioProcessedMs":900}`,
		`{"type":"transcript","transcript":"pushed","final":true,"audioProcessedMs":1200}`,
	)
	stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{
		protocol.EventSessionReady, protocol.EventUsageObserved,
		protocol.EventSpeechStarted, protocol.EventSpeechEnded,
		protocol.EventSpeechStarted, protocol.EventTranscriptDelta, protocol.EventTranscriptFinal,
		protocol.EventTranscriptFinal,
	})
	// The silent turn's end still comes once, after its (empty) completion.
	if data := eventData(t, events[3]); data["turn_id"] != float64(1) || data["audio_end_ms"] != float64(300) {
		t.Fatalf("speech.ended = %v, want turn 1 at 300 ms", data)
	}
	if data := eventData(t, events[6]); data["text"] != "okay then" {
		t.Fatalf("final = %v, want the last cumulative partial", data)
	}
	if data := eventData(t, events[7]); data["text"] != "pushed" || data["is_final"] != true {
		t.Fatalf("final-flagged transcript = %v, want honored as a final", data)
	}
}

// A speechEnd whose turn never completes is not lost: a later turn's
// completion does not retire it (its own completion may still be on its
// way), and it goes out when the stream ends.
func TestTranscribeEndsAnUncompletedTurnAtTheStreamEnd(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		`{"type":"speechStart","turnId":1,"audioProcessedMs":100}`,
		`{"type":"transcript","transcript":"wait","final":false,"audioProcessedMs":300}`,
		`{"type":"speechEnd","turnId":1,"audioProcessedMs":500}`,
		`{"type":"speechStart","turnId":2,"audioProcessedMs":900}`,
		`{"type":"speechComplete","turnId":2,"transcript":"Go on.","audioProcessedMs":1300}`,
	)
	stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{
		protocol.EventSessionReady, protocol.EventUsageObserved,
		protocol.EventSpeechStarted, protocol.EventTranscriptDelta,
		protocol.EventSpeechStarted, protocol.EventTranscriptFinal,
	})
	if data := eventData(t, events[5]); data["turn_id"] != float64(2) || data["text"] != "Go on." {
		t.Fatalf("final = %v", data)
	}
	if err := stream.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ended := expectEvents(t, stream, ctx, []protocol.EventType{protocol.EventSpeechEnded})
	if data := eventData(t, ended[0]); data["turn_id"] != float64(1) || data["audio_end_ms"] != float64(500) {
		t.Fatalf("speech.ended = %v, want turn 1 at 500 ms", data)
	}
}

// Meta may start a turn before it completes the one before: each turn's end
// still follows that turn's own final, whichever order the ends arrive in.
// Turns are matched by id, never by the ids' numeric order.
func TestTranscribeKeepsOverlappingTurnsApart(t *testing.T) {
	t.Parallel()
	for name, frames := range map[string][]string{
		"ids not in numeric order": {
			`{"type":"speechStart","turnId":9,"audioProcessedMs":100}`,
			`{"type":"speechEnd","turnId":9,"audioProcessedMs":500}`,
			`{"type":"speechStart","turnId":3,"audioProcessedMs":700}`,
			`{"type":"speechComplete","turnId":9,"transcript":"Yes.","audioProcessedMs":800}`,
			`{"type":"speechEnd","turnId":3,"audioProcessedMs":1200}`,
			`{"type":"speechComplete","turnId":3,"transcript":"No.","audioProcessedMs":1300}`,
		},
		"second end after first completion": {
			`{"type":"speechStart","turnId":1,"audioProcessedMs":100}`,
			`{"type":"speechEnd","turnId":1,"audioProcessedMs":500}`,
			`{"type":"speechStart","turnId":2,"audioProcessedMs":700}`,
			`{"type":"speechComplete","turnId":1,"transcript":"Yes.","audioProcessedMs":800}`,
			`{"type":"speechEnd","turnId":2,"audioProcessedMs":1200}`,
			`{"type":"speechComplete","turnId":2,"transcript":"No.","audioProcessedMs":1300}`,
		},
		"second end before first completion": {
			`{"type":"speechStart","turnId":1,"audioProcessedMs":100}`,
			`{"type":"speechEnd","turnId":1,"audioProcessedMs":500}`,
			`{"type":"speechStart","turnId":2,"audioProcessedMs":700}`,
			`{"type":"speechEnd","turnId":2,"audioProcessedMs":1200}`,
			`{"type":"speechComplete","turnId":1,"transcript":"Yes.","audioProcessedMs":1250}`,
			`{"type":"speechComplete","turnId":2,"transcript":"No.","audioProcessedMs":1300}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fake := newFakeRealtime(t, frames...)
			stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
			if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
				t.Fatalf("WriteAudio: %v", err)
			}
			events := expectEvents(t, stream, ctx, []protocol.EventType{
				protocol.EventSessionReady, protocol.EventUsageObserved,
				protocol.EventSpeechStarted, protocol.EventSpeechStarted,
				protocol.EventTranscriptFinal, protocol.EventSpeechEnded,
				protocol.EventTranscriptFinal, protocol.EventSpeechEnded,
			})
			first, second := float64(1), float64(2)
			if name == "ids not in numeric order" {
				first, second = 9, 3
			}
			for index, want := range map[int]map[string]any{
				4: {"text": "Yes.", "turn_id": first},
				5: {"turn_id": first, "audio_end_ms": float64(500)},
				6: {"text": "No.", "turn_id": second},
				7: {"turn_id": second, "audio_end_ms": float64(1200)},
			} {
				data := eventData(t, events[index])
				for key, value := range want {
					if data[key] != value {
						t.Fatalf("event %d %s = %v, want %s %v", index, events[index].Type, data, key, value)
					}
				}
			}
		})
	}
}

// A later turn may complete first: it publishes only its own final and end,
// and the earlier turn's text and end wait for that turn's completion.
func TestTranscribeCompletesTurnsInTheOrderMetaCompletesThem(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		`{"type":"speechStart","turnId":1,"audioProcessedMs":100}`,
		`{"type":"transcript","transcript":"yes","final":false,"turnId":1,"audioProcessedMs":300}`,
		`{"type":"speechEnd","turnId":1,"audioProcessedMs":500}`,
		`{"type":"speechStart","turnId":2,"audioProcessedMs":700}`,
		`{"type":"speechEnd","turnId":2,"audioProcessedMs":1200}`,
		`{"type":"speechComplete","turnId":2,"transcript":"No.","audioProcessedMs":1250}`,
		`{"type":"speechComplete","turnId":1,"transcript":"","audioProcessedMs":1300}`,
	)
	stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{
		protocol.EventSessionReady, protocol.EventUsageObserved,
		protocol.EventSpeechStarted, protocol.EventTranscriptDelta, protocol.EventSpeechStarted,
		protocol.EventTranscriptFinal, protocol.EventSpeechEnded,
		protocol.EventTranscriptFinal, protocol.EventSpeechEnded,
	})
	for index, want := range map[int]map[string]any{
		5: {"text": "No.", "turn_id": float64(2)},
		6: {"turn_id": float64(2), "audio_end_ms": float64(1200)},
		7: {"text": "yes", "turn_id": float64(1)},
		8: {"turn_id": float64(1), "audio_end_ms": float64(500)},
	} {
		data := eventData(t, events[index])
		for key, value := range want {
			if data[key] != value {
				t.Fatalf("event %d %s = %v, want %s %v", index, events[index].Type, data, key, value)
			}
		}
	}
}

// A turn id of zero is an id like any other, not "no id".
func TestTranscribeTreatsTurnZeroAsAnID(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		`{"type":"speechStart","turnId":0,"audioProcessedMs":100}`,
		`{"type":"transcript","transcript":"yes","final":false,"turnId":0,"audioProcessedMs":300}`,
		`{"type":"speechEnd","turnId":0,"audioProcessedMs":400}`,
		`{"type":"speechStart","turnId":1,"audioProcessedMs":600}`,
		`{"type":"transcript","transcript":"no","final":false,"turnId":1,"audioProcessedMs":700}`,
		`{"type":"speechComplete","turnId":0,"transcript":"","audioProcessedMs":750}`,
		`{"type":"speechComplete","turnId":1,"transcript":"","audioProcessedMs":900}`,
	)
	stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{
		protocol.EventSessionReady, protocol.EventUsageObserved,
		protocol.EventSpeechStarted, protocol.EventTranscriptDelta,
		protocol.EventSpeechStarted, protocol.EventTranscriptDelta,
		protocol.EventTranscriptFinal, protocol.EventSpeechEnded,
		protocol.EventTranscriptFinal,
	})
	if data := eventData(t, events[2]); data["turn_id"] != float64(0) {
		t.Fatalf("speech.started = %v, want turn 0 named", data)
	}
	if data := eventData(t, events[6]); data["text"] != "yes" || data["turn_id"] != float64(0) {
		t.Fatalf("first final = %v, want turn 0's partial", data)
	}
	if data := eventData(t, events[7]); data["turn_id"] != float64(0) {
		t.Fatalf("speech.ended = %v, want turn 0", data)
	}
	if data := eventData(t, events[8]); data["text"] != "no" || data["turn_id"] != float64(1) {
		t.Fatalf("second final = %v, want turn 1's partial", data)
	}
}

// An end Meta announced goes out before a provider error ends the stream.
func TestTranscribeReleasesAHeldEndBeforeAnError(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		`{"type":"speechStart","turnId":1,"audioProcessedMs":100}`,
		`{"type":"speechEnd","turnId":1,"audioProcessedMs":400}`,
		`{"type":"error","message":"audio too quiet","sessionId":"sess-1"}`,
	)
	stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	expectEvents(t, stream, ctx, []protocol.EventType{
		protocol.EventSessionReady, protocol.EventUsageObserved,
		protocol.EventSpeechStarted, protocol.EventSpeechEnded,
	})
	select {
	case event := <-stream.Events():
		if event.Err == nil {
			t.Fatalf("event = %+v, want the provider error after the end", event)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for the error")
	}
}

// An empty completion of a turn falls back to that turn's own last partial,
// even after the next turn has started and sent partials of its own.
func TestTranscribeFallsBackToTheTurnsOwnPartial(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		`{"type":"speechStart","turnId":1,"audioProcessedMs":100}`,
		`{"type":"transcript","transcript":"yes","final":false,"audioProcessedMs":300}`,
		`{"type":"speechEnd","turnId":1,"audioProcessedMs":400}`,
		`{"type":"speechStart","turnId":2,"audioProcessedMs":600}`,
		`{"type":"transcript","transcript":"and","final":false,"audioProcessedMs":700}`,
		`{"type":"speechComplete","turnId":1,"transcript":"","audioProcessedMs":750}`,
		`{"type":"speechComplete","turnId":2,"transcript":"","audioProcessedMs":900}`,
	)
	stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{
		protocol.EventSessionReady, protocol.EventUsageObserved,
		protocol.EventSpeechStarted, protocol.EventTranscriptDelta,
		protocol.EventSpeechStarted, protocol.EventTranscriptDelta,
		protocol.EventTranscriptFinal, protocol.EventSpeechEnded,
		protocol.EventTranscriptFinal,
	})
	if data := eventData(t, events[6]); data["text"] != "yes" || data["turn_id"] != float64(1) {
		t.Fatalf("first final = %v, want turn 1's own partial", data)
	}
	if data := eventData(t, events[8]); data["text"] != "and" || data["turn_id"] != float64(2) {
		t.Fatalf("second final = %v, want turn 2's own partial", data)
	}
}

// Two speechEnds for one turn both go out, in order, after its final; an
// end keeps the speaker it was announced with.
func TestTranscribeKeepsEveryEndOfATurn(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		`{"type":"speechStart","turnId":1,"audioProcessedMs":100}`,
		`{"type":"speaker","label":"A","audioProcessedMs":200}`,
		`{"type":"speechEnd","turnId":1,"audioProcessedMs":500}`,
		`{"type":"speaker","label":"B","audioProcessedMs":550}`,
		`{"type":"speechEnd","turnId":1,"audioProcessedMs":600}`,
		`{"type":"speechComplete","turnId":1,"transcript":"Done.","audioProcessedMs":700}`,
	)
	request := realtimeRequest(fake.endpoint())
	diarize := true
	request.Options.STT = &protocol.SttOptions{Diarization: &diarize}
	stream, ctx := openRealtime(t, fake, request)
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{
		protocol.EventSessionReady, protocol.EventUsageObserved,
		protocol.EventSpeechStarted, protocol.EventTranscriptFinal,
		protocol.EventSpeechEnded, protocol.EventSpeechEnded,
	})
	if data := eventData(t, events[4]); data["audio_end_ms"] != float64(500) || data["speaker"] != "A" {
		t.Fatalf("first end = %v, want 500 ms by speaker A", data)
	}
	if data := eventData(t, events[5]); data["audio_end_ms"] != float64(600) || data["speaker"] != "B" {
		t.Fatalf("second end = %v, want 600 ms by speaker B", data)
	}
}

// An empty final-flagged transcript completes its turn: the last partial is
// its final and its end follows.
func TestTranscribeEmptyFlaggedFinalCompletesTheTurn(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		`{"type":"speechStart","turnId":1,"audioProcessedMs":100}`,
		`{"type":"transcript","transcript":"yes","final":false,"audioProcessedMs":300}`,
		`{"type":"speechEnd","turnId":1,"audioProcessedMs":400}`,
		`{"type":"transcript","transcript":" ","final":true,"audioProcessedMs":500}`,
	)
	stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{
		protocol.EventSessionReady, protocol.EventUsageObserved,
		protocol.EventSpeechStarted, protocol.EventTranscriptDelta,
		protocol.EventTranscriptFinal, protocol.EventSpeechEnded,
	})
	if data := eventData(t, events[4]); data["text"] != "yes" {
		t.Fatalf("final = %v, want the last partial", data)
	}
}

// A turn end Meta announced is not lost when the service hangs up before
// that turn completes.
func TestTranscribeReleasesAnEndHeldAtClose(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t)
	fake.closingReplies = []string{`{"type":"speechEnd","turnId":1,"audioProcessedMs":4000}`}
	stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	expectEvents(t, stream, ctx, []protocol.EventType{protocol.EventSessionReady, protocol.EventUsageObserved})
	if err := stream.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{protocol.EventSpeechEnded})
	if data := eventData(t, events[0]); data["turn_id"] != float64(1) || data["audio_end_ms"] == nil {
		t.Fatalf("speech.ended = %v, want turn 1 with its position", data)
	}
}

// Close sends endStream and keeps the socket open for the trailing turn, then
// the event channel closes cleanly once the service hangs up.
func TestTranscribeDrainsTheTrailingFinalAfterClose(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t)
	fake.closingReplies = []string{`{"type":"speechComplete","turnId":1,"transcript":"Last words.","audioProcessedMs":4000}`}
	stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	expectEvents(t, stream, ctx, []protocol.EventType{protocol.EventSessionReady, protocol.EventUsageObserved})
	if err := stream.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := stream.WriteAudio(ctx, []byte("late")); !errors.Is(err, runtimepkg.ErrSessionClosed) {
		t.Fatalf("WriteAudio after Close = %v, want ErrSessionClosed", err)
	}
	events := expectEvents(t, stream, ctx, []protocol.EventType{protocol.EventTranscriptFinal})
	if data := eventData(t, events[0]); data["text"] != "Last words." {
		t.Fatalf("final = %v", data)
	}
	for event := range stream.Events() {
		if event.Billing == nil || event.Type != protocol.EventUsageObserved {
			t.Fatalf("unexpected event after service close: %+v", event)
		}
	}
	if terminal, ok := stream.(runtimepkg.TerminalErrorProviderStream); ok && terminal.TerminalError() != nil {
		t.Fatalf("TerminalError = %v, want none after a normal close", terminal.TerminalError())
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if !fake.endStream {
		t.Fatal("Close did not send endStream")
	}
}

// An error frame is terminal and is preserved past the event queue.
func TestTranscribeErrorFrameIsTerminal(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t, `{"type":"error","message":"audio too quiet","sessionId":"sess-1"}`)
	stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	if err := stream.WriteAudio(ctx, []byte("pcm")); err != nil {
		t.Fatalf("WriteAudio: %v", err)
	}
	expectEvents(t, stream, ctx, []protocol.EventType{protocol.EventSessionReady, protocol.EventUsageObserved})
	select {
	case event := <-stream.Events():
		var failure *runtimepkg.ProviderError
		if !errors.As(event.Err, &failure) || failure.Code != "provider_rejected_request" || failure.Hint != "audio too quiet" {
			t.Fatalf("event = %+v, want a rejected-request error carrying the message", event)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for the error")
	}
	if stream.(runtimepkg.TerminalErrorProviderStream).TerminalError() == nil {
		t.Fatal("TerminalError = nil after an error frame")
	}
}

// An error instead of the acknowledgement fails Open rather than the timeout.
func TestTranscribeOpenFailsOnARefusedHandshake(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t)
	fake.ackWith = `{"type":"error","message":"invalid api key"}`
	adapter, err := NewSTT(STTConfig{AllowedEndpointHosts: []string{fake.host()}, AllowInsecureEndpoint: true, SetupTimeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("NewSTT: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	started := time.Now()
	_, err = adapter.Open(ctx, realtimeRequest(fake.endpoint()))
	var failure *runtimepkg.ProviderError
	if !errors.As(err, &failure) || failure.Code != "provider_rejected_request" {
		t.Fatalf("Open = %v, want the handshake refusal", err)
	}
	if time.Since(started) > 3*time.Second {
		t.Fatal("Open waited for the setup timeout instead of the error frame")
	}
}

func TestTranscribeRefusesForeignEndpointsAndMedia(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t)
	adapter, err := NewSTT(STTConfig{AllowedEndpointHosts: []string{fake.host()}, AllowInsecureEndpoint: true})
	if err != nil {
		t.Fatalf("NewSTT: %v", err)
	}
	ctx := context.Background()

	foreignPath := realtimeRequest(strings.Replace(fake.endpoint(), socketPath, "/v1/asr/other", 1))
	if _, err := adapter.Open(ctx, foreignPath); err == nil || !strings.Contains(err.Error(), "endpoint path") {
		t.Fatalf("foreign path: err = %v", err)
	}
	foreignHost := realtimeRequest("wss://api.meta.ai.evil.example/v1/asr/realtime")
	if _, err := adapter.Open(ctx, foreignHost); err == nil {
		t.Fatal("foreign host was accepted")
	}
	wrongRate := realtimeRequest(fake.endpoint())
	wrongRate.Media.SampleRateHz = 8_000
	if _, err := adapter.Open(ctx, wrongRate); err == nil || !strings.Contains(err.Error(), "16000 or 24000") {
		t.Fatalf("8 kHz: err = %v", err)
	}
	stereo := realtimeRequest(fake.endpoint())
	stereo.Media.Channels = 2
	if _, err := adapter.Open(ctx, stereo); err == nil {
		t.Fatal("stereo was accepted")
	}
	foreignProvider := realtimeRequest(fake.endpoint())
	foreignProvider.Plan.Route.Provider = "gemini"
	if _, err := adapter.Open(ctx, foreignProvider); err == nil {
		t.Fatal("foreign provider was accepted")
	}
	noCredential := realtimeRequest(fake.endpoint())
	noCredential.Plan.Route.Credential = nil
	if _, err := adapter.Open(ctx, noCredential); err == nil {
		t.Fatal("missing credential was accepted")
	}
	if _, err := adapter.Open(ctx, runtimepkg.AdapterRequest{Kind: protocol.SessionKindTTS, Plan: realtimeRequest(fake.endpoint()).Plan}); err == nil {
		t.Fatal("tts kind was accepted")
	}
}

func TestLanguageBiasTranslatesTagsAndPassesNames(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"en": "English", "en-US": "English", "pt_BR": "Portuguese", "zh-CN": "Mandarin Chinese",
		"cmn": "Mandarin Chinese", "fil": "Tagalog", "he": "Hebrew", "iw": "Hebrew",
		"english": "English", " Vietnamese ": "Vietnamese",
		"ru": "", "": "", "xx-YY": "",
	}
	for input, want := range cases {
		if got := languageBias(input); got != want {
			t.Errorf("languageBias(%q) = %q, want %q", input, got, want)
		}
	}
}

// The drain timeout closes the socket before it cancels the stream context.
// The read loop can see that local close first; it is not a provider failure.
func TestLocalCloseBeforeCancelIsNotAProviderFailure(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t)
	stream, _ := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	s := stream.(*sttStream)
	s.closed.Store(true)
	s.closedLocally(s.conn.CloseNow())
	for event := range stream.Events() {
		if event.Err != nil {
			t.Fatalf("local close reported %v", event.Err)
		}
	}
}

// A close status the provider sends while the stream is shutting down is a
// provider failure, and it keeps the billing evidence partial even when the
// processed position already covers every forwarded byte.
func TestProviderCloseStatusDuringLocalCloseIsAFailure(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t)
	fake.closingReplies = []string{`{"type":"audioProgress","audioProcessedMs":1000}`}
	fake.closeStatus = websocket.StatusInternalError
	stream, ctx := openRealtime(t, fake, realtimeRequest(fake.endpoint()))
	writePCM(t, stream, ctx, bytesPerSecond24k)
	s := stream.(*sttStream)
	// The drain path's state, then the endStream that makes the fake answer
	// with 1011 while the stream counts itself closed.
	s.inputClosed.Store(true)
	s.endStreamSent.Store(true)
	s.closed.Store(true)
	if err := s.conn.Write(ctx, websocket.MessageText, []byte(`{"type":"`+clientEndStream+`"}`)); err != nil {
		t.Fatal(err)
	}
	var failure *runtimepkg.ProviderError
	var final *protocol.BillingObservation
	for event := range stream.Events() {
		if event.Err != nil && !errors.As(event.Err, &failure) {
			t.Fatalf("event error = %v, want a provider error", event.Err)
		}
		if event.Billing != nil {
			final = event.Billing
		}
	}
	if failure == nil || failure.Message != "Meta transcribe reported an internal error" {
		t.Fatalf("failure = %+v, want the provider's internal error", failure)
	}
	if final == nil || final.Complete || final.Quantities["duration_seconds"] != 1000 {
		t.Fatalf("final billing = %+v, want partial 1000 ms", final)
	}
}

// A turn end whose final is being delivered when the close drain cancels the
// stream is kept and sent by the terminal drain: the reader still sees it.
func TestTranscribeKeepsAnEndInterruptedByTheCloseDrain(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t,
		// No audioProcessedMs: each would add a usage event to the buffer.
		`{"type":"speechStart","turnId":1}`,
		`{"type":"speechEnd","turnId":1}`,
		`{"type":"speechComplete","turnId":1,"transcript":"Bye."}`,
	)
	// Three slots hold the ack's usage event and Open's two events, the
	// fourth speech.started; the end is held, so the read loop blocks
	// delivering the turn's final.
	adapter, err := NewSTT(STTConfig{AllowedEndpointHosts: []string{fake.host()}, AllowInsecureEndpoint: true, SetupTimeout: 5 * time.Second, CloseDrainTimeout: 5 * time.Second, EventBuffer: 4})
	if err != nil {
		t.Fatal(err)
	}
	drain := make(chan time.Time)
	adapter.newTimer = func(time.Duration) (<-chan time.Time, func()) { return drain, func() {} }
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	stream, err := adapter.Open(ctx, realtimeRequest(fake.endpoint()))
	if err != nil {
		t.Fatal(err)
	}
	s := stream.(*sttStream)
	t.Cleanup(func() { _ = s.Abort(context.Background()) })
	if err := stream.WriteAudio(ctx, make([]byte, bytesPerSecond24k/10)); err != nil {
		t.Fatal(err)
	}
	// Wait until the read loop has taken the completion: the turn is named
	// and no longer open, and its final is blocked on the full buffer.
	for {
		s.turnMu.Lock()
		completed := s.turnNamed && len(s.openTurns) == 0
		s.turnMu.Unlock()
		if completed {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("the read loop never took the completion")
		case <-time.After(5 * time.Millisecond):
		}
	}
	if err := stream.Close(ctx); err != nil {
		t.Fatal(err)
	}
	close(drain)
	ended := false
	for event := range stream.Events() {
		if event.Type == protocol.EventSpeechEnded {
			if data := eventData(t, event); data["turn_id"] != float64(1) {
				t.Fatalf("speech.ended = %v, want turn 1", data)
			}
			ended = true
		}
	}
	if !ended {
		t.Fatal("the turn's end was lost to the close drain")
	}
}

// sendEnds keeps the end a cancellation interrupts, with those after it, and
// the terminal drain sends them first, each once, before ends of turns that
// never completed.
func TestSendEndsKeepsWhatCancellationInterrupts(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	s := &sttStream{ctx: ctx, events: make(chan runtimepkg.ProviderEvent, 3)}
	for range 3 {
		s.events <- runtimepkg.ProviderEvent{Type: protocol.EventUsageObserved}
	}
	end := func(n int) pendingEnd { return pendingEnd{data: json.RawMessage(fmt.Sprintf(`{"n":%d}`, n))} }
	s.sendEnds([]pendingEnd{end(1), end(2)})
	if len(s.unsentEnds) != 2 {
		t.Fatalf("unsent = %d, want both ends kept", len(s.unsentEnds))
	}
	s.openTurns = []*openTurn{{id: 3, named: true, ends: []pendingEnd{end(3)}}}
	for range 3 {
		<-s.events
	}
	s.releaseHeldEnds(true)
	if len(s.unsentEnds) != 0 || len(s.openTurns[0].ends) != 0 {
		t.Fatal("ends still held after the terminal drain")
	}
	for want := 1; want <= 3; want++ {
		event := <-s.events
		if event.Type != protocol.EventSpeechEnded || string(event.Data) != fmt.Sprintf(`{"n":%d}`, want) {
			t.Fatalf("event %d = %s %s, want end %d", want, event.Type, event.Data, want)
		}
	}
	if len(s.events) != 0 {
		t.Fatal("an end was sent twice")
	}
}

// An end the error frame's first send loses to cancellation still reaches the
// reader before the error: the reader stops reading at the error. In a
// synctest bubble the handler is started with the queue full; once every
// goroutine is blocked it must still be waiting (the bounded retry), and the
// freed slot then carries the end.
func TestAnErrorFrameWaitsForAnInterruptedEnd(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		s := &sttStream{ctx: ctx, events: make(chan runtimepkg.ProviderEvent, 1), setupDone: make(chan error, 1)}
		s.events <- runtimepkg.ProviderEvent{Type: protocol.EventUsageObserved}
		s.openTurns = []*openTurn{{id: 1, named: true, ends: []pendingEnd{{data: json.RawMessage(`{"n":1}`)}}}}
		raw := []byte(`{"type":"error","message":"audio too quiet"}`)
		var message serverMessage
		if err := json.Unmarshal(raw, &message); err != nil {
			t.Fatal(err)
		}
		handled := make(chan struct{})
		go func() {
			s.handle(message, raw)
			close(handled)
		}()
		synctest.Wait()
		select {
		case <-handled:
			t.Fatal("the error frame was handled without waiting for the interrupted end")
		default:
		}
		<-s.events
		if event := <-s.events; event.Type != protocol.EventSpeechEnded {
			t.Fatalf("event after the filler = %+v, want the held end before the error", event)
		}
		<-handled
	})
}

// The provider's 1011 can reach our close handshake instead of the read loop.
// Here the read loop is held in emit behind the reply that precedes the 1011
// (the event buffer is full), so the handshake must read it. The 1011 still
// fails the session, and the covered billing stays partial.
func TestProviderCloseStatusReadByCloseHandshakeIsAFailure(t *testing.T) {
	t.Parallel()
	fake := newFakeRealtime(t, `{"type":"audioProgress","audioProcessedMs":100}`)
	fake.closeStatus = websocket.StatusInternalError
	// Three slots hold the ack's usage event and Open's two events.
	adapter, err := NewSTT(STTConfig{AllowedEndpointHosts: []string{fake.host()}, AllowInsecureEndpoint: true, SetupTimeout: 5 * time.Second, CloseDrainTimeout: 5 * time.Second, EventBuffer: 3})
	if err != nil {
		t.Fatal(err)
	}
	drain := make(chan time.Time)
	adapter.newTimer = func(time.Duration) (<-chan time.Time, func()) { return drain, func() {} }
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	stream, err := adapter.Open(ctx, realtimeRequest(fake.endpoint()))
	if err != nil {
		t.Fatal(err)
	}
	s := stream.(*sttStream)
	t.Cleanup(func() { _ = s.Abort(context.Background()) })
	if err := stream.WriteAudio(ctx, make([]byte, bytesPerSecond24k/10)); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(ctx); err != nil {
		t.Fatal(err)
	}
	close(drain)
	<-s.localDone
	if websocket.CloseStatus(s.localErr) != websocket.StatusInternalError {
		t.Fatalf("close handshake returned %v, want the provider's 1011", s.localErr)
	}
	var final *protocol.BillingObservation
	for event := range stream.Events() {
		if event.Billing != nil {
			final = event.Billing
		}
	}
	var failure *runtimepkg.ProviderError
	if !errors.As(s.TerminalError(), &failure) || failure.Message != "Meta transcribe reported an internal error" {
		t.Fatalf("terminal error = %v, want the provider's internal error", s.TerminalError())
	}
	if final == nil || final.Complete {
		t.Fatalf("final billing = %+v, want partial", final)
	}
}
