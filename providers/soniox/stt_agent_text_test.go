package soniox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
	"github.com/coder/websocket"
)

func agentTextRequest(serverURL, model string, agentText *bool) runtimepkg.AdapterRequest {
	request := sttAdapterRequest(serverURL)
	request.Plan.Route.Model = model
	request.Options.STT = &protocol.SttOptions{AgentText: agentText}
	return request
}

// The documented flow (docs.soniox.com/stt/rt/agent-text-input): the start
// frame switches the input on, the agent's words ride the socket as
// agent_text pieces in order with the caller's audio, and end_of_segment
// closes the agent's turn.
func TestSTTAgentTextRidesTheSocketInOrderWithAudio(t *testing.T) {
	t.Parallel()

	starts := make(chan map[string]any, 1)
	frames := make(chan wireFrame, 16)
	server := newSTTServer(t, func(ctx context.Context, conn *websocket.Conn) {
		start, err := readJSONObject(ctx, conn)
		if err != nil {
			t.Errorf("read start request: %v", err)
			return
		}
		starts <- start
		for {
			kind, payload, err := conn.Read(ctx)
			if err != nil {
				return
			}
			frames <- wireFrame{kind: kind, payload: payload}
		}
	})
	defer server.Close()

	adapter, err := NewSTT(sttTestConfig(server.URL))
	if err != nil {
		t.Fatalf("new adapter: %v", err)
	}
	stream, err := adapter.Open(context.Background(), agentTextRequest(server.URL, "stt-rt-v6", sttBoolPointer(true)))
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer abortStream(stream)

	if start := mustReceiveObject(t, starts); start["enable_agent_text_input"] != true {
		t.Fatalf("start request = %v", start)
	}
	capability, ok := stream.(runtimepkg.AgentTextProviderStream)
	if !ok || !capability.AgentTextEnabled() {
		t.Fatal("stream does not report agent text on")
	}

	ctx := context.Background()
	if err := stream.WriteAudio(ctx, []byte{1, 2}); err != nil {
		t.Fatalf("write audio: %v", err)
	}
	if err := stream.AppendText(ctx, "There are "); err != nil {
		t.Fatalf("append text: %v", err)
	}
	if err := stream.AppendText(ctx, "two near"); err != nil {
		t.Fatalf("append text: %v", err)
	}
	if err := stream.CommitText(ctx); err != nil {
		t.Fatalf("commit text: %v", err)
	}
	// Nothing open: a second end of turn sends nothing.
	if err := stream.CommitText(ctx); !errors.Is(err, runtimepkg.ErrNothingToCommit) {
		t.Fatalf("second commit = %v", err)
	}
	if err := stream.WriteAudio(ctx, []byte{3, 4}); err != nil {
		t.Fatalf("write audio: %v", err)
	}

	want := []wireFrame{
		{kind: websocket.MessageBinary, payload: []byte{1, 2}},
		{kind: websocket.MessageText, payload: []byte(`{"type":"agent_text","text":"There are "}`)},
		{kind: websocket.MessageText, payload: []byte(`{"type":"agent_text","text":"two near"}`)},
		{kind: websocket.MessageText, payload: []byte(`{"type":"agent_text","text":"","end_of_segment":true}`)},
		{kind: websocket.MessageBinary, payload: []byte{3, 4}},
	}
	for index, expected := range want {
		got := mustReceiveFrame(t, frames)
		if got.kind != expected.kind || string(got.payload) != string(expected.payload) {
			t.Fatalf("frame %d = %v %q, want %v %q", index, got.kind, got.payload, expected.kind, expected.payload)
		}
	}
}

// A long append is split at character boundaries into bounded pieces that
// join back to exactly what was sent, spaces and multibyte text included.
func TestSTTAgentTextSplitsLongTextLosslessly(t *testing.T) {
	t.Parallel()

	frames := make(chan wireFrame, 16)
	server := newSTTServer(t, func(ctx context.Context, conn *websocket.Conn) {
		if _, err := readJSONObject(ctx, conn); err != nil {
			return
		}
		for {
			kind, payload, err := conn.Read(ctx)
			if err != nil {
				return
			}
			frames <- wireFrame{kind: kind, payload: payload}
		}
	})
	defer server.Close()

	adapter, err := NewSTT(sttTestConfig(server.URL))
	if err != nil {
		t.Fatalf("new adapter: %v", err)
	}
	stream, err := adapter.Open(context.Background(), agentTextRequest(server.URL, "stt-rt-v6", sttBoolPointer(true)))
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	defer abortStream(stream)

	text := strings.Repeat("नमस्ते, ", 60) + " done "
	if err := stream.AppendText(context.Background(), text); err != nil {
		t.Fatalf("append text: %v", err)
	}
	var joined strings.Builder
	for joined.Len() < len(text) {
		frame := mustReceiveFrame(t, frames)
		var message sttAgentTextMessage
		if err := jsonUnmarshalStrict(frame.payload, &message); err != nil || message.Type != "agent_text" || message.EndOfSegment {
			t.Fatalf("frame = %q (%v)", frame.payload, err)
		}
		if count := utf8.RuneCountInString(message.Text); count == 0 || count > sttAgentTextFrameRunes || !utf8.ValidString(message.Text) {
			t.Fatalf("piece of %d characters, valid=%v", count, utf8.ValidString(message.Text))
		}
		joined.WriteString(message.Text)
	}
	if joined.String() != text {
		t.Fatalf("pieces joined to %q", joined.String())
	}
}

// Without the ask the start frame is byte-for-byte what it was, and the
// session refuses text.
func TestSTTAgentTextOffKeepsTheStartFrameAndRefusesText(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name      string
		agentText *bool
	}{
		{name: "not asked"},
		{name: "explicit false", agentText: sttBoolPointer(false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			starts := make(chan map[string]any, 1)
			server := newSTTServer(t, func(ctx context.Context, conn *websocket.Conn) {
				start, err := readJSONObject(ctx, conn)
				if err != nil {
					return
				}
				starts <- start
				waitForPeer(ctx, conn)
			})
			defer server.Close()

			adapter, err := NewSTT(sttTestConfig(server.URL))
			if err != nil {
				t.Fatalf("new adapter: %v", err)
			}
			stream, err := adapter.Open(context.Background(), agentTextRequest(server.URL, "stt-rt-v6", tc.agentText))
			if err != nil {
				t.Fatalf("open stream: %v", err)
			}
			defer abortStream(stream)

			if start := mustReceiveObject(t, starts); start["enable_agent_text_input"] != nil {
				t.Fatalf("start request carries agent text: %v", start)
			}
			if capability, ok := stream.(runtimepkg.AgentTextProviderStream); !ok || capability.AgentTextEnabled() {
				t.Fatal("stream reports agent text on")
			}
			if err := stream.AppendText(context.Background(), "hello"); !errors.Is(err, runtimepkg.ErrUnsupportedOperation) {
				t.Fatalf("append text = %v", err)
			}
			if err := stream.CommitText(context.Background()); !errors.Is(err, runtimepkg.ErrUnsupportedOperation) {
				t.Fatalf("commit text = %v", err)
			}
		})
	}
}

// An earlier model is refused before any socket opens: Soniox would close it
// on the start frame.
func TestSTTAgentTextRefusesEarlierModelsBeforeDialing(t *testing.T) {
	t.Parallel()

	var dials atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		dials.Add(1)
		http.Error(w, "unexpected dial", http.StatusTeapot)
	}))
	defer server.Close()

	adapter, err := NewSTT(sttTestConfig(server.URL))
	if err != nil {
		t.Fatalf("new adapter: %v", err)
	}
	if _, err := adapter.Open(context.Background(), agentTextRequest(server.URL, "stt-rt-v5", sttBoolPointer(true))); err == nil || !strings.Contains(err.Error(), "stt-rt-v6") {
		t.Fatalf("open = %v", err)
	}
	if got := dials.Load(); got != 0 {
		t.Fatalf("dialed %d times", got)
	}
}

func TestSTTAgentTextPieces(t *testing.T) {
	t.Parallel()

	if pieces := sttAgentTextPieces(""); len(pieces) != 0 {
		t.Fatalf("empty text = %q", pieces)
	}
	short := "Hi there "
	if pieces := sttAgentTextPieces(short); len(pieces) != 1 || pieces[0] != short {
		t.Fatalf("short text = %q", pieces)
	}
	exact := strings.Repeat("é", sttAgentTextFrameRunes)
	if pieces := sttAgentTextPieces(exact); len(pieces) != 1 {
		t.Fatalf("text at the bound split into %d pieces", len(pieces))
	}
	if pieces := sttAgentTextPieces(exact + "x"); len(pieces) != 2 || pieces[1] != "x" {
		t.Fatalf("text one past the bound = %d pieces", len(pieces))
	}
}

func TestAgentTextModel(t *testing.T) {
	t.Parallel()

	for model, want := range map[string]bool{"stt-rt-v6": true, "stt-rt-v5": false, "stt-rt-v4": false, "": false} {
		if got := AgentTextModel(model); got != want {
			t.Errorf("AgentTextModel(%q) = %v", model, got)
		}
	}
}

func jsonUnmarshalStrict(payload []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target)
}
