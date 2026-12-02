package gateway_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/gateway"
	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/providers/soniox"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
	"github.com/coder/websocket"
)

type sonioxWireFrame struct {
	kind    websocket.MessageType
	payload string
}

// fakeSoniox accepts one real-time socket, reports its start frame, and then
// every frame the gateway writes onto it.
func fakeSoniox(t *testing.T) (*httptest.Server, <-chan map[string]any, <-chan sonioxWireFrame) {
	t.Helper()
	starts := make(chan map[string]any, 1)
	frames := make(chan sonioxWireFrame, 32)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/transcribe-websocket" {
			http.NotFound(w, r)
			return
		}
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := context.Background()
		_, payload, err := conn.Read(ctx)
		if err != nil {
			return
		}
		var start map[string]any
		if json.Unmarshal(payload, &start) != nil {
			return
		}
		starts <- start
		for {
			kind, payload, err := conn.Read(ctx)
			if err != nil {
				return
			}
			frames <- sonioxWireFrame{kind: kind, payload: string(payload)}
			if kind == websocket.MessageText && len(payload) == 0 {
				_ = conn.Write(ctx, websocket.MessageText, []byte(`{"tokens":[],"finished":true,"total_audio_proc_ms":0}`))
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	return server, starts, frames
}

func sonioxGateway(t *testing.T, sonioxURL string, route protocol.ProviderRoute) *httptest.Server {
	t.Helper()
	endpoint, _ := url.Parse(sonioxURL)
	adapter, err := soniox.NewSTT(soniox.STTConfig{AllowedEndpointHosts: []string{endpoint.Hostname()}, AllowInsecureEndpoint: true})
	if err != nil {
		t.Fatalf("new soniox adapter: %v", err)
	}
	config, plans := newServerConfigWithAdapter(t, adapter, 0, 0, 0, 0)
	engine, err := runtimepkg.New(runtimepkg.Config{
		Adapters:         []runtimepkg.Adapter{adapter},
		Verifier:         runtimepkg.PlanVerifierFunc(func(context.Context, protocol.SessionPlan) error { return nil }),
		LocalCredentials: map[string]runtimepkg.LocalCredential{"soniox": {Kind: protocol.CredentialBearer, Value: "customer-soniox-key"}},
		Now:              func() time.Time { return gatewayNow },
	})
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	config.Engine = engine
	plans.plan.Execution.ProviderRoute = route
	plans.plan.Route.Provider = "soniox"
	plans.plan.Route.Model = "stt-rt-v6"
	plans.plan.Route.Endpoint = "ws" + strings.TrimPrefix(sonioxURL, "http") + "/transcribe-websocket"
	server, err := gateway.New(config)
	if err != nil {
		t.Fatalf("new gateway: %v", err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)
	return httpServer
}

func agentTextSessionBody() map[string]any {
	return map[string]any{
		"kind":      "stt",
		"execution": map[string]string{"provider_route": "provider_direct", "credential_source": "byok", "relay_policy": "forbidden"},
		"request":   map[string]any{"provider": "soniox", "model": "stt-rt-v6", "stt": map[string]any{"agent_text": true}},
		"media":     map[string]any{"encoding": "pcm_s16le", "sample_rate_hz": 16000, "channels": 1},
	}
}

// The whole local path: a create that asks for agent text opens Soniox with
// the input on, and text.append / text.commit on the stream reach Soniox as
// agent_text frames in order with the caller's audio.
func TestGatewayCarriesAgentTextToSoniox(t *testing.T) {
	t.Parallel()
	sonioxServer, starts, frames := fakeSoniox(t)
	httpServer := sonioxGateway(t, sonioxServer.URL, protocol.RouteProviderDirect)

	response := postJSON(t, httpServer.URL+"/v1/sessions", agentTextSessionBody(), "local-token", "agent-text-1")
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("create status = %d: %s", response.StatusCode, body)
	}
	var created struct {
		StreamURL string `json:"stream_url"`
	}
	if err := json.NewDecoder(response.Body).Decode(&created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	select {
	case start := <-starts:
		if start["enable_agent_text_input"] != true || start["model"] != "stt-rt-v6" {
			t.Fatalf("start frame = %v", start)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("soniox never received a start frame")
	}

	headers := make(http.Header)
	headers.Set("Authorization", "Bearer local-token")
	wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + created.StreamURL
	connection, _, err := websocket.Dial(context.Background(), wsURL, &websocket.DialOptions{HTTPHeader: headers, Subprotocols: []string{gateway.WebSocketSubprotocol}})
	if err != nil {
		t.Fatalf("dial stream: %v", err)
	}
	defer connection.Close(websocket.StatusNormalClosure, "")
	expectEvent(t, connection, protocol.EventSessionReady)

	ctx := context.Background()
	if err := connection.Write(ctx, websocket.MessageBinary, []byte{1, 2}); err != nil {
		t.Fatalf("write audio: %v", err)
	}
	if err := writeCommand(connection, "text.append", map[string]string{"text": "Your table is at seven. "}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := writeCommand(connection, "text.commit", nil); err != nil {
		t.Fatalf("commit: %v", err)
	}
	// A second end of turn with nothing open is answered with nothing.
	if err := writeCommand(connection, "text.commit", nil); err != nil {
		t.Fatalf("second commit: %v", err)
	}
	if err := connection.Write(ctx, websocket.MessageBinary, []byte{3, 4}); err != nil {
		t.Fatalf("write audio: %v", err)
	}
	if err := writeCommand(connection, "session.close", nil); err != nil {
		t.Fatalf("close: %v", err)
	}

	want := []sonioxWireFrame{
		{kind: websocket.MessageBinary, payload: "\x01\x02"},
		{kind: websocket.MessageText, payload: `{"type":"agent_text","text":"Your table is at seven. "}`},
		{kind: websocket.MessageText, payload: `{"type":"agent_text","text":"","end_of_segment":true}`},
		{kind: websocket.MessageBinary, payload: "\x03\x04"},
		{kind: websocket.MessageText, payload: `{"type":"finalize"}`},
		{kind: websocket.MessageText, payload: ""},
	}
	for index, expected := range want {
		select {
		case got := <-frames:
			if got != expected {
				t.Fatalf("frame %d = %v %q, want %v %q", index, got.kind, got.payload, expected.kind, expected.payload)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for frame %d (%q)", index, expected.payload)
		}
	}
	expectEvent(t, connection, protocol.EventUsageObserved)
	expectEvent(t, connection, protocol.EventSessionClosed)
}

// Agent text on a session that did not ask for it fails that stream: the
// gateway answers an unsupported command by ending the attachment, so a
// client sends it only on sessions it opened with agent_text.
func TestGatewayRefusesAgentTextOnAPlainSttSession(t *testing.T) {
	t.Parallel()
	sonioxServer, _, _ := fakeSoniox(t)
	httpServer := sonioxGateway(t, sonioxServer.URL, protocol.RouteProviderDirect)

	body := agentTextSessionBody()
	body["request"] = map[string]any{"provider": "soniox", "model": "stt-rt-v6"}
	response := postJSON(t, httpServer.URL+"/v1/sessions", body, "local-token", "agent-text-plain")
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		payload, _ := io.ReadAll(response.Body)
		t.Fatalf("create status = %d: %s", response.StatusCode, payload)
	}
	var created struct {
		StreamURL string `json:"stream_url"`
	}
	if err := json.NewDecoder(response.Body).Decode(&created); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer local-token")
	wsURL := "ws" + strings.TrimPrefix(httpServer.URL, "http") + created.StreamURL
	connection, _, err := websocket.Dial(context.Background(), wsURL, &websocket.DialOptions{HTTPHeader: headers, Subprotocols: []string{gateway.WebSocketSubprotocol}})
	if err != nil {
		t.Fatalf("dial stream: %v", err)
	}
	defer connection.CloseNow()
	expectEvent(t, connection, protocol.EventSessionReady)
	if err := writeCommand(connection, "text.append", map[string]string{"text": "hello"}); err != nil {
		t.Fatalf("append: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for {
		if _, _, err := connection.Read(ctx); err != nil {
			if ctx.Err() != nil {
				t.Fatal("stream stayed open after an unsupported text.append")
			}
			return
		}
	}
}

// A relay-routed plan is refused at create with the option named, before
// any provider socket opens.
func TestGatewayRefusesAgentTextOnARelayPlan(t *testing.T) {
	t.Parallel()
	sonioxServer, starts, _ := fakeSoniox(t)
	httpServer := sonioxGateway(t, sonioxServer.URL, protocol.RouteSpekoRelay)

	response := postJSON(t, httpServer.URL+"/v1/sessions", agentTextSessionBody(), "local-token", "agent-text-relay")
	defer response.Body.Close()
	payload, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusUnprocessableEntity || !strings.Contains(string(payload), "stt_option_unsupported") || !strings.Contains(string(payload), "agent_text") {
		t.Fatalf("create status = %d: %s", response.StatusCode, payload)
	}
	select {
	case start := <-starts:
		t.Fatalf("soniox opened for a refused plan: %v", start)
	case <-time.After(100 * time.Millisecond):
	}
}
