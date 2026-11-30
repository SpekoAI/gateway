package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/gateway"
	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/providers/mock"
	"github.com/coder/websocket"
)

// A session still open when the drain deadline passes must be finalized before
// Drain returns, so its usage.finalized and terminal event reach the
// telemetry sink ahead of process exit. Without that, the process dies with
// the session open and the control plane settles it as opened-but-unreported.
func TestGatewayDrainDeadlineAbortsOpenSessionsAndFinalizesUsage(t *testing.T) {
	t.Parallel()
	sink := &fakeTelemetrySink{}
	config, _ := newServerConfigWithEngineTelemetry(t, mock.NewSTTAdapter("mock.stt.v1"), sink, 0, 0, 0, 0)
	server, err := gateway.New(config)
	if err != nil {
		t.Fatalf("new gateway: %v", err)
	}
	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)

	created := postJSON(t, httpServer.URL+"/v1/sessions", gatewayRequestBody(), "local-token", "drain-open-session")
	defer created.Body.Close()
	if created.StatusCode != http.StatusCreated {
		t.Fatalf("create status = %d", created.StatusCode)
	}
	var response struct {
		StreamURL string `json:"stream_url"`
	}
	if err := json.NewDecoder(created.Body).Decode(&response); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer local-token")
	connection, _, err := websocket.Dial(context.Background(), "ws"+strings.TrimPrefix(httpServer.URL, "http")+response.StreamURL, &websocket.DialOptions{HTTPHeader: headers, Subprotocols: []string{gateway.WebSocketSubprotocol}})
	if err != nil {
		t.Fatalf("dial stream: %v", err)
	}
	defer connection.Close(websocket.StatusNormalClosure, "")
	expectEvent(t, connection, protocol.EventSessionReady)

	deadline, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := server.Drain(deadline); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("drain with an open session = %v, want deadline exceeded", err)
	}
	seen := map[string]bool{}
	for _, event := range sink.recorded() {
		seen[event.Name] = true
	}
	if !seen["usage.finalized"] || !(seen["session.closed"] || seen["session.failed"]) {
		t.Fatalf("aborted session did not finalize usage before Drain returned: %v", seen)
	}

	settled, cancelSettled := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancelSettled()
	if err := server.Drain(settled); err != nil {
		t.Fatalf("aborted session never detached: %v", err)
	}
	if stats := server.Stats(); stats.ActiveSessions != 0 {
		t.Fatalf("active sessions = %d, want 0", stats.ActiveSessions)
	}
}
