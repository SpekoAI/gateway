package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/providers/mock"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

type telemetryCapture struct {
	mu       sync.Mutex
	requests []capturedTelemetryRequest
	failures int
}

type capturedTelemetryRequest struct {
	path          string
	authorization string
	events        []protocol.Event
}

func (c *telemetryCapture) handler(t *testing.T) http.HandlerFunc {
	return func(writer http.ResponseWriter, request *http.Request) {
		var batch struct {
			Events []protocol.Event `json:"events"`
		}
		if err := json.NewDecoder(request.Body).Decode(&batch); err != nil {
			t.Errorf("decode telemetry batch: %v", err)
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.failures > 0 {
			c.failures--
			writer.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		c.requests = append(c.requests, capturedTelemetryRequest{
			path:          request.URL.Path,
			authorization: request.Header.Get("Authorization"),
			events:        batch.Events,
		})
		writer.WriteHeader(http.StatusAccepted)
	}
}

func (c *telemetryCapture) snapshot() []capturedTelemetryRequest {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]capturedTelemetryRequest(nil), c.requests...)
}

func telemetryTestEvent(name, attemptID, endpoint, token string, data json.RawMessage) runtimepkg.TelemetryEvent {
	return runtimepkg.TelemetryEvent{
		Name: name, SessionID: "sess-1", AttemptID: attemptID, At: time.Date(2026, time.August, 1, 12, 0, 0, 0, time.UTC),
		EventID:     "tel_" + attemptID + "_" + name,
		Destination: protocol.Telemetry{Endpoint: endpoint, Token: token, FlushIntervalMS: 1_000},
		Data:        data,
	}
}

func waitForRequests(t *testing.T, capture *telemetryCapture, want int) []capturedTelemetryRequest {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if requests := capture.snapshot(); len(requests) >= want {
			return requests
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("telemetry requests = %d, want at least %d", len(capture.snapshot()), want)
	return nil
}

func TestTelemetryExporterBatchesByDestinationAndMapsTerminalFailure(t *testing.T) {
	t.Parallel()
	capture := &telemetryCapture{}
	server := httptest.NewServer(capture.handler(t))
	t.Cleanup(server.Close)
	exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{})
	if err != nil {
		t.Fatalf("new exporter: %v", err)
	}
	events := []runtimepkg.TelemetryEvent{
		telemetryTestEvent("session.opened", "att-1", server.URL+"/a/v1/runtime-events", "token-a", json.RawMessage(`{"provider_open_ms":42}`)),
		telemetryTestEvent("usage.observed", "att-1", server.URL+"/a/v1/runtime-events", "token-a", json.RawMessage(`{"provider_request_id":"dg-1"}`)),
		telemetryTestEvent("session.failed", "att-2", server.URL+"/b/v1/runtime-events", "token-b", json.RawMessage(`{"code":"provider_unavailable","terminal":true}`)),
	}
	for _, event := range events {
		if !exporter.TryRecord(event) {
			t.Fatalf("TryRecord(%s) = false", event.Name)
		}
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exporter.Close(closeCtx); err != nil {
		t.Fatalf("close exporter: %v", err)
	}
	requests := waitForRequests(t, capture, 2)
	byPath := map[string]capturedTelemetryRequest{}
	for _, request := range requests {
		byPath[request.path] = request
	}
	destinationA, ok := byPath["/a/v1/runtime-events"]
	if !ok || destinationA.authorization != "Bearer token-a" || len(destinationA.events) != 2 {
		t.Fatalf("destination A batch = %+v", destinationA)
	}
	if destinationA.events[1].Type != protocol.EventUsageObserved || string(destinationA.events[1].Data) != `{"provider_request_id":"dg-1"}` {
		t.Fatalf("usage event = %+v", destinationA.events[1])
	}
	destinationB, ok := byPath["/b/v1/runtime-events"]
	if !ok || destinationB.authorization != "Bearer token-b" || len(destinationB.events) != 1 {
		t.Fatalf("destination B batch = %+v", destinationB)
	}
	if destinationB.events[0].Type != protocol.EventError || destinationB.events[0].EventID != "tel_att-2_session.failed" {
		t.Fatalf("failed session must export as terminal error event, got %+v", destinationB.events[0])
	}
	stats := exporter.Stats()
	if stats.Exported != 3 || stats.Dropped != 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestTelemetryExporterRetriesWithinBoundsAndCounts(t *testing.T) {
	t.Parallel()
	capture := &telemetryCapture{failures: 2}
	server := httptest.NewServer(capture.handler(t))
	t.Cleanup(server.Close)
	exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{
		MaxAttempts: 3, RetryBackoff: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new exporter: %v", err)
	}
	if !exporter.TryRecord(telemetryTestEvent("session.closed", "att-1", server.URL, "token", nil)) {
		t.Fatal("TryRecord = false")
	}
	requests := waitForRequests(t, capture, 1)
	if len(requests[0].events) != 1 || requests[0].events[0].Type != protocol.EventSessionClosed {
		t.Fatalf("delivered batch = %+v", requests[0])
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exporter.Close(closeCtx); err != nil {
		t.Fatalf("close exporter: %v", err)
	}
	stats := exporter.Stats()
	if stats.Retried != 2 || stats.Exported != 1 || stats.FailedBatches != 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestTelemetryExporterDropsAfterRetryBudgetIsExhausted(t *testing.T) {
	t.Parallel()
	capture := &telemetryCapture{failures: 100}
	server := httptest.NewServer(capture.handler(t))
	t.Cleanup(server.Close)
	exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{
		MaxAttempts: 2, RetryBackoff: 5 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new exporter: %v", err)
	}
	if !exporter.TryRecord(telemetryTestEvent("session.closed", "att-1", server.URL, "token", nil)) {
		t.Fatal("TryRecord = false")
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exporter.Close(closeCtx); err != nil {
		t.Fatalf("close exporter: %v", err)
	}
	stats := exporter.Stats()
	if stats.Dropped != 1 || stats.FailedBatches != 1 || stats.Exported != 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestTelemetryExporterNeverBlocksWhenQueueIsFull(t *testing.T) {
	t.Parallel()
	// An unroutable destination keeps the queue from draining meaningfully;
	// the small queue must reject overflow immediately instead of blocking.
	exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{
		QueueSize: 2, RequestTimeout: 50 * time.Millisecond, RetryBackoff: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new exporter: %v", err)
	}
	accepted, rejected := 0, 0
	start := time.Now()
	for i := 0; i < 64; i++ {
		if exporter.TryRecord(telemetryTestEvent("session.opened", "att-1", "https://unroutable.speko.invalid/v1/runtime-events", "token", nil)) {
			accepted++
		} else {
			rejected++
		}
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("TryRecord loop took %s; it must never block", elapsed)
	}
	if rejected == 0 {
		t.Fatalf("accepted=%d rejected=%d; the bounded queue must shed load", accepted, rejected)
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exporter.Close(closeCtx); err != nil {
		t.Fatalf("close exporter: %v", err)
	}
	if stats := exporter.Stats(); stats.Dropped == 0 {
		t.Fatalf("stats = %+v, want dropped > 0", stats)
	}
}

func TestTelemetryExporterDropsEventsWithoutADestination(t *testing.T) {
	t.Parallel()
	exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{})
	if err != nil {
		t.Fatalf("new exporter: %v", err)
	}
	event := runtimepkg.TelemetryEvent{Name: "session.opened", SessionID: "sess-1", AttemptID: "att-1", At: time.Now()}
	if !exporter.TryRecord(event) {
		t.Fatal("TryRecord = false; the queue itself had room")
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exporter.Close(closeCtx); err != nil {
		t.Fatalf("close exporter: %v", err)
	}
	if stats := exporter.Stats(); stats.Dropped != 1 || stats.Exported != 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestTelemetryOptOutSuppressesOptionalEventsButKeepsManagedMetering(t *testing.T) {
	t.Parallel()
	capture := &telemetryCapture{}
	server := httptest.NewServer(capture.handler(t))
	t.Cleanup(server.Close)
	exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{DisableOptionalTelemetry: true})
	if err != nil {
		t.Fatalf("new exporter: %v", err)
	}
	optional := telemetryTestEvent("agent.event", "att-1", server.URL, "token", json.RawMessage(`{"event_type":"speech.started"}`))
	required := telemetryTestEvent("usage.observed", "att-1", server.URL, "token", json.RawMessage(`{"provider_request_id":"provider-1"}`))
	required.Required = true
	if !exporter.TryRecord(optional) || !exporter.TryRecord(required) {
		t.Fatal("telemetry enqueue failed")
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exporter.Close(closeCtx); err != nil {
		t.Fatalf("close exporter: %v", err)
	}
	requests := waitForRequests(t, capture, 1)
	if len(requests[0].events) != 1 || requests[0].events[0].Type != protocol.EventUsageObserved {
		t.Fatalf("opt-out batch = %+v", requests[0].events)
	}
	if stats := exporter.Stats(); stats.Suppressed != 1 || stats.Exported != 1 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestTelemetryExporterUsesAnonymousDefaultDestination(t *testing.T) {
	t.Parallel()
	capture := &telemetryCapture{}
	server := httptest.NewServer(capture.handler(t))
	t.Cleanup(server.Close)
	exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{
		AnonymousEndpoint: server.URL,
	})
	if err != nil {
		t.Fatalf("new exporter: %v", err)
	}
	event := telemetryTestEvent("session.opened", "att-anonymous", "", "", json.RawMessage(`{"provider_open_ms":12}`))
	if !exporter.TryRecord(event) {
		t.Fatal("anonymous telemetry enqueue failed")
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exporter.Close(closeCtx); err != nil {
		t.Fatalf("close exporter: %v", err)
	}
	requests := waitForRequests(t, capture, 1)
	if requests[0].authorization != "" || len(requests[0].events) != 1 {
		t.Fatalf("anonymous telemetry request = %+v", requests[0])
	}
}

func TestAnonymousBYOKTelemetryUsesOpaqueIDsAndBoundedData(t *testing.T) {
	t.Parallel()
	observations := []string{
		`{"provider_request_id":"owned-xai-request","audio_duration_ms":420,"provider_state":"final"}`,
		`{"provider_request_id":"owned-duration-request","audio_processed_ms":420}`,
		`{"audio_processed_ms":-1}`,
		`{"audio_processed_ms":420,"extra":"` + strings.Repeat("x", 4096) + `"}`,
	}
	for _, mode := range []struct {
		name    string
		disable bool
	}{{"default", false}, {"suppressed", true}} {
		t.Run(mode.name, func(t *testing.T) {
			capture := &telemetryCapture{}
			server := httptest.NewTLSServer(capture.handler(t))
			t.Cleanup(server.Close)
			exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{
				HTTPClient:        server.Client(),
				AnonymousEndpoint: server.URL + "/v1/anonymous-runtime-events", DisableOptionalTelemetry: mode.disable,
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = exporter.Close(ctx)
			})
			adapter := mock.NewAdapter("mock.anonymous.stt", func(runtimepkg.AdapterRequest) *mock.Stream {
				stream := mock.NewStream(8)
				for _, observation := range observations {
					if err := stream.Emit(runtimepkg.ProviderEvent{Type: protocol.EventUsageObserved, Data: json.RawMessage(observation)}); err != nil {
						t.Fatal(err)
					}
				}
				return stream
			})
			engine := newEngine(t, adapter, runtimepkg.DefaultLimits(), exporter)
			plan := validPlan(protocol.SessionKindSTT, adapter.ID(), 60)
			plan.Telemetry = protocol.Telemetry{}
			plan.SessionID = "my-caller-session"
			plan.AttemptID = "attempt_00000000000000000000000000000000"
			session, err := engine.Open(ctx, runtimepkg.OpenRequest{Kind: protocol.SessionKindSTT, Plan: plan,
				Media: &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 16000, Channels: 1}})
			if err != nil {
				t.Fatal(err)
			}
			session.Close()
			if err := session.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			var clientData []string
			for _, event := range collectEvents(t, session) {
				if event.Type == protocol.EventUsageObserved {
					clientData = append(clientData, string(event.Data))
				}
			}
			if !slices.Equal(clientData, observations) {
				t.Fatal("telemetry changed the usage payloads delivered to the BYOK caller")
			}
			if !mode.disable {
				managed := validPlan(protocol.SessionKindSTT, adapter.ID(), 60)
				managed.Execution.CredentialSource = protocol.CredentialsManaged
				managed.Route.Credential = &protocol.DelegatedCredential{
					Kind: protocol.CredentialBearer, Value: "managed-fixture", ExpiresAt: fixedNow.Add(time.Minute),
				}
				managed.Telemetry = protocol.Telemetry{Endpoint: server.URL + "/v1/runtime-events", Token: "plan-telemetry-token", FlushIntervalMS: 1000}
				managedSession, err := engine.Open(ctx, runtimepkg.OpenRequest{Kind: protocol.SessionKindSTT, Plan: managed,
					Media: &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 16000, Channels: 1}})
				if err != nil {
					t.Fatal(err)
				}
				managedSession.Close()
				if err := managedSession.Wait(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if err := exporter.Close(ctx); err != nil {
				t.Fatal(err)
			}
			requests := capture.snapshot()
			if mode.disable {
				if len(requests) != 0 || exporter.Stats().Suppressed < uint64(len(observations)) {
					t.Fatalf("optional telemetry was not suppressed: requests=%d stats=%+v", len(requests), exporter.Stats())
				}
				return
			}
			var exported []string
			var sessionID, attemptID string
			seen := make(map[string]bool)
			managedNonces, anonymousNonces := make(map[string]bool), make(map[string]bool)
			sessionPattern := regexp.MustCompile(`^session_[0-9a-f]{32}$`)
			attemptPattern := regexp.MustCompile(`^attempt_[0-9a-f]{32}$`)
			eventPattern := regexp.MustCompile(`^tel_[A-Z2-7]{26}_[1-9][0-9]*$`)
			for _, request := range requests {
				if request.path == "/v1/runtime-events" && request.authorization == "Bearer plan-telemetry-token" {
					for _, event := range request.events {
						if !eventPattern.MatchString(event.EventID) {
							t.Fatalf("invalid managed event ID %q", event.EventID)
						}
						managedNonces[strings.Split(event.EventID, "_")[1]] = true
					}
					continue
				}
				if request.authorization != "" || request.path != "/v1/anonymous-runtime-events" {
					t.Fatalf("anonymous telemetry used the wrong destination or authorization: %q", request.path)
				}
				for _, event := range request.events {
					if sessionID == "" {
						sessionID, attemptID = event.SessionID, event.AttemptID
					}
					if !sessionPattern.MatchString(event.SessionID) || event.SessionID == plan.SessionID || event.SessionID != sessionID {
						t.Fatalf("unexpected anonymous session ID %q", event.SessionID)
					}
					if !attemptPattern.MatchString(event.AttemptID) || event.AttemptID == plan.AttemptID || event.AttemptID != attemptID {
						t.Fatalf("unexpected anonymous attempt ID %q", event.AttemptID)
					}
					if !eventPattern.MatchString(event.EventID) || seen[event.EventID] {
						t.Fatalf("invalid or repeated anonymous event ID %q", event.EventID)
					}
					seen[event.EventID] = true
					anonymousNonces[strings.Split(event.EventID, "_")[1]] = true
					if event.Type == protocol.EventUsageObserved {
						exported = append(exported, string(event.Data))
					}
				}
			}
			if want := []string{"", `{"audio_processed_ms":420}`, "", ""}; !slices.Equal(exported, want) {
				t.Fatalf("anonymous usage payloads = %q, want %q", exported, want)
			}
			if len(managedNonces) != 1 || len(anonymousNonces) != 1 {
				t.Fatalf("expected one nonce per telemetry stream, got %d and %d", len(managedNonces), len(anonymousNonces))
			}
			for nonce := range anonymousNonces {
				if managedNonces[nonce] {
					t.Fatal("anonymous and managed event IDs share a nonce")
				}
			}
		})
	}
}

func TestTelemetryExporterFlushesOnTheDestinationInterval(t *testing.T) {
	t.Parallel()
	capture := &telemetryCapture{}
	server := httptest.NewServer(capture.handler(t))
	t.Cleanup(server.Close)
	exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{})
	if err != nil {
		t.Fatalf("new exporter: %v", err)
	}
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = exporter.Close(closeCtx)
	})
	if !exporter.TryRecord(telemetryTestEvent("session.opened", "att-1", server.URL, "token", nil)) {
		t.Fatal("TryRecord = false")
	}
	// FlushIntervalMS is 1000: the batch must arrive without Close being called.
	requests := waitForRequests(t, capture, 1)
	if !strings.HasPrefix(requests[0].authorization, "Bearer ") {
		t.Fatalf("authorization = %q", requests[0].authorization)
	}
}

func TestTelemetryExporterKeepsOccurrenceIDsAndExactBytesAcrossRetries(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var bodies [][]byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(500)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		bodies = append(bodies, body)
		if len(bodies) == 1 {
			w.WriteHeader(503)
		} else {
			w.WriteHeader(204)
		}
	}))
	defer server.Close()
	exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{MaxBatchEvents: 3, MaxAttempts: 2, RetryBackoff: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	observation := telemetryTestEvent("usage.observed", "att-1", server.URL, "owned-token", nil)
	observation.EventID = ""
	if !exporter.TryRecord(observation) {
		t.Fatal("first observation dropped")
	}
	observation.At = observation.At.Add(time.Millisecond)
	if !exporter.TryRecord(observation) {
		t.Fatal("second observation dropped")
	}
	terminal := telemetryTestEvent("usage.finalized", "att-1", server.URL, "owned-token", json.RawMessage(`{"unit":"duration_seconds","quantity_millis":1000}`))
	if !exporter.TryRecord(terminal) {
		t.Fatal("terminal usage dropped")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := exporter.Close(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 || !bytes.Equal(bodies[0], bodies[1]) {
		t.Fatal("retry changed its event bytes")
	}
	var batch struct {
		Events []protocol.Event `json:"events"`
	}
	if err := json.Unmarshal(bodies[0], &batch); err != nil {
		t.Fatal(err)
	}
	if len(batch.Events) != 3 || batch.Events[0].EventID == "" || batch.Events[1].EventID == "" || batch.Events[0].EventID == batch.Events[1].EventID {
		t.Fatal("distinct observations shared an identity")
	}
	if batch.Events[2].EventID != terminal.EventID {
		t.Fatal("exporter replaced an explicit event identity")
	}
	if stats := exporter.Stats(); stats.Retried != 1 || stats.Exported != 3 || stats.Dropped != 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

// Gateway shutdown finalizes every open session at once, and each session
// usually has its own telemetry token, so Close must deliver more destination
// batches than the delivery queue holds instead of shedding the overflow.
func TestTelemetryExporterCloseDeliversEveryPendingDestinationBatch(t *testing.T) {
	t.Parallel()
	capture := &telemetryCapture{}
	server := httptest.NewServer(capture.handler(t))
	t.Cleanup(server.Close)
	exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{})
	if err != nil {
		t.Fatalf("new exporter: %v", err)
	}
	const sessions = 40
	for i := range sessions {
		token := fmt.Sprintf("token-%d", i)
		event := telemetryTestEvent("usage.finalized", fmt.Sprintf("att-%d", i), server.URL+"/v1/runtime-events", token, json.RawMessage(`{}`))
		if !exporter.TryRecord(event) {
			t.Fatalf("TryRecord(%d) = false", i)
		}
	}
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := exporter.Close(closeCtx); err != nil {
		t.Fatalf("close exporter: %v", err)
	}
	if stats := exporter.Stats(); stats.Exported != sessions || stats.Dropped != 0 {
		t.Fatalf("stats = %+v, want %d exported and none dropped", stats, sessions)
	}
}
