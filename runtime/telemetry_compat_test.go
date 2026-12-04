package runtime_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

type scriptedTelemetryResponse struct {
	status int
	code   string
}

func exportTelemetryToScriptedReceiver(t *testing.T, path, token string, events []runtimepkg.TelemetryEvent, replies ...scriptedTelemetryResponse) ([]string, runtimepkg.TelemetryExporterStats) {
	t.Helper()
	var mu sync.Mutex
	var bodies []string
	replied := make(chan struct{})
	receiver := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != path {
			t.Errorf("telemetry path = %q, want %q", request.URL.Path, path)
		}
		wantAuth := ""
		if token != "" {
			wantAuth = "Bearer " + token
		}
		if request.Header.Get("Authorization") != wantAuth {
			t.Error("unexpected authorization on telemetry request")
		}
		body, err := io.ReadAll(request.Body)
		if err != nil {
			t.Errorf("read telemetry request: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		bodies = append(bodies, string(body))
		attempt := len(bodies)
		if attempt > len(replies) {
			t.Error("telemetry made more attempts than configured")
			writer.WriteHeader(http.StatusInternalServerError)
			return
		}
		reply := replies[attempt-1]
		writer.WriteHeader(reply.status)
		if reply.code != "" {
			fmt.Fprintf(writer, `{"error":{"code":%q}}`, reply.code)
		}
		if attempt == len(replies) {
			close(replied)
		}
	}))
	defer receiver.Close()
	exporter, err := runtimepkg.NewTelemetryExporter(runtimepkg.TelemetryExporterConfig{
		MaxAttempts: len(replies), MaxBatchEvents: len(events), RetryBackoff: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, event := range events {
		event.Destination = protocol.Telemetry{Endpoint: receiver.URL + path, Token: token}
		if !exporter.TryRecord(event) {
			t.Fatalf("failed to enqueue %s", event.Name)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	select {
	case <-replied:
	case <-ctx.Done():
		cleanup, stop := context.WithTimeout(context.Background(), time.Second)
		defer stop()
		_ = exporter.Close(cleanup)
		t.Fatal("receiver did not get all scripted attempts")
	}
	if err := exporter.Close(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	return append([]string(nil), bodies...), exporter.Stats()
}

func telemetryWireEvents(t *testing.T, body string) []protocol.Event {
	t.Helper()
	var batch struct {
		Events []protocol.Event `json:"events"`
	}
	if err := json.Unmarshal([]byte(body), &batch); err != nil {
		t.Fatal(err)
	}
	return batch.Events
}

func TestAnonymousRuntimeTelemetrySupportsLegacyReceiver(t *testing.T) {
	t.Parallel()
	observation := telemetryTestEvent("usage.observed", "caller-attempt", "", "",
		json.RawMessage(`{"provider_request_id":"provider-private","audio_processed_ms":42}`))
	closed := telemetryTestEvent("session.closed", "caller-attempt", "", "", nil)
	failed := telemetryTestEvent("session.failed", "caller-attempt", "", "",
		json.RawMessage(`{"code":"provider_unavailable","retryable":false,"terminal":true,"source":"provider"}`))
	bodies, stats := exportTelemetryToScriptedReceiver(t, "/v1/anonymous-runtime-events", "",
		[]runtimepkg.TelemetryEvent{observation, observation, closed, failed},
		scriptedTelemetryResponse{http.StatusBadRequest, "invalid_anonymous_runtime_events"},
		scriptedTelemetryResponse{http.StatusServiceUnavailable, ""},
		scriptedTelemetryResponse{http.StatusAccepted, ""})
	if len(bodies) != 3 || bodies[1] != bodies[2] {
		t.Fatalf("legacy runtime delivery changed on retry, attempts=%d", len(bodies))
	}
	for _, body := range bodies {
		if strings.Contains(body, "provider-private") || strings.Contains(body, "caller-attempt") || strings.Contains(body, "sess-1") {
			t.Fatal("runtime telemetry revealed an original identifier")
		}
	}
	primary := telemetryWireEvents(t, bodies[0])
	legacy := telemetryWireEvents(t, bodies[1])
	if len(primary) != 4 || len(legacy) != 4 {
		t.Fatalf("runtime event counts = %d, %d", len(primary), len(legacy))
	}
	if string(primary[0].Data) != `{"audio_processed_ms":42}` || string(legacy[0].Data) != `{"provider_request_id":"redacted"}` {
		t.Fatal("old and new receiver observation payloads do not match their contracts")
	}
	if legacy[0].EventID == legacy[1].EventID {
		t.Fatal("legacy runtime form collapsed repeated observations")
	}
	for i, event := range legacy {
		if event.SessionID != primary[i].SessionID || event.AttemptID != primary[i].AttemptID {
			t.Fatal("schema retry changed the anonymous session or attempt")
		}
	}
	prefix := "tel_" + legacy[0].AttemptID
	if !regexp.MustCompile("^"+prefix+`_usage\.observed_[0-9a-f]{16}$`).MatchString(legacy[0].EventID) ||
		legacy[2].EventID != prefix+"_session.closed" || legacy[3].Type != protocol.EventError ||
		!regexp.MustCompile("^"+prefix+`_session\.failed_[0-9a-f]{16}$`).MatchString(legacy[3].EventID) {
		t.Fatal("legacy runtime IDs do not match the receiver's occurrence rules")
	}
	if stats.Exported != 4 || stats.Retried != 2 || stats.Dropped != 0 || stats.FailedBatches != 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestAnonymousTurnTelemetrySupportsLegacyReceiver(t *testing.T) {
	t.Parallel()
	const conversation = "conv_0123456789abcdef0123456789abcdef"
	var events []runtimepkg.TelemetryEvent
	for i, marker := range []struct {
		name, turn, data string
	}{
		{"conversation.started", "", `{"seq":1,"mono_ms":0}`},
		{"leg.attached", "turn_000001", `{"seq":2,"mono_ms":1,"kind":"tts"}`},
		{"leg.attached", "turn_000001", `{"seq":3,"mono_ms":2,"kind":"llm"}`},
		{"leg.attached", "turn_000001", `{"seq":4,"mono_ms":3,"kind":"evaluation"}`},
		{"turn.completed", "turn_000001", `{"seq":5,"mono_ms":4}`},
	} {
		event := telemetryTestEvent(marker.name, marker.turn, "", "", json.RawMessage(marker.data))
		event.SessionID = conversation
		event.EventID = fmt.Sprintf("tev_%s_%d", conversation, i+1)
		events = append(events, event)
	}
	bodies, stats := exportTelemetryToScriptedReceiver(t, "/v1/anonymous-turn-events", "", events,
		scriptedTelemetryResponse{http.StatusBadRequest, "invalid_anonymous_turn_events"},
		scriptedTelemetryResponse{http.StatusAccepted, ""})
	if len(bodies) != 2 {
		t.Fatalf("turn delivery attempts = %d", len(bodies))
	}
	primary := telemetryWireEvents(t, bodies[0])
	legacy := telemetryWireEvents(t, bodies[1])
	if len(primary) != 5 || len(legacy) != 4 {
		t.Fatalf("turn event counts = %d, %d", len(primary), len(legacy))
	}
	want := []string{
		`{"integration":"redacted","integration_version":"redacted","mono_ms":0,"seq":1}`,
		`{"attempt_id":"redacted","kind":"tts","mono_ms":1,"seq":2,"session_id":"redacted"}`,
		`{"kind":"llm","mono_ms":2,"request_id":"redacted","seq":3}`,
		`{"seq":5,"mono_ms":4}`,
	}
	for i, event := range legacy {
		if string(event.Data) != want[i] {
			t.Fatalf("legacy marker %d data = %s", i, event.Data)
		}
	}
	if legacy[0].EventID != primary[0].EventID || legacy[3].EventID != primary[4].EventID {
		t.Fatal("schema retry changed turn event IDs")
	}
	if stats.Exported != 4 || stats.Retried != 1 || stats.Dropped != 1 || stats.FailedBatches != 0 {
		t.Fatalf("stats = %+v", stats)
	}
}

func TestTelemetrySchemaRetryRequiresAnonymousRouteAndMatchingError(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, path, token, code string
	}{
		{"authenticated", "/v1/anonymous-runtime-events", "fixture-token", "invalid_anonymous_runtime_events"},
		{"other route", "/events", "", "invalid_anonymous_runtime_events"},
		{"other schema", "/v1/anonymous-runtime-events", "", "invalid_anonymous_turn_events"},
	} {
		t.Run(test.name, func(t *testing.T) {
			event := telemetryTestEvent("session.opened", "fixture-attempt", "", "", json.RawMessage(`{"provider_open_ms":12}`))
			bodies, _ := exportTelemetryToScriptedReceiver(t, test.path, test.token, []runtimepkg.TelemetryEvent{event},
				scriptedTelemetryResponse{http.StatusBadRequest, test.code}, scriptedTelemetryResponse{http.StatusAccepted, ""})
			if len(bodies) != 2 || bodies[0] != bodies[1] {
				t.Fatal("ordinary retry must keep the original body")
			}
		})
	}
}

func TestAnonymousTelemetryKeepsFormatAfterAnAmbiguousAttempt(t *testing.T) {
	t.Parallel()
	event := telemetryTestEvent("session.opened", "fixture-attempt", "", "", json.RawMessage(`{"provider_open_ms":12}`))
	bodies, _ := exportTelemetryToScriptedReceiver(t, "/v1/anonymous-runtime-events", "", []runtimepkg.TelemetryEvent{event},
		scriptedTelemetryResponse{http.StatusServiceUnavailable, ""},
		scriptedTelemetryResponse{http.StatusBadRequest, "invalid_anonymous_runtime_events"},
		scriptedTelemetryResponse{http.StatusAccepted, ""})
	if len(bodies) != 3 || bodies[0] != bodies[1] || bodies[0] != bodies[2] {
		t.Fatal("retries after an ambiguous delivery must keep the original body")
	}
}
