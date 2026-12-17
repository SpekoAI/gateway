package openailive

import (
	"context"
	"encoding/json"
	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
	"testing"
)

func TestNativeLiveBillingPresenceAndPendingBackend(t *testing.T) {
	for _, tc := range []struct {
		raw      string
		complete bool
		quantity int64
	}{
		{`{"type":"session.closed","usage":{"seconds":0}}`, true, 0},
		{`{"type":"session.closed","usage":{"seconds":1.234}}`, true, 1234},
		{`{"type":"session.closed","usage":{}}`, false, 0},
		{`{"type":"session.usage.updated","usage":{"seconds":1.234}}`, false, 1234},
		// A backend response's first terminal event completes its operation.
		{`{"type":"response.event","event":{"type":"response.completed","response":{"id":"r1","model":"gpt-5.6-luna","usage":{"input_tokens":1,"output_tokens":1}}}}`, true, 0},
	} {
		s := &liveStream{ctx: context.Background(), billingModel: "gpt-live-1", events: make(chan runtimepkg.ProviderEvent, 8), closedEvent: make(chan struct{}), usage: Usage{Backend: map[string]BackendUsage{}}}
		var event serverEvent
		if err := json.Unmarshal([]byte(tc.raw), &event); err != nil {
			t.Fatal(err)
		}
		s.handle(event, []byte(tc.raw))
		forwarded := <-s.events
		if forwarded.Billing == nil || forwarded.Billing.Complete != tc.complete || forwarded.Billing.Quantities["duration_seconds"] != tc.quantity {
			t.Fatalf("%s: %+v", tc.raw, forwarded.Billing)
		}
		var envelope struct {
			Payload json.RawMessage `json:"payload"`
		}
		if err := json.Unmarshal(forwarded.Data, &envelope); err != nil || string(envelope.Payload) != tc.raw {
			t.Fatalf("native event changed: %s %v", forwarded.Data, err)
		}
	}
}

func TestBackendModelCanArriveAfterResponseIdentity(t *testing.T) {
	s := &liveStream{ctx: context.Background(), billingModel: "gpt-live-1", events: make(chan runtimepkg.ProviderEvent, 16), usage: Usage{Backend: map[string]BackendUsage{}}}
	var previous protocol.BillingObservation
	for _, raw := range []string{
		`{"type":"response.event","event":{"type":"response.created","response":{"id":"r1"}}}`,
		`{"type":"response.event","event":{"type":"response.completed","response":{"id":"r1","model":"gpt-5.6-luna"}}}`,
		`{"type":"response.event","event":{"type":"response.output_item.done","response_id":"r1"}}`,
	} {
		var event serverEvent
		if err := json.Unmarshal([]byte(raw), &event); err != nil {
			t.Fatal(err)
		}
		s.handle(event, []byte(raw))
		observed := (<-s.events).Billing
		if observed == nil {
			t.Fatal("lost pending operation")
		}
		merged, err := protocol.MergeBillingObservation(previous, *observed)
		if err != nil {
			t.Fatal(err)
		}
		previous = merged
	}
	if previous.Model != "gpt-5.6-luna" || previous.Complete {
		t.Fatalf("%+v", previous)
	}
}

func handleRaw(t *testing.T, s *liveStream, raw string) runtimepkg.ProviderEvent {
	t.Helper()
	var event serverEvent
	if err := json.Unmarshal([]byte(raw), &event); err != nil {
		t.Fatal(err)
	}
	s.handle(event, []byte(raw))
	return <-s.events
}

func TestCompletedBackendResponseCarriesTheLLMTokenSplit(t *testing.T) {
	s := &liveStream{ctx: context.Background(), billingModel: "resia-fullplex-1", events: make(chan runtimepkg.ProviderEvent, 16), usage: Usage{Backend: map[string]BackendUsage{}}}
	handleRaw(t, s, `{"type":"response.event","event":{"type":"response.output_item.done","item":{"type":"web_search_call"},"response":{"id":"r1"}}}`)
	completed := handleRaw(t, s, `{"type":"response.event","event":{"type":"response.completed","response":{"id":"r1","model":"gpt-5.6-luna","usage":{"input_tokens":120,"input_tokens_details":{"cached_tokens":20},"output_tokens":50,"output_tokens_details":{"reasoning_tokens":30}}}}}`)
	observed := completed.Billing
	if observed == nil || !observed.Complete || observed.Model != "gpt-5.6-luna" || observed.Mode != "backend" || observed.OperationID != "backend/r1" {
		t.Fatalf("observation = %+v", observed)
	}
	want := map[string]int64{"input_tokens": 100_000, "cached_input_tokens": 20_000, "output_tokens": 20_000, "reasoning_tokens": 30_000, "web_search_calls": 1000}
	for unit, quantity := range want {
		if observed.Quantities[unit] != quantity {
			t.Fatalf("%s = %d, want %d (%+v)", unit, observed.Quantities[unit], quantity, observed.Quantities)
		}
	}
	if err := observed.Validate(); err != nil {
		t.Fatalf("complete observation invalid: %v", err)
	}
	if usage := <-s.events; usage.Type != protocol.EventUsageObserved {
		t.Fatalf("usage.observed must follow the provider event, got %s", usage.Type)
	}
	replay := handleRaw(t, s, `{"type":"response.event","event":{"type":"response.completed","response":{"id":"r1","model":"gpt-5.6-luna","usage":{"input_tokens":120,"output_tokens":50}}}}`)
	if replay.Billing == nil || replay.Billing.Complete {
		t.Fatalf("a replayed completion must not complete the operation again: %+v", replay.Billing)
	}
	if total := s.Usage().BackendTotals(); total.InputTokens != 120 || total.OutputTokens != 50 || total.ToolCalls != 1 {
		t.Fatalf("totals = %+v", total)
	}
}

func TestFailedBackendResponseWithoutUsageCompletesAtZero(t *testing.T) {
	s := &liveStream{ctx: context.Background(), billingModel: "resia-fullplex-1", events: make(chan runtimepkg.ProviderEvent, 16), usage: Usage{Backend: map[string]BackendUsage{}}}
	handleRaw(t, s, `{"type":"response.event","event":{"type":"response.created","response":{"id":"r2","model":"gpt-5.6-luna"}}}`)
	failed := handleRaw(t, s, `{"type":"response.event","event":{"type":"response.failed","response":{"id":"r2"}}}`)
	if failed.Billing == nil || !failed.Billing.Complete || failed.Billing.Model != "gpt-5.6-luna" || failed.Billing.Quantities["input_tokens"] != 0 || len(failed.Billing.Quantities) != 5 {
		t.Fatalf("failed response observation = %+v", failed.Billing)
	}
}

func TestBackendResponseWithoutAModelStaysPending(t *testing.T) {
	s := &liveStream{ctx: context.Background(), billingModel: "resia-fullplex-1", events: make(chan runtimepkg.ProviderEvent, 16), usage: Usage{Backend: map[string]BackendUsage{}}}
	observed := handleRaw(t, s, `{"type":"response.event","event":{"type":"response.completed","response":{"id":"r3","usage":{"input_tokens":1,"output_tokens":1}}}}`).Billing
	if observed == nil || observed.Complete {
		t.Fatalf("a response with no model must stay pending: %+v", observed)
	}
}
