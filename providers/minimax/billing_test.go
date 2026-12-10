package minimax

import (
	"context"
	"encoding/json"
	"testing"

	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

func TestBillingUsesReportedCharactersAndExplicitZero(t *testing.T) {
	for _, tc := range []struct {
		body     string
		complete bool
		want     int64
	}{
		{`{"event":"task_continued","trace_id":"chunk-1","is_final":true,"extra_info":{"usage_characters":7}}`, true, 7000},
		{`{"event":"task_continued","trace_id":"chunk-1","is_final":true,"extra_info":{"usage_characters":0}}`, true, 0},
		{`{"event":"task_continued","trace_id":"chunk-1","is_final":true,"extra_info":{"usage_characters":null}}`, false, 0},
		{`{"event":"task_continued","trace_id":"chunk-1","is_final":true}`, false, 0},
		{`{"event":"task_continued","trace_id":"chunk-1","is_final":true,"extra_info":{"usage_characters":-1}}`, false, 0},
	} {
		s := &stream{ctx: context.Background(), events: make(chan runtimepkg.ProviderEvent, 10), model: DefaultModel, billingSequence: 1, billingSubmitted: 1, taskActive: true}
		if err := s.handleMessage([]byte(tc.body)); err != nil {
			t.Fatal(err)
		}
		if err := s.handleMessage([]byte(`{"event":"task_finished"}`)); err != nil {
			t.Fatal(err)
		}
		observations := s.AbortBilling()
		marker := observations[len(observations)-1]
		if marker.Complete != tc.complete {
			t.Fatalf("%s: %+v", tc.body, marker)
		}
		if tc.complete {
			if len(observations) != 2 || observations[0].ProviderRequestID != "chunk-1" ||
				observations[0].Quantities["characters"] != tc.want || !observations[0].Complete {
				t.Fatalf("chunk evidence: %+v", observations)
			}
		} else if len(observations) != 1 {
			t.Fatalf("unexpected evidence: %+v", observations)
		}
	}
}

func TestInterruptedTaskRetainsCompletedChunks(t *testing.T) {
	s := &stream{ctx: context.Background(), events: make(chan runtimepkg.ProviderEvent, 20), model: DefaultModel, billingSequence: 1, billingSubmitted: 2, taskActive: true}
	const final = `{"event":"task_continued","trace_id":"one","is_final":true,"extra_info":{"usage_characters":7}}`
	for range 2 {
		if err := s.handleMessage([]byte(final)); err != nil {
			t.Fatal(err)
		}
	}
	observations := s.AbortBilling()
	if len(observations) != 2 || !observations[0].Complete || observations[0].ProviderRequestID != "one" ||
		observations[0].Quantities["characters"] != 7000 || observations[1].Complete {
		t.Fatalf("interrupted task: %+v", observations)
	}
	if err := s.handleMessage([]byte(`{"event":"task_continued","trace_id":"two","is_final":true,"extra_info":{"usage_characters":3}}`)); err != nil {
		t.Fatal(err)
	}
	if err := s.handleMessage([]byte(`{"event":"task_finished"}`)); err != nil {
		t.Fatal(err)
	}
	observations = s.AbortBilling()
	if len(observations) != 3 || !observations[1].Complete || observations[1].ProviderRequestID != "two" ||
		observations[1].Quantities["characters"] != 3000 || !observations[2].Complete {
		t.Fatalf("finished task: %+v", observations)
	}
	if err := s.handleMessage([]byte(`{"event":"task_continued","trace_id":"one","is_final":true,"extra_info":{"usage_characters":8}}`)); err != nil {
		t.Fatal(err)
	}
	frozen := s.AbortBilling()
	if len(frozen) != 3 || !frozen[2].Complete || frozen[0].Quantities["characters"] != 7000 {
		t.Fatalf("late frame changed final evidence: %+v", frozen)
	}
}

func TestConflictingTraceKeepsTaskUnresolved(t *testing.T) {
	s := &stream{ctx: context.Background(), events: make(chan runtimepkg.ProviderEvent, 16), model: DefaultModel, billingSequence: 1, billingSubmitted: 2}
	for _, body := range []string{
		`{"event":"task_continued","trace_id":"one","is_final":true,"extra_info":{"usage_characters":7}}`,
		`{"event":"task_continued","trace_id":"two","is_final":true,"extra_info":{"usage_characters":3}}`,
		`{"event":"task_continued","trace_id":"one","is_final":true,"extra_info":{"usage_characters":9}}`,
	} {
		if err := s.handleMessage([]byte(body)); err != nil {
			t.Fatal(err)
		}
	}
	observations := s.AbortBilling()
	if len(observations) != 2 || !observations[0].Complete || observations[0].ProviderRequestID != "two" ||
		observations[0].Quantities["characters"] != 3000 || observations[1].Complete || len(observations[1].Quantities) != 0 {
		t.Fatalf("conflicting task: %+v", observations)
	}
}

func TestBillingKeepsPriorTraceOwnershipAfterRestart(t *testing.T) {
	s := &stream{billingSequence: 1, billingSubmitted: 1}
	first, second := inbound{}, inbound{}
	if err := json.Unmarshal([]byte(`{"trace_id":"first","is_final":true,"extra_info":{"usage_characters":7}}`), &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"trace_id":"second","is_final":true,"extra_info":{"usage_characters":7}}`), &second); err != nil {
		t.Fatal(err)
	}
	s.observeBillingChunk(first)
	s.billingSequence++
	s.billingChunks = nil
	s.observeBillingChunk(first)
	s.observeBillingChunk(second)
	billing := s.AbortBilling()
	if len(billing) != 2 || billing[0].ProviderRequestID != "second" || billing[1].Complete {
		t.Fatalf("previous trace reappeared after restart: %+v", billing)
	}
}

func TestOpenedTaskWithoutTextHasZeroEvidence(t *testing.T) {
	s := &stream{model: DefaultModel, billingSequence: 1, taskActive: true}
	observations := s.AbortBilling()
	if len(observations) != 1 || !observations[0].Complete {
		t.Fatalf("empty task: %+v", observations)
	}
	if value, ok := observations[0].Quantities["characters"]; !ok || value != 0 {
		t.Fatalf("zero was not measured: %+v", observations)
	}
}
