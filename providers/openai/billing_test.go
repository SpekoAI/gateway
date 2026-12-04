package openai

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

// TestRealtimeTranscriptionBillsThePerItemUsage: the Realtime socket reports
// usage per COMPLETED ITEM, not per session, and the two arms of its usage
// union are the vendor's own statement of the model's billing basis. The
// duration-priced models must produce duration_seconds and the token-priced
// ones must produce the two token counts; neither may be derived from the
// audio the caller sent.
func TestRealtimeTranscriptionBillsThePerItemUsage(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		model      string
		usage      string
		quantities map[string]int64
		complete   bool
	}{
		{
			name:       "per-minute model reports duration",
			model:      "gpt-live-transcribe",
			usage:      `,"usage":{"type":"duration","seconds":12.5}`,
			quantities: map[string]int64{"duration_seconds": 12_500},
			complete:   true,
		},
		{
			name:       "per-token model reports tokens",
			model:      "gpt-4o-transcribe",
			usage:      `,"usage":{"type":"tokens","input_tokens":14,"output_tokens":45,"total_tokens":59,"input_token_details":{"text_tokens":0,"audio_tokens":14}}`,
			quantities: map[string]int64{"input_tokens": 14_000, "output_tokens": 45_000},
			complete:   true,
		},
		{
			// The charge is withheld rather than converted. A per-minute model
			// that started reporting tokens would need a token rate nobody has
			// published, so an unresolved obligation is the only honest result.
			name:       "per-minute model reporting tokens stays incomplete",
			model:      "gpt-transcribe",
			usage:      `,"usage":{"type":"tokens","input_tokens":14,"output_tokens":45,"total_tokens":59}`,
			quantities: map[string]int64{},
		},
		{
			name:       "per-token model reporting a duration stays incomplete",
			model:      "gpt-4o-transcribe",
			usage:      `,"usage":{"type":"duration","seconds":12.5}`,
			quantities: map[string]int64{},
		},
		{
			name:       "no usage at all stays incomplete",
			model:      "gpt-live-transcribe",
			usage:      "",
			quantities: map[string]int64{},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			stream, cancel := newHandlerOnlySTTStream()
			defer cancel()
			stream.model = testCase.model
			stream.sessionID = "sess_openai_1"

			if err := stream.handleMessage([]byte(`{"type":"input_audio_buffer.committed","item_id":"item_003"}`)); err != nil {
				t.Fatalf("handle commit acknowledgement: %v", err)
			}
			frame := `{"type":"conversation.item.input_audio_transcription.completed","event_id":"e1","item_id":"item_003","transcript":"Hello"` + testCase.usage + `}`
			if err := stream.handleMessage([]byte(frame)); err != nil {
				t.Fatalf("handle completed item: %v", err)
			}
			event := <-stream.events
			if event.Type != protocol.EventTranscriptFinal {
				t.Fatalf("event type = %q", event.Type)
			}
			observation := event.Billing
			if observation == nil {
				t.Fatal("a completed transcription item carries no billing observation")
			}
			if observation.OperationID != "item/item_003" {
				t.Errorf("operation id = %q, want item/item_003 — one operation per billed item", observation.OperationID)
			}
			if observation.Model != testCase.model || observation.Mode != "streaming" {
				t.Errorf("identity = %q/%q", observation.Model, observation.Mode)
			}
			if observation.ProviderRequestID != "" || observation.ProviderResponseID != "sess_openai_1/item_003" {
				t.Errorf("request id %q, response id %q; want none and sess_openai_1/item_003", observation.ProviderRequestID, observation.ProviderResponseID)
			}
			if observation.Complete != testCase.complete {
				t.Errorf("complete = %v, want %v", observation.Complete, testCase.complete)
			}
			if !reflect.DeepEqual(observation.Quantities, testCase.quantities) {
				t.Errorf("quantities = %v, want %v", observation.Quantities, testCase.quantities)
			}
			if testCase.complete {
				if err := observation.Validate(); err != nil {
					t.Errorf("observation does not validate: %v", err)
				}
			}
		})
	}
}

// TestRealtimeTranscriptionGivesEveryItemItsOwnOperation: settlement sums
// operations and refuses to sum two snapshots of the SAME operation, so two
// utterances on one socket must not share an id.
func TestRealtimeTranscriptionGivesEveryItemItsOwnOperation(t *testing.T) {
	t.Parallel()

	stream, cancel := newHandlerOnlySTTStream()
	defer cancel()
	stream.model = "gpt-live-transcribe"

	for _, item := range []string{"item_a", "item_b"} {
		frame := `{"type":"conversation.item.input_audio_transcription.completed","item_id":"` + item + `","transcript":"x","usage":{"type":"duration","seconds":1}}`
		if err := stream.handleMessage([]byte(frame)); err != nil {
			t.Fatalf("handle %s: %v", item, err)
		}
	}
	if first, second := billedOperationID(t, <-stream.events), billedOperationID(t, <-stream.events); first == second {
		t.Fatalf("both items billed as %q", first)
	}

	// An item with no id still has to be distinguishable.
	stream.billedItems = 0
	for range 2 {
		if err := stream.handleMessage([]byte(`{"type":"conversation.item.input_audio_transcription.completed","transcript":"x","usage":{"type":"duration","seconds":1}}`)); err != nil {
			t.Fatalf("handle anonymous item: %v", err)
		}
	}
	if third, fourth := billedOperationID(t, <-stream.events), billedOperationID(t, <-stream.events); third == fourth {
		t.Fatalf("both anonymous items billed as %q", third)
	}
}

// TestRealtimeTranscriptionTurnsHaveTheirOwnResponseIDs: two turns on one
// socket carry no request id (the session is the stream's one request) and
// distinct response ids, "<session>/<item>" as OpenAI reports them.
func TestRealtimeTranscriptionTurnsHaveTheirOwnResponseIDs(t *testing.T) {
	t.Parallel()

	stream, cancel := newHandlerOnlySTTStream()
	defer cancel()
	stream.model = "gpt-transcribe"
	if err := stream.handleMessage([]byte(`{"type":"session.created","session":{"id":"sess_a"}}`)); err != nil {
		t.Fatal(err)
	}
	<-stream.events
	var got []string
	for _, item := range []string{"item_1", "item_2"} {
		if err := stream.handleMessage([]byte(`{"type":"conversation.item.input_audio_transcription.completed","item_id":"` + item + `","transcript":"x","usage":{"type":"duration","seconds":1}}`)); err != nil {
			t.Fatal(err)
		}
		billing := (<-stream.events).Billing
		if billing == nil || billing.ProviderRequestID != "" || !billing.Complete {
			t.Fatalf("turn %s billing %+v", item, billing)
		}
		got = append(got, billing.ProviderResponseID)
	}
	if !reflect.DeepEqual(got, []string{"sess_a/item_1", "sess_a/item_2"}) {
		t.Fatalf("response ids %v", got)
	}

	// Without an item id the response id stays empty: no counter stands in.
	if err := stream.handleMessage([]byte(`{"type":"conversation.item.input_audio_transcription.completed","transcript":"x","usage":{"type":"duration","seconds":1}}`)); err != nil {
		t.Fatal(err)
	}
	if billing := (<-stream.events).Billing; billing == nil || billing.ProviderResponseID != "" || billing.ProviderRequestID != "" {
		t.Fatalf("anonymous item billing %+v", billing)
	}
}

// TestRealtimeTranscriptionReconnectCannotRepeatAnID: a reconnect is a new
// socket and a new OpenAI session. Even when the new session numbers its items
// the same way, no turn of it repeats a response id of the first.
func TestRealtimeTranscriptionReconnectCannotRepeatAnID(t *testing.T) {
	t.Parallel()

	seen := map[string]bool{}
	for _, session := range []string{"sess_first", "sess_after_reconnect"} {
		stream, cancel := newHandlerOnlySTTStream()
		stream.model = "gpt-live-transcribe"
		if err := stream.handleMessage([]byte(`{"type":"session.created","session":{"id":"` + session + `"}}`)); err != nil {
			t.Fatal(err)
		}
		<-stream.events
		for _, item := range []string{"item_1", "item_2"} {
			if err := stream.handleMessage([]byte(`{"type":"conversation.item.input_audio_transcription.completed","item_id":"` + item + `","transcript":"x","usage":{"type":"duration","seconds":1}}`)); err != nil {
				t.Fatal(err)
			}
			billing := (<-stream.events).Billing
			if billing == nil || billing.ProviderResponseID == "" || seen[billing.ProviderResponseID] {
				t.Fatalf("%s %s: billing %+v repeats an earlier id", session, item, billing)
			}
			seen[billing.ProviderResponseID] = true
		}
		cancel()
	}
}

// TestRealtimeTranscriptionChargesARepeatedItemOnce: nothing downstream
// de-duplicates on the response id, so the same completed item delivered twice
// is one charge. The transcript is still forwarded.
func TestRealtimeTranscriptionChargesARepeatedItemOnce(t *testing.T) {
	t.Parallel()

	stream, cancel := newHandlerOnlySTTStream()
	defer cancel()
	stream.model = "gpt-4o-mini-transcribe"
	stream.sessionID = "sess_a"
	frame := `{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_1","transcript":"x","usage":{"type":"tokens","input_tokens":14,"output_tokens":5,"total_tokens":19}}`
	charges := 0
	for range 2 {
		if err := stream.handleMessage([]byte(frame)); err != nil {
			t.Fatal(err)
		}
		event := <-stream.events
		if event.Type != protocol.EventTranscriptFinal {
			t.Fatalf("event type %q", event.Type)
		}
		if event.Billing != nil {
			charges++
		}
	}
	if charges != 1 {
		t.Fatalf("one item charged %d times", charges)
	}
}

// TestRealtimeTranscriptionRepeatCompletesAnIncompleteItem: an item whose
// first delivery had no usable usage is not recorded as charged, so a repeat
// that brings the usage completes the same operation.
func TestRealtimeTranscriptionRepeatCompletesAnIncompleteItem(t *testing.T) {
	t.Parallel()

	stream, cancel := newHandlerOnlySTTStream()
	defer cancel()
	stream.model = "gpt-transcribe"
	stream.sessionID = "sess_a"
	if err := stream.handleMessage([]byte(`{"type":"input_audio_buffer.committed","item_id":"item_1"}`)); err != nil {
		t.Fatal(err)
	}
	for _, usage := range []string{"", `,"usage":{"type":"duration","seconds":1}`, `,"usage":{"type":"duration","seconds":1}`} {
		if err := stream.handleMessage([]byte(`{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_1","transcript":"x"` + usage + `}`)); err != nil {
			t.Fatal(err)
		}
	}
	first, second, third := (<-stream.events).Billing, (<-stream.events).Billing, (<-stream.events).Billing
	if first == nil || first.Complete || second == nil || !second.Complete || second.OperationID != first.OperationID || third != nil {
		t.Fatalf("billing %+v, %+v, %+v", first, second, third)
	}
}

// TestRealtimeTranscriptionChargedIDsStayBounded: a long session remembers at
// most sttBilledWindow charged items, the most recent ones.
func TestRealtimeTranscriptionChargedIDsStayBounded(t *testing.T) {
	t.Parallel()

	stream, cancel := newHandlerOnlySTTStream()
	defer cancel()
	stream.model = "gpt-live-transcribe"
	stream.sessionID = "sess_a"
	const turns = 1_000
	for turn := range turns {
		item := fmt.Sprintf("item_%d", turn)
		if err := stream.handleMessage([]byte(`{"type":"conversation.item.input_audio_transcription.completed","item_id":"` + item + `","transcript":"x","usage":{"type":"duration","seconds":1}}`)); err != nil {
			t.Fatal(err)
		}
		if billing := (<-stream.events).Billing; billing == nil || !billing.Complete {
			t.Fatalf("turn %d: billing %+v", turn, billing)
		}
		if len(stream.billed) > sttBilledWindow {
			t.Fatalf("turn %d: %d ids remembered", turn, len(stream.billed))
		}
	}
	if len(stream.billed) != sttBilledWindow || stream.billed[0] != fmt.Sprintf("item_%d", turns-sttBilledWindow) || stream.billed[sttBilledWindow-1] != fmt.Sprintf("item_%d", turns-1) {
		t.Fatalf("remembered %d ids, %q to %q", len(stream.billed), stream.billed[0], stream.billed[len(stream.billed)-1])
	}
	// The most recent item delivered again is still one charge.
	if err := stream.handleMessage([]byte(fmt.Sprintf(`{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_%d","transcript":"x","usage":{"type":"duration","seconds":1}}`, turns-1))); err != nil {
		t.Fatal(err)
	}
	if billing := (<-stream.events).Billing; billing != nil {
		t.Fatalf("a repeat was charged again: %+v", billing)
	}
}

// TestRealtimeTranscriptionLateRepeatWithoutUsageIsDropped: an item charged
// and then evicted from the window, delivered again without usable usage,
// yields no observation, so it cannot turn the charged operation incomplete
// and spoil the report. A turn the socket still owes is charged incomplete.
func TestRealtimeTranscriptionLateRepeatWithoutUsageIsDropped(t *testing.T) {
	t.Parallel()

	stream, cancel := newHandlerOnlySTTStream()
	defer cancel()
	stream.model = "gpt-transcribe"
	stream.sessionID = "sess_a"
	turn := func(item, usage string) *protocol.BillingObservation {
		t.Helper()
		if err := stream.handleMessage([]byte(`{"type":"conversation.item.input_audio_transcription.completed","item_id":"` + item + `","transcript":"x"` + usage + `}`)); err != nil {
			t.Fatal(err)
		}
		return (<-stream.events).Billing
	}
	commit := func(item string) {
		t.Helper()
		if err := stream.handleMessage([]byte(`{"type":"input_audio_buffer.committed","item_id":"` + item + `"}`)); err != nil {
			t.Fatal(err)
		}
	}
	const usage = `,"usage":{"type":"duration","seconds":1}`
	commit("item_a")
	if billing := turn("item_a", usage); billing == nil || !billing.Complete {
		t.Fatalf("item_a billing %+v", billing)
	}
	for i := range sttBilledWindow {
		item := fmt.Sprintf("item_%d", i)
		commit(item)
		if billing := turn(item, usage); billing == nil || !billing.Complete {
			t.Fatalf("%s billing %+v", item, billing)
		}
	}
	if stream.wasBilled("item_a") {
		t.Fatal("item_a is still in the window; the case tests nothing")
	}
	if billing := turn("item_a", ""); billing != nil {
		t.Fatalf("a late repeat without usage was charged: %+v", billing)
	}
	// A turn still owed whose completion lacks usage stays visible as incomplete.
	commit("item_owed")
	if billing := turn("item_owed", ""); billing == nil || billing.Complete {
		t.Fatalf("an owed turn without usage: %+v", billing)
	}
	if len(stream.committed) > sttBilledWindow || len(stream.billed) > sttBilledWindow {
		t.Fatalf("%d owed, %d charged ids remembered", len(stream.committed), len(stream.billed))
	}
}

// TestRealtimeTranscriptionOverflowingOwedTurnStaysIncomplete: 65 commits
// acknowledged before any final. The 65th pushes the oldest owed turn out of
// the list, and that turn is charged incomplete at once, so the report cannot
// look complete without it. Its later final without usage adds nothing; a
// final with usage completes the same operation.
func TestRealtimeTranscriptionOverflowingOwedTurnStaysIncomplete(t *testing.T) {
	t.Parallel()

	stream, cancel := newHandlerOnlySTTStream()
	defer cancel()
	stream.events = make(chan runtimepkg.ProviderEvent, 4)
	stream.model = "gpt-transcribe"
	stream.sessionID = "sess_a"
	for i := range sttBilledWindow + 1 {
		if err := stream.handleMessage([]byte(fmt.Sprintf(`{"type":"input_audio_buffer.committed","item_id":"item_%d"}`, i))); err != nil {
			t.Fatal(err)
		}
	}
	if len(stream.committed) != sttBilledWindow {
		t.Fatalf("%d owed ids remembered", len(stream.committed))
	}
	evicted := <-stream.events
	if evicted.Type != protocol.EventUsageObserved || evicted.Billing == nil || evicted.Billing.Complete || evicted.Billing.OperationID != "item/item_0" || evicted.Billing.ProviderResponseID != "sess_a/item_0" || len(evicted.Data) != 0 {
		t.Fatalf("evicted turn %+v", evicted)
	}
	if len(stream.events) != 0 {
		t.Fatal("more than the one evicted turn was charged")
	}
	final := func(usage string) *protocol.BillingObservation {
		t.Helper()
		if err := stream.handleMessage([]byte(`{"type":"conversation.item.input_audio_transcription.completed","item_id":"item_0","transcript":"x"` + usage + `}`)); err != nil {
			t.Fatal(err)
		}
		return (<-stream.events).Billing
	}
	if billing := final(""); billing != nil {
		t.Fatalf("the evicted turn's final without usage was charged again: %+v", billing)
	}
	if billing := final(`,"usage":{"type":"duration","seconds":1}`); billing == nil || !billing.Complete || billing.OperationID != "item/item_0" {
		t.Fatalf("the evicted turn's final with usage: %+v", billing)
	}
}

func billedOperationID(t *testing.T, event runtimepkg.ProviderEvent) string {
	t.Helper()
	if event.Billing == nil {
		t.Fatalf("%q event carries no billing observation", event.Type)
	}
	return event.Billing.OperationID
}

// TestBatchTranscriptionBillsTheVendorUsage covers the file endpoint's half of
// the same union, including the executed-model split: gpt-realtime-whisper's
// prerecorded twin runs whisper-1 at a DIFFERENT published rate, so the
// observation has to name whisper-1.
func TestBatchTranscriptionBillsTheVendorUsage(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		model      string
		body       string
		quantities map[string]int64
		complete   bool
	}{
		{
			name:       "whisper-1 duration usage",
			model:      "whisper-1",
			body:       `{"text":"Hello","duration":1823.17,"usage":{"type":"duration","seconds":1823}}`,
			quantities: map[string]int64{"duration_seconds": 1_823_000},
			complete:   true,
		},
		{
			// verbose_json states the processed duration at the top level. It is
			// provider evidence for the same quantity, so it is the fallback
			// when the response carries no usage object at all.
			name:       "whisper-1 with no usage object falls back to the reported duration",
			model:      "whisper-1",
			body:       `{"text":"Hello","duration":1823.17}`,
			quantities: map[string]int64{"duration_seconds": 1_823_170},
			complete:   true,
		},
		{
			name:       "gpt-4o-transcribe token usage",
			model:      "gpt-4o-transcribe",
			body:       `{"text":"Hello","usage":{"type":"tokens","input_tokens":14,"output_tokens":45,"total_tokens":59}}`,
			quantities: map[string]int64{"input_tokens": 14_000, "output_tokens": 45_000},
			complete:   true,
		},
		{
			name:       "gpt-transcribe duration usage",
			model:      "gpt-transcribe",
			body:       `{"text":"Hello","usage":{"type":"duration","seconds":42}}`,
			quantities: map[string]int64{"duration_seconds": 42_000},
			complete:   true,
		},
		{
			// A per-token model with no usage has no fallback: `duration` is not
			// the quantity its price is quoted against.
			name:       "gpt-4o-transcribe with no usage stays incomplete",
			model:      "gpt-4o-transcribe",
			body:       `{"text":"Hello","duration":1823.17}`,
			quantities: map[string]int64{},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("x-request-id", "req_1")
				_, _ = w.Write([]byte(testCase.body))
			}))
			defer server.Close()

			adapter, err := NewBatch(BatchConfig{HTTPClient: server.Client(), AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true})
			if err != nil {
				t.Fatalf("adapter: %v", err)
			}
			result, err := adapter.Transcribe(context.Background(), runtimepkg.BatchTranscribeRequest{
				Plan:       batchPlan(server.URL+"/v1/audio/transcriptions", testCase.model),
				Audio:      strings.NewReader("RIFF....WAVE"),
				AudioBytes: 12,
			})
			if err != nil {
				t.Fatalf("transcribe: %v", err)
			}
			if result.Billing == nil || len(result.Billing.Operations) != 1 {
				t.Fatalf("billing report = %+v", result.Billing)
			}
			observation := result.Billing.Operations[0]
			if observation.Model != testCase.model || observation.Mode != "batch" {
				t.Errorf("identity = %q/%q, want %q/batch", observation.Model, observation.Mode, testCase.model)
			}
			if observation.Complete != testCase.complete || result.Billing.Complete != testCase.complete {
				t.Errorf("complete = %v/%v, want %v", observation.Complete, result.Billing.Complete, testCase.complete)
			}
			if !reflect.DeepEqual(observation.Quantities, testCase.quantities) {
				t.Errorf("quantities = %v, want %v", observation.Quantities, testCase.quantities)
			}
			if testCase.complete && observation.ProviderRequestID != "req_1" {
				t.Errorf("provider request id = %q", observation.ProviderRequestID)
			}
			if err := result.Billing.Validate(); err != nil {
				t.Errorf("report does not validate: %v", err)
			}
		})
	}
}
