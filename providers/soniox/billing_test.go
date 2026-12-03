package soniox

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
	"github.com/coder/websocket"
)

// drainEvents reads a stream until its events close and returns every event,
// errors included.
func drainEvents(t *testing.T, events <-chan runtimepkg.ProviderEvent) []runtimepkg.ProviderEvent {
	t.Helper()
	var collected []runtimepkg.ProviderEvent
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	for {
		select {
		case event, ok := <-events:
			if !ok {
				return collected
			}
			collected = append(collected, event)
		case <-timer.C:
			t.Fatalf("events did not close; got %d", len(collected))
		}
	}
}

// onlyObservation asserts the stream reported exactly one billing operation
// and that it is valid, and returns it with the event that carried it.
func onlyObservation(t *testing.T, events []runtimepkg.ProviderEvent) (runtimepkg.ProviderEvent, *protocol.BillingObservation) {
	t.Helper()
	var carrier runtimepkg.ProviderEvent
	var found *protocol.BillingObservation
	for _, event := range events {
		if event.Billing == nil {
			continue
		}
		if found != nil {
			t.Fatalf("second billing observation %+v after %+v", event.Billing, found)
		}
		carrier, found = event, event.Billing
	}
	if found == nil {
		t.Fatalf("no billing observation in %d events", len(events))
	}
	if err := found.Validate(); err != nil {
		t.Fatalf("observation %+v invalid: %v", found, err)
	}
	if found.OperationID != sttStreamOperationID || found.Mode != "streaming" || found.Language != "" || len(found.Features) != 0 {
		t.Fatalf("observation identity = %+v", found)
	}
	return carrier, found
}

func openBillingStream(t *testing.T, serverURL, model, translateTo string) runtimepkg.ProviderStream {
	t.Helper()
	adapter, err := NewSTT(sttTestConfig(serverURL))
	if err != nil {
		t.Fatalf("new adapter: %v", err)
	}
	request := sttAdapterRequest(serverURL)
	request.Plan.Route.Model = model
	if translateTo != "" {
		request.Options.STT = &protocol.SttOptions{Translation: &protocol.SttTranslation{TargetLanguage: translateTo}}
	}
	stream, err := adapter.Open(context.Background(), request)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	t.Cleanup(func() { abortStream(stream) })
	return stream
}

// progressFrame is a response mid-stream: Soniox's running processed total.
func progressFrame(totalMS int64) map[string]any {
	return map[string]any{
		"tokens":              []any{map[string]any{"text": "hi", "is_final": true}},
		"final_audio_proc_ms": totalMS, "total_audio_proc_ms": totalMS, "request_id": "sx_req_1",
	}
}

// TestSTTFinishedReportsSonioxProcessedAudio pins the complete operation: the
// finished frame's total_audio_proc_ms, in milliseconds of duration, under the
// model dialed. Translation adds no dimension, because Soniox bills the same
// audio either way. The negative control is a finished frame without the
// field: that must stay incomplete, never zero seconds of free audio.
func TestSTTFinishedReportsSonioxProcessedAudio(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, model, translateTo string
		finished                 map[string]any
		wantDuration             int64
		wantComplete             bool
		wantIncompleteBound      bool
	}{
		{name: "v5", model: "stt-rt-v5", finished: map[string]any{"tokens": []any{}, "finished": true, "total_audio_proc_ms": 1_680}, wantDuration: 1_680, wantComplete: true},
		{name: "v6", model: "stt-rt-v6", finished: map[string]any{"tokens": []any{}, "finished": true, "total_audio_proc_ms": 1_680}, wantDuration: 1_680, wantComplete: true},
		{name: "translation", model: "stt-rt-v6", translateTo: "es", finished: map[string]any{"tokens": []any{}, "finished": true, "total_audio_proc_ms": 1_680}, wantDuration: 1_680, wantComplete: true},
		{name: "finished without a total", model: "stt-rt-v5", finished: map[string]any{"tokens": []any{}, "finished": true}, wantDuration: 900, wantIncompleteBound: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := newSTTServer(t, func(ctx context.Context, conn *websocket.Conn) {
				if _, err := readJSONObject(ctx, conn); err != nil {
					t.Errorf("read start: %v", err)
					return
				}
				if err := writeJSONFrame(ctx, conn, progressFrame(900)); err != nil {
					t.Errorf("write progress: %v", err)
					return
				}
				if _, err := readJSONObject(ctx, conn); err != nil {
					t.Errorf("read finalize: %v", err)
					return
				}
				if _, _, err := conn.Read(ctx); err != nil {
					t.Errorf("read end frame: %v", err)
					return
				}
				if err := writeJSONFrame(ctx, conn, tc.finished); err != nil {
					t.Errorf("write finished: %v", err)
				}
			})
			defer server.Close()
			stream := openBillingStream(t, server.URL, tc.model, tc.translateTo)
			if err := stream.Close(context.Background()); err != nil {
				t.Fatalf("close: %v", err)
			}
			events := drainEvents(t, stream.Events())
			carrier, observed := onlyObservation(t, events)
			if carrier.Err != nil || carrier.Type != protocol.EventUsageObserved {
				t.Fatalf("billing carrier = %+v", carrier)
			}
			if observed.Model != tc.model || observed.ProviderRequestID != "sx_req_1" || observed.Complete != tc.wantComplete {
				t.Fatalf("observation = %+v", observed)
			}
			// Without a stated total the running total is kept, but only as
			// an incomplete lower bound.
			if got := observed.Quantities["duration_seconds"]; got != tc.wantDuration {
				t.Fatalf("duration_seconds = %d, want %d", got, tc.wantDuration)
			}
		})
	}
}

// TestSTTUnfinishedStreamsReportWhatSonioxMeasured covers every end other
// than finished. Each reports exactly one operation, carrying the latest
// total_audio_proc_ms Soniox sent, and marks it incomplete: the running total
// is a lower bound, not the stream's total. An error ends with the operation
// on the error event itself, so a reader that stops at the first error still
// sees it.
func TestSTTUnfinishedStreamsReportWhatSonioxMeasured(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		end          func(context.Context, *websocket.Conn)
		frames       []int64
		wantErr      bool
		wantDuration int64
		wantMeasured bool
	}{
		{
			name:   "socket closed early",
			frames: []int64{400, 900},
			end: func(_ context.Context, conn *websocket.Conn) {
				_ = conn.Close(websocket.StatusNormalClosure, "")
			},
			wantDuration: 900, wantMeasured: true,
		},
		{
			name:   "unrequested idle close",
			frames: []int64{400, 900},
			end: func(_ context.Context, conn *websocket.Conn) {
				_ = conn.Close(websocket.StatusGoingAway, "idle")
			},
			wantErr: true, wantDuration: 900, wantMeasured: true,
		},
		{
			name:   "error frame",
			frames: []int64{400, 900},
			end: func(ctx context.Context, conn *websocket.Conn) {
				_ = writeJSONFrame(ctx, conn, map[string]any{"error_type": "internal_error", "error_code": 500, "error_message": "boom"})
			},
			wantErr: true, wantDuration: 900, wantMeasured: true,
		},
		{
			name: "dropped before any response",
			end: func(_ context.Context, conn *websocket.Conn) {
				_ = conn.CloseNow()
			},
			wantErr: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := newSTTServer(t, func(ctx context.Context, conn *websocket.Conn) {
				if _, err := readJSONObject(ctx, conn); err != nil {
					t.Errorf("read start: %v", err)
					return
				}
				for _, total := range tc.frames {
					if err := writeJSONFrame(ctx, conn, progressFrame(total)); err != nil {
						t.Errorf("write progress: %v", err)
						return
					}
				}
				tc.end(ctx, conn)
			})
			defer server.Close()
			stream := openBillingStream(t, server.URL, "stt-rt-v5", "")
			events := drainEvents(t, stream.Events())
			carrier, observed := onlyObservation(t, events)
			if (carrier.Err != nil) != tc.wantErr {
				t.Fatalf("billing carrier err = %v, want error %v", carrier.Err, tc.wantErr)
			}
			if observed.Complete || observed.Model != "stt-rt-v5" {
				t.Fatalf("observation = %+v, want incomplete stt-rt-v5", observed)
			}
			got, measured := observed.Quantities["duration_seconds"]
			if measured != tc.wantMeasured || got != tc.wantDuration {
				t.Fatalf("duration_seconds = %d (present %v), want %d (present %v)", got, measured, tc.wantDuration, tc.wantMeasured)
			}
		})
	}
}

// TestSTTCloseTimeoutCarriesTheBillingOperation: a graceful close Soniox never
// answered ends on the timeout error, and that error carries the operation.
func TestSTTCloseTimeoutCarriesTheBillingOperation(t *testing.T) {
	t.Parallel()
	server := newSTTServer(t, func(ctx context.Context, conn *websocket.Conn) {
		if _, err := readJSONObject(ctx, conn); err != nil {
			return
		}
		_ = writeJSONFrame(ctx, conn, progressFrame(700))
		waitForPeer(ctx, conn)
	})
	defer server.Close()
	stream := openBillingStream(t, server.URL, "stt-rt-v6", "")
	stream.(*sttStream).closeTimeout = 50 * time.Millisecond
	// The progress frame's transcript proves its total was read before the
	// close starts the timer.
	first := collectEvents(t, stream.Events(), 1)
	if err := stream.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	events := append(first, drainEvents(t, stream.Events())...)
	carrier, observed := onlyObservation(t, events)
	var providerErr *runtimepkg.ProviderError
	if !errors.As(carrier.Err, &providerErr) || providerErr.Code != "request_timeout" {
		t.Fatalf("carrier err = %v, want the close timeout", carrier.Err)
	}
	if observed.Complete || observed.Quantities["duration_seconds"] != 700 {
		t.Fatalf("observation = %+v", observed)
	}
}

// batchServer answers the async sequence with the given status body, and the
// transcript fetch with transcriptStatus.
func batchServer(t *testing.T, statusBody string, transcriptStatus int) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST /v1/files":
			_, _ = w.Write([]byte(`{"id":"file_1"}`))
		case "POST /v1/transcriptions":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"tx_1","status":"queued"}`))
		case "GET /v1/transcriptions/tx_1":
			_, _ = w.Write([]byte(statusBody))
		case "GET /v1/transcriptions/tx_1/transcript":
			w.WriteHeader(transcriptStatus)
			_, _ = w.Write([]byte(`{"id":"tx_1","text":"hi","tokens":[{"text":"hi","start_ms":0,"end_ms":300}]}`))
		default:
			w.WriteHeader(http.StatusNoContent)
		}
	}))
}

func runBatch(t *testing.T, server *httptest.Server, model string) (*runtimepkg.BatchTranscription, error) {
	t.Helper()
	adapter, err := NewBatch(BatchConfig{HTTPClient: server.Client(), PollInterval: 1, AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true})
	if err != nil {
		t.Fatalf("adapter: %v", err)
	}
	plan := batchPlan(server.URL + "/v1/transcriptions")
	plan.Route.Model = model
	audio := "RIFF....WAVE"
	return adapter.Transcribe(context.Background(), runtimepkg.BatchTranscribeRequest{
		Plan: plan, Audio: strings.NewReader(audio), AudioBytes: int64(len(audio)),
	})
}

// TestBatchReportsTheJobAudioDuration pins the async operation: the completed
// job's audio_duration_ms under the async model dialed. Once Soniox completed
// the job it metered the audio, so a transcript fetch that fails afterwards
// still returns the report beside its error. A job Soniox accepted but did
// not complete returns an incomplete operation with its id: dispatched, with
// no stated duration.
func TestBatchReportsTheJobAudioDuration(t *testing.T) {
	t.Parallel()
	completed := `{"id":"tx_1","status":"completed","audio_duration_ms":1823170}`
	for _, tc := range []struct {
		name, model, status string
		transcript          int
		wantErr             bool
		wantReport          bool
		wantComplete        bool
		wantDuration        int64
	}{
		{name: "v5", model: "stt-async-v5", status: completed, transcript: http.StatusOK, wantReport: true, wantComplete: true, wantDuration: 1_823_170},
		{name: "v6", model: "stt-async-v6", status: completed, transcript: http.StatusOK, wantReport: true, wantComplete: true, wantDuration: 1_823_170},
		{name: "transcript fetch fails after completion", model: "stt-async-v5", status: completed, transcript: http.StatusInternalServerError, wantErr: true, wantReport: true, wantComplete: true, wantDuration: 1_823_170},
		{name: "completed without a duration", model: "stt-async-v5", status: `{"id":"tx_1","status":"completed"}`, transcript: http.StatusOK, wantReport: true},
		{name: "job failed", model: "stt-async-v5", status: `{"id":"tx_1","status":"error","error_type":"invalid_request","error_message":"bad audio"}`, transcript: http.StatusOK, wantErr: true, wantReport: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			server := batchServer(t, tc.status, tc.transcript)
			defer server.Close()
			result, err := runBatch(t, server, tc.model)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, want error %v", err, tc.wantErr)
			}
			if !tc.wantReport {
				if result != nil {
					t.Fatalf("failed job returned %+v", result)
				}
				return
			}
			if result == nil || result.Billing == nil {
				t.Fatalf("result = %+v, want a billing report", result)
			}
			report := result.Billing
			if err := report.Validate(); err != nil {
				t.Fatalf("report invalid: %v", err)
			}
			if report.Complete != tc.wantComplete || len(report.Operations) != 1 {
				t.Fatalf("report = %+v", report)
			}
			op := report.Operations[0]
			if op.OperationID != batchOperationID || op.Model != tc.model || op.Mode != "batch" || op.ProviderRequestID != "tx_1" || op.Language != "" || len(op.Features) != 0 {
				t.Fatalf("operation identity = %+v", op)
			}
			if got, ok := op.Quantities["duration_seconds"]; ok != tc.wantComplete || got != tc.wantDuration {
				t.Fatalf("duration_seconds = %d (present %v), want %d", got, ok, tc.wantDuration)
			}
		})
	}
}
