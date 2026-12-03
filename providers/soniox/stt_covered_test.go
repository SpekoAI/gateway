package soniox

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
	"github.com/coder/websocket"
)

// coveredStream is a mono 16 kHz PCM stream that has sent sentMS of audio.
func coveredStream(sentMS int64) *sttStream {
	s := &sttStream{ctx: context.Background(), events: make(chan runtimepkg.ProviderEvent, 1024), pcmBytesPerSecond: 32_000}
	s.attemptedBytes.Store(sentMS * 32)
	s.sentBytes.Store(sentMS * 32)
	return s
}

// procFrame is a Soniox response whose final_audio_proc_ms is procMS.
func procFrame(procMS int64, tokens ...map[string]any) map[string]any {
	frame := sonioxFrame(tokens...)
	frame["final_audio_proc_ms"] = procMS
	frame["total_audio_proc_ms"] = procMS
	return frame
}

func word(text string, startMS, endMS int64, final bool) map[string]any {
	return sonioxToken(text, startMS, endMS, 0.9, final, "")
}

func finMarker() map[string]any {
	return map[string]any{"text": "<fin>", "is_final": true}
}

type coveredFinal struct {
	text    string
	covered *int64
}

// feed hands frames to the read loop's message handler and returns every
// final, failing on any other event that carries covered_ms.
func feed(t *testing.T, s *sttStream, frames ...map[string]any) []coveredFinal {
	t.Helper()
	for _, frame := range frames {
		payload, err := json.Marshal(frame)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.handleMessage(payload); err != nil {
			t.Fatal(err)
		}
	}
	var finals []coveredFinal
	for {
		select {
		case event := <-s.events:
			var data struct {
				Text      string `json:"text"`
				CoveredMS *int64 `json:"covered_ms"`
			}
			if len(event.Data) > 0 {
				if err := json.Unmarshal(event.Data, &data); err != nil {
					t.Fatal(err)
				}
			}
			if event.Type != protocol.EventTranscriptFinal {
				if data.CoveredMS != nil {
					t.Fatalf("%s carries covered_ms: %s", event.Type, event.Data)
				}
				continue
			}
			finals = append(finals, coveredFinal{text: data.Text, covered: data.CoveredMS})
		default:
			return finals
		}
	}
}

func coveredValues(t *testing.T, finals []coveredFinal) []int64 {
	t.Helper()
	values := make([]int64, len(finals))
	for index, final := range finals {
		if final.covered == nil {
			t.Fatalf("final %d %q without covered_ms", index, final.text)
		}
		values[index] = *final.covered
	}
	return values
}

func equalInt64s(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// Finals after <end> carry final_audio_proc_ms: interim responses and deltas
// never carry it, it follows the chain of responses, and a response that
// reports less never pulls it back.
func TestSTTCoveredMSChainIsMonotonic(t *testing.T) {
	t.Parallel()
	s := coveredStream(20_000)
	got := coveredValues(t, feed(t, s,
		procFrame(0, word(" hello", 0, 400, false)),
		procFrame(600, word(" hello", 0, 400, true), word(" there", 500, 800, false)),
		procFrame(1200, word(" there", 500, 800, true), sonioxEnd(900)),
		procFrame(1800, word(" how", 1300, 1500, true)),
		procFrame(2400, word(" are", 1600, 1800, true), sonioxEnd(2000)),
		// A lower value than before must not pull covered_ms back.
		procFrame(1000, word(" you", 2500, 2700, true), sonioxEnd(2800)),
	))
	if want := []int64{1200, 2400, 2400}; !equalInt64s(got, want) {
		t.Fatalf("finals covered_ms = %v, want %v", got, want)
	}
}

// A final token after <end> in the same response stays in the next segment,
// so that response's final_audio_proc_ms is not proven by the flush: the
// final carries the previous response's value. Non-final tokens after <end>
// do not matter.
func TestSTTCoveredMSTokensAfterEndInTheSameResponse(t *testing.T) {
	t.Parallel()
	s := coveredStream(20_000)
	finals := feed(t, s,
		procFrame(1000, word(" one", 0, 500, true)),
		procFrame(2000, word(" two", 600, 900, true), sonioxEnd(1000), word(" three", 1200, 1600, true)),
		procFrame(3000, word(" four", 1700, 2000, true), sonioxEnd(2100), word(" five", 2500, 2800, false)),
	)
	if len(finals) != 2 || finals[0].text != "one two" || finals[1].text != "three four" {
		t.Fatalf("finals = %+v", finals)
	}
	if want := []int64{1000, 3000}; !equalInt64s(coveredValues(t, finals), want) {
		t.Fatalf("finals covered_ms = %v, want %v", coveredValues(t, finals), want)
	}
}

// covered_ms never passes the audio whose write succeeded; once more is sent
// the next final publishes the full proven point.
func TestSTTCoveredMSBoundedBySentAudio(t *testing.T) {
	t.Parallel()
	s := coveredStream(1_000)
	// One write of 500 ms is in flight: believable, but not yet sent.
	s.attemptedBytes.Add(500 * 32)
	got := coveredValues(t, feed(t, s, procFrame(1_400, word(" a", 0, 300, true), sonioxEnd(400))))
	if want := []int64{1_000}; !equalInt64s(got, want) {
		t.Fatalf("during the write covered_ms = %v, want %v", got, want)
	}
	s.sentBytes.Add(500 * 32)
	got = coveredValues(t, feed(t, s, procFrame(1_450, word(" b", 1_000, 1_200, true), sonioxEnd(1_300))))
	if want := []int64{1_450}; !equalInt64s(got, want) {
		t.Fatalf("after the write covered_ms = %v, want %v", got, want)
	}
}

// A final_audio_proc_ms past the audio handed to the connection means Soniox's
// clock is not ours: covered_ms is off for the rest of the stream.
func TestSTTCoveredMSOffWhenTheClockRunsAhead(t *testing.T) {
	t.Parallel()
	s := coveredStream(2_000)
	finals := feed(t, s,
		procFrame(1_000, word(" a", 0, 300, true), sonioxEnd(400)),
		procFrame(3_001, word(" b", 1_000, 1_200, true), sonioxEnd(1_300)),
		procFrame(1_900, word(" c", 1_400, 1_600, true), sonioxEnd(1_700)),
	)
	if len(finals) != 3 || finals[0].covered == nil || *finals[0].covered != 1_000 {
		t.Fatalf("finals = %+v", finals)
	}
	for _, final := range finals[1:] {
		if final.covered != nil {
			t.Fatalf("final %q after the clock ran ahead carries covered_ms %d", final.text, *final.covered)
		}
	}
	// A failed write is not attempted audio.
	s = coveredStream(0)
	s.closed.Store(true)
	if err := s.WriteAudio(context.Background(), make([]byte, 32_000)); err == nil {
		t.Fatal("write on a closed stream succeeded")
	}
	if a, sent := s.attemptedBytes.Load(), s.sentBytes.Load(); a != 0 || sent != 0 {
		t.Fatalf("attempted, sent = %d, %d; want 0, 0", a, sent)
	}
}

// A commit's <fin> answer carries the response's final_audio_proc_ms; an
// empty answer to a commit over silence carries none and moves nothing, but
// the point it proved is published by the next final with text.
func TestSTTCoveredMSOnFinAndEmptyFinal(t *testing.T) {
	t.Parallel()
	s := coveredStream(20_000)
	s.commitPending.Store(true)
	finals := feed(t, s, procFrame(1_500, word(" yes", 0, 400, true), finMarker()))
	s.commitPending.Store(true)
	finals = append(finals, feed(t, s, procFrame(4_000, finMarker()))...)
	finals = append(finals, feed(t, s, procFrame(4_000, word(" no", 4_100, 4_300, false)))...)
	finals = append(finals, feed(t, s, procFrame(4_600, word(" no", 4_100, 4_300, true), sonioxEnd(4_400)))...)
	if len(finals) != 3 || finals[0].text != "yes" || finals[1].text != "" || finals[2].text != "no" {
		t.Fatalf("finals = %+v", finals)
	}
	if finals[0].covered == nil || *finals[0].covered != 1_500 {
		t.Fatalf("<fin> final covered_ms = %v, want 1500", finals[0].covered)
	}
	if finals[1].covered != nil {
		t.Fatalf("empty final carries covered_ms %d", *finals[1].covered)
	}
	if finals[2].covered == nil || *finals[2].covered != 4_600 {
		t.Fatalf("next final covered_ms = %v, want 4600", finals[2].covered)
	}
	// An empty first final, before any covered_ms, carries none either.
	s = coveredStream(20_000)
	s.commitPending.Store(true)
	if finals := feed(t, s, procFrame(1_000, finMarker())); len(finals) != 1 || finals[0].covered != nil {
		t.Fatalf("empty first final = %+v", finals)
	}
}

// The finished response flushes the held tokens; every token of it has been
// read, so its own final_audio_proc_ms is proven.
func TestSTTCoveredMSOnStreamEnd(t *testing.T) {
	t.Parallel()
	s := coveredStream(20_000)
	finished := procFrame(2_000)
	finished["finished"] = true
	got := coveredValues(t, feed(t, s,
		procFrame(1_000, word(" held", 0, 400, true)),
		finished,
	))
	if want := []int64{2_000}; !equalInt64s(got, want) {
		t.Fatalf("finals covered_ms = %v, want %v", got, want)
	}
}

// A cut prefix of a long diarized segment leaves the rest of the segment's
// final tokens held, so it only repeats the last covered_ms; the segment's
// closing final advances it.
func TestSTTCoveredMSOnCutPrefixDoesNotMove(t *testing.T) {
	t.Parallel()
	s := coveredStream(100_000)
	s.diarize = true
	frames := []map[string]any{procFrame(500, word(" first", 0, 300, true), sonioxEnd(400))}
	stretch, _ := longStretch(80, true)
	for _, frame := range stretch {
		frame["final_audio_proc_ms"] = 30_000
		frames = append(frames, frame)
	}
	finals := feed(t, s, frames...)
	if len(finals) < 3 {
		t.Fatalf("want a cut, got finals %+v", finals)
	}
	values := coveredValues(t, finals)
	for index, value := range values[1 : len(values)-1] {
		if value != 500 {
			t.Fatalf("cut final %d covered_ms = %d, want 500 (all: %v)", index+1, value, values)
		}
	}
	if last := values[len(values)-1]; last != 30_000 {
		t.Fatalf("closing final covered_ms = %d, want 30000", last)
	}
}

// covered_ms is only for one channel of PCM without Soniox's translation.
func TestSTTCoveredMSOnlyOnMonoUntranslatedPCM(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name string
		edit func(*runtimepkg.AdapterRequest)
		rate int64
	}{
		{"mono", func(*runtimepkg.AdapterRequest) {}, 32_000},
		{"stereo", func(r *runtimepkg.AdapterRequest) { r.Media.Channels = 2 }, 0},
		{"translating", func(r *runtimepkg.AdapterRequest) {
			r.Options.STT = &protocol.SttOptions{Translation: &protocol.SttTranslation{TargetLanguage: "es"}}
		}, 0},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			server := newSTTServer(t, func(ctx context.Context, conn *websocket.Conn) {
				_, _ = readJSONObject(ctx, conn)
				waitForPeer(ctx, conn)
			})
			defer server.Close()
			adapter, err := NewSTT(sttTestConfig(server.URL))
			if err != nil {
				t.Fatal(err)
			}
			request := sttAdapterRequest(server.URL)
			testCase.edit(&request)
			stream, err := adapter.Open(context.Background(), request)
			if err != nil {
				t.Fatal(err)
			}
			defer abortStream(stream)
			if got := stream.(*sttStream).pcmBytesPerSecond; got != testCase.rate {
				t.Fatalf("pcmBytesPerSecond = %d, want %d", got, testCase.rate)
			}
		})
	}
	s := coveredStream(20_000)
	s.pcmBytesPerSecond = 0
	if finals := feed(t, s, procFrame(1_000, word(" hi", 0, 300, true), sonioxEnd(400))); len(finals) != 1 || finals[0].covered != nil {
		t.Fatalf("finals = %+v", finals)
	}
}

// End to end: audio written through WriteAudio bounds covered_ms, and the
// final read off the socket carries Soniox's final_audio_proc_ms.
func TestSTTCoveredMSThroughTheSocket(t *testing.T) {
	t.Parallel()
	audio := make([]byte, 32_000) // 1 s at 16 kHz mono
	// The audio counts as sent only once WriteAudio returns; a final read
	// before that is meant to carry less, so the reply waits for it.
	written := make(chan struct{})
	server := newSTTServer(t, func(ctx context.Context, conn *websocket.Conn) {
		if _, err := readJSONObject(ctx, conn); err != nil {
			return
		}
		if err := expectBinary(ctx, conn, audio); err != nil {
			return
		}
		select {
		case <-written:
		case <-ctx.Done():
			return
		}
		_ = writeJSONFrame(ctx, conn, procFrame(900, word(" hi", 0, 300, true), sonioxEnd(400)))
		waitForPeer(ctx, conn)
	})
	defer server.Close()
	adapter, err := NewSTT(sttTestConfig(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	stream, err := adapter.Open(context.Background(), sttAdapterRequest(server.URL))
	if err != nil {
		t.Fatal(err)
	}
	defer abortStream(stream)
	if err := stream.WriteAudio(context.Background(), audio); err != nil {
		t.Fatal(err)
	}
	close(written)
	for _, event := range collectEvents(t, stream.Events(), 2) {
		if event.Type != protocol.EventTranscriptFinal {
			continue
		}
		var data struct {
			CoveredMS *int64 `json:"covered_ms"`
		}
		if err := json.Unmarshal(event.Data, &data); err != nil || data.CoveredMS == nil || *data.CoveredMS != 900 {
			t.Fatalf("final = %s, err=%v; want covered_ms 900", event.Data, err)
		}
		return
	}
	t.Fatal("no final")
}
