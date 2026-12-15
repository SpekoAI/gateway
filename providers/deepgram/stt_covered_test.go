package deepgram

import (
	"context"
	"encoding/json"
	"testing"
	"testing/synctest"
	"time"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

// covered_ms on a Listen stream is the end of the chain of is_final windows
// from 0: interim results never carry it, a chunk final (is_final without
// speech_final) moves it like an endpoint does, an empty final extends the
// chain, a window after a hole does not, it rounds down, and it never goes
// backwards.
func TestListenFinalsCarryCoveredMS(t *testing.T) {
	t.Parallel()
	s := coveredStream(16, 20)
	for _, raw := range []string{
		`{"type":"Results","start":0,"duration":1.2,"is_final":false,"channel":{"alternatives":[{"transcript":"hello"}]}}`,
		`{"type":"Results","start":0,"duration":2.5,"is_final":true,"speech_final":false,"channel":{"alternatives":[{"transcript":"hello there"}]}}`,
		`{"type":"Results","start":2.5,"duration":0.8,"is_final":false,"channel":{"alternatives":[{"transcript":"how"}]}}`,
		`{"type":"Results","start":2.5,"duration":1.25,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"how are you"}]}}`,
		// A window the vendor reports ending earlier must not pull covered_ms back.
		`{"type":"Results","start":3.0,"duration":0.5,"is_final":true,"speech_final":false,"channel":{"alternatives":[{"transcript":"you"}]}}`,
		// An empty final is silence: no event, and covered_ms waits for the next final.
		`{"type":"Results","start":3.75,"duration":3.0,"is_final":true,"channel":{"alternatives":[{"transcript":""}]}}`,
		`{"type":"Results","start":6.75,"duration":1.0,"is_final":true,"channel":{"alternatives":[{"transcript":"bye"}]}}`,
		// A window after a hole proves nothing about the hole.
		`{"type":"Results","start":9.0,"duration":1.0,"is_final":true,"channel":{"alternatives":[{"transcript":"later"}]}}`,
		// 40 ms past the chain's end is a hole, not float error.
		`{"type":"Results","start":7.79,"duration":0.5006,"is_final":true,"channel":{"alternatives":[{"transcript":"on"}]}}`,
		// Float error at the joint (under 1 ms) still joins; the end is rounded down.
		`{"type":"Results","start":7.7504,"duration":0.5006,"is_final":true,"channel":{"alternatives":[{"transcript":"so"}]}}`,
	} {
		var message inboundMessage
		if err := json.Unmarshal([]byte(raw), &message); err != nil {
			t.Fatal(err)
		}
		if err := s.emitResults(message, json.RawMessage(raw)); err != nil {
			t.Fatal(err)
		}
	}
	close(s.events)
	var finals []int64
	for event := range s.events {
		var data struct {
			CoveredMS *int64 `json:"covered_ms"`
		}
		if err := json.Unmarshal(event.Data, &data); err != nil {
			t.Fatal(err)
		}
		switch event.Type {
		case protocol.EventTranscriptDelta, protocol.EventSpeechEnded:
			if data.CoveredMS != nil {
				t.Fatalf("%s carries covered_ms %d", event.Type, *data.CoveredMS)
			}
		case protocol.EventTranscriptFinal:
			if data.CoveredMS == nil {
				t.Fatalf("final without covered_ms: %s", event.Data)
			}
			finals = append(finals, *data.CoveredMS)
		}
	}
	want := []int64{2500, 3750, 3750, 7750, 7750, 7750, 8251}
	if len(finals) != len(want) {
		t.Fatalf("finals covered_ms = %v, want %v", finals, want)
	}
	for i := range want {
		if finals[i] != want[i] {
			t.Fatalf("finals covered_ms = %v, want %v", finals, want)
		}
	}
}

// Deepgram finalizes each channel on its own, so a multichannel stream and
// Flux (whose turns are not Listen windows) never carry covered_ms.
func TestCoveredMSOnlyOnMonoListen(t *testing.T) {
	t.Parallel()
	raw := `{"type":"Results","start":0,"duration":1,"is_final":true,"speech_final":true,"channel":{"alternatives":[{"transcript":"hi"}]}}`
	var message inboundMessage
	if err := json.Unmarshal([]byte(raw), &message); err != nil {
		t.Fatal(err)
	}
	s := &stream{ctx: context.Background(), events: make(chan runtimepkg.ProviderEvent, 4), mono: false}
	if err := s.emitResults(message, json.RawMessage(raw)); err != nil {
		t.Fatal(err)
	}
	if event := <-s.events; hasCoveredMS(t, event.Data) {
		t.Fatalf("multichannel final carries covered_ms: %s", event.Data)
	}

	flux := &stream{ctx: context.Background(), events: make(chan runtimepkg.ProviderEvent, 4), flux: true, mono: true, extension: fluxExtensionID}
	turn := `{"type":"TurnInfo","event":"EndOfTurn","transcript":"hi","audio_window_start":0,"audio_window_end":1}`
	if err := flux.handleMessage([]byte(turn), time.Now()); err != nil {
		t.Fatal(err)
	}
	close(flux.events)
	for event := range flux.events {
		if hasCoveredMS(t, event.Data) {
			t.Fatalf("flux %s carries covered_ms: %s", event.Type, event.Data)
		}
	}
}

// coveredStream is a mono 16 kHz PCM Listen stream that has sent sentSeconds
// of audio.
func coveredStream(events int, sentSeconds float64) *stream {
	s := &stream{ctx: context.Background(), events: make(chan runtimepkg.ProviderEvent, events), mono: true, pcmBytesPerSecond: 32_000}
	s.attemptedBytes.Store(int64(sentSeconds * 32_000))
	s.sentBytes.Store(int64(sentSeconds * 32_000))
	return s
}

// finalsCoveredMS feeds raw Results frames to s and returns the covered_ms of
// each final transcript.
func finalsCoveredMS(t *testing.T, s *stream, frames ...string) []int64 {
	t.Helper()
	for _, raw := range frames {
		var message inboundMessage
		if err := json.Unmarshal([]byte(raw), &message); err != nil {
			t.Fatal(err)
		}
		if err := s.emitResults(message, json.RawMessage(raw)); err != nil {
			t.Fatal(err)
		}
	}
	close(s.events)
	var finals []int64
	for event := range s.events {
		if event.Type != protocol.EventTranscriptFinal {
			continue
		}
		var data struct {
			CoveredMS *int64 `json:"covered_ms"`
		}
		if err := json.Unmarshal(event.Data, &data); err != nil {
			t.Fatal(err)
		}
		if data.CoveredMS == nil {
			t.Fatalf("final without covered_ms: %s", event.Data)
		}
		finals = append(finals, *data.CoveredMS)
	}
	return finals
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

// A final moves covered_ms only with both "start" and "duration" present and
// not negative: a missing field must not read as 0.
func TestCoveredMSNeedsCompleteWindow(t *testing.T) {
	t.Parallel()
	got := finalsCoveredMS(t, coveredStream(16, 20),
		`{"type":"Results","start":0,"duration":1,"is_final":true,"channel":{"alternatives":[{"transcript":"one"}]}}`,
		// No start: would read as 0 and claim 0..5 s.
		`{"type":"Results","duration":5,"is_final":true,"channel":{"alternatives":[{"transcript":"no start"}]}}`,
		// No duration: would read as a window ending at its start.
		`{"type":"Results","start":1,"is_final":true,"channel":{"alternatives":[{"transcript":"no duration"}]}}`,
		`{"type":"Results","start":1,"duration":null,"is_final":true,"channel":{"alternatives":[{"transcript":"null duration"}]}}`,
		`{"type":"Results","start":-1,"duration":3,"is_final":true,"channel":{"alternatives":[{"transcript":"negative start"}]}}`,
		`{"type":"Results","start":1,"duration":-0.5,"is_final":true,"channel":{"alternatives":[{"transcript":"negative duration"}]}}`,
		`{"type":"Results","start":1,"duration":1,"is_final":true,"channel":{"alternatives":[{"transcript":"two"}]}}`,
	)
	if want := []int64{1000, 1000, 1000, 1000, 1000, 1000, 2000}; !equalInt64s(got, want) {
		t.Fatalf("finals covered_ms = %v, want %v", got, want)
	}
}

// covered_ms never passes the audio this connection sent: the chain follows
// the vendor's windows, the published value is clamped to the audio sent, and
// a huge or infinite end neither publishes past it nor overflows.
func TestCoveredMSBoundedBySentAudio(t *testing.T) {
	t.Parallel()
	got := finalsCoveredMS(t, coveredStream(16, 2),
		`{"type":"Results","start":0,"duration":1,"is_final":true,"channel":{"alternatives":[{"transcript":"one"}]}}`,
		// Ends 500 ms past the 2 s sent: published as 2 s.
		`{"type":"Results","start":1,"duration":1.5,"is_final":true,"channel":{"alternatives":[{"transcript":"past"}]}}`,
		`{"type":"Results","start":1,"duration":1e300,"is_final":true,"channel":{"alternatives":[{"transcript":"huge"}]}}`,
		`{"type":"Results","start":1e308,"duration":1e308,"is_final":true,"channel":{"alternatives":[{"transcript":"inf end"}]}}`,
	)
	if want := []int64{1000, 2000, 2000, 2000}; !equalInt64s(got, want) {
		t.Fatalf("finals covered_ms = %v, want %v", got, want)
	}
	if got := floorMilliseconds(1e300); got != 0 {
		t.Fatalf("floorMilliseconds(1e300) = %d, want 0", got)
	}
}

// A window ending more than coveredSentSlack past the audio sent moves
// nothing, so an absurd duration cannot claim later audio; normal finals
// still extend the chain afterwards.
func TestCoveredMSIgnoresWindowFarPastSentAudio(t *testing.T) {
	t.Parallel()
	s := coveredStream(16, 3)
	got := finalsCoveredMS(t, s,
		`{"type":"Results","start":0,"duration":1,"is_final":true,"channel":{"alternatives":[{"transcript":"one"}]}}`,
		`{"type":"Results","start":1,"duration":1e300,"is_final":true,"channel":{"alternatives":[{"transcript":"huge"}]}}`,
		`{"type":"Results","start":1,"duration":1,"is_final":true,"channel":{"alternatives":[{"transcript":"two"}]}}`,
		`{"type":"Results","start":2,"duration":1,"is_final":true,"channel":{"alternatives":[{"transcript":"three"}]}}`,
	)
	if want := []int64{1000, 1000, 2000, 3000}; !equalInt64s(got, want) {
		t.Fatalf("finals covered_ms = %v, want %v", got, want)
	}
	if s.coveredEnd != 3 {
		t.Fatalf("coveredEnd = %v, want 3", s.coveredEnd)
	}
}

// One large write (2 s) is in flight when the final for 0-1.5 s arrives: the
// window is believable, so the chain extends, but nothing is published past
// the audio successfully sent until the write completes.
func TestCoveredMSFinalDuringInFlightWrite(t *testing.T) {
	t.Parallel()
	s := coveredStream(4, 0)
	s.attemptedBytes.Add(2 * 32_000)
	got := func(raw string) int64 {
		t.Helper()
		var message inboundMessage
		if err := json.Unmarshal([]byte(raw), &message); err != nil {
			t.Fatal(err)
		}
		if err := s.emitResults(message, json.RawMessage(raw)); err != nil {
			t.Fatal(err)
		}
		var data struct {
			CoveredMS *int64 `json:"covered_ms"`
		}
		event := <-s.events
		if err := json.Unmarshal(event.Data, &data); err != nil || data.CoveredMS == nil {
			t.Fatalf("final = %s, err=%v", event.Data, err)
		}
		return *data.CoveredMS
	}
	if covered := got(`{"type":"Results","start":0,"duration":1.5,"is_final":true,"channel":{"alternatives":[{"transcript":"in flight"}]}}`); covered != 0 || s.coveredEnd != 1.5 {
		t.Fatalf("during the write covered_ms = %d, coveredEnd = %v; want 0, 1.5", covered, s.coveredEnd)
	}
	s.sentBytes.Add(2 * 32_000) // the write completes
	if covered := got(`{"type":"Results","start":1.5,"duration":0,"is_final":true,"channel":{"alternatives":[{"transcript":"next"}]}}`); covered != 1500 {
		t.Fatalf("after the write covered_ms = %d, want 1500", covered)
	}
}

// A failed write takes back its attempted bytes and never counts as sent.
func TestCoveredMSFailedWriteRestoresAttempted(t *testing.T) {
	t.Parallel()
	s := coveredStream(1, 1)
	s.closed.Store(true)
	if err := s.WriteAudio(context.Background(), make([]byte, 32_000)); err == nil {
		t.Fatal("write on a closed stream succeeded")
	}
	if a, sent := s.attemptedBytes.Load(), s.sentBytes.Load(); a != 32_000 || sent != 32_000 {
		t.Fatalf("attempted, sent = %d, %d; want 32000, 32000", a, sent)
	}
}

// The sent audio is floored in integer math: just under 1 ms at 48001 Hz
// (95 bytes = 0.98956 ms) publishes 0, not 1.
func TestSentMillisecondsFloorsInIntegerMath(t *testing.T) {
	t.Parallel()
	s := &stream{pcmBytesPerSecond: 48_001 * 2}
	s.sentBytes.Store(95)
	if got := s.sentMilliseconds(); got != 0 {
		t.Fatalf("sentMilliseconds = %d, want 0", got)
	}
	s.sentBytes.Store(48_001 * 2)
	if got := s.sentMilliseconds(); got != 1000 {
		t.Fatalf("sentMilliseconds = %d, want 1000", got)
	}
}

// A final read before its audio's write is counted publishes at most the
// audio counted so far, without breaking the chain: once the counter catches
// up, the next final publishes the full chain end. A failed write is never
// counted, so it never raises covered_ms.
func TestCoveredMSFinalAheadOfSentCount(t *testing.T) {
	t.Parallel()
	s := coveredStream(4, 1)
	final := func(raw string) int64 {
		t.Helper()
		var message inboundMessage
		if err := json.Unmarshal([]byte(raw), &message); err != nil {
			t.Fatal(err)
		}
		if err := s.emitResults(message, json.RawMessage(raw)); err != nil {
			t.Fatal(err)
		}
		event := <-s.events
		var data struct {
			CoveredMS *int64 `json:"covered_ms"`
		}
		if err := json.Unmarshal(event.Data, &data); err != nil || data.CoveredMS == nil {
			t.Fatalf("final = %s, err=%v", event.Data, err)
		}
		return *data.CoveredMS
	}
	if got := final(`{"type":"Results","start":0,"duration":1.5,"is_final":true,"channel":{"alternatives":[{"transcript":"ahead"}]}}`); got != 1000 {
		t.Fatalf("final ahead of the count published %d, want 1000", got)
	}
	s.closed.Store(true)
	if err := s.WriteAudio(context.Background(), make([]byte, 32_000)); err == nil {
		t.Fatal("write on a closed stream succeeded")
	}
	s.closed.Store(false)
	if got := final(`{"type":"Results","start":1.5,"duration":0.5,"is_final":true,"channel":{"alternatives":[{"transcript":"failed"}]}}`); got != 1000 {
		t.Fatalf("after a failed write covered_ms = %d, want 1000", got)
	}
	// The writes for the next 2 s succeed and are counted.
	s.attemptedBytes.Add(2 * 32_000)
	s.sentBytes.Add(2 * 32_000)
	if got := final(`{"type":"Results","start":2,"duration":0.5,"is_final":true,"channel":{"alternatives":[{"transcript":"caught up"}]}}`); got != 2500 {
		t.Fatalf("after the count caught up covered_ms = %d, want 2500", got)
	}
}

// An Opus stream has no byte rate to bound covered_ms by, so it carries none.
func TestCoveredMSOffWithoutPCMByteRate(t *testing.T) {
	t.Parallel()
	if got := pcmBytesPerSecond(protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 16_000, Channels: 1}); got != 32_000 {
		t.Fatalf("pcm byte rate = %d, want 32000", got)
	}
	if got := pcmBytesPerSecond(protocol.MediaFormat{Encoding: "opus", SampleRateHz: 48_000, Channels: 1}); got != 0 {
		t.Fatalf("opus byte rate = %d, want 0", got)
	}
	raw := `{"type":"Results","start":0,"duration":1,"is_final":true,"channel":{"alternatives":[{"transcript":"hi"}]}}`
	var message inboundMessage
	if err := json.Unmarshal([]byte(raw), &message); err != nil {
		t.Fatal(err)
	}
	opus := &stream{ctx: context.Background(), events: make(chan runtimepkg.ProviderEvent, 4), mono: true}
	if err := opus.emitResults(message, json.RawMessage(raw)); err != nil {
		t.Fatal(err)
	}
	if event := <-opus.events; hasCoveredMS(t, event.Data) {
		t.Fatalf("opus final carries covered_ms: %s", event.Data)
	}
}

func hasCoveredMS(t *testing.T, data json.RawMessage) bool {
	t.Helper()
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	_, ok := fields["covered_ms"]
	return ok
}

func TestListenSilentCoverageIsOrderedAndOptIn(t *testing.T) {
	t.Parallel()
	for _, enabled := range []bool{false, true} {
		s := coveredStream(10, 1)
		s.silentCoverage = enabled
		for _, raw := range []string{
			`{"type":"Results","start":0,"duration":0.28,"is_final":true,"channel":{"alternatives":[{"transcript":"before"}]}}`,
			`{"type":"Results","start":0.28,"duration":0.2,"is_final":false,"channel":{"alternatives":[{"transcript":""}]}}`,
			`{"type":"Results","start":0.28,"duration":0.2,"is_final":true,"channel":{"alternatives":[{}]}}`,
			`{"type":"Results","start":0.48,"duration":0.12,"is_final":true,"channel":{"alternatives":[{"transcript":""}]}}`,
			`{"type":"Results","start":0.28,"duration":0.3605,"is_final":true,"channel":{"alternatives":[{"transcript":"","words":[{"word":"private"}]}]}}`,
			`{"type":"Results","start":0.28,"duration":0.3605,"is_final":true,"channel":{"alternatives":[{"transcript":""}]}}`,
			`{"type":"Results","start":0.6405,"duration":0.3595,"is_final":true,"channel":{"alternatives":[{"transcript":"after"}]}}`,
		} {
			if err := s.handleMessage([]byte(raw), time.Now()); err != nil {
				t.Fatal(err)
			}
		}
		close(s.events)
		if first := <-s.events; first.Type != protocol.EventTranscriptFinal {
			t.Fatalf("first = %+v", first)
		}
		if enabled {
			event := <-s.events
			if event.Type != runtimepkg.EventSTTSilentCoverage || len(event.Extensions) != 0 || event.Billing != nil ||
				string(event.Data) != `{"audio_end_ms":641,"audio_start_ms":280,"covered_ms":640}` {
				t.Fatalf("silence = %+v (%s)", event, event.Data)
			}
		}
		if last := <-s.events; last.Type != protocol.EventTranscriptFinal || len(s.events) != 0 {
			t.Fatalf("last = %+v, extra events = %d", last, len(s.events))
		}
	}
}

// The provider sees the last audio before the local write returns and
// never sends another final. The reader must publish the actual coverage
// once, before any later events, without waiting for a repeat result.
func TestListenCoverageDuringWrite(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		words string
		kind  protocol.EventType
	}{
		{"silence", "", runtimepkg.EventSTTSilentCoverage},
		{"words", "tail", protocol.EventTranscriptFinal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := coveredStream(3, 0.28)
				s.silentCoverage = true
				const size = 11536 // 360.5 ms
				s.attemptedBytes.Add(size)
				// An earlier final within the successful count must not wait on
				// this later write. Only the following result overlaps it.
				if err := s.handleMessage([]byte(`{"type":"Results","start":0,"duration":0.28,"is_final":true,"channel":{"alternatives":[{"transcript":"first"}]}}`), time.Now()); err != nil {
					t.Fatal(err)
				}
				result := []byte(`{"type":"Results","start":0.28,"duration":0.3605,"is_final":true,"channel":{"alternatives":[{"transcript":"` + tc.words + `"}]}}`)
				done := make(chan error, 1)
				go func() {
					if err := s.handleMessage(result, time.Now()); err != nil {
						done <- err
						return
					}
					done <- s.handleMessage([]byte(`{"type":"SpeechStarted","timestamp":0.65}`), time.Now())
				}()
				synctest.Wait()
				if first := <-s.events; first.Type != protocol.EventTranscriptFinal || len(s.events) != 0 {
					t.Fatal("coverage or subsequent event overtook the pending write")
				}
				s.finishAudioWrite(size, nil)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				event := <-s.events
				var data struct {
					Text    string `json:"text"`
					Covered *int64 `json:"covered_ms"`
					End     int64  `json:"audio_end_ms"`
				}
				if err := json.Unmarshal(event.Data, &data); err != nil || event.Type != tc.kind || data.Text != tc.words || data.Covered == nil || *data.Covered != 640 || data.End != 641 {
					t.Fatalf("final = %s %s (%v)", event.Type, event.Data, err)
				}
				if next := <-s.events; next.Type != protocol.EventSpeechStarted || len(s.events) != 0 {
					t.Fatal("coverage did not precede the next event exactly once")
				}
				if tc.words == "" {
					if err := s.handleMessage(result, time.Now()); err != nil || len(s.events) != 0 {
						t.Fatal("duplicate silence republished coverage")
					}
				}
			})
		})
	}
}

func TestListenCoverageWriteFailureAndAbort(t *testing.T) {
	t.Parallel()
	for _, abort := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			s := coveredStream(1, 0.25)
			s.silentCoverage = true
			s.ctx, s.cancel = context.WithCancel(context.Background())
			defer s.cancel()
			s.attemptedBytes.Add(8000)
			done := make(chan error, 1)
			go func() {
				done <- s.handleMessage([]byte(`{"type":"Results","start":0,"duration":0.5,"is_final":true,"channel":{"alternatives":[{"transcript":""}]}}`), time.Now())
			}()
			synctest.Wait()
			if len(s.events) != 0 {
				t.Fatal("published before the write settled")
			}
			if abort {
				s.cancel()
				if err := <-done; err != context.Canceled || len(s.events) != 0 {
					t.Fatalf("canceled reader = %v, events = %d", err, len(s.events))
				}
				close(s.events)
				s.finishAudioWrite(8000, context.Canceled)
				return
			}
			s.finishAudioWrite(8000, context.DeadlineExceeded)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			event := <-s.events
			if event.Type != runtimepkg.EventSTTSilentCoverage || string(event.Data) != `{"audio_end_ms":500,"audio_start_ms":0,"covered_ms":250}` {
				t.Fatalf("failed write advanced coverage: %s", event.Data)
			}
		})
	}
}
