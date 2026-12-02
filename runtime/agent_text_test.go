package runtime_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/providers/mock"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

// agentTextAdapter opens mock STT streams that report agent text on or off,
// the way a Soniox stream reports what its start frame asked for.
type agentTextAdapter struct {
	base    *mock.Adapter
	enabled bool
	last    *agentTextStream
}

type agentTextStream struct {
	*mock.Stream
	enabled bool
}

func (s *agentTextStream) AgentTextEnabled() bool { return s.enabled }

func (a *agentTextAdapter) ID() string { return a.base.ID() }

func (a *agentTextAdapter) Open(ctx context.Context, request runtimepkg.AdapterRequest) (runtimepkg.ProviderStream, error) {
	stream, err := a.base.Open(ctx, request)
	if err != nil {
		return nil, err
	}
	a.last = &agentTextStream{Stream: stream.(*mock.Stream), enabled: a.enabled}
	return a.last, nil
}

func newAgentTextAdapter(enabled bool) *agentTextAdapter {
	return &agentTextAdapter{base: mock.NewSTTAdapter("mock.stt.v1"), enabled: enabled}
}

func callKinds(calls []mock.Call) []string {
	kinds := make([]string, len(calls))
	for index, call := range calls {
		kinds[index] = call.Kind
		if call.Text != "" {
			kinds[index] += ":" + call.Text
		}
	}
	return kinds
}

// Agent text on an STT session reaches the provider in order with the
// caller's audio, and an end-of-turn with nothing open does not end the call.
func TestSTTSessionForwardsAgentTextInOrderWithAudio(t *testing.T) {
	t.Parallel()

	adapter := newAgentTextAdapter(true)
	base := mock.NewSTTAdapter("mock.stt.v1")
	adapter.base = mock.NewAdapter(base.ID(), func(request runtimepkg.AdapterRequest) *mock.Stream {
		stream := base.Factory(request)
		appended := false
		stream.AppendTextHook = func(context.Context, string) error {
			appended = true
			return nil
		}
		stream.CommitTextHook = func(context.Context) error {
			if !appended {
				return runtimepkg.ErrNothingToCommit
			}
			appended = false
			return nil
		}
		return stream
	})
	engine := newEngine(t, adapter, runtimepkg.DefaultLimits(), runtimepkg.NopTelemetry{})
	session := openSession(t, engine, protocol.SessionKindSTT, adapter.ID())

	for step, call := range []func() error{
		func() error { return session.SubmitAudio(runtimepkg.AudioInput{Data: []byte{1, 2}}) },
		func() error { return session.AppendText("Your table is ") },
		func() error { return session.SubmitAudio(runtimepkg.AudioInput{Data: []byte{3, 4}}) },
		func() error { return session.AppendText("at seven.") },
		session.CommitText,
		session.CommitText,
		session.CommitAudio,
	} {
		if err := call(); err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
	}
	session.Close()
	collectEvents(t, session)
	if err := session.Err(); err != nil {
		t.Fatalf("session failed: %v", err)
	}
	want := []string{"audio", "text.append:Your table is ", "audio", "text.append:at seven.", "text.commit", "text.commit", "audio.commit", "session.close"}
	if got := callKinds(adapter.last.Calls()); !reflect.DeepEqual(got, want) {
		t.Fatalf("provider calls = %v, want %v", got, want)
	}
}

// An STT session whose stream did not switch agent text on refuses text at
// the door, and the refusal leaves the transcription running.
func TestSTTSessionRefusesAgentTextUnlessTheStreamTakesIt(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		adapter runtimepkg.Adapter
	}{
		{name: "stream without the capability", adapter: mock.NewSTTAdapter("mock.stt.v1")},
		{name: "stream with agent text off", adapter: newAgentTextAdapter(false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			engine := newEngine(t, tc.adapter, runtimepkg.DefaultLimits(), runtimepkg.NopTelemetry{})
			session := openSession(t, engine, protocol.SessionKindSTT, tc.adapter.ID())
			if err := session.AppendText("hello"); !errors.Is(err, runtimepkg.ErrUnsupportedOperation) {
				t.Fatalf("append text = %v", err)
			}
			if err := session.CommitText(); !errors.Is(err, runtimepkg.ErrUnsupportedOperation) {
				t.Fatalf("commit text = %v", err)
			}
			if err := session.SubmitAudio(runtimepkg.AudioInput{Data: []byte{1}}); err != nil {
				t.Fatalf("audio after a refused append: %v", err)
			}
			if err := session.CommitAudio(); err != nil {
				t.Fatalf("commit audio: %v", err)
			}
			session.Close()
			events := collectEvents(t, session)
			if err := session.Err(); err != nil {
				t.Fatalf("session failed: %v", err)
			}
			if last := events[len(events)-1].Type; last != protocol.EventSessionClosed {
				t.Fatalf("last event = %s", last)
			}
		})
	}
}

func TestSTTSessionBoundsOneAgentTextAppend(t *testing.T) {
	t.Parallel()

	adapter := newAgentTextAdapter(true)
	engine := newEngine(t, adapter, runtimepkg.DefaultLimits(), runtimepkg.NopTelemetry{})
	session := openSession(t, engine, protocol.SessionKindSTT, adapter.ID())

	if err := session.AppendText(""); err == nil {
		t.Fatal("empty agent text was accepted")
	}
	// The bound counts characters, not bytes: a full-length append in a
	// three-byte script is accepted.
	if err := session.AppendText(strings.Repeat("ह", runtimepkg.MaxAgentTextAppendRunes)); err != nil {
		t.Fatalf("append at the bound: %v", err)
	}
	if err := session.AppendText(strings.Repeat("a", runtimepkg.MaxAgentTextAppendRunes+1)); err == nil {
		t.Fatal("over-long agent text was accepted")
	}
	session.Close()
	collectEvents(t, session)
	if err := session.Err(); err != nil {
		t.Fatalf("session failed: %v", err)
	}
	if got := len(adapter.last.Calls()); got != 2 {
		t.Fatalf("provider calls = %v, want the accepted append and the close", callKinds(adapter.last.Calls()))
	}
}

// stalledAgentTextSession opens an agent-text STT session whose provider
// stalls on its first append, then fills the input queue the way a burst
// does behind a slow provider: agent text up to its quarter (the rest is
// dropped, not refused), an end of turn, and audio in all the room left.
// A last end of turn then finds the queue full and is held.
func stalledAgentTextSession(t *testing.T) (*runtimepkg.Session, *agentTextAdapter, func(), int) {
	t.Helper()
	adapter := newAgentTextAdapter(true)
	base := mock.NewSTTAdapter("mock.stt.v1")
	stalled := make(chan struct{})
	release := make(chan struct{})
	adapter.base = mock.NewAdapter(base.ID(), func(request runtimepkg.AdapterRequest) *mock.Stream {
		stream := base.Factory(request)
		// Transcript events are beside the point here; leave the event queue
		// to the session's terminal events.
		stream.WriteAudioHook = func(context.Context, []byte) error { return nil }
		first := true
		stream.AppendTextHook = func(context.Context, string) error {
			if first {
				first = false
				close(stalled)
				<-release
			}
			return nil
		}
		return stream
	})
	limits := runtimepkg.DefaultLimits()
	engine := newEngine(t, adapter, limits, runtimepkg.NopTelemetry{})
	session := openSession(t, engine, protocol.SessionKindSTT, adapter.ID())

	if err := session.AppendText("first "); err != nil {
		t.Fatalf("first append: %v", err)
	}
	<-stalled
	share := limits.MaxInputMessages / 4
	for index := 0; index < limits.MaxInputMessages; index++ {
		if err := session.AppendText("word "); err != nil {
			t.Fatalf("append %d under a stalled provider: %v", index, err)
		}
	}
	if err := session.CommitText(); err != nil {
		t.Fatalf("end of turn under a stalled provider: %v", err)
	}
	audioFrames := limits.MaxInputMessages - share - 1
	for index := 0; index < audioFrames; index++ {
		if err := session.SubmitAudio(runtimepkg.AudioInput{Data: []byte{1, 2}}); err != nil {
			t.Fatalf("audio frame %d behind dropped agent text: %v", index, err)
		}
	}
	// The queue is full: audio is refused as before, but an end of turn
	// neither fails the session nor lets later agent text join its turn.
	if err := session.SubmitAudio(runtimepkg.AudioInput{Data: []byte{1, 2}}); !errors.Is(err, runtimepkg.ErrBackpressure) {
		t.Fatalf("audio into a full queue = %v", err)
	}
	if err := session.CommitText(); err != nil {
		t.Fatalf("end of turn into a full queue: %v", err)
	}
	if err := session.AppendText("still full "); err != nil {
		t.Fatalf("agent text behind a waiting end of turn: %v", err)
	}
	drain := func() {
		close(release)
		deadline := time.Now().Add(2 * time.Second)
		for countCalls(adapter.last.Calls(), "audio") < audioFrames {
			if time.Now().After(deadline) {
				t.Fatal("provider never drained the queue")
			}
			time.Sleep(time.Millisecond)
		}
	}
	return session, adapter, drain, 1 + share
}

// A provider slow to take input must not let agent text fail the call, and
// an end of turn that found the queue full reaches the provider ahead of
// whatever input comes next: agent text, caller audio or the close.
func TestSTTSessionKeepsAgentTextBehindAStalledProvider(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		next func(*runtimepkg.Session) error
		tail []string
	}{
		{"agent text", func(s *runtimepkg.Session) error { return s.AppendText("Anything else?") }, []string{"text.commit", "text.append:Anything else?", "session.close"}},
		{"caller audio", func(s *runtimepkg.Session) error { return s.SubmitAudio(runtimepkg.AudioInput{Data: []byte{9}}) }, []string{"text.commit", "audio", "session.close"}},
		{"close", func(*runtimepkg.Session) error { return nil }, []string{"audio", "text.commit", "session.close"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			session, adapter, drain, appended := stalledAgentTextSession(t)
			drain()
			if err := tc.next(session); err != nil {
				t.Fatalf("input after the queue drained: %v", err)
			}
			session.Close()
			collectEvents(t, session)
			if err := session.Err(); err != nil {
				t.Fatalf("session failed: %v", err)
			}
			calls := adapter.last.Calls()
			if got := countCalls(calls, "text.commit"); got != 2 {
				t.Fatalf("ends of turn = %d in %v", got, callKinds(calls))
			}
			if got := countCalls(calls, "text.append"); got < appended || got > appended+1 {
				t.Fatalf("appends = %d in %v", got, callKinds(calls))
			}
			kinds := callKinds(calls)
			if tail := kinds[len(kinds)-len(tc.tail):]; !reflect.DeepEqual(tail, tc.tail) {
				t.Fatalf("calls end with %v, want %v", tail, tc.tail)
			}
		})
	}
}

// Soniox bills agent text by the token, which a managed session's audio
// reservation does not cover: a managed session sends at most
// AgentTextRunesPerAuthorizedSecond characters per authorized second and
// drops the rest without failing. A BYOK session is not bounded.
func TestSTTSessionBoundsManagedAgentText(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		source protocol.CredentialSource
		want   []string
	}{
		{protocol.CredentialsManaged, []string{"text.append:" + strings.Repeat("a", 40), "text.append:" + strings.Repeat("c", 10)}},
		{protocol.CredentialsBYOK, []string{"text.append:" + strings.Repeat("a", 40), "text.append:" + strings.Repeat("b", 20), "text.append:" + strings.Repeat("c", 10)}},
	} {
		t.Run(string(tc.source), func(t *testing.T) {
			t.Parallel()
			adapter := newAgentTextAdapter(true)
			engine := newEngine(t, adapter, runtimepkg.DefaultLimits(), runtimepkg.NopTelemetry{})
			plan := validPlan(protocol.SessionKindSTT, adapter.ID(), 60)
			plan.Reservation.Usage.AuthorizedUnits = 2 // 50 characters when managed
			plan.Execution.CredentialSource = tc.source
			if tc.source == protocol.CredentialsManaged {
				plan.Route.Credential = &protocol.DelegatedCredential{Kind: protocol.CredentialBearer, Value: "short-lived", ExpiresAt: fixedNow.Add(time.Minute)}
			}
			session, err := engine.Open(context.Background(), runtimepkg.OpenRequest{Kind: protocol.SessionKindSTT, Plan: plan, Media: &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 16_000, Channels: 1}})
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			for _, text := range []string{strings.Repeat("a", 40), strings.Repeat("b", 20), strings.Repeat("c", 10)} {
				if err := session.AppendText(text); err != nil {
					t.Fatalf("append %q: %v", text[:1], err)
				}
			}
			session.Close()
			collectEvents(t, session)
			if err := session.Err(); err != nil {
				t.Fatalf("session failed: %v", err)
			}
			var appends []string
			for _, kind := range callKinds(adapter.last.Calls()) {
				if strings.HasPrefix(kind, "text.append") {
					appends = append(appends, kind)
				}
			}
			if !reflect.DeepEqual(appends, tc.want) {
				t.Fatalf("appends = %v", appends)
			}
		})
	}
}

func countCalls(calls []mock.Call, kind string) int {
	count := 0
	for _, call := range calls {
		if call.Kind == kind {
			count++
		}
	}
	return count
}

// With one slot free and an end of turn held, the caller's audio takes the
// slot: queuing the turn end there would leave the audio ErrBackpressure,
// which fails the session. The turn end waits for room for both.
func TestSTTSessionHeldTurnEndNeverTakesTheCallersSlot(t *testing.T) {
	t.Parallel()

	adapter := newAgentTextAdapter(true)
	base := mock.NewSTTAdapter("mock.stt.v1")
	entered := make(chan struct{}, 256)
	tokens := make(chan struct{})
	gate := func() {
		entered <- struct{}{}
		<-tokens
	}
	adapter.base = mock.NewAdapter(base.ID(), func(request runtimepkg.AdapterRequest) *mock.Stream {
		stream := base.Factory(request)
		stream.WriteAudioHook = func(context.Context, []byte) error { gate(); return nil }
		stream.AppendTextHook = func(context.Context, string) error { gate(); return nil }
		stream.CommitTextHook = func(context.Context) error { gate(); return nil }
		return stream
	})
	limits := runtimepkg.DefaultLimits()
	engine := newEngine(t, adapter, limits, runtimepkg.NopTelemetry{})
	session := openSession(t, engine, protocol.SessionKindSTT, adapter.ID())

	if err := session.AppendText("first "); err != nil {
		t.Fatalf("first append: %v", err)
	}
	<-entered // the provider is now stalled inside the first append
	if err := session.AppendText("word "); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := session.CommitText(); err != nil {
		t.Fatalf("end of turn: %v", err)
	}
	for index := 0; index < limits.MaxInputMessages-2; index++ {
		if err := session.SubmitAudio(runtimepkg.AudioInput{Data: []byte{1, 2}}); err != nil {
			t.Fatalf("audio frame %d: %v", index, err)
		}
	}
	if err := session.CommitText(); err != nil {
		t.Fatalf("end of turn into a full queue: %v", err)
	}
	// Let the provider take exactly one queued message: one slot frees.
	tokens <- struct{}{}
	<-entered
	if err := session.SubmitAudio(runtimepkg.AudioInput{Data: []byte{7}}); err != nil {
		t.Fatalf("audio into the one free slot: %v", err)
	}
	close(tokens)
	session.Close()
	collectEvents(t, session)
	if err := session.Err(); err != nil {
		t.Fatalf("session failed: %v", err)
	}
	kinds := callKinds(adapter.last.Calls())
	if tail := kinds[len(kinds)-3:]; !reflect.DeepEqual(tail, []string{"audio", "text.commit", "session.close"}) {
		t.Fatalf("calls end with %v", tail)
	}
	if got := countCalls(adapter.last.Calls(), "text.commit"); got != 2 {
		t.Fatalf("ends of turn = %d", got)
	}
}
