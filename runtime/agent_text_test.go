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

// A provider slow to take input must not let agent text fail the call: past
// a quarter of the input queue, agent text is dropped while the caller's
// audio keeps the rest of the room, an end of turn still gets in, and one
// that finds the queue full waits and reaches the provider ahead of the
// agent's next words.
func TestSTTSessionDropsAgentTextBeforeItCrowdsOutAudio(t *testing.T) {
	t.Parallel()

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
	for index := 0; index < limits.MaxInputMessages-share-1; index++ {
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
	close(release)
	audioFrames := limits.MaxInputMessages - share - 1
	deadline := time.Now().Add(2 * time.Second)
	for countCalls(adapter.last.Calls(), "audio") < audioFrames {
		if time.Now().After(deadline) {
			t.Fatal("provider never drained the queue")
		}
		time.Sleep(time.Millisecond)
	}
	if err := session.AppendText("Anything else?"); err != nil {
		t.Fatalf("agent text after the queue drained: %v", err)
	}
	session.Close()
	collectEvents(t, session)
	if err := session.Err(); err != nil {
		t.Fatalf("session failed: %v", err)
	}
	calls := callKinds(adapter.last.Calls())
	if countCalls(adapter.last.Calls(), "text.append") != 2+share || countCalls(adapter.last.Calls(), "text.commit") != 2 || countCalls(adapter.last.Calls(), "audio") != audioFrames {
		t.Fatalf("provider calls = %v", calls)
	}
	if tail := calls[len(calls)-3:]; !reflect.DeepEqual(tail, []string{"text.commit", "text.append:Anything else?", "session.close"}) {
		t.Fatalf("calls end with %v", tail)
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
