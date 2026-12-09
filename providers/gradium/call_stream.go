package gradium

import (
	"context"
	"sync"

	"github.com/SpekoAI/gateway/protocol"
	gw "github.com/SpekoAI/gateway/runtime"
)

// A Gradium end_of_stream drains exactly one socket. The call owns a stable
// event channel and opens a second socket only when it has more text.
type callStream struct {
	ctx        context.Context
	stop       context.CancelFunc
	input      chan callInput
	cancelTurn chan callInput
	closeOnce  sync.Once
	closeCall  chan struct{}
	done       chan struct{}
	events     chan gw.ProviderEvent
}

type callInput struct {
	ctx    context.Context
	text   string
	commit bool
	result chan error
}

func newCallStream(adapter *TTSAdapter, request gw.AdapterRequest, first *ttsStream) *callStream {
	ctx, cancel := context.WithCancel(context.Background())
	s := &callStream{ctx: ctx, stop: cancel, input: make(chan callInput), cancelTurn: make(chan callInput),
		closeCall: make(chan struct{}), done: make(chan struct{}), events: make(chan gw.ProviderEvent, adapter.eventBuffer)}
	go s.run(adapter, request, first)
	return s
}

func (s *callStream) Events() <-chan gw.ProviderEvent          { return s.events }
func (s *callStream) WriteAudio(context.Context, []byte) error { return gw.ErrUnsupportedOperation }
func (s *callStream) CommitAudio(context.Context) error        { return gw.ErrUnsupportedOperation }

func (s *callStream) send(ctx context.Context, ch chan callInput, msg callInput) error {
	msg.ctx, msg.result = ctx, make(chan error, 1)
	select {
	case ch <- msg:
	case <-s.closeCall:
		return gw.ErrSessionClosed
	case <-s.done:
		return gw.ErrSessionClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-msg.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	case <-s.done:
		return gw.ErrSessionClosed
	}
}

func (s *callStream) AppendText(ctx context.Context, text string) error {
	return s.send(ctx, s.input, callInput{text: text})
}
func (s *callStream) CommitText(ctx context.Context) error {
	return s.send(ctx, s.input, callInput{commit: true})
}
func (s *callStream) Cancel(ctx context.Context) error { return s.send(ctx, s.cancelTurn, callInput{}) }
func (s *callStream) Abort(context.Context) error      { s.stop(); return nil }
func (s *callStream) Close(context.Context) error {
	s.closeOnce.Do(func() { close(s.closeCall) })
	return nil
}

func (s *callStream) run(adapter *TTSAdapter, request gw.AdapterRequest, socket *ttsStream) {
	defer close(s.done)
	defer close(s.events)
	defer s.stop()
	discard := func() {
		if socket != nil {
			_ = socket.abort()
			socket = nil
		}
	}
	defer discard()
	closing := s.closeCall
	var committed, appended bool
	for {
		input := s.input
		if committed {
			input = nil
		}
		var events <-chan gw.ProviderEvent
		if socket != nil {
			events = socket.Events()
		}
		select {
		case <-s.ctx.Done():
			return
		case <-closing:
			closing = nil
			if !committed {
				return
			}
		case msg := <-s.cancelTurn:
			discard()
			committed, appended = false, false
			msg.result <- nil
		case msg := <-input:
			if msg.commit && !appended {
				msg.result <- gw.ErrNothingToCommit
				continue
			}
			ctx, cancel := context.WithCancel(msg.ctx)
			stop := context.AfterFunc(s.ctx, cancel)
			var err error
			if socket == nil {
				socket, err = adapter.openSocket(ctx, request)
			}
			if err == nil {
				if msg.commit {
					err = socket.CommitText(ctx)
					committed = err == nil
				} else {
					err = socket.AppendText(ctx, msg.text)
					appended = appended || err == nil
				}
			}
			stop()
			cancel()
			msg.result <- err
		case event, ok := <-events:
			if !ok {
				event = gw.ProviderEvent{Err: &gw.ProviderError{Code: "provider_unavailable", Message: "Gradium closed before end_of_stream"}}
			}
			select {
			case s.events <- event:
			case <-s.ctx.Done():
				return
			}
			if event.Err != nil {
				return
			}
			if event.Type == protocol.EventAudioDone {
				discard()
				appended, committed = false, false
				if closing == nil {
					return
				}
			}
		}
	}
}
