package runtime

import (
	"context"
	"sync"
	"time"
)

// STTLivenessProviderStream exposes an optional liveness probe for the
// serving native STT connection. The probe never sends provider input.
type STTLivenessProviderStream interface {
	STTLiveness() *STTLiveness
}

// STTLiveness tracks native frame receipt separately from downstream
// consumption. Its zero value is ready for use.
type STTLiveness struct {
	mu       sync.Mutex
	latest   time.Time
	progress chan struct{}
	done     chan struct{}
	ended    bool
}

// Observe records a positive provider frame. receivedAt must be sampled on
// the adapter's local monotonic clock when the frame is received.
func (s *STTLiveness) Observe(receivedAt time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended || !receivedAt.After(s.latest) {
		return
	}
	s.latest = receivedAt
	if s.progress != nil {
		close(s.progress)
		s.progress = nil
	}
}

// End seals liveness before terminal output can wait on a consumer.
func (s *STTLiveness) End() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.ended {
		s.ended = true
		if s.done != nil {
			close(s.done)
		}
	}
}

// Done closes when native provider liveness ends.
func (s *STTLiveness) Done() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.doneLocked()
}

func (s *STTLiveness) doneLocked() <-chan struct{} {
	if s.done == nil {
		s.done = make(chan struct{})
		if s.ended {
			close(s.done)
		}
	}
	return s.done
}

// Authorize orders a caller's bounded confirmation against native End.
// The callback must honor its deadline. A dial still requires fresh Probe evidence.
func (s *STTLiveness) Authorize(ctx context.Context, confirm func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ended {
		return ErrSessionClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return confirm(ctx)
}

// Probe waits for a positive native provider frame received after the probe
// began. Buffered frames and progress observed after termination cannot pass.
func (s *STTLiveness) Probe(ctx context.Context) error {
	started := time.Now()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.mu.Lock()
		if s.ended || s.latest.After(started) {
			ended := s.ended
			s.mu.Unlock()
			if ended {
				return ErrSessionClosed
			}
			return ctx.Err()
		}
		if s.progress == nil {
			s.progress = make(chan struct{})
		}
		progress, done := s.progress, s.doneLocked()
		s.mu.Unlock()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
			return ErrSessionClosed
		case <-progress:
		}
	}
}
