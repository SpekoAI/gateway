package runtime

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSTTLivenessProbeCannotReusePriorProgress(t *testing.T) {
	var liveness STTLiveness
	liveness.Observe(time.Now())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := liveness.Probe(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a prior provider frame satisfied the probe: %v", err)
	}
	liveness.End()
	liveness.Observe(time.Now())
	if err := liveness.Probe(context.Background()); !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("progress resumed after provider termination: %v", err)
	}
}

func TestSTTLivenessOrdersAuthorizationAndEnd(t *testing.T) {
	var liveness STTLiveness
	err := liveness.Authorize(t.Context(), func(ctx context.Context) error {
		// End uses this lane. Inspect it without a scheduler-dependent wait.
		if liveness.mu.TryLock() {
			liveness.mu.Unlock()
			t.Fatal("confirmation did not hold the native End lock")
		}
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 200*time.Millisecond {
			t.Fatal("confirmation did not receive the bounded deadline")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("authorization: %v", err)
	}
	liveness.End()
	err = liveness.Authorize(t.Context(), func(context.Context) error {
		t.Fatal("authorization callback ran after native End")
		return nil
	})
	if !errors.Is(err, ErrSessionClosed) {
		t.Fatalf("authorization after End: %v", err)
	}
}
