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
