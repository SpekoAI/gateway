package runtime

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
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
	synctest.Test(t, func(t *testing.T) {
		var liveness STTLiveness
		ended := liveness.Done()
		started := make(chan struct{})
		release := make(chan struct{})
		result := make(chan error, 1)
		go func() {
			result <- liveness.Authorize(t.Context(), func(ctx context.Context) error {
				close(started)
				<-release
				return ctx.Err()
			})
		}()
		<-started
		go liveness.End()
		synctest.Wait()
		select {
		case <-ended:
			t.Error("native End passed the active confirmation")
		default:
		}
		close(release)
		if err := <-result; err != nil {
			t.Fatalf("authorization: %v", err)
		}
		<-ended
		err := liveness.Authorize(t.Context(), func(context.Context) error {
			t.Fatal("authorization callback ran after native End")
			return nil
		})
		if !errors.Is(err, ErrSessionClosed) {
			t.Fatalf("authorization after End: %v", err)
		}
	})
}
