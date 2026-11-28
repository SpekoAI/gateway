package cartesia

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	runtimepkg "github.com/SpekoAI/gateway/runtime"
	"github.com/coder/websocket"
)

// A vendor 4xx that refuses the request itself is the caller's to fix, whether
// it arrives as a refused handshake or as the status_code of an error frame.
var vendorStatusCases = []struct {
	status    int
	code      string
	retryable bool // for a refused handshake; an error frame retries only on 5xx
}{
	{400, "invalid_request", false},
	{404, "invalid_request", false},
	{422, "invalid_request", false},
	{413, "input_too_large", false},
	{401, "authentication_failed", false},
	{403, "authentication_failed", false},
	{429, "provider_rate_limited", true},
	{409, "provider_unavailable", false},
	{500, "provider_unavailable", true},
	{503, "provider_unavailable", true},
}

func TestVendorStatusCode(t *testing.T) {
	t.Parallel()
	for _, test := range vendorStatusCases {
		if got := vendorStatusCode(test.status); got != test.code {
			t.Errorf("vendorStatusCode(%d) = %q, want %q", test.status, got, test.code)
		}
	}
	if got := vendorStatusCode(0); got != "provider_unavailable" {
		t.Errorf("vendorStatusCode(0) = %q, want provider_unavailable", got)
	}
}

func TestAdapterClassifiesRefusedHandshake(t *testing.T) {
	t.Parallel()
	for _, test := range vendorStatusCases {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(test.status)
		}))
		adapter, _ := New(testConfig(server.URL))
		stream, err := adapter.Open(context.Background(), adapterRequest(server.URL))
		if err == nil {
			err = stream.AppendText(context.Background(), "Hello")
			if err == nil {
				for event := range stream.Events() {
					if event.Err != nil {
						err = event.Err
						break
					}
				}
			}
			_ = stream.Close(context.Background())
		}
		server.Close()
		var failure *runtimepkg.ProviderError
		if !errors.As(err, &failure) || failure.Code != test.code || failure.ProviderStatus != test.status || failure.Retryable != test.retryable {
			t.Errorf("handshake %d: error = %+v, want code %s retryable %v", test.status, err, test.code, test.retryable)
		}
	}
}

func TestAdapterClassifiesErrorFrameStatus(t *testing.T) {
	t.Parallel()
	for _, test := range vendorStatusCases {
		server := newTTSServer(t, func(ctx context.Context, _ *http.Request, conn *websocket.Conn) {
			first, err := readGeneration(ctx, conn)
			if err != nil {
				return
			}
			_ = writeJSON(ctx, conn, map[string]any{"type": "error", "context_id": first.ContextID, "status_code": test.status, "done": true, "title": "Refused", "message": "refused"})
			waitForClientClose(ctx, conn)
		})
		adapter, _ := New(testConfig(server.URL))
		stream, err := adapter.Open(context.Background(), adapterRequest(server.URL))
		if err != nil {
			t.Fatalf("frame %d: open: %v", test.status, err)
		}
		if err := stream.AppendText(context.Background(), "Hello"); err != nil {
			t.Fatalf("frame %d: append: %v", test.status, err)
		}
		var failure *runtimepkg.ProviderError
		for event := range stream.Events() {
			if event.Err != nil {
				errors.As(event.Err, &failure)
				break
			}
		}
		_ = stream.Close(context.Background())
		server.Close()
		if failure == nil || failure.Code != test.code || failure.ProviderStatus != test.status || failure.Retryable != (test.status >= 500) {
			t.Errorf("frame %d: error = %+v, want code %s", test.status, failure, test.code)
		}
	}
}
