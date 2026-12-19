package gateway_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/gateway"
	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/providers/mock"
	"github.com/SpekoAI/gateway/providers/smallest"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

func TestPulseLanguageRefusalPreservesClassificationAndPermittedFallback(t *testing.T) {
	t.Parallel()
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("unsupported language reached Pulse")
	}))
	defer upstream.Close()
	pulse, err := smallest.NewSTT(smallest.STTConfig{AllowedEndpointHosts: []string{"127.0.0.1"}, AllowInsecureEndpoint: true})
	if err != nil {
		t.Fatal(err)
	}
	const language = "fil-PH"
	other := mock.NewAdapter("mock.stt.v1", func(request runtimepkg.AdapterRequest) *mock.Stream {
		if request.Options.Language != language {
			t.Errorf("fallback language = %q, want %q", request.Options.Language, language)
		}
		return mock.NewStream(1)
	})
	config, plans := newServerConfigWithAdapter(t, pulse, 0, 0, 0, 0)
	config.Runtime.Adapters = []string{pulse.ID(), other.ID()}
	config.Engine, err = runtimepkg.New(runtimepkg.Config{
		Adapters: []runtimepkg.Adapter{pulse, other},
		Verifier: runtimepkg.PlanVerifierFunc(func(context.Context, protocol.SessionPlan) error { return nil }),
		LocalCredentials: map[string]runtimepkg.LocalCredential{
			"smallest": {Kind: protocol.CredentialBearer, Value: "customer-smallest-key"},
			"mock":     {Kind: protocol.CredentialBearer, Value: "customer-mock-key"},
		},
		Now: func() time.Time { return gatewayNow },
	})
	if err != nil {
		t.Fatal(err)
	}
	plans.plan.Route.Provider = "smallest"
	plans.plan.Route.Model = "pulse"
	plans.plan.Route.Endpoint = "ws" + strings.TrimPrefix(upstream.URL, "http") + "/waves/v1/stt/live"
	server, err := gateway.New(config)
	if err != nil {
		t.Fatal(err)
	}
	local := httptest.NewServer(server.Handler())
	defer local.Close()
	body := gatewayRequestBody()
	body["request"] = map[string]string{"model": "auto", "language": language}

	response := postJSON(t, local.URL+"/v1/sessions", body, "local-token", "pulse-only")
	defer response.Body.Close()
	var failure struct {
		Error struct {
			Code, Source string
			Retryable    *bool
			Provider     struct{ Code string }
		}
	}
	if err := json.NewDecoder(response.Body).Decode(&failure); err != nil {
		t.Fatal(err)
	}
	e := failure.Error
	if response.StatusCode != http.StatusBadGateway || e.Code != "session_open_failed" || e.Source != "provider" ||
		e.Provider.Code != "unsupported_language" || e.Retryable == nil || *e.Retryable {
		t.Fatalf("Pulse refusal = %d %+v, want nonretryable unsupported_language", response.StatusCode, e)
	}
	if len(plans.fallbackCalls()) != 0 {
		t.Fatal("exchanged a plan without fallback permission")
	}

	// The language cannot succeed on Pulse, but a new plan can authorize another provider.
	fallback := gatewayPlan()
	fallback.PlanID = "plan-fallback"
	fallback.AttemptID = "attempt-fallback"
	plans.mu.Lock()
	plans.plan.Fallback = &protocol.Fallback{ExchangeURL: "https://control.speko.test/v1/sessions/session-gateway/fallback-plans"}
	plans.fallbackPlan = &fallback
	plans.mu.Unlock()
	retry := postJSON(t, local.URL+"/v1/sessions", body, "local-token", "pulse-with-fallback")
	defer retry.Body.Close()
	var created struct{ Route struct{ Provider string } }
	if err := json.NewDecoder(retry.Body).Decode(&created); err != nil {
		t.Fatal(err)
	}
	if retry.StatusCode != http.StatusCreated || created.Route.Provider != "mock" || other.LastStream() == nil {
		t.Fatalf("fallback = %d %+v, want an open mock session", retry.StatusCode, created)
	}
	deleteSession(t, local.URL+"/v1/sessions/"+fallback.SessionID, "local-token").Body.Close()
	if calls := plans.fallbackCalls(); len(calls) != 1 || calls[0].request.ProviderCode != "unsupported_language" || calls[0].request.ProviderStatus != 0 {
		t.Fatalf("fallback exchanges = %+v", calls)
	}
}
