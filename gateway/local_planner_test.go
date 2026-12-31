package gateway_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/controlplane"
	"github.com/SpekoAI/gateway/gateway"
	"github.com/SpekoAI/gateway/protocol"
)

func TestLocalPlannerIssuesVerifiableCredentialFreeBYOKPlan(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, time.August, 5, 12, 0, 0, 0, time.UTC)
	planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{
		Providers: []string{"deepgram"}, Now: func() time.Time { return now }, MaxSessionDuration: time.Hour,
	})
	if err != nil {
		t.Fatalf("new local planner: %v", err)
	}
	plan, requestID, err := planner.CreateSessionPlan(context.Background(), localPlanRequest(), controlplane.CreateOptions{IdempotencyKey: "local-1"})
	if err != nil {
		t.Fatalf("create local plan: %v", err)
	}
	if requestID != "" || plan.Execution.CredentialSource != protocol.CredentialsBYOK || plan.Execution.ProviderRoute != protocol.RouteProviderDirect || plan.Route.Provider != "deepgram" || plan.Route.Credential != nil {
		t.Fatalf("local plan = %+v, request_id=%q", plan, requestID)
	}
	if plan.Telemetry != (protocol.Telemetry{}) {
		t.Fatalf("local plan unexpectedly carries a remote destination: telemetry=%+v", plan.Telemetry)
	}
	if err := plan.Validate(now); err != nil {
		t.Fatalf("local plan validation: %v", err)
	}
	if err := planner.Verify(context.Background(), plan); err != nil {
		t.Fatalf("verify local plan: %v", err)
	}
	encoded, err := json.Marshal(plan)
	if err != nil {
		t.Fatalf("marshal local plan: %v", err)
	}
	if !strings.Contains(string(encoded), `"telemetry":{}`) {
		t.Fatalf("local telemetry JSON = %s", encoded)
	}

	plan.Route.Model = "tampered"
	if err := planner.Verify(context.Background(), plan); !errors.Is(err, gateway.ErrLocalPlanSignature) {
		t.Fatalf("tampered plan error = %v", err)
	}
}

func TestLocalPlannerHonorsRequestedSessionCeiling(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, time.August, 28, 12, 0, 0, 0, time.UTC)
	planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{
		Providers: []string{"deepgram"}, Now: func() time.Time { return now }, MaxSessionDuration: time.Hour,
	})
	if err != nil {
		t.Fatalf("new local planner: %v", err)
	}
	request := localPlanRequest()
	request.Request.MaxSessionSeconds = 90
	plan, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{})
	if err != nil {
		t.Fatalf("create local plan: %v", err)
	}
	if plan.Reservation.LeaseDurationSeconds != 90 || plan.Reservation.Usage.AuthorizedUnits != 90 {
		t.Fatalf("reservation = %+v, want 90-second caller ceiling", plan.Reservation)
	}
	if want := now.Add(90 * time.Second); !plan.Reservation.LeaseExpiresAt.Equal(want) {
		t.Fatalf("lease expiry = %s, want %s", plan.Reservation.LeaseExpiresAt, want)
	}
}

func TestLocalPlannerRequiresBYOKAndUnambiguousProvider(t *testing.T) {
	t.Parallel()
	planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{Providers: []string{"deepgram", "elevenlabs"}})
	if err != nil {
		t.Fatalf("new local planner: %v", err)
	}
	request := localPlanRequest()
	request.Execution.CredentialSource = protocol.CredentialsManaged
	if _, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{}); !errors.Is(err, gateway.ErrLocalModeRequiresBYOK) {
		t.Fatalf("managed local request error = %v", err)
	}
	request = localPlanRequest()
	request.Request.Provider = "auto"
	request.Kind = protocol.SessionKindTTS
	request.Request.MaxInputCharacters = 100
	request.Media = &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 16_000, Channels: 1}
	if _, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{}); err == nil {
		t.Fatal("ambiguous local provider was selected implicitly")
	}
}

func TestLocalPlannerRoutesCartesiaSTT(t *testing.T) {
	t.Parallel()
	planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{Providers: []string{"cartesia"}})
	if err != nil {
		t.Fatalf("new local planner: %v", err)
	}
	request := localPlanRequest()
	request.Runtime.Adapters = []string{"cartesia.stt.v1"}
	request.Request.Provider = "cartesia"
	request.Request.Model = "auto"
	plan, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{})
	if err != nil {
		t.Fatalf("create Cartesia STT plan: %v", err)
	}
	if plan.Route.Provider != "cartesia" || plan.Route.Adapter != "cartesia.stt.v1" || plan.Route.Model != "ink-2" || plan.Route.Endpoint != "wss://api.cartesia.ai/stt/websocket" {
		t.Fatalf("Cartesia STT route = %+v", plan.Route)
	}
}

func TestLocalPlannerRoutesEveryCatalogEntryWithBYOK(t *testing.T) {
	t.Parallel()
	for _, entry := range gateway.Catalog() {
		entry := entry
		t.Run(string(entry.Kind)+"/"+entry.Provider, func(t *testing.T) {
			t.Parallel()
			overrides := map[string]gateway.LocalRouteOverride{}
			if entry.RequiresDeploymentConfig != "" {
				overrides[entry.Adapter] = gateway.LocalRouteOverride{
					Endpoint: "https://speech.googleapis.com/v2/projects/test-project/locations/eu/recognizers/_:recognize",
				}
			}
			planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{
				Providers: []string{entry.Provider}, RouteOverrides: overrides,
			})
			if err != nil {
				t.Fatalf("new local planner: %v", err)
			}
			request := localPlanRequest()
			request.Kind = entry.Kind
			request.Runtime.Adapters = []string{entry.Adapter}
			request.Request.Provider = entry.Provider
			// "auto" resolves to the provider's first row for the kind; a
			// provider with several rows (openai realtime vs live) reaches
			// the later ones only by naming their model.
			request.Request.Model = "auto"
			for _, sibling := range gateway.Catalog() {
				if sibling.Provider == entry.Provider && sibling.Kind == entry.Kind && sibling.Adapter != entry.Adapter {
					request.Request.Model = entry.DefaultModel
				}
			}
			if entry.Kind == protocol.SessionKindTTS {
				request.Request.MaxInputCharacters = 1_000
				request.Request.Voice = "test-voice"
			}
			if entry.Kind == protocol.SessionKindRealtime {
				request.Request.Voice = "test-voice"
				request.Request.S2S = &protocol.S2SOptions{OutputMedia: &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1}}
			}
			plan, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{})
			if err != nil {
				t.Fatalf("create local plan: %v", err)
			}
			if plan.Route.Provider != entry.Provider || plan.Route.Adapter != entry.Adapter || plan.Route.Model != entry.DefaultModel || plan.Route.Transport != entry.Transport {
				t.Fatalf("route = %+v, catalog = %+v", plan.Route, entry)
			}
			if entry.RequiresDeploymentConfig == "" && plan.Route.Endpoint != entry.Endpoint {
				t.Fatalf("route endpoint = %q, want %q", plan.Route.Endpoint, entry.Endpoint)
			}
			if strings.Contains(plan.Route.Endpoint, "PROJECT_ID") {
				t.Fatalf("route kept placeholder endpoint %q", plan.Route.Endpoint)
			}
		})
	}
}

func TestLocalPlannerAppliesOperatorVoiceOverride(t *testing.T) {
	t.Parallel()
	planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{
		Providers: []string{"cartesia"},
		RouteOverrides: map[string]gateway.LocalRouteOverride{
			"cartesia.tts.v1": {DefaultVoice: "operator-voice"},
		},
	})
	if err != nil {
		t.Fatalf("new local planner: %v", err)
	}
	request := localPlanRequest()
	request.Kind = protocol.SessionKindTTS
	request.Runtime.Adapters = []string{"cartesia.tts.v1"}
	request.Request = protocol.RequestOptions{Provider: "cartesia", Model: "auto", MaxInputCharacters: 1_000}
	plan, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{})
	if err != nil {
		t.Fatalf("create local plan: %v", err)
	}
	if plan.Route.Voice != "operator-voice" {
		t.Fatalf("route voice = %q", plan.Route.Voice)
	}
}

func localPlanRequest() protocol.SessionPlanRequest {
	return protocol.SessionPlanRequest{
		Kind: protocol.SessionKindSTT, Protocol: protocol.VoiceV0, ProtocolRevision: protocol.CurrentRevision,
		Runtime:   protocol.RuntimeDescriptor{Name: "go-gateway", Version: "test", InstanceID: "local-test", Placement: protocol.PlacementSidecar, ProviderRoutes: []protocol.ProviderRoute{protocol.RouteProviderDirect}, Adapters: []string{"deepgram.stt.v1"}},
		Execution: protocol.ExecutionRequest{ProviderRoute: protocol.RouteProviderDirect, CredentialSource: protocol.CredentialsBYOK, RelayPolicy: protocol.RelayForbidden},
		Request:   protocol.RequestOptions{Provider: "deepgram", Model: "nova-3"},
		Media:     &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 16_000, Channels: 1},
	}
}

// Gemini Live publishes several models on ONE row: the 3.8 generation shares
// the 3.1 preview's socket and protocol, so it must be reachable by name while
// "auto" keeps landing on the row default (the only measured Gemini Live id).
func TestLocalPlannerResolvesGeminiLiveModelsByName(t *testing.T) {
	t.Parallel()
	planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{Providers: []string{"google"}})
	if err != nil {
		t.Fatalf("new local planner: %v", err)
	}
	const endpoint = "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContentConstrained"
	for _, tc := range []struct{ model, wantModel string }{
		{"auto", "gemini-3.1-flash-live-preview"},
		{"", "gemini-3.1-flash-live-preview"},
		{"gemini-3.8-live", "gemini-3.8-live"},
		{"gemini-3.8-live-extended-thinking", "gemini-3.8-live-extended-thinking"},
	} {
		request := localPlanRequest()
		request.Kind = protocol.SessionKindRealtime
		request.Runtime.Adapters = []string{"google.live.v1"}
		request.Request.Provider = "google"
		request.Request.Model = tc.model
		request.Request.Voice = "Puck"
		request.Request.S2S = &protocol.S2SOptions{OutputMedia: &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1}}
		plan, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{})
		if err != nil {
			t.Fatalf("model %q: create local plan: %v", tc.model, err)
		}
		if plan.Route.Adapter != "google.live.v1" || plan.Route.Model != tc.wantModel || plan.Route.Endpoint != endpoint {
			t.Fatalf("model %q: route = %+v", tc.model, plan.Route)
		}
	}
}

// AssemblyAI retires realtime universal-3-5-pro on 2027-02-01. A bare or
// auto pin gets its named replacement, the 3.7 Realtime Agent, and an
// explicit 3.5 Pro pin still resolves to 3.5 Pro on the same socket.
func TestLocalPlannerResolvesAssemblyAIDefaultTo37Agent(t *testing.T) {
	t.Parallel()
	planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{Providers: []string{"assemblyai"}})
	if err != nil {
		t.Fatalf("new local planner: %v", err)
	}
	for _, tc := range []struct{ model, wantModel string }{
		{"auto", "assemblyai-stt-3-7-realtime-agent"},
		{"", "assemblyai-stt-3-7-realtime-agent"},
		{"universal-3-5-pro", "universal-3-5-pro"},
		{"universal-3-6-pro", "universal-3-6-pro"},
	} {
		request := localPlanRequest()
		request.Runtime.Adapters = []string{"assemblyai.stt.v1"}
		request.Request.Provider = "assemblyai"
		request.Request.Model = tc.model
		plan, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{})
		if err != nil {
			t.Fatalf("model %q: create local plan: %v", tc.model, err)
		}
		if plan.Route.Adapter != "assemblyai.stt.v1" || plan.Route.Model != tc.wantModel {
			t.Fatalf("model %q: route = %+v", tc.model, plan.Route)
		}
	}
}

// Grok Voice 3.0 is a model on the existing xai realtime row: reachable by
// name on the same socket, while "auto" stays on the grok-voice-latest alias.
func TestLocalPlannerResolvesGrokVoiceModelsByName(t *testing.T) {
	t.Parallel()
	planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{Providers: []string{"xai"}})
	if err != nil {
		t.Fatalf("new local planner: %v", err)
	}
	for _, tc := range []struct{ model, wantModel string }{
		{"auto", "grok-voice-latest"},
		{"", "grok-voice-latest"},
		{"grok-voice-3.0", "grok-voice-3.0"},
		{"grok-voice-think-fast-2.0", "grok-voice-think-fast-2.0"},
	} {
		request := localPlanRequest()
		request.Kind = protocol.SessionKindRealtime
		request.Runtime.Adapters = []string{"xai.realtime.v1"}
		request.Request.Provider = "xai"
		request.Request.Model = tc.model
		request.Request.Voice = "eve"
		request.Request.S2S = &protocol.S2SOptions{OutputMedia: &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1}}
		plan, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{})
		if err != nil {
			t.Fatalf("model %q: create local plan: %v", tc.model, err)
		}
		if plan.Route.Adapter != "xai.realtime.v1" || plan.Route.Model != tc.wantModel || plan.Route.Endpoint != "wss://api.x.ai/v1/realtime" {
			t.Fatalf("model %q: route = %+v", tc.model, plan.Route)
		}
	}
}

// The openai/realtime pair is the one (provider, kind) with two rows, and
// they differ by protocol. "auto" and every Realtime model must stay on the
// Realtime adapter; gpt-live-1 must reach the Live adapter by name and never
// by default.
func TestLocalPlannerResolvesOpenAIRealtimeRowsByModel(t *testing.T) {
	t.Parallel()
	planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{Providers: []string{"openai"}})
	if err != nil {
		t.Fatalf("new local planner: %v", err)
	}
	for _, tc := range []struct {
		model, wantAdapter, wantModel, wantEndpoint string
	}{
		{"auto", "openai.realtime.v1", "gpt-realtime-2.1", "wss://api.openai.com/v1/realtime"},
		{"", "openai.realtime.v1", "gpt-realtime-2.1", "wss://api.openai.com/v1/realtime"},
		{"gpt-realtime-2", "openai.realtime.v1", "gpt-realtime-2", "wss://api.openai.com/v1/realtime"},
		{"gpt-realtime-2.1", "openai.realtime.v1", "gpt-realtime-2.1", "wss://api.openai.com/v1/realtime"},
		{"gpt-live-1", "openai.live.v1", "gpt-live-1", "wss://api.openai.com/v1/live/sessions"},
		{"gpt-live-1.2", "openai.live.v1", "gpt-live-1.2", "wss://api.openai.com/v1/live/sessions"},
	} {
		request := localPlanRequest()
		request.Kind = protocol.SessionKindRealtime
		request.Runtime.Adapters = []string{"openai.realtime.v1", "openai.live.v1"}
		request.Request.Provider = "openai"
		request.Request.Model = tc.model
		request.Request.Voice = "marin"
		request.Request.S2S = &protocol.S2SOptions{OutputMedia: &protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1}}
		plan, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{})
		if err != nil {
			t.Fatalf("model %q: create local plan: %v", tc.model, err)
		}
		if plan.Route.Adapter != tc.wantAdapter || plan.Route.Model != tc.wantModel || plan.Route.Endpoint != tc.wantEndpoint {
			t.Fatalf("model %q: route = %+v", tc.model, plan.Route)
		}
	}
}

// OpenAI ends its speech models on 2027-01-06 with no replacement, so a named
// request says so and "auto" goes to the other configured TTS provider.
func TestLocalPlannerRefusesOpenAITTS(t *testing.T) {
	t.Parallel()
	planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{
		Providers: []string{"openai", "cartesia"},
		// A leftover override for the removed route must not stop the planner.
		RouteOverrides: map[string]gateway.LocalRouteOverride{"openai.tts.v1": {DefaultVoice: "coral"}},
	})
	if err != nil {
		t.Fatalf("new local planner: %v", err)
	}
	request := localPlanRequest()
	request.Kind = protocol.SessionKindTTS
	request.Runtime.Adapters = []string{"openai.tts.v1", "cartesia.tts.v1"}
	request.Request.Model = ""
	request.Request.MaxInputCharacters = 100
	request.Request.Provider = "openai"
	if _, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{}); err == nil || !strings.Contains(err.Error(), "2027-01-06") {
		t.Fatalf("openai tts error = %v, want the shutdown date", err)
	}
	request.Request.Provider = "auto"
	plan, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{})
	if err != nil {
		t.Fatalf("auto tts: %v", err)
	}
	if plan.Route.Provider != "cartesia" {
		t.Fatalf("auto tts provider = %q, want cartesia", plan.Route.Provider)
	}
}

func TestLocalPlannerPreservesClientSessionID(t *testing.T) {
	t.Parallel()
	planner, err := gateway.NewLocalPlanner(gateway.LocalPlannerConfig{Providers: []string{"deepgram"}})
	if err != nil {
		t.Fatalf("new local planner: %v", err)
	}

	request := localPlanRequest()
	request.Request.ClientSessionID = "custom-client-session-123"

	plan, _, err := planner.CreateSessionPlan(context.Background(), request, controlplane.CreateOptions{})
	if err != nil {
		t.Fatalf("create local plan: %v", err)
	}

	if plan.SessionID != "custom-client-session-123" {
		t.Fatalf("plan.SessionID = %q, want custom-client-session-123", plan.SessionID)
	}
	if plan.Reservation.ID != "local-custom-client-session-123" {
		t.Fatalf("plan.Reservation.ID = %q, want local-custom-client-session-123", plan.Reservation.ID)
	}
	if plan.Reservation.Concurrency.LeaseID != "local-custom-client-session-123" {
		t.Fatalf("plan.Reservation.Concurrency.LeaseID = %q, want local-custom-client-session-123", plan.Reservation.Concurrency.LeaseID)
	}
}
