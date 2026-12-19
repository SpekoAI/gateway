package protocol_test

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/protocol"
)

func TestSpeechProtocolsAndPublicRoutes(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		protocol protocol.SpeechProtocol
		route    string
	}{
		{protocol.SpeechProtocolOpenAIRealtimeV1, "/v1/realtime"},
		{protocol.SpeechProtocolOpenAILiveV1, "/v1/live"},
		{protocol.SpeechProtocolGoogleLiveV1, "/v1/bidi"},
		{protocol.SpeechProtocolXAIRealtimeV1, "/v1/realtime"},
		{protocol.SpeechProtocolOpenAIRealtimeTranslationV1, "/v1/realtime/translations"},
		{protocol.SpeechProtocolAlibabaLiveTranslateV1, "/v1/realtime/translations/qwen"},
		{protocol.SpeechProtocolInworldRealtimeV1, "/v1/realtime"},
		{protocol.SpeechProtocolFishRealtimeV1, "/v1/realtime"},
		{protocol.SpeechProtocolMetaRealtimeV1, "/v1/voice/realtime"},
	} {
		if !protocol.ValidSpeechProtocol(tc.protocol) {
			t.Fatalf("%s must be valid", tc.protocol)
		}
		if got := tc.protocol.PublicRoute(); got != tc.route {
			t.Fatalf("%s route = %q, want %q", tc.protocol, got, tc.route)
		}
	}
	if protocol.ValidSpeechProtocol("openai.realtime.v2") {
		t.Fatal("unknown protocol accepted")
	}
	// OpenAI and xAI deliberately share /v1/realtime. The exact model id
	// selects the protocol before the session configuration is built.
	if protocol.SpeechProtocolOpenAIRealtimeV1.PublicRoute() != protocol.SpeechProtocolXAIRealtimeV1.PublicRoute() {
		t.Fatal("realtime-shaped protocols must share /v1/realtime")
	}

	// LiveTranslate reuses Realtime event NAMES but is not conversational:
	// nothing may ask it for a response or edit a conversation it does not
	// have, audio rides the media path, session.finish is the hop-owned
	// close, and image frames are held back until they are bounded and priced.
	translate := protocol.SpeechProtocolAlibabaLiveTranslateV1
	for _, name := range []string{"session.update", "input_audio_buffer.commit", "input_audio_buffer.clear"} {
		if !protocol.ProviderControlAllowed(translate, name) {
			t.Fatalf("livetranslate must allow %s", name)
		}
	}
	for _, name := range []string{"response.create", "response.cancel", "conversation.item.create", "input_audio_buffer.append", "input_image_buffer.append", "session.finish", "session.close"} {
		if protocol.ProviderControlAllowed(translate, name) {
			t.Fatalf("livetranslate must refuse %s", name)
		}
	}
	if types := protocol.ProviderControlTypes(translate); len(types) != 3 || types[0] != "input_audio_buffer.clear" {
		t.Fatalf("livetranslate control types = %v", types)
	}

	// Inworld forwards every Realtime control plus response.speak, and
	// response.speak stays Inworld-only.
	inworld := protocol.SpeechProtocolInworldRealtimeV1
	realtime := protocol.ProviderControlTypes(protocol.SpeechProtocolOpenAIRealtimeV1)
	fish := protocol.SpeechProtocolFishRealtimeV1
	if got := protocol.ProviderControlTypes(fish); !slices.Equal(got, realtime) {
		t.Fatalf("Fish Realtime control types = %v, want %v", got, realtime)
	}
	for _, name := range realtime {
		if !protocol.ProviderControlAllowed(fish, name) {
			t.Fatalf("Fish Realtime must allow %s", name)
		}
	}
	if protocol.ProviderControlAllowed(fish, "response.speak") {
		t.Fatal("Fish Realtime must refuse the Inworld response.speak control")
	}
	if got := protocol.ProviderControlTypes(inworld); len(got) != len(realtime)+1 {
		t.Fatalf("inworld control types = %v, want realtime %v plus response.speak", got, realtime)
	}
	for _, name := range append(realtime, "response.speak") {
		if !protocol.ProviderControlAllowed(inworld, name) {
			t.Fatalf("inworld must allow %s", name)
		}
	}
	if protocol.ProviderControlAllowed(protocol.SpeechProtocolOpenAIRealtimeV1, "response.speak") {
		t.Fatal("openai realtime must refuse response.speak")
	}
}

func TestBidiControlsAreKeyTaggedAndSeparate(t *testing.T) {
	t.Parallel()
	// Gemini Live frames carry no "type" field, so the type-tagged allowlist
	// must never answer for them — otherwise a Realtime control name would
	// read as forwardable on a protocol that has no such command.
	for _, controlType := range []string{"session.update", "response.create", "clientContent"} {
		if protocol.ProviderControlAllowed(protocol.SpeechProtocolGoogleLiveV1, controlType) {
			t.Fatalf("%q must not be forwardable through the type-tagged path on google.live.v1", controlType)
		}
	}
	if len(protocol.ProviderControlTypes(protocol.SpeechProtocolGoogleLiveV1)) != 0 {
		t.Fatal("google.live.v1 exposes no type-tagged controls")
	}

	for _, key := range []string{"clientContent", "toolResponse"} {
		if !protocol.BidiControlAllowed(key) {
			t.Fatalf("%q must be forwardable on /v1/bidi", key)
		}
	}
	// setup defines the admitted session and realtimeInput is the media path;
	// forwarding either as a control would let a caller redefine or bypass
	// what was admitted.
	for _, key := range []string{"setup", "realtimeInput", "serverContent", ""} {
		if protocol.BidiControlAllowed(key) {
			t.Fatalf("%q must not be forwardable on /v1/bidi", key)
		}
	}
	if got := protocol.BidiControlKeys(); len(got) != 2 || got[0] != "clientContent" || got[1] != "toolResponse" {
		t.Fatalf("BidiControlKeys = %v, want a sorted [clientContent toolResponse]", got)
	}
}

func TestLiveOptionsValidation(t *testing.T) {
	t.Parallel()
	valid := protocol.LiveOptions{
		History: []protocol.LiveHistoryItem{{Role: "user", Text: "hello"}},
		Delegation: &protocol.LiveDelegation{Type: protocol.LiveDelegationResponses, Responses: &protocol.LiveResponsesConfig{
			Model: "gpt-5.6-luna", MaxOutputTokens: 256,
			Tools: []protocol.LiveTool{protocol.NewLiveTool(json.RawMessage(`{"type":"web_search"}`)), protocol.NewLiveTool(json.RawMessage(`{"type":"function","name":"lookup"}`))},
		}},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid options rejected: %v", err)
	}
	if got := valid.Delegation.Responses.ToolTypes(); len(got) != 2 || got[0] != protocol.LiveToolWebSearch || got[1] != protocol.LiveToolFunction {
		t.Fatalf("tool types = %v", got)
	}
	for _, value := range []protocol.LiveSpeechEagerness{"", protocol.LiveSpeechEagernessLow, protocol.LiveSpeechEagernessMedium, protocol.LiveSpeechEagernessHigh} {
		options := valid
		options.SpeechEagerness = value
		if err := options.Validate(); err != nil {
			t.Fatalf("speech_eagerness %q rejected: %v", value, err)
		}
	}
	var nilDelegation *protocol.LiveDelegation
	if nilDelegation.Mode() != protocol.LiveDelegationClient {
		t.Fatal("absent delegation must be client mode")
	}
	cases := []struct {
		name   string
		mutate func(o *protocol.LiveOptions)
		want   string
	}{
		{"responses without model", func(o *protocol.LiveOptions) { o.Delegation.Responses.Model = "" }, "backend model"},
		{"responses auto model", func(o *protocol.LiveOptions) { o.Delegation.Responses.Model = "auto" }, "backend model"},
		{"client with backend", func(o *protocol.LiveOptions) { o.Delegation.Type = protocol.LiveDelegationClient }, "not valid for client"},
		{"unknown delegation", func(o *protocol.LiveOptions) { o.Delegation.Type = "server" }, "client or responses"},
		{"tiny max output", func(o *protocol.LiveOptions) { o.Delegation.Responses.MaxOutputTokens = 4 }, "max_output_tokens"},
		{"unsupported tool", func(o *protocol.LiveOptions) {
			o.Delegation.Responses.Tools = []protocol.LiveTool{protocol.NewLiveTool(json.RawMessage(`{"type":"file_search"}`))}
		}, "not supported"},
		{"nameless function", func(o *protocol.LiveOptions) {
			o.Delegation.Responses.Tools = []protocol.LiveTool{protocol.NewLiveTool(json.RawMessage(`{"type":"function"}`))}
		}, "requires a name"},
		{"bad tier", func(o *protocol.LiveOptions) { o.Delegation.Responses.ServiceTier = "turbo" }, "service_tier"},
		{"bad history role", func(o *protocol.LiveOptions) { o.History[0].Role = "tool" }, "role"},
		{"empty history text", func(o *protocol.LiveOptions) { o.History[0].Text = " " }, "text"},
		{"oversized history", func(o *protocol.LiveOptions) {
			o.History = nil
			for i := 0; i < protocol.MaxLiveHistoryItems+1; i++ {
				o.History = append(o.History, protocol.LiveHistoryItem{Role: "user", Text: "x"})
			}
		}, "at most"},
		{"unknown speech eagerness", func(o *protocol.LiveOptions) { o.SpeechEagerness = "eager" }, "speech_eagerness"},
		{"oversized backend instructions", func(o *protocol.LiveOptions) {
			o.Delegation.Responses.Instructions = strings.Repeat("x", protocol.MaxLiveBackendInstructionsBytes+1)
		}, "instructions"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			options := valid
			options.History = append([]protocol.LiveHistoryItem(nil), valid.History...)
			delegation := *valid.Delegation
			responses := *valid.Delegation.Responses
			delegation.Responses = &responses
			options.Delegation = &delegation
			tc.mutate(&options)
			err := options.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestLiveToolRoundTripsVerbatim(t *testing.T) {
	t.Parallel()
	raw := `{"type":"function","name":"lookup","description":"d","parameters":{"type":"object","properties":{"id":{"type":"string"}}},"strict":true}`
	var config protocol.LiveResponsesConfig
	if err := json.Unmarshal([]byte(`{"model":"m","tools":[`+raw+`]}`), &config); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	encoded, err := json.Marshal(config.Tools[0])
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(encoded) != raw {
		t.Fatalf("tool changed shape: %s", encoded)
	}
}

func TestProviderControlAllowlistsAreProtocolScoped(t *testing.T) {
	t.Parallel()
	live := protocol.SpeechProtocolOpenAILiveV1
	realtime := protocol.SpeechProtocolOpenAIRealtimeV1
	for _, name := range []string{"session.instructions.append", "session.thinking.append", "session.commentary.append", "response.item.create", "response.create", "session.update", "session.input_audio.mute", "session.input_audio.unmute"} {
		if !protocol.ProviderControlAllowed(live, name) {
			t.Fatalf("live must allow %s", name)
		}
	}
	for _, name := range []string{"input_audio_buffer.commit", "response.cancel", "conversation.item.create", "session.start", "session.close", "session.input_audio.append"} {
		if protocol.ProviderControlAllowed(live, name) {
			t.Fatalf("live must refuse %s", name)
		}
	}
	for _, name := range []string{"input_audio_buffer.commit", "response.cancel", "conversation.item.create", "response.create", "session.update"} {
		if !protocol.ProviderControlAllowed(realtime, name) {
			t.Fatalf("realtime must allow %s", name)
		}
	}
	for _, name := range []string{"session.commentary.append", "response.item.create", "input_audio_buffer.append", "session.close"} {
		if protocol.ProviderControlAllowed(realtime, name) {
			t.Fatalf("realtime must refuse %s", name)
		}
	}
	if protocol.ProviderControlAllowed(protocol.SpeechProtocolGoogleLiveV1, "session.update") {
		t.Fatal("protocols without a public route forward no controls")
	}
	if types := protocol.ProviderControlTypes(live); len(types) != 8 || types[0] != "response.create" {
		t.Fatalf("live control types = %v", types)
	}
}

func TestProviderControlValidation(t *testing.T) {
	t.Parallel()
	live := protocol.SpeechProtocolOpenAILiveV1
	ok := protocol.ProviderControl{Type: "response.create", Payload: json.RawMessage(`{"type":"response.create","event_id":"c1"}`)}
	if err := ok.Validate(live); err != nil {
		t.Fatalf("valid control rejected: %v", err)
	}
	for _, tc := range []struct {
		name    string
		control protocol.ProviderControl
		want    string
	}{
		{"empty type", protocol.ProviderControl{Payload: json.RawMessage(`{}`)}, "type: required"},
		{"foreign type", protocol.ProviderControl{Type: "response.cancel", Payload: json.RawMessage(`{"type":"response.cancel"}`)}, "not a forwardable"},
		{"missing payload", protocol.ProviderControl{Type: "response.create"}, "payload"},
		{"array payload", protocol.ProviderControl{Type: "response.create", Payload: json.RawMessage(`[]`)}, "JSON object"},
		{"tag mismatch", protocol.ProviderControl{Type: "response.create", Payload: json.RawMessage(`{"type":"session.update"}`)}, "does not match"},
		{"oversized", protocol.ProviderControl{Type: "response.create", Payload: json.RawMessage(`{"type":"response.create","x":"` + strings.Repeat("y", protocol.MaxProviderControlBytes) + `"}`)}, "at most"},
	} {
		if err := tc.control.Validate(live); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: err = %v, want %q", tc.name, err, tc.want)
		}
	}
	event := protocol.ProviderEvent{Type: "session.delegation.created", Payload: json.RawMessage(`{"type":"session.delegation.created","delegation":{"id":"item_1"}}`)}
	if err := event.Validate(); err != nil {
		t.Fatalf("valid event rejected: %v", err)
	}
	if err := (protocol.ProviderEvent{Type: "x", Payload: json.RawMessage(`"s"`)}).Validate(); err == nil {
		t.Fatal("non-object event payload accepted")
	}
}

func TestRelayPlanProtocolRules(t *testing.T) {
	t.Parallel()
	var plan protocol.RelayPlan
	decodeFixture(t, "relay-plan-s2s.json", &plan)
	now := plan.ExpiresAt.Add(-time.Minute)
	if err := plan.Validate(now); err != nil {
		t.Fatalf("fixture must validate: %v", err)
	}
	plan.Protocol = ""
	if err := plan.Validate(now); err == nil || !strings.Contains(err.Error(), "protocol") {
		t.Fatalf("s2s plan without protocol accepted: %v", err)
	}
	plan.Protocol = "openai.realtime.v9"
	if err := plan.Validate(now); err == nil || !strings.Contains(err.Error(), "protocol") {
		t.Fatalf("unknown protocol accepted: %v", err)
	}
	plan.Protocol = protocol.SpeechProtocolOpenAILiveV1
	plan.Budgets = append(plan.Budgets, protocol.RelayBudget{Group: protocol.RelayBudgetGroupBackendInput, CeilingUnits: 1000})
	if err := plan.Validate(now); err == nil || !strings.Contains(err.Error(), "together") {
		t.Fatalf("lone backend_input accepted: %v", err)
	}
	plan.Budgets = append(plan.Budgets, protocol.RelayBudget{Group: protocol.RelayBudgetGroupBackendOutput, CeilingUnits: 500}, protocol.RelayBudget{Group: protocol.RelayBudgetGroupBackendTools, CeilingUnits: 4})
	if err := plan.Validate(now); err != nil {
		t.Fatalf("full live budget set rejected: %v", err)
	}
	plan.Budgets = plan.Budgets[1:]
	if err := plan.Validate(now); err == nil || !strings.Contains(err.Error(), "s2s_duration") {
		t.Fatalf("s2s plan without s2s_duration accepted: %v", err)
	}

	// Inworld is metered per response.done: the four component groups
	// replace s2s_duration, all together and alone, and only on Inworld.
	plan.Protocol = protocol.SpeechProtocolInworldRealtimeV1
	components := []protocol.RelayBudget{
		{Group: protocol.RelayBudgetGroupS2SLLMInput, CeilingUnits: 128_000},
		{Group: protocol.RelayBudgetGroupS2SLLMOutput, CeilingUnits: 4096},
		{Group: protocol.RelayBudgetGroupS2STTSCharacters, CeilingUnits: 16_384},
		{Group: protocol.RelayBudgetGroupS2SSTTDuration, CeilingUnits: 60},
	}
	plan.Budgets = components
	if err := plan.Validate(now); err != nil {
		t.Fatalf("inworld component plan rejected: %v", err)
	}
	plan.Budgets = components[:3]
	if err := plan.Validate(now); err == nil || !strings.Contains(err.Error(), "require s2s_llm_input") {
		t.Fatalf("partial component set accepted: %v", err)
	}
	plan.Budgets = []protocol.RelayBudget{{Group: protocol.RelayBudgetGroupS2SDuration, CeilingUnits: 60}}
	if err := plan.Validate(now); err == nil || !strings.Contains(err.Error(), "require s2s_llm_input") {
		t.Fatalf("duration-metered inworld plan accepted: %v", err)
	}
	for _, extra := range []protocol.RelayBudgetGroup{protocol.RelayBudgetGroupS2SDuration, protocol.RelayBudgetGroupBackendInput} {
		plan.Budgets = append(append([]protocol.RelayBudget(nil), components...), protocol.RelayBudget{Group: extra, CeilingUnits: 1})
		if err := plan.Validate(now); err == nil || !strings.Contains(err.Error(), "only the s2s component groups") {
			t.Fatalf("inworld plan with %s accepted: %v", extra, err)
		}
	}
	plan.Protocol = protocol.SpeechProtocolOpenAIRealtimeV1
	plan.Budgets = components
	if err := plan.Validate(now); err == nil || !strings.Contains(err.Error(), "valid only for inworld.realtime.v1") {
		t.Fatalf("component plan on a duration-metered protocol accepted: %v", err)
	}
	plan.Budgets = []protocol.RelayBudget{{Group: protocol.RelayBudgetGroupS2SDuration, CeilingUnits: 60}, components[0]}
	if err := plan.Validate(now); err == nil || !strings.Contains(err.Error(), "valid only for inworld.realtime.v1") {
		t.Fatalf("duration plan with a component group accepted: %v", err)
	}

	var sttPlan protocol.RelayPlan
	decodeFixture(t, "relay-plan-stt.json", &sttPlan)
	sttPlan.Protocol = protocol.SpeechProtocolOpenAILiveV1
	if err := sttPlan.Validate(sttPlan.ExpiresAt.Add(-time.Minute)); err == nil || !strings.Contains(err.Error(), "only for s2s") {
		t.Fatalf("stt plan with protocol accepted: %v", err)
	}
}
