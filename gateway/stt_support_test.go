package gateway

import (
	"errors"
	"slices"
	"testing"

	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/providers/assemblyai"
	"github.com/SpekoAI/gateway/providers/elevenlabs"
)

func boolPointer(value bool) *bool { return &value }

// Every STT provider in the catalog must either have a support row or be
// refused on any canonical ask. This is the default-deny guard: the next
// adapter someone adds cannot silently accept options and drop them.
func TestEverySttCatalogProviderFailsClosedOrHasASupportRow(t *testing.T) {
	t.Parallel()
	ask := &protocol.SttOptions{Diarization: boolPointer(true)}
	for _, entry := range providerCatalog {
		if entry.Kind != protocol.SessionKindSTT {
			continue
		}
		if _, known := sttOptionSupport[entry.Provider]; known {
			continue
		}
		err := validateSttRouteSupport(entry.Provider, entry.DefaultModel, ask)
		var supportError *SttSupportError
		if !errors.As(err, &supportError) {
			t.Fatalf("provider %q has no support row and must refuse any canonical ask, got %v", entry.Provider, err)
		}
	}
}

func TestSttRouteSupportFailsClosedByOptionAndProvider(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		provider string
		model    string
		options  *protocol.SttOptions
		refused  bool
		option   string
	}{
		{name: "nothing asked passes everywhere", provider: "cartesia", model: "ink-2", options: nil, refused: false},
		{name: "explicit false is not an ask", provider: "cartesia", model: "ink-2",
			options: &protocol.SttOptions{Diarization: boolPointer(false), NoiseReduction: boolPointer(false)}, refused: false},
		{name: "deepgram nova diarizes", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{Diarization: boolPointer(true)}, refused: false},
		{name: "deepgram flux has no diarization", provider: "deepgram", model: "flux-general-en",
			options: &protocol.SttOptions{Diarization: boolPointer(true)}, refused: true, option: "diarization"},
		{name: "scribe v3 live diarizes", provider: "elevenlabs", model: "scribe_v3_live",
			options: &protocol.SttOptions{Diarization: boolPointer(true)}, refused: false},
		{name: "scribe v2 realtime has no diarization", provider: "elevenlabs", model: "scribe_v2_realtime",
			options: &protocol.SttOptions{Diarization: boolPointer(true)}, refused: true, option: "diarization"},
		{name: "scribe v3 live forwards its own knobs", provider: "elevenlabs", model: "scribe_v3_live",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{
				"elevenlabs": {"turn_prediction": true, "multilang_mode": true, "vad_silence_threshold_secs": 0.5},
			}}, refused: false},
		{name: "turn prediction is refused on scribe v2 realtime", provider: "elevenlabs", model: "scribe_v2_realtime",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"elevenlabs": {"turn_prediction": true}}},
			refused: true, option: "provider_options.elevenlabs.turn_prediction"},
		{name: "multilingual mode is refused on scribe v2 realtime", provider: "elevenlabs", model: "scribe_v2_realtime",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"elevenlabs": {"multilang_mode": true}}},
			refused: true, option: "provider_options.elevenlabs.multilang_mode"},
		{name: "scribe v2 realtime keeps its vad threshold", provider: "elevenlabs", model: "scribe_v2_realtime",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"elevenlabs": {"vad_silence_threshold_secs": 0.7}}},
			refused: false},
		{name: "assemblyai streams speaker labels", provider: "assemblyai", model: "universal-3-5-pro",
			options: &protocol.SttOptions{Diarization: boolPointer(true)}, refused: false},
		{name: "assemblyai voice focus serves noise reduction", provider: "assemblyai", model: "universal-3-5-pro",
			options: &protocol.SttOptions{NoiseReduction: boolPointer(true)}, refused: false},
		{name: "assemblyai forwards its voice focus knobs", provider: "assemblyai", model: "universal-3-5-pro",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{
				"assemblyai": {"voice_focus": "far-field", "voice_focus_threshold": 0.9, "max_speakers": 2},
			}}, refused: false},
		{name: "soniox v5 diarizes", provider: "soniox", model: "stt-rt-v5",
			options: &protocol.SttOptions{Diarization: boolPointer(true)}, refused: false},
		{name: "soniox v6 diarizes", provider: "soniox", model: "stt-rt-v6",
			options: &protocol.SttOptions{Diarization: boolPointer(true)}, refused: false},
		{name: "soniox v5 labels languages", provider: "soniox", model: "stt-rt-v5",
			options: &protocol.SttOptions{LanguageIdentification: boolPointer(true)}},
		{name: "soniox v6 labels languages", provider: "soniox", model: "stt-rt-v6",
			options: &protocol.SttOptions{LanguageIdentification: boolPointer(true)}},
		{name: "unverified soniox model refuses language labels", provider: "soniox", model: "stt-rt-v4",
			options: &protocol.SttOptions{LanguageIdentification: boolPointer(true)}, refused: true, option: "language_identification"},
		{name: "deepgram refuses language labels", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{LanguageIdentification: boolPointer(true)}, refused: true, option: "language_identification"},
		{name: "unlisted provider refuses language labels", provider: "cartesia", model: "ink-2",
			options: &protocol.SttOptions{LanguageIdentification: boolPointer(true)}, refused: true, option: "language_identification"},
		{name: "false does not require language labels", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{LanguageIdentification: boolPointer(false)}},
		{name: "soniox v6 takes agent text", provider: "soniox", model: "stt-rt-v6",
			options: &protocol.SttOptions{AgentText: boolPointer(true)}},
		{name: "soniox v5 refuses agent text", provider: "soniox", model: "stt-rt-v5",
			options: &protocol.SttOptions{AgentText: boolPointer(true)}, refused: true, option: "agent_text"},
		{name: "deepgram refuses agent text", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{AgentText: boolPointer(true)}, refused: true, option: "agent_text"},
		{name: "unlisted provider refuses agent text by name", provider: "cartesia", model: "ink-2",
			options: &protocol.SttOptions{AgentText: boolPointer(true)}, refused: true, option: "agent_text"},
		{name: "false does not require agent text", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{AgentText: boolPointer(false)}},
		{name: "soniox translates", provider: "soniox", model: "stt-rt-v5",
			options: &protocol.SttOptions{Translation: &protocol.SttTranslation{TargetLanguage: "es"}}, refused: false},
		{name: "deepgram has no translation", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{Translation: &protocol.SttTranslation{TargetLanguage: "es"}}, refused: true, option: "translation"},
		{name: "unknown provider refuses translation by name", provider: "cartesia", model: "ink-2",
			options: &protocol.SttOptions{Translation: &protocol.SttTranslation{TargetLanguage: "es"}}, refused: true, option: "translation"},
		{name: "gladia cleans audio", provider: "gladia", model: "solaria-1",
			options: &protocol.SttOptions{NoiseReduction: boolPointer(true)}, refused: false},
		{name: "deepgram has no noise reduction", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{NoiseReduction: boolPointer(true)}, refused: true, option: "noise_reduction"},
		{name: "no streaming route returns word timestamps", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{WordTimestamps: boolPointer(true)}, refused: true, option: "word_timestamps"},
		{name: "unknown provider refuses word timestamps by name", provider: "cartesia", model: "ink-2",
			options: &protocol.SttOptions{WordTimestamps: boolPointer(true)}, refused: true, option: "word_timestamps"},
		{name: "cartesia takes no options at all", provider: "cartesia", model: "ink-2",
			options: &protocol.SttOptions{Keywords: []string{"Speko"}}, refused: true, option: "keywords"},
		{name: "openai live model folds keywords into the prompt", provider: "openai", model: "gpt-live-transcribe",
			options: &protocol.SttOptions{Keywords: []string{"Speko"}}, refused: false},
		{name: "openai keywords are refused on a model whose prompt is undocumented", provider: "openai", model: "gpt-4o-transcribe",
			options: &protocol.SttOptions{Keywords: []string{"Speko"}}, refused: true, option: "keywords"},
		{name: "openai prompt setting is gated the same way", provider: "openai", model: "gpt-4o-transcribe",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"openai": {"prompt": "names matter"}}},
			refused: true, option: "provider_options.openai.prompt"},
		{name: "an unlisted setting is refused by name", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"deepgram": {"keyterm_boost": "high"}}},
			refused: true, option: "provider_options.deepgram.keyterm_boost"},
		{name: "settings for a provider the route did not pick are ignored", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"elevenlabs": {"vad_silence_threshold_secs": 0.7}}},
			refused: false},
		{name: "deepgram v1 forwards its formatting knobs", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"deepgram": {"numerals": true, "endpointing": 1200}}},
			refused: false},
		// The model split guards the DEFAULT route: the catalog default is
		// flux-general-en, whose endpoint reads none of the v1 knobs.
		{name: "deepgram v1 knobs are refused on flux", provider: "deepgram", model: "flux-general-en",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"deepgram": {"numerals": true}}},
			refused: true, option: "provider_options.deepgram.numerals"},
		{name: "deepgram flux knobs are refused on v1 models", provider: "deepgram", model: "nova-3",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"deepgram": {"eot_threshold": 0.8}}},
			refused: true, option: "provider_options.deepgram.eot_threshold"},
		{name: "deepgram flux forwards its turn knobs", provider: "deepgram", model: "flux-general-en",
			options: &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"deepgram": {"eot_threshold": 0.8}}},
			refused: false},
	}
	for _, testCase := range cases {
		err := validateSttRouteSupport(testCase.provider, testCase.model, testCase.options)
		if !testCase.refused {
			if err != nil {
				t.Fatalf("%s: unexpected refusal %v", testCase.name, err)
			}
			continue
		}
		var supportError *SttSupportError
		if !errors.As(err, &supportError) {
			t.Fatalf("%s: expected an SttSupportError, got %v", testCase.name, err)
		}
		if supportError.Option != testCase.option {
			t.Fatalf("%s: refusal must name %q, named %q", testCase.name, testCase.option, supportError.Option)
		}
		if supportError.Provider == "" {
			t.Fatalf("%s: refusal must name the provider", testCase.name)
		}
	}
}

// A provider_options block naming a provider this build has never heard of is
// refused at create time, not silently carried: a misspelling would otherwise
// validate and then match nothing at any adapter.
func TestUnknownProviderInOptionsIsRefusedAtCreate(t *testing.T) {
	t.Parallel()
	options := &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"whisperfleet": {"punctuate": true}}}
	if err := validateSttOptionProviders(options); err == nil {
		t.Fatal("an unknown provider name must be refused")
	}
	known := &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"deepgram": {"punctuate": true}}}
	if err := validateSttOptionProviders(known); err != nil {
		t.Fatalf("a known provider validates: %v", err)
	}
	if err := validateSttOptionProviders(nil); err != nil {
		t.Fatalf("nil asks for nothing: %v", err)
	}
}

// Options never reach the control plane: the plan request must stay
// byte-identical whether or not the caller asked for anything, so a strict
// upstream parser and the warm-plan cache both see one request shape.
func TestPlanRequestStripsSttOptions(t *testing.T) {
	t.Parallel()
	body := CreateSessionRequest{
		Kind: protocol.SessionKindSTT,
		Request: protocol.RequestOptions{
			Provider: "auto", Language: "en", Model: "auto",
			STT: &protocol.SttOptions{Diarization: boolPointer(true)},
		},
	}
	request := planRequestFor(body, protocol.RuntimeDescriptor{}, nil)
	if request.Request.STT != nil {
		t.Fatal("stt options must not ride the control-plane request")
	}
	if body.Request.STT == nil {
		t.Fatal("stripping must not mutate the caller's body")
	}
}

// AssemblyAI answers a voice_focus_threshold sent without voice focus with an
// Error FRAME, after the handshake already succeeded — the session opens and
// then dies mid-call. Refusing it at create turns that into an answerable
// error naming the fix.
func TestAssemblyAIVoiceFocusThresholdRequiresVoiceFocus(t *testing.T) {
	t.Parallel()
	alone := &protocol.SttOptions{ProviderOptions: map[string]map[string]any{
		"assemblyai": {"voice_focus_threshold": 0.9},
	}}
	err := validateSttRouteSupport("assemblyai", "universal-3-5-pro", alone)
	var supportError *SttSupportError
	if !errors.As(err, &supportError) || supportError.Option != "provider_options.assemblyai.voice_focus_threshold" {
		t.Fatalf("a threshold alone must be refused by name, got %v", err)
	}
	// Either way of turning voice focus on satisfies the dependency.
	withCanonical := &protocol.SttOptions{
		NoiseReduction:  boolPointer(true),
		ProviderOptions: map[string]map[string]any{"assemblyai": {"voice_focus_threshold": 0.9}},
	}
	if err := validateSttRouteSupport("assemblyai", "universal-3-5-pro", withCanonical); err != nil {
		t.Fatalf("noise_reduction satisfies the dependency: %v", err)
	}
	withProviderOption := &protocol.SttOptions{ProviderOptions: map[string]map[string]any{
		"assemblyai": {"voice_focus": "far-field", "voice_focus_threshold": 0.9},
	}}
	if err := validateSttRouteSupport("assemblyai", "universal-3-5-pro", withProviderOption); err != nil {
		t.Fatalf("an explicit voice_focus satisfies the dependency: %v", err)
	}
}

// end_of_turn_confidence_threshold stays accepted on every AssemblyAI model, so
// callers that send it to universal-3-6-pro today keep working. The adapter
// leaves it off the URL for the models that do not read it.
func TestAssemblyAIEndOfTurnConfidenceIsAcceptedOnEveryModel(t *testing.T) {
	t.Parallel()
	threshold := &protocol.SttOptions{ProviderOptions: map[string]map[string]any{
		"assemblyai": {"end_of_turn_confidence_threshold": 0.6},
	}}
	for _, model := range []string{assemblyai.RealtimeAgent37Model, "universal-3-6-pro", "universal-3-5-pro", "universal-streaming-english", "universal-streaming-multilingual"} {
		if err := validateSttRouteSupport("assemblyai", model, threshold); err != nil {
			t.Fatalf("%s: threshold refused: %v", model, err)
		}
	}
}

// AssemblyAI answers an unknown mode with validation error 3006 after the
// handshake. The gateway refuses it at create. manual is not offered.
func TestAssemblyAIModeIsAKnownPreset(t *testing.T) {
	t.Parallel()
	mode := func(value any) *protocol.SttOptions {
		return &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"assemblyai": {"mode": value}}}
	}
	for _, model := range []string{"universal-3-5-pro", "universal-3-6-pro", assemblyai.RealtimeAgent37Model} {
		for _, preset := range []string{"min_latency", "balanced", "max_accuracy"} {
			if err := validateSttRouteSupport("assemblyai", model, mode(preset)); err != nil {
				t.Fatalf("%s must take mode=%s: %v", model, preset, err)
			}
		}
		for _, value := range []any{"manual", "fastest", "MIN_LATENCY", 1} {
			err := validateSttRouteSupport("assemblyai", model, mode(value))
			var supportError *SttSupportError
			if !errors.As(err, &supportError) || supportError.Option != "provider_options.assemblyai.mode" {
				t.Fatalf("%s mode=%v must be refused by name, got %v", model, value, err)
			}
		}
	}
}

// OpenAI's realtime session takes noise reduction whatever transcription
// model is configured, so the canonical ask is served there too.
func TestOpenAIServesNoiseReduction(t *testing.T) {
	t.Parallel()
	for _, model := range []string{"gpt-live-transcribe", "gpt-4o-transcribe"} {
		ask := &protocol.SttOptions{NoiseReduction: boolPointer(true)}
		if err := validateSttRouteSupport("openai", model, ask); err != nil {
			t.Fatalf("openai %s serves noise_reduction: %v", model, err)
		}
	}
}

// The threshold's dependency is on voice focus being ON, not on the key being
// present: `voice_focus: false` or an empty string leaves it off, and letting
// the threshold through lands on the same mid-call vendor error.
func TestVoiceFocusThresholdGuardChecksTheValueNotThePresence(t *testing.T) {
	t.Parallel()
	for _, off := range []any{false, "", "   ", true, "near_field", "on"} {
		options := &protocol.SttOptions{ProviderOptions: map[string]map[string]any{
			"assemblyai": {"voice_focus": off, "voice_focus_threshold": 0.9},
		}}
		if err := validateSttRouteSupport("assemblyai", "universal-3-5-pro", options); err == nil {
			t.Fatalf("voice_focus=%v leaves focus off and must not satisfy the dependency", off)
		}
	}
	// voice_focus is an ENUM: only the two hyphenated placements are voice
	// focus being on. `true` opens a session that the vendor then kills.
	for _, on := range []any{"near-field", "FAR-FIELD"} {
		options := &protocol.SttOptions{ProviderOptions: map[string]map[string]any{
			"assemblyai": {"voice_focus": on, "voice_focus_threshold": 0.9},
		}}
		if err := validateSttRouteSupport("assemblyai", "universal-3-5-pro", options); err != nil {
			t.Fatalf("voice_focus=%v turns focus on: %v", on, err)
		}
	}
}

// Probed against the live v3 socket: only near-field and far-field open a
// session. `true`, `near_field` and `on` are each answered with validation
// error 3006 after the handshake, so they are refused at create instead.
func TestAssemblyAIVoiceFocusMustNameAPlacement(t *testing.T) {
	t.Parallel()
	for _, bad := range []any{true, "true", "near_field", "on", 1} {
		options := &protocol.SttOptions{ProviderOptions: map[string]map[string]any{
			"assemblyai": {"voice_focus": bad},
		}}
		err := validateSttRouteSupport("assemblyai", "universal-3-5-pro", options)
		var supportError *SttSupportError
		if !errors.As(err, &supportError) || supportError.Option != "provider_options.assemblyai.voice_focus" {
			t.Fatalf("voice_focus=%v must be refused by name, got %v", bad, err)
		}
	}
	for _, good := range []string{"near-field", "far-field", "Near-Field"} {
		options := &protocol.SttOptions{ProviderOptions: map[string]map[string]any{
			"assemblyai": {"voice_focus": good},
		}}
		if err := validateSttRouteSupport("assemblyai", "universal-3-5-pro", options); err != nil {
			t.Fatalf("voice_focus=%q is a documented placement: %v", good, err)
		}
	}
}

// Soniox's endpoint knobs are caller-tunable, and an out-of-range value is
// refused at create rather than dying on Soniox's error frame mid-call.
func TestSonioxEndpointOptionsAreRangeChecked(t *testing.T) {
	t.Parallel()
	settings := func(values map[string]any) *protocol.SttOptions {
		return &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"soniox": values}}
	}
	accepted := settings(map[string]any{"max_endpoint_delay_ms": float64(500), "endpoint_sensitivity": 0.5, "endpoint_latency_adjustment_level": float64(3)})
	if err := validateSttRouteSupport("soniox", "stt-rt-v5", accepted); err != nil {
		t.Fatalf("in-range endpoint knobs: %v", err)
	}
	for name, values := range map[string]map[string]any{
		"delay below 500":     {"max_endpoint_delay_ms": float64(200)},
		"fractional delay":    {"max_endpoint_delay_ms": 750.5},
		"sensitivity above 1": {"endpoint_sensitivity": 1.5},
		"level as string":     {"endpoint_latency_adjustment_level": "3"},
		"unlisted key":        {"enable_language_identification": true},
	} {
		var supportError *SttSupportError
		if err := validateSttRouteSupport("soniox", "stt-rt-v5", settings(values)); !errors.As(err, &supportError) {
			t.Fatalf("%s: want a support error, got %v", name, err)
		}
	}
}

// Omi's realtime socket takes only its endpointer's silence window, bounded
// 200 to 1100 ms; its speaker labels are provisional, it has no keyterms and
// no word timings, so each of those asks is refused by name.
func TestOmiTakesOnlyABoundedSilenceWindow(t *testing.T) {
	t.Parallel()
	settings := func(values map[string]any) *protocol.SttOptions {
		return &protocol.SttOptions{ProviderOptions: map[string]map[string]any{"omi": values}}
	}
	for _, value := range []float64{200, 640, 1100} {
		if err := validateSttRouteSupport("omi", "omi-medical-1", settings(map[string]any{"silence_ms": value})); err != nil {
			t.Fatalf("silence_ms %v: %v", value, err)
		}
	}
	for name, options := range map[string]*protocol.SttOptions{
		"silence below 200":    settings(map[string]any{"silence_ms": float64(150)}),
		"silence above 1100":   settings(map[string]any{"silence_ms": float64(1200)}),
		"fractional silence":   settings(map[string]any{"silence_ms": 500.5}),
		"silence as a string":  settings(map[string]any{"silence_ms": "500"}),
		"unlisted vendor knob": settings(map[string]any{"vocabulary": "metformin"}),
		"diarization":          {Diarization: boolPointer(true)},
		"keywords":             {Keywords: []string{"metformin"}},
		"word timestamps":      {WordTimestamps: boolPointer(true)},
	} {
		var supportError *SttSupportError
		if err := validateSttRouteSupport("omi", "omi-medical-1", options); !errors.As(err, &supportError) {
			t.Fatalf("%s: want a support error, got %v", name, err)
		}
	}
}

// The ElevenLabs adapter owns what each Scribe model accepts and refuses the
// rest itself. This table has to agree with it for every published model, or
// the gateway would allow a setting the adapter then refuses at open (or
// refuse one the adapter serves).
func TestElevenLabsSupportRowMatchesTheAdaptersModelTable(t *testing.T) {
	t.Parallel()
	entry, ok := catalogEntryFor(protocol.SessionKindSTT, "elevenlabs", "")
	if !ok {
		t.Fatal("no elevenlabs stt catalog row")
	}
	if !entry.ServesModel(elevenlabs.ModelScribeV2Realtime) || !entry.ServesModel(elevenlabs.ModelScribeV3Live) {
		t.Fatalf("elevenlabs stt row serves %v, want both realtime Scribe models", entry.Models)
	}
	support := sttOptionSupport["elevenlabs"]
	for _, model := range entry.Models {
		gated, diarizes := elevenlabs.ScribeRealtimeCapabilities(model)
		want := append(gated, support.providerKeys...)
		got := support.keysFor(model)
		slices.Sort(want)
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Errorf("%s: gateway allows %v, the adapter reads %v", model, got, want)
		}
		err := validateSttRouteSupport("elevenlabs", model, &protocol.SttOptions{Diarization: boolPointer(true)})
		if (err == nil) != diarizes {
			t.Errorf("%s: gateway diarization refusal = %v, adapter diarizes = %v", model, err, diarizes)
		}
	}
}

// Agent text rides the provider's own socket, so only a direct provider
// connection takes it; a relay plan is refused with the option named.
func TestAgentTextNeedsADirectProviderConnection(t *testing.T) {
	t.Parallel()
	ask := &protocol.SttOptions{AgentText: boolPointer(true)}
	if err := validateSttExecutionSupport(protocol.RouteProviderDirect, "soniox", ask); err != nil {
		t.Fatalf("direct route refused: %v", err)
	}
	var supportError *SttSupportError
	if err := validateSttExecutionSupport(protocol.RouteSpekoRelay, "Soniox", ask); !errors.As(err, &supportError) || supportError.Option != "agent_text" || supportError.Provider != "soniox" {
		t.Fatalf("relay route = %v", err)
	}
	for _, options := range []*protocol.SttOptions{nil, {}, {AgentText: boolPointer(false)}} {
		if err := validateSttExecutionSupport(protocol.RouteSpekoRelay, "soniox", options); err != nil {
			t.Fatalf("relay route without the ask refused: %v", err)
		}
	}
}
