package gateway

import (
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/providers/assemblyai"
	"github.com/SpekoAI/gateway/providers/soniox"
)

// sttSupport records which caller STT options a provider's streaming adapter
// can actually honor, and which of the vendor's own settings it will forward.
//
// This table exists for the same reason the catalog does: the failure mode is
// a caller asking for diarization, being routed to a vendor that cannot
// diarize, and receiving a 200 whose missing speakers look exactly like a
// one-speaker recording. The gateway refuses that session instead, naming the
// option, so the caller learns to pin a capable provider or drop the ask.
//
// providerKeys is the allow-list for provider_options passthrough. A name
// outside it is refused rather than forwarded, because a plausible setting
// the vendor never reads is accepted-and-ignored — a request that cost money
// and did not do what it said. Every entry's wire translation lives in the
// provider's own adapter; this table only answers "may it be asked".
type sttSupport struct {
	diarization    bool
	keywords       bool
	noiseReduction bool
	// wordTimestamps is a batch-only ask; no streaming adapter returns
	// per-word timings, so no row here advertises it and every ask on this
	// gateway's streaming sessions fails closed with the option named.
	wordTimestamps bool
	// translation returns the audio translated into a target language beside
	// the transcript. Only Soniox's realtime socket does this in the same
	// session today.
	translation  bool
	providerKeys []string
	// modelKeys scopes settings to a model family when one provider serves
	// two wire generations. The FIRST matching prefix contributes its keys —
	// the same first-match rule the catalog's ModelRoutes use — and an empty
	// prefix is the everything-else row. A setting outside the matched row is
	// refused rather than written onto a URL the model ignores: Deepgram's
	// Flux endpoint reads none of the v1 formatting knobs, so a model-blind
	// list would accept `numerals` on the DEFAULT route and silently drop it.
	modelKeys []sttModelKeys
}

type sttModelKeys struct {
	prefix string
	keys   []string
	// noDiarization, when set, is why this family cannot diarize although the
	// provider's other models can. It is the refusal's detail, so it names
	// the model to pin instead.
	noDiarization string
}

// family returns the first modelKeys row matching the model, or a zero row.
func (s sttSupport) family(model string) sttModelKeys {
	for _, family := range s.modelKeys {
		if strings.HasPrefix(model, family.prefix) {
			return family
		}
	}
	return sttModelKeys{}
}

// keysFor returns the settings this provider accepts on this model.
func (s sttSupport) keysFor(model string) []string {
	return append(slices.Clone(s.family(model).keys), s.providerKeys...)
}

var sttOptionSupport = map[string]sttSupport{
	// diarize / keyterm+keywords on v1 listen; keyterm on v2 (Flux). Flux owns
	// turn detection, so its three eot_* knobs are caller-tunable there and
	// meaningless on v1; the v1 formatting and endpointing knobs are ignored
	// by the Flux endpoint. Diarization is v1-only: Flux has no diarize
	// parameter at all. The catalog default is flux-general-en, so the split
	// guards the DEFAULT route, not an edge.
	"deepgram": {diarization: true, keywords: true, modelKeys: []sttModelKeys{
		{prefix: "flux-", keys: []string{"eot_threshold", "eager_eot_threshold", "eot_timeout_ms"},
			noDiarization: "Deepgram Flux models have no diarization; pin a nova model"},
		{prefix: "", keys: []string{
			"punctuate", "numerals", "smart_format", "filler_words", "profanity_filter",
			"dictation", "measurements",
			// The v1 adapter pins endpointing=false because the framework owns
			// turn detection by default; a caller who sets it is choosing vendor
			// endpointing deliberately, and the caller value replaces the pin.
			"endpointing", "utterance_end_ms",
		}},
	}},
	// All on the v3 socket's own connection parameters: keyterms_prompt,
	// speaker_labels (streaming diarization shipped vendor-side — the old
	// "no speakers on this transport" claim is stale), and voice_focus, which
	// is the second provider behind the canonical noise_reduction ask.
	// min_turn_silence is the current parameter table's spelling;
	// min_end_of_turn_silence_when_confident stays for callers holding the
	// earlier documented name. mode is the vendor's turn-detection preset
	// (assemblyai.ValidateMode holds its values); explicit silence settings
	// still override the preset's defaults. end_of_turn_confidence_threshold
	// is accepted on every model; the adapter leaves it off the URL for the
	// 3.6 Pro and 3.7 models, which do not read it.
	"assemblyai": {diarization: true, keywords: true, noiseReduction: true, providerKeys: []string{
		"end_of_turn_confidence_threshold", "min_end_of_turn_silence_when_confident",
		"min_turn_silence", "max_turn_silence", "mode",
		"max_speakers", "voice_focus", "voice_focus_threshold", "filter_profanity",
	}},
	// Scribe realtime takes repeated keyterms; vad_silence_threshold_secs is
	// the one commit-strategy knob worth exposing (default 1.5s, and the
	// snappy-vs-patient tradeoff is genuinely per-caller). Scribe v3 Live
	// adds speaker labels, multilingual mode and turn prediction, each of
	// which closes the socket on any other Scribe model. The adapter's own
	// table (elevenlabs.ScribeRealtimeCapabilities) is the source; a test
	// holds this row to it.
	"elevenlabs": {diarization: true, keywords: true, providerKeys: []string{"vad_silence_threshold_secs"}, modelKeys: []sttModelKeys{
		{prefix: "scribe_v3_live", keys: []string{"multilang_mode", "turn_prediction"}},
		{prefix: "", noDiarization: "only Scribe v3 Live labels speakers; pin scribe_v3_live"},
	}},
	// enable_speaker_diarization, context terms and the one-way translation
	// block all ride the start frame, and the adapter reports the per-token
	// speaker labels on deltas and finals. So do the endpoint knobs: Soniox's
	// defaults wait up to 2s after speech ends before returning an endpoint,
	// which a voice agent hears as a slow turn.
	"soniox": {diarization: true, keywords: true, translation: true, providerKeys: []string{
		"max_endpoint_delay_ms", "endpoint_sensitivity", "endpoint_latency_adjustment_level",
	}},
	// custom vocabulary and the audio enhancer ride the live init call. Live
	// sessions have no diarization option at all (batch does).
	"gladia": {keywords: true, noiseReduction: true},
	// Speechmatics realtime maps vocabulary to additional_vocab and speaker
	// labels to transcription_config.diarization=speaker.
	"speechmatics": {diarization: true, keywords: true},
	// Muse Voice Transcribe takes speaker labels as its DIARIZATION mode and
	// vocabulary as the handshake's keywords list. Nothing else is tunable on
	// the documented handshake, so no vendor settings are forwarded.
	"meta": {diarization: true, keywords: true},
	// Munsit's listen socket takes its endpointer's silence window
	// (endpointing, 100 to 5000 ms) and its semantic turn model (smart_turn)
	// as query parameters. hotwords exists, but a live term came back in
	// dropped_hotwords and the accepted form is not pinned down, so keywords
	// are not advertised.
	"munsit": {providerKeys: []string{"endpointing", "smart_turn"}},
	// Hopper's listen socket takes its turn detector's patience
	// (turn_detection: balanced, patient or responsive) as a query
	// parameter. Nothing else on the socket is tunable.
	"hopper": {providerKeys: []string{"turn_detection"}},
	// Omi's realtime start frame takes its endpointer's silence window
	// (endpointing.silence_ms, 200 to 1100 ms) and nothing else a caller
	// tunes. Realtime has no keyterms and no word timings, and its speaker
	// labels are provisional, so none is advertised. The upload's diarize
	// (which also returns word timings) is a batch-only capability this
	// streaming table cannot express; inline vocabulary is accepted by Omi but
	// not applied, so keywords are advertised on neither surface.
	"omi": {providerKeys: []string{"silence_ms"}},
	// Keywords fold into the transcription prompt alongside a caller's own
	// prompt text. gpt-4o-transcribe-diarize is batch-only, so no realtime
	// diarization. The vendor documents `prompt` on the realtime session for
	// the gpt-live-transcribe / gpt-transcribe generation only, so both the
	// prompt setting and the keywords that fold into it are gated to those
	// families — sending a prompt an older model ignores is the silent no-op
	// this table refuses.
	// noise_reduction is session-level rather than model-gated: the realtime
	// session object takes it whatever transcription model is configured.
	"openai": {keywords: true, noiseReduction: true, providerKeys: []string{"noise_reduction"}, modelKeys: []sttModelKeys{
		{prefix: "gpt-live-transcribe", keys: []string{"prompt"}},
		{prefix: "gpt-transcribe", keys: []string{"prompt"}},
		{prefix: "", keys: nil},
	}},
}

// SttSupportError is a session refused because the routed provider cannot
// honor a canonical STT ask. Distinguished from provider open failures so the
// create handler can answer 422 with the option named instead of a generic
// bad-gateway, and so the fallback exchange is never spent on it — no retry
// changes what a vendor supports.
type SttSupportError struct {
	Provider string
	Option   string
	Detail   string
}

func (e *SttSupportError) Error() string {
	return fmt.Sprintf("provider %q cannot honor %s: %s", e.Provider, e.Option, e.Detail)
}

// validateSttOptionProviders refuses provider_options entries for providers
// this build has no support row for. Checked at create time against every
// named provider — not just the routed one — because a misspelled provider
// name would otherwise validate and then match nothing, which is the
// accepted-but-unfulfilled outcome the options exist to prevent.
func validateSttOptionProviders(options *protocol.SttOptions) error {
	if options == nil {
		return nil
	}
	for provider := range options.ProviderOptions {
		if _, known := sttOptionSupport[provider]; !known {
			return fmt.Errorf("provider_options.%s: no transcription provider by this name accepts settings", provider)
		}
	}
	return nil
}

// validateSttRouteSupport fails closed before a provider session is opened:
// every canonical ask must be one the routed provider can honor, and every
// provider_options key addressed to the routed provider must be on its
// allow-list. Settings for OTHER providers are ignored by design — a caller
// who tunes two providers means "whichever of you answers".
func validateSttRouteSupport(provider, model string, options *protocol.SttOptions) error {
	if options.IsZero() {
		return nil
	}
	name := strings.ToLower(provider)
	support, known := sttOptionSupport[name]
	if !known {
		// Only an ACTIVE ask fails closed. An explicit false turns a vendor
		// default off, which a provider without the feature satisfies by
		// doing nothing; settings addressed to other providers are ignored
		// by design.
		ask := firstSttAsk(options)
		if ask == "" && len(options.Provider(name)) == 0 {
			return nil
		}
		if ask == "" {
			ask = "provider_options." + name
		}
		return &SttSupportError{Provider: name, Option: ask, Detail: "this provider accepts no transcription options; pin a provider that supports the ask or drop it"}
	}
	if options.Diarize() && !support.diarization {
		return &SttSupportError{Provider: name, Option: "diarization", Detail: "no speaker labels on this provider's streaming transport"}
	}
	if detail := support.family(model).noDiarization; options.Diarize() && detail != "" {
		return &SttSupportError{Provider: name, Option: "diarization", Detail: detail}
	}
	if options.IdentifyLanguage() && (name != "soniox" || (model != "stt-rt-v5" && model != "stt-rt-v6")) {
		return &SttSupportError{Provider: name, Option: "language_identification", Detail: "spoken-language labels require a Soniox stt-rt-v5 or stt-rt-v6 streaming route"}
	}
	if options.WantsAgentText() && (name != "soniox" || !soniox.AgentTextModel(model)) {
		return &SttSupportError{Provider: name, Option: "agent_text", Detail: "agent text input requires a Soniox stt-rt-v6 streaming route"}
	}
	if len(options.GetKeywords()) > 0 && !support.keywords {
		return &SttSupportError{Provider: name, Option: "keywords", Detail: "this provider has no vocabulary-biasing parameter on its streaming transport"}
	}
	// OpenAI keywords fold into the realtime prompt, and only the
	// gpt-live-transcribe / gpt-transcribe generation documents that field —
	// on an older model the folded prompt would be accepted and ignored.
	if len(options.GetKeywords()) > 0 && name == "openai" && !openaiPromptModel(model) {
		return &SttSupportError{Provider: name, Option: "keywords", Detail: "keywords ride the realtime prompt, which this model does not read; pin gpt-live-transcribe"}
	}
	if options.ReduceNoise() && !support.noiseReduction {
		return &SttSupportError{Provider: name, Option: "noise_reduction", Detail: "this provider has no audio-enhancement parameter; gladia and assemblyai support it"}
	}
	if options.WantsWordTimestamps() && !support.wordTimestamps {
		return &SttSupportError{Provider: name, Option: "word_timestamps", Detail: "per-word timings are a batch transcription result; no streaming transport returns them"}
	}
	if options.TranslationTarget() != "" && !support.translation {
		return &SttSupportError{Provider: name, Option: "translation", Detail: "this provider does not translate on its streaming transport; soniox does"}
	}
	allowed := support.keysFor(model)
	for _, key := range options.ProviderKeys(name) {
		if !sttKeyAllowed(allowed, key) {
			return &SttSupportError{Provider: name, Option: "provider_options." + name + "." + key, Detail: "this provider does not accept this setting on this model"}
		}
	}
	// AssemblyAI validates voice_focus_threshold against voice_focus and
	// answers a threshold sent alone with an Error FRAME — after the
	// handshake succeeded, so the session opens and then dies. Refusing it at
	// create turns a mid-call failure into an answerable one.
	// The dependency is on voice focus being ON, not on the key merely being
	// present: `voice_focus: false` or an empty string leaves it off, and a
	// presence-only check would pass the threshold through to the same
	// mid-call failure.
	if name == "assemblyai" {
		if err := validateAssemblyAIVoiceFocus(options); err != nil {
			return err
		}
		if err := validateAssemblyAIMode(model, options); err != nil {
			return err
		}
	}
	// Soniox answers an out-of-range endpoint knob with an error frame after
	// the handshake, so the session would open and then die mid-call.
	if name == "soniox" {
		if err := validateSonioxEndpointOptions(options); err != nil {
			return err
		}
	}
	// Omi refuses an out-of-range silence window in place of ready; refusing
	// it at create names the bounds instead of failing over.
	if name == "omi" {
		if err := validateNumericOptions("omi", omiEndpointRanges, options); err != nil {
			return err
		}
	}
	if name == "assemblyai" && options.Provider(name)["voice_focus_threshold"] != nil &&
		!sttAssemblyAIVoiceFocusOn(options) {
		return &SttSupportError{
			Provider: name,
			Option:   "provider_options.assemblyai.voice_focus_threshold",
			Detail:   "voice_focus_threshold needs voice focus on; set noise_reduction true or providerOptions.assemblyai.voice_focus",
		}
	}
	return nil
}

// validateSttExecutionSupport fails closed on asks that depend on how the
// plan reaches the provider, not only on which provider it reaches. Agent
// text is written onto the provider's own socket beside the audio, and only
// a direct provider connection is known to carry it there: a relay route
// would accept the session and then answer whatever the relay does with an
// input it was never built to forward.
func validateSttExecutionSupport(route protocol.ProviderRoute, provider string, options *protocol.SttOptions) error {
	if options.WantsAgentText() && route != protocol.RouteProviderDirect {
		return &SttSupportError{Provider: strings.ToLower(provider), Option: "agent_text", Detail: "agent text is sent only on a direct provider connection; this plan routes through the Speko relay"}
	}
	return nil
}

// sttAssemblyAIVoiceFocusOn reports whether voice focus will actually be on
// for this request — through the canonical ask, or through a provider option
// naming one of the vendor's two placements.
//
// `voice_focus` is an ENUM, not a flag. Probed against the live v3 socket:
// only `near-field` and `far-field` open a session; `true`, `near_field` and
// `on` are each answered with validation error 3006 AFTER the handshake, so a
// truthy-looking value is not voice focus being on — it is a session that
// opens and then dies.
func sttAssemblyAIVoiceFocusOn(options *protocol.SttOptions) bool {
	if options.ReduceNoise() {
		return true
	}
	raw, exists := options.Provider("assemblyai")["voice_focus"]
	if !exists {
		return false
	}
	text, isString := raw.(string)
	if !isString {
		return false
	}
	mode := strings.TrimSpace(strings.ToLower(text))
	return mode == "near-field" || mode == "far-field"
}

// validateAssemblyAIVoiceFocus refuses a placement the vendor's enum does not
// contain. Without this the value rides the connect URL and the session dies
// mid-call on validation error 3006 — the create-time answer names the two
// values that work.
func validateAssemblyAIVoiceFocus(options *protocol.SttOptions) error {
	raw, exists := options.Provider("assemblyai")["voice_focus"]
	if !exists {
		return nil
	}
	text, isString := raw.(string)
	if !isString || !sttAssemblyAIVoiceFocusOn(&protocol.SttOptions{
		ProviderOptions: map[string]map[string]any{"assemblyai": {"voice_focus": text}},
	}) {
		return &SttSupportError{
			Provider: "assemblyai",
			Option:   "provider_options.assemblyai.voice_focus",
			Detail:   "voice focus takes near-field or far-field",
		}
	}
	return nil
}

// validateAssemblyAIMode refuses a turn-detection preset the model does not
// have, by name, with the adapter's own rule (assemblyai.ValidateMode).
func validateAssemblyAIMode(model string, options *protocol.SttOptions) error {
	if err := assemblyai.ValidateMode(model, options.Provider("assemblyai")); err != nil {
		return &SttSupportError{Provider: "assemblyai", Option: "provider_options.assemblyai." + assemblyai.ModeOption, Detail: err.Error()}
	}
	return nil
}

// numericOptionRange bounds one numeric provider setting; whole marks a
// setting that takes integers.
type numericOptionRange struct {
	min, max float64
	whole    bool
}

// sonioxEndpointRanges are the documented bounds of Soniox's endpoint knobs
// (https://soniox.com/docs/stt/rt/endpoint-detection). whole marks the knobs
// that take integers.
var sonioxEndpointRanges = map[string]numericOptionRange{
	"max_endpoint_delay_ms":             {min: 500, max: 3000, whole: true},
	"endpoint_sensitivity":              {min: -1, max: 1},
	"endpoint_latency_adjustment_level": {min: 0, max: 3, whole: true},
}

// omiEndpointRanges is the documented bound of Omi's realtime
// endpointing.silence_ms.
var omiEndpointRanges = map[string]numericOptionRange{
	"silence_ms": {min: 200, max: 1100, whole: true},
}

func validateSonioxEndpointOptions(options *protocol.SttOptions) error {
	return validateNumericOptions("soniox", sonioxEndpointRanges, options)
}

// validateNumericOptions refuses a provider's numeric settings outside their
// documented bounds.
func validateNumericOptions(provider string, ranges map[string]numericOptionRange, options *protocol.SttOptions) error {
	for key, raw := range options.Provider(provider) {
		bounds, ok := ranges[key]
		if !ok {
			continue
		}
		var value float64
		switch typed := raw.(type) {
		case float64:
			value = typed
		case int:
			value = float64(typed)
		case int64:
			value = float64(typed)
		default:
			return &SttSupportError{Provider: provider, Option: "provider_options." + provider + "." + key, Detail: "must be a number"}
		}
		if value < bounds.min || value > bounds.max || bounds.whole && value != math.Trunc(value) {
			kind := "a number"
			if bounds.whole {
				kind = "an integer"
			}
			return &SttSupportError{Provider: provider, Option: "provider_options." + provider + "." + key, Detail: fmt.Sprintf("must be %s from %g to %g", kind, bounds.min, bounds.max)}
		}
	}
	return nil
}

// openaiPromptModel reports whether this model's realtime session documents
// the transcription prompt field.
func openaiPromptModel(model string) bool {
	return strings.HasPrefix(model, "gpt-live-transcribe") || strings.HasPrefix(model, "gpt-transcribe")
}

func sttKeyAllowed(allowed []string, key string) bool {
	for _, name := range allowed {
		if name == key {
			return true
		}
	}
	return false
}

// firstSttAsk names the first ACTIVE ask, so a refusal tells the caller which
// requirement to drop first. Empty when every canonical field is unset or an
// explicit false — turning a feature off is never an ask.
func firstSttAsk(options *protocol.SttOptions) string {
	switch {
	case options.Diarize():
		return "diarization"
	case options.IdentifyLanguage():
		return "language_identification"
	case len(options.GetKeywords()) > 0:
		return "keywords"
	case options.ReduceNoise():
		return "noise_reduction"
	case options.WantsWordTimestamps():
		return "word_timestamps"
	case options.TranslationTarget() != "":
		return "translation"
	case options.WantsAgentText():
		return "agent_text"
	default:
		return ""
	}
}
