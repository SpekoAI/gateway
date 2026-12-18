package relayapi

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Kind selects the provider-neutral operation served by the relay: stt, tts,
// llm, and s2s. Speech-to-speech rows are served on protocol-specific public
// routes (Model.Endpoint) speaking the vendor's native event protocol
// (Model.Protocol) rather than a Router-neutral envelope.
type Kind string

const (
	KindSTT        Kind = "stt"
	KindTTS        Kind = "tts"
	KindLLM        Kind = "llm"
	KindS2S        Kind = "s2s"
	KindEvaluation Kind = "evaluation"
)

// ModelCapabilities advertises what a model supports. Capability gating
// happens before admission: a request using a capability a model does not
// advertise is rejected with capability_unsupported, never silently stripped.
type ModelCapabilities struct {
	// Streaming says the model supports its kind's public streaming operation:
	// live audio processing for STT, incremental text/audio sessions for TTS,
	// streamed output for LLM, and bidirectional realtime audio for S2S.
	Streaming        bool `json:"streaming"`
	Tools            bool `json:"tools"`
	StructuredOutput bool `json:"structured_output"`
	CachedInput      bool `json:"cached_input"`
	Reasoning        bool `json:"reasoning"`
	Diarization      bool `json:"diarization"`
	// LanguageIdentification is support for opt-in language labels on
	// streaming STT segments, independent of the model's batch support.
	LanguageIdentification bool `json:"language_identification,omitempty"`
	Keywords               bool `json:"keywords"`
	NoiseReduction         bool `json:"noise_reduction"`
	// WordTimestamps says whether an STT model can be ASKED for per-word
	// start/end timings on the batch transcription result
	// (STTOptions.WordTimestamps → TranscriptionResponse.Words). Distinct
	// from WordTimings, which describes what a TTS route emits unasked.
	WordTimestamps bool `json:"word_timestamps"`
	// WordTimings and CharacterTimings say whether a TTS model reports
	// time-aligned speech spans, and at which granularity it MEASURES them.
	// They are separate bits rather than one enum because a model may report
	// both, and neither is derived from the other: the relay never groups
	// characters into words on the caller's behalf.
	WordTimings      bool `json:"word_timings"`
	CharacterTimings bool `json:"character_timings"`
	// Translation says the model translates: speech in, speech in another
	// language out (S2S), or speech in, translated text out (STT). A model
	// with this bit set is a translation model, not a conversational one:
	// its route carries a target language and returns no assistant turn.
	Translation             bool     `json:"translation"`
	EvaluationQuestionTypes []string `json:"evaluation_question_types,omitempty"`
	// EvaluationInputs lists what an evaluation model decides over: "text"
	// (a JSON body with state) and/or "audio" (a multipart body with a WAV
	// clip). Omitted means text only. Evaluation models only.
	EvaluationInputs []string `json:"evaluation_inputs,omitempty"`
	// EvaluationLimits are the model's published request bounds. Omitted or
	// zero fields mean no published bound. Evaluation models only.
	EvaluationLimits *EvaluationLimits `json:"evaluation_limits,omitempty"`
}

// SampleRateRange is an inclusive set of sample rates accepted by one audio
// format. It is used instead of enumerating every integer rate for providers
// that accept a bounded continuous range.
type SampleRateRange struct {
	Min int `json:"min"`
	Max int `json:"max"`
}

// AudioFormat is one exact media constraint advertised for a speech model.
// Exactly one of SampleRatesHz and SampleRateRangeHz must be present.
type AudioFormat struct {
	Encoding          string           `json:"encoding"`
	SampleRatesHz     []int            `json:"sample_rates_hz,omitempty"`
	SampleRateRangeHz *SampleRateRange `json:"sample_rate_range_hz,omitempty"`
	Channels          []int            `json:"channels"`
}

// BatchAudioLimits are provider-path limits for a complete batch STT upload.
// Omitted values mean the provider path publishes no corresponding bound;
// deployment safety ceilings are intentionally not represented here.
type BatchAudioLimits struct {
	MaxPCMBytes        int64 `json:"max_pcm_bytes,omitempty"`
	MaxDurationSeconds int64 `json:"max_duration_seconds,omitempty"`
}

// BenchmarkMetadata identifies the exact public benchmark projection used to
// order the model listing. Digest pins the source bytes used by the Relay.
type BenchmarkMetadata struct {
	Schema    int    `json:"schema"`
	Source    string `json:"source"`
	Digest    string `json:"digest"`
	Language  string `json:"language"`
	Objective string `json:"objective"`
	Path      string `json:"path,omitempty"`
}

// ModelBenchmark annotates one exact route with the measurement used for the
// requested model-list projection. Cost and Language retain the source JSON so
// evidence fields can grow compatibly without flattening the benchmark schema
// into the serving contract.
type ModelBenchmark struct {
	Rank           int             `json:"rank,omitempty"`
	Provider       string          `json:"provider"`
	Model          string          `json:"model"`
	Quality        *float64        `json:"quality,omitempty"`
	QualityAxis    string          `json:"quality_axis,omitempty"`
	LowerIsBetter  bool            `json:"quality_lower_is_better"`
	QualityPath    string          `json:"quality_path,omitempty"`
	LanguageCode   string          `json:"language_code,omitempty"`
	CarriedFrom    string          `json:"carried_from,omitempty"`
	LatencyMS      *float64        `json:"latency_ms,omitempty"`
	FirstPartialMS *float64        `json:"first_partial_ms,omitempty"`
	Cost           json.RawMessage `json:"cost,omitempty"`
	CostBasis      string          `json:"cost_basis,omitempty"`
	Drift          *float64        `json:"drift,omitempty"`
	BalancedScore  *float64        `json:"balanced_score,omitempty"`
	Language       json.RawMessage `json:"language,omitempty"`
}

// Validate checks that the format is concrete and unambiguous.
func (a AudioFormat) Validate() error {
	if a.Encoding != "pcm_s16le" && a.Encoding != "opus" {
		return fmt.Errorf("encoding: unsupported value %q", a.Encoding)
	}
	if (len(a.SampleRatesHz) == 0) == (a.SampleRateRangeHz == nil) {
		return fmt.Errorf("exactly one of sample_rates_hz and sample_rate_range_hz is required")
	}
	for i, rate := range a.SampleRatesHz {
		if rate < 8_000 || rate > 192_000 || (i > 0 && rate <= a.SampleRatesHz[i-1]) {
			return fmt.Errorf("sample_rates_hz: values must be unique, ascending, and between 8000 and 192000")
		}
	}
	if r := a.SampleRateRangeHz; r != nil && (r.Min < 8_000 || r.Max > 192_000 || r.Min > r.Max) {
		return fmt.Errorf("sample_rate_range_hz: invalid inclusive range")
	}
	if len(a.Channels) == 0 {
		return fmt.Errorf("channels: at least one value is required")
	}
	for i, channels := range a.Channels {
		if channels < 1 || channels > 8 || (i > 0 && channels <= a.Channels[i-1]) {
			return fmt.Errorf("channels: values must be unique, ascending, and between 1 and 8")
		}
	}
	return nil
}

// Supports reports whether the exact request media satisfies this format.
func (a AudioFormat) Supports(encoding string, sampleRateHz, channels int) bool {
	if a.Encoding != encoding || !containsInt(a.Channels, channels) {
		return false
	}
	if a.SampleRateRangeHz != nil {
		return sampleRateHz >= a.SampleRateRangeHz.Min && sampleRateHz <= a.SampleRateRangeHz.Max
	}
	return containsInt(a.SampleRatesHz, sampleRateHz)
}

func containsInt(values []int, want int) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// SupportsSTTOptions reports whether this model advertises every canonical
// ask the options carry, and names the first one it does not. Provider
// settings are the routed vendor's own and are not checked here.
func (c ModelCapabilities) SupportsSTTOptions(options *STTOptions) (string, bool) {
	switch {
	case options.Diarize() && !c.Diarization:
		return "diarization", false
	case options.IdentifyLanguage() && !c.LanguageIdentification:
		return "language_identification", false
	case len(options.GetKeywords()) > 0 && !c.Keywords:
		return "keywords", false
	case options.ReduceNoise() && !c.NoiseReduction:
		return "noise_reduction", false
	case options.WantsWordTimestamps() && !c.WordTimestamps:
		return "word_timestamps", false
	case options.TranslationTarget() != "" && !c.Translation:
		return "translation", false
	default:
		return "", true
	}
}

// Model is one currently routable catalog entry. Regions lists the
// Speko Router regions (AWS region ids) where the model is routable right
// now — relay locations, never provider-processing residency.
type Model struct {
	ID           string            `json:"id"`
	Provider     string            `json:"provider"`
	Kind         Kind              `json:"kind"`
	Capabilities ModelCapabilities `json:"capabilities"`
	Regions      []string          `json:"regions"`
	// AudioFormats lists accepted input formats for STT and S2S models and
	// output formats for TTS models.
	AudioFormats []AudioFormat `json:"audio_formats,omitempty"`
	// OutputAudioFormats lists the formats an S2S model speaks in; omitted
	// for every other kind.
	OutputAudioFormats []AudioFormat     `json:"output_audio_formats,omitempty"`
	BatchAudioLimits   *BatchAudioLimits `json:"batch_audio_limits,omitempty"`
	// Endpoint is the public Router route an S2S model is served on
	// (/v1/realtime, /v1/live, /v1/bidi, /v1/realtime/translations,
	// /v1/realtime/translations/qwen, or /v1/voice/realtime); multiple native
	// protocols may share a
	// route and are disambiguated by the exact model id. Omitted for every other kind,
	// whose routes are fixed per kind.
	Endpoint string `json:"endpoint,omitempty"`
	// Protocol names the native event protocol an S2S route speaks
	// (openai.realtime.v1, xai.realtime.v1, openai.live.v1, google.live.v1,
	// openai.realtime.translation.v1, alibaba.livetranslate.v1,
	// meta.realtime.v1); omitted for every other kind. It also tells a client
	// how to FRAME its messages: OpenAI, xAI, GPT-Live and both translation
	// protocols tag by "type"; google.live.v1 uses a top-level key;
	// meta.realtime.v1 wraps each event in {"event_id", "type", "message"}.
	Protocol  string          `json:"protocol,omitempty"`
	Benchmark *ModelBenchmark `json:"benchmark,omitempty"`
}

// Validate checks that a catalog entry is concrete and routable somewhere.
func (m Model) Validate() error {
	if strings.TrimSpace(m.ID) == "" || strings.TrimSpace(m.Provider) == "" {
		return fmt.Errorf("id and provider are required")
	}
	if !validKind(m.Kind) {
		return fmt.Errorf("kind: unsupported value %q", m.Kind)
	}
	if len(m.Regions) == 0 {
		return fmt.Errorf("regions: at least one routable region is required")
	}
	for i, region := range m.Regions {
		if strings.TrimSpace(region) == "" {
			return fmt.Errorf("regions[%d]: region id must not be blank", i)
		}
	}
	if m.Kind == KindLLM && len(m.AudioFormats) != 0 {
		return fmt.Errorf("audio_formats: must be omitted for non-speech models")
	}
	if (m.Kind == KindSTT || m.Kind == KindTTS || m.Kind == KindS2S) && len(m.AudioFormats) == 0 {
		return fmt.Errorf("audio_formats: at least one format is required for speech models")
	}
	for i, format := range m.AudioFormats {
		if err := format.Validate(); err != nil {
			return fmt.Errorf("audio_formats[%d]: %w", i, err)
		}
	}
	if m.Kind == KindS2S {
		if len(m.OutputAudioFormats) == 0 {
			return fmt.Errorf("output_audio_formats: at least one format is required for s2s models")
		}
		if m.Endpoint != RealtimeRoutePath && m.Endpoint != LiveRoutePath && m.Endpoint != BidiRoutePath && m.Endpoint != TranslationRoutePath && m.Endpoint != QwenTranslationRoutePath && m.Endpoint != MetaRealtimeRoutePath {
			return fmt.Errorf("endpoint: s2s models are served on %s, %s, %s, %s, %s or %s, got %q", RealtimeRoutePath, LiveRoutePath, BidiRoutePath, TranslationRoutePath, QwenTranslationRoutePath, MetaRealtimeRoutePath, m.Endpoint)
		}
		if strings.TrimSpace(m.Protocol) == "" || strings.ContainsAny(m.Protocol, " \t\r\n") {
			return fmt.Errorf("protocol: required for s2s models")
		}
		if m.BatchAudioLimits != nil {
			return fmt.Errorf("batch_audio_limits: must be omitted for s2s models")
		}
	} else {
		if len(m.OutputAudioFormats) != 0 {
			return fmt.Errorf("output_audio_formats: valid only for s2s models")
		}
		if m.Endpoint != "" || m.Protocol != "" {
			return fmt.Errorf("endpoint and protocol: valid only for s2s models")
		}
	}
	if m.Kind == KindEvaluation {
		if m.Capabilities.Streaming {
			return fmt.Errorf("streaming: evaluation models are non-streaming")
		}
		if len(m.Capabilities.EvaluationQuestionTypes) == 0 {
			return fmt.Errorf("evaluation_question_types: required for evaluation models")
		}
		seenQuestionTypes := make(map[string]struct{}, len(m.Capabilities.EvaluationQuestionTypes))
		for _, questionType := range m.Capabilities.EvaluationQuestionTypes {
			if questionType != EvaluationQuestionChoice && questionType != EvaluationQuestionScore && questionType != EvaluationQuestionNoul {
				return fmt.Errorf("evaluation_question_types: unsupported value %q", questionType)
			}
			if _, duplicate := seenQuestionTypes[questionType]; duplicate {
				return fmt.Errorf("evaluation_question_types: duplicate value %q", questionType)
			}
			seenQuestionTypes[questionType] = struct{}{}
		}
		seenInputs := make(map[string]struct{}, len(m.Capabilities.EvaluationInputs))
		for _, input := range m.Capabilities.EvaluationInputs {
			if input != EvaluationInputText && input != EvaluationInputAudio {
				return fmt.Errorf("evaluation_inputs: unsupported value %q", input)
			}
			if _, duplicate := seenInputs[input]; duplicate {
				return fmt.Errorf("evaluation_inputs: duplicate value %q", input)
			}
			seenInputs[input] = struct{}{}
		}
		// An audio evaluation model lists the clip formats it accepts; a
		// text-only one lists none.
		if audio := m.Capabilities.AcceptsEvaluationInput(EvaluationInputAudio); audio != (len(m.AudioFormats) != 0) {
			return fmt.Errorf("audio_formats: required exactly when evaluation_inputs includes audio")
		}
		// /v1/evaluations takes one WAV (PCM s16le) clip, so that is the
		// only format an evaluation model can usefully advertise.
		for i, format := range m.AudioFormats {
			if format.Encoding != "pcm_s16le" {
				return fmt.Errorf("audio_formats[%d]: evaluation models accept pcm_s16le only", i)
			}
		}
		if limits := m.Capabilities.EvaluationLimits; limits != nil {
			if err := limits.Validate(); err != nil {
				return fmt.Errorf("evaluation_limits: %w", err)
			}
		}
	} else if len(m.Capabilities.EvaluationQuestionTypes) != 0 || len(m.Capabilities.EvaluationInputs) != 0 || m.Capabilities.EvaluationLimits != nil {
		return fmt.Errorf("evaluation_question_types, evaluation_inputs and evaluation_limits: valid only for evaluation models")
	}
	for i, format := range m.OutputAudioFormats {
		if err := format.Validate(); err != nil {
			return fmt.Errorf("output_audio_formats[%d]: %w", i, err)
		}
	}
	return nil
}

// ModelsResponse is the GET /v1/models body: the currently routable slice
// of the catalog. CatalogDigest identifies the release-pinned catalog that
// produced the listing so support can correlate a caller's view with an
// exact release.
type ModelsResponse struct {
	Models        []Model           `json:"models"`
	CatalogDigest string            `json:"catalog_digest"`
	Benchmark     BenchmarkMetadata `json:"benchmark"`
}

// Validate checks every entry and the catalog digest format.
func (m ModelsResponse) Validate() error {
	for i, model := range m.Models {
		if err := model.Validate(); err != nil {
			return fmt.Errorf("models[%d]: %w", i, err)
		}
	}
	if !validSHA256Digest(m.CatalogDigest) {
		return fmt.Errorf("catalog_digest: must be sha256:<64 lowercase hex>")
	}
	return nil
}

func validKind(v Kind) bool {
	return v == KindSTT || v == KindTTS || v == KindLLM || v == KindS2S || v == KindEvaluation
}
