package gemini

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/SpekoAI/gateway/internal/batchhttp"
	"github.com/SpekoAI/gateway/internal/upstream"
	"github.com/SpekoAI/gateway/metering"
	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

const (
	// BatchAdapterID identifies the Interactions API implementation.
	BatchAdapterID = "gemini.stt.batch.v1"
	// BatchEndpoint is the Interactions API collection. It takes the model id
	// in the body rather than the path, so one endpoint serves every batch
	// transcription model.
	BatchEndpoint = "https://generativelanguage.googleapis.com/v1beta/interactions"

	// BatchModel is the model id the interactions endpoint serves. It differs
	// from the catalog's customer-facing row id, which names the live socket.
	BatchModel = "gemini-3.5-transcribe"
	// BatchModelTranscribe1 is the stable successor (December 2026). It takes
	// the same Interactions request and returns the same steps[].content[]
	// shape; the response's model field names it. Its live twin is
	// gemini-transcribe-live-1.
	BatchModelTranscribe1 = "gemini-transcribe-1"

	// batchRequestCeilingBytes is the documented ceiling on a whole inline
	// request ("under 20MB total request size"). It bounds the BASE64 payload,
	// not the audio, which is why the usable audio limit below is three
	// quarters of it less slack for the surrounding JSON.
	batchRequestCeilingBytes int64 = 20 << 20
	// BatchMaxAudioBytes is the whole-file ceiling that follows: base64 expands
	// by 4/3, and a 16 KiB reserve covers the JSON envelope and the WAV header.
	// The catalog restates this expression rather than importing it — the
	// control plane consumes the catalog too — and a connector test pins the
	// two together.
	BatchMaxAudioBytes int64 = (20<<20)/4*3 - (16 << 10)
	// BatchMaxDurationSeconds is not documented separately; the byte cap binds
	// first at every rate the relay carries (eight minutes of 16 kHz mono is
	// already inside it). It is what transcription jobs chunk to.
	BatchMaxDurationSeconds int64 = 480

	batchExtensionID = "generativelanguage.googleapis.com/v1beta/interactions"

	// Wire literals from the generated Interactions types.
	stepModelOutput    = "model_output"
	stepUserInput      = "user_input"
	contentText        = "text"
	annotationWordInfo = "word_info"
	// statusCompleted is the interaction's terminal status. Over speech-free
	// audio it is the only evidence in the body that the model ran.
	statusCompleted = "completed"

	// maxRepairedWordMS bounds the duration a word with an inverted range
	// is given when its start is reconstructed (see interaction.words). It
	// is a generous single-word length: long enough for the measured opening
	// word (400 ms), short enough that no repair can paper over a gap.
	maxRepairedWordMS int64 = 1500
)

// batchModels are the model ids this endpoint serves. The live-only ids are
// absent on purpose: gemini-3.5-transcribe-live and gemini-transcribe-live-1
// are Live API sockets with no Interactions counterpart, so routing them here
// would bill a request the service refuses.
var batchModels = map[string]struct{}{
	BatchModel:            {},
	BatchModelTranscribe1: {},
}

// BatchConfig controls local transport limits for the Interactions adapter.
type BatchConfig struct {
	AdapterID             string
	HTTPClient            *http.Client
	MaxResponseBytes      int64
	AllowedEndpointHosts  []string
	AllowInsecureEndpoint bool
}

// BatchAdapter implements runtime.BatchTranscriber over the Interactions API.
//
// Audio rides the request INLINE as base64 rather than through the Files API.
// The two-step upload buys longer audio, but it also introduces a second
// endpoint, a file lifecycle the relay would have to clean up, and a window in
// which customer audio sits addressable in Google's file store. Inline keeps
// one request per transcription and no residue; the catalog's batch limits
// chunk anything longer, which is the same trade the Cloud Speech row already
// makes.
type BatchAdapter struct {
	id               string
	httpClient       *http.Client
	maxResponseBytes int64
	endpointPolicy   upstream.HTTPPolicy
}

// NewBatch creates the Interactions adapter.
func NewBatch(config BatchConfig) (*BatchAdapter, error) {
	if config.AdapterID == "" {
		config.AdapterID = BatchAdapterID
	}
	if config.MaxResponseBytes == 0 {
		config.MaxResponseBytes = batchhttp.DefaultMaxResponseBytes
	}
	if config.MaxResponseBytes < 1 {
		return nil, errors.New("gemini batch maximum response bytes must be positive")
	}
	policy, err := upstream.NewHTTPPolicy(officialHost, config.AllowedEndpointHosts, config.AllowInsecureEndpoint)
	if err != nil {
		return nil, err
	}
	return &BatchAdapter{id: config.AdapterID, httpClient: config.HTTPClient, maxResponseBytes: config.MaxResponseBytes, endpointPolicy: policy}, nil
}

func (a *BatchAdapter) ID() string { return a.id }

// Transcribe POSTs the WAV inline as one interaction.
//
// Request and response field names come from the generated Interactions types
// in Google's own genai SDK (google-genai 2.20.0,
// google/genai/_gaos/types/interactions), which is the machine-readable schema
// the REST discovery documents do not publish for this surface.
//
// Transcription settings ride generation_config.transcription_config, NOT the
// request root. Of its fields, language_codes and custom_vocabulary are
// current, while adaptation_phrases and the ROOT-level diarization_mode and
// timestamp_granularities are all marked deprecated in favour of the
// discriminated `mode` object — so this adapter sends the mode object and none
// of the deprecated spellings.
func (a *BatchAdapter) Transcribe(ctx context.Context, request runtimepkg.BatchTranscribeRequest) (*runtimepkg.BatchTranscription, error) {
	if request.Plan.Route.Provider != ProviderName {
		return nil, fmt.Errorf("gemini batch adapter cannot serve provider %q", request.Plan.Route.Provider)
	}
	model := strings.TrimSpace(request.Plan.Route.Model)
	if _, ok := batchModels[model]; !ok {
		return nil, fmt.Errorf("gemini batch adapter cannot serve model %q on the interactions endpoint", model)
	}
	// Refuse before reading the file rather than after building a payload the
	// service will reject.
	if request.AudioBytes > BatchMaxAudioBytes {
		return nil, &runtimepkg.ProviderError{Code: batchhttp.CodeInputTooLarge, Message: "the upload exceeds the Gemini inline request limit"}
	}
	// Google refuses custom_vocabulary alongside the verbatim mode's speaker
	// labels or word timings ("custom_vocabulary is incompatible with
	// timestamps", HTTP 400, observed live 2026-09-05). Refuse here with the
	// conflict named rather than sending a request the service rejects, and
	// never drop one ask to satisfy the other.
	if verbatimModeRequested(request.Options) && len(trimmedKeywords(request.Options.STT.GetKeywords())) > 0 {
		return nil, &runtimepkg.ProviderError{Code: batchhttp.CodeInvalidRequest, Message: "Gemini cannot combine keywords with diarization or word timestamps; drop one of the asks"}
	}
	credential, err := batchhttp.Credential(request.Plan)
	if err != nil {
		return nil, err
	}
	endpoint, err := a.endpointPolicy.Parse(request.Plan.Route.Endpoint)
	if err != nil {
		return nil, err
	}
	if err := batchhttp.Rewind(request.Audio); err != nil {
		return nil, err
	}
	audio, err := io.ReadAll(io.LimitReader(request.Audio, BatchMaxAudioBytes+1))
	if err != nil {
		return nil, &runtimepkg.ProviderError{Code: batchhttp.CodeProviderError, Message: "the audio could not be read", Cause: err}
	}
	// AudioBytes is a declaration; this is the file. A stream longer than the
	// declaration must not slip past the check above.
	if int64(len(audio)) > BatchMaxAudioBytes {
		return nil, &runtimepkg.ProviderError{Code: batchhttp.CodeInputTooLarge, Message: "the upload exceeds the Gemini inline request limit"}
	}
	payload := map[string]any{
		"model": model,
		"input": []map[string]any{{
			"type":      "audio",
			"data":      base64.StdEncoding.EncodeToString(audio),
			"mime_type": "audio/wav",
		}},
	}
	if transcription := transcriptionConfig(request.Options); len(transcription) > 0 {
		payload["generation_config"] = map[string]any{"transcription_config": transcription}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	httpRequest.Header.Set("Accept", "application/json")
	// The AI Studio surface authenticates with a raw API key, not a bearer.
	httpRequest.Header.Set(APIKeyHeader, credential)

	response, err := batchhttp.Do(a.httpClient, httpRequest, a.maxResponseBytes)
	if err != nil {
		return nil, err
	}
	if response.Status < 200 || response.Status >= 300 {
		return nil, batchhttp.StatusError(batchExtensionID, response.Status, response.Body)
	}
	var decoded interaction
	if err := batchhttp.DecodeJSON(response.Body, &decoded); err != nil {
		return nil, err
	}
	if decoded.Status == "incomplete" {
		return nil, decoded.incompleteError()
	}
	// A completed interaction reports status "completed", and over speech it
	// also carries a model_output step (or at least the flat output_text). A
	// 200 with none of those is a response shape this adapter does not
	// understand, not silence — see interaction.completed.
	if !decoded.completed() {
		return nil, batchhttp.Malformed(fmt.Errorf("gemini interaction carries no model output (status %q)", decoded.Status))
	}
	// An empty transcript on a well-formed response is an empty success, not
	// a failure: silent or speech-free audio legitimately yields no text, and
	// the other batch adapters surface that as text "" rather than a
	// provider error.
	text := decoded.transcript()
	words := decoded.words()
	return &runtimepkg.BatchTranscription{
		Text: text,
		// Words are annotations on the transcript text, present only when the
		// request asked for verbatim mode above. Absent, Segments stays empty,
		// which BatchTranscription documents as the honest shape for untimed
		// text.
		Segments: batchhttp.GroupWords(words, 0),
		// Per-word timings surface only when the caller asked for them; a
		// diarization-only request keeps its segments and nothing more.
		Words: wordTimings(words, request.Options),
		// DurationMS stays zero: the interaction's usage block reports tokens
		// by modality and no audio duration at all, so the caller meters from
		// the audio it sent rather than from a number this response invents.
		ProviderRequestID: decoded.ID,
		Extensions:        batchhttp.RawExtension(batchExtensionID, response.Body),
		Billing:           metering.Report(batchBilling(model, decoded.ID, decoded.Usage)),
	}, nil
}

// transcriptionConfig renders the caller's asks onto
// generation_config.transcription_config, or nil when they asked for nothing.
//
// A transcription_config that carries any field MUST also name a `mode`. The
// adapter used to leave `mode` unset on the theory that naming one could
// silently switch the transcript between verbatim output and smart's
// disfluency removal, so the service default was the safer thing to keep.
// That theory is refuted. Measured live against v1beta/interactions on
// 2026-09-20 with one 58.5 s Uzbek recording:
//
//	(no transcription_config)                 94 words, correct
//	mode {smart}, no language_codes           95 words, correct
//	mode {verbatim}, no language_codes        94 words, correct
//	language_codes [uz], NO mode              EMPTY transcript, HTTP 200
//	language_codes [en], NO mode              EMPTY transcript, HTTP 200
//	language_codes [tr], NO mode              EMPTY transcript, HTTP 200
//	language_codes [uz] + mode {verbatim}     EMPTY transcript, HTTP 200
//	language_codes [uz] + mode {smart}        102 words, correct
//
// A single language code with no `mode` came back as a completed interaction
// carrying no output at all — a silent total loss the caller is still billed
// for. The smart mode is the pairing that works, and it is also
// indistinguishable from the service default on the same audio (95 words
// against 94), so pinning it costs nothing where the config would have worked
// anyway and repairs every language-hinted request.
//
// The verbatim mode is still named explicitly for the one case that requires
// it. Only verbatim carries speaker labels and word timings — the Live API's
// twin of this field states the incompatibility outright ("Timestamps and
// diarization are incompatible with mode SMART"), and the smart mode object
// carries neither field to set; naming timestamp_granularities on smart is a
// 400 ("Unknown parameter").
//
// The language hint rides WITH the verbatim mode, never instead of it. The
// 2026-09-20 empty result for language_codes + bare verbatim did not
// reproduce for the shape this adapter sends (verbatim always carries
// timestamp_granularities ["word"]). Measured live on 2026-10-12, 40.7 s of
// Uzbek speech, three runs each, every one identical:
//
//	language_codes [uz] + verbatim/word              58 words, 58 timed
//	language_codes [uz-UZ] + verbatim/word           58 words, 58 timed
//	language_codes [uz] + verbatim/word/speaker      58 words, 58 timed
//	verbatim/word, NO language_codes                 20 words, read as Turkish
//	verbatim/word/speaker, NO language_codes         EMPTY transcript, HTTP 200
//
// Dropping the hint is what loses speech, so refusing the combination (or
// stripping the language to satisfy it) is the wrong trade: the caller who
// asked for both gets both.
func transcriptionConfig(options protocol.RequestOptions) map[string]any {
	config := map[string]any{}
	if language := strings.TrimSpace(options.Language); language != "" {
		config["language_codes"] = []string{language}
	}
	if options.STT != nil {
		if keywords := trimmedKeywords(options.STT.Keywords); len(keywords) > 0 {
			config["custom_vocabulary"] = keywords
		}
	}
	// Both asks ride the same verbatim mode object. Word timings are always
	// requested inside it: diarization needs them to build speaker segments,
	// and word_timestamps is nothing else. Which of the two the caller asked
	// for decides what the RESULT exposes (see wordTimings), not the wire.
	if verbatimModeRequested(options) {
		mode := map[string]any{
			"type":                    "verbatim",
			"timestamp_granularities": []string{"word"},
		}
		if options.STT.Diarize() {
			mode["diarization_mode"] = "speaker"
		}
		config["mode"] = mode
	}
	if len(config) == 0 {
		// Nothing was asked for, so nothing is sent: a bare request has no
		// config to pair a mode with, and it transcribes correctly.
		return nil
	}
	if _, moded := config["mode"]; !moded {
		config["mode"] = map[string]any{"type": "smart"}
	}
	return config
}

// verbatimModeRequested reports whether the caller asked for something only
// the verbatim mode carries: speaker labels or per-word timings.
func verbatimModeRequested(options protocol.RequestOptions) bool {
	return options.STT.Diarize() || options.STT.WantsWordTimestamps()
}

// wordTimings maps the annotations onto the result's Words when, and only
// when, the caller asked for word_timestamps. Every word_info annotation
// carries both offsets, so a word with none is a degraded reading (offsetMS
// yields zero), kept rather than dropped so the word list stays complete.
func wordTimings(words []batchhttp.Word, options protocol.RequestOptions) []runtimepkg.BatchWord {
	if !options.STT.WantsWordTimestamps() || len(words) == 0 {
		return nil
	}
	timed := make([]runtimepkg.BatchWord, 0, len(words))
	for _, word := range words {
		timed = append(timed, runtimepkg.BatchWord{Text: word.Text, StartMS: word.StartMS, EndMS: word.EndMS, Speaker: word.Speaker})
	}
	return timed
}

// interaction is the subset of the Interactions response this adapter reads.
//
// output_text is documented as "concatenated text from the last model output",
// but Google's own SDK does not trust it: it recomputes the value from steps
// on every parse. This decoder does the same in reverse — steps first, the
// flat field only as a fallback — so a response that omits the convenience
// field still yields a transcript.
type interaction struct {
	ID                string          `json:"id"`
	Status            string          `json:"status"`
	OutputText        string          `json:"output_text"`
	Usage             json.RawMessage `json:"usage"`
	IncompleteDetails json.RawMessage `json:"incomplete_details"`
	Steps             []struct {
		Type    string `json:"type"`
		Content []struct {
			Type        string `json:"type"`
			Text        string `json:"text"`
			Annotations []struct {
				Type        string `json:"type"`
				Text        string `json:"text"`
				StartOffset string `json:"start_offset"`
				EndOffset   string `json:"end_offset"`
				Speaker     string `json:"speaker"`
			} `json:"annotations"`
		} `json:"content"`
	} `json:"steps"`
}

// An explicit incomplete result can still carry partial output. It is not a
// transcript. Keep only the provider's known reason and integral token counts.
func (i interaction) incompleteError() *runtimepkg.ProviderError {
	message := "Gemini transcription incomplete"
	code := "incomplete"
	var details struct {
		Reason string `json:"reason"`
	}
	if json.Unmarshal(i.IncompleteDetails, &details) == nil && details.Reason == "max_output_tokens" {
		message += ": max_output_tokens"
		code = details.Reason
	}
	diagnostic := map[string]any{"reason": code}
	var usage map[string]json.RawMessage
	if json.Unmarshal(i.Usage, &usage) == nil {
		for _, direction := range []string{"output", "input"} {
			if n, ok := metering.Quantity(usage["total_"+direction+"_tokens"], 1); ok {
				message += fmt.Sprintf("; %s tokens %d", direction, n)
				diagnostic[direction+"_tokens"] = n
			}
		}
	}
	// The adapter keeps only the closed reason and checked token counts in this
	// extension so the hosted connector can log them without reading error text.
	payload, _ := json.Marshal(diagnostic)
	return &runtimepkg.ProviderError{Code: batchhttp.CodeProviderError, Message: message, ProviderCode: code, Retryable: true,
		Extensions: map[string]json.RawMessage{batchExtensionID + "/diagnostic": payload}}
}

// completed reports whether the interaction shows evidence the model ran.
//
// Speech-free audio decides the shape. A completed interaction over silence
// carries no steps at all — no model_output step, no output_text — only
// status "completed" and an audio-only usage block with zero output tokens
// (measured 2026-09-09 against v1beta/interactions with 30 s of digital
// silence and with a 30 s 440 Hz tone; the same request over speech returned
// a model_output step). So a model_output step or output_text is sufficient
// evidence but not necessary: the terminal status stands in for it when the
// body carries no structured output at all.
//
// The status is NOT allowed to vouch for steps this decoder does not read. The
// only step kinds it knows are user_input (the echoed request, which says
// nothing about the output) and model_output. A completed interaction that
// carries any other step kind is structured output the adapter does not
// understand — a refusal, an error step, a future shape — and settling that
// as an empty transcript would mask a real failure as silence. Such a body
// stays a malformed refusal, with the status named.
func (i interaction) completed() bool {
	if i.OutputText != "" {
		return true
	}
	unknownStep := false
	for _, step := range i.Steps {
		switch step.Type {
		case stepModelOutput:
			return true
		case stepUserInput:
		default:
			unknownStep = true
		}
	}
	return i.Status == statusCompleted && !unknownStep
}

func (i interaction) transcript() string {
	var parts []string
	for _, step := range i.Steps {
		if step.Type != stepModelOutput {
			continue
		}
		for _, content := range step.Content {
			if content.Type == contentText && content.Text != "" {
				parts = append(parts, content.Text)
			}
		}
	}
	if joined := strings.TrimSpace(strings.Join(parts, "")); joined != "" {
		return joined
	}
	return strings.TrimSpace(i.OutputText)
}

// words flattens the word_info annotations across the model output. Other
// annotation kinds (url_citation, file_citation, place_citation) share the
// list and are skipped by type.
func (i interaction) words() []batchhttp.Word {
	var words []batchhttp.Word
	var previousEndMS int64
	for _, step := range i.Steps {
		if step.Type != stepModelOutput {
			continue
		}
		for _, content := range step.Content {
			for _, annotation := range content.Annotations {
				if annotation.Type != annotationWordInfo || strings.TrimSpace(annotation.Text) == "" {
					continue
				}
				start, end := offsetMS(annotation.StartOffset), offsetMS(annotation.EndOffset)
				// An inverted range keeps its END. The service returns the
				// opening word of longer recordings with a start well past
				// its own end ("10.300s" .. "0.400s", every run on 40 s of
				// Uzbek and of English speech, 2026-10-12) while every
				// later offset is sound. The word cannot start before the
				// one it follows, so its start falls back to that word's
				// end — zero for the first word — and the segment grouped
				// from it starts where the speech does, not ten seconds in.
				//
				// The reconstructed word is never longer than
				// maxRepairedWordMS. An inversion deep in the audio, or one
				// whose predecessor ended long before, would otherwise be
				// stretched across a gap the provider left empty, and the
				// relay's coverage checks would read that invented span as
				// speech it transcribed — masking exactly the loss they
				// exist to catch.
				if start > end {
					start = min(max(previousEndMS, end-maxRepairedWordMS), end)
				}
				previousEndMS = end
				words = append(words, batchhttp.Word{
					Text:    annotation.Text,
					StartMS: start,
					EndMS:   end,
					Speaker: annotation.Speaker,
				})
			}
		}
	}
	return words
}

// offsetMS reads a protobuf Duration in its JSON form — a decimal number of
// seconds with a trailing "s", such as "1.500s". An unparseable or absent
// offset yields zero rather than an error: a missing timestamp is a degraded
// segment, not a failed transcription.
func offsetMS(offset string) int64 {
	offset = strings.TrimSuffix(strings.TrimSpace(offset), "s")
	if offset == "" {
		return 0
	}
	seconds, err := strconv.ParseFloat(offset, 64)
	if err != nil {
		return 0
	}
	return batchhttp.SecondsToMS(seconds)
}
