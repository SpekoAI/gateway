package gemini

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"github.com/SpekoAI/gateway/internal/batchhttp"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

type capturedBatch struct {
	apiKey      string
	contentType string
	body        map[string]any
}

func newFakeInteractions(t *testing.T, status int, response string) (*httptest.Server, *capturedBatch) {
	t.Helper()
	captured := &capturedBatch{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		captured.apiKey = request.Header.Get(APIKeyHeader)
		captured.contentType = request.Header.Get("Content-Type")
		_ = json.NewDecoder(request.Body).Decode(&captured.body)
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(status)
		_, _ = writer.Write([]byte(response))
	}))
	t.Cleanup(server.Close)
	return server, captured
}

func batchRequest(endpoint string, audio []byte) runtimepkg.BatchTranscribeRequest {
	return runtimepkg.BatchTranscribeRequest{
		Plan: protocol.SessionPlan{
			Execution: protocol.Execution{ProviderRoute: protocol.RouteSpekoRelay, CredentialSource: protocol.CredentialsManaged},
			Route: protocol.PlanRoute{Provider: ProviderName, Model: "gemini-3.5-transcribe", Adapter: BatchAdapterID, Transport: protocol.TransportHTTP, Endpoint: endpoint,
				Credential: &protocol.DelegatedCredential{Kind: protocol.CredentialBearer, Value: "test-api-key", ExpiresAt: time.Now().Add(time.Minute)}},
		},
		Media:      protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 16_000, Channels: 1},
		Audio:      bytes.NewReader(audio),
		AudioBytes: int64(len(audio)),
	}
}

func newBatchAdapter(t *testing.T, server *httptest.Server) *BatchAdapter {
	t.Helper()
	host := strings.TrimPrefix(server.URL, "http://")
	if index := strings.IndexByte(host, ':'); index > 0 {
		host = host[:index]
	}
	adapter, err := NewBatch(BatchConfig{AllowedEndpointHosts: []string{host}, AllowInsecureEndpoint: true})
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	return adapter
}

func TestBatchTranscribesInlineAudio(t *testing.T) {
	t.Parallel()
	server, captured := newFakeInteractions(t, http.StatusOK, `{"id":"interactions/abc","steps":[{"type":"user_input","content":[{"type":"audio"}]},{"type":"model_output","content":[{"type":"text","text":"  the whole transcript  "}]}]}`)
	adapter := newBatchAdapter(t, server)

	result, err := adapter.Transcribe(context.Background(), batchRequest(server.URL, []byte("RIFFwav-bytes")))
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	if result.Text != "the whole transcript" {
		t.Fatalf("Text = %q", result.Text)
	}
	if result.ProviderRequestID != "interactions/abc" {
		t.Fatalf("ProviderRequestID = %q", result.ProviderRequestID)
	}
	if len(result.Segments) != 0 {
		t.Fatalf("Segments = %v, want none when no word annotations were requested", result.Segments)
	}
	// No transcription asks means no config at all, so the vendor default
	// (smart mode, which cleans disfluencies) stands.
	if _, present := captured.body["generation_config"]; present {
		t.Fatalf("generation_config = %v, want absent when the caller asked for nothing", captured.body["generation_config"])
	}
	if captured.apiKey != "test-api-key" {
		t.Fatalf("api key header = %q — the AI Studio surface takes a key, not a bearer", captured.apiKey)
	}
	if captured.contentType != "application/json" {
		t.Fatalf("content type = %q", captured.contentType)
	}
	if captured.body["model"] != "gemini-3.5-transcribe" {
		t.Fatalf("model = %v", captured.body["model"])
	}
	input, _ := captured.body["input"].([]any)
	if len(input) != 1 {
		t.Fatalf("input = %v", captured.body["input"])
	}
	item, _ := input[0].(map[string]any)
	if item["type"] != "audio" || item["mime_type"] != "audio/wav" {
		t.Fatalf("input item = %v", item)
	}
	decoded, err := base64.StdEncoding.DecodeString(item["data"].(string))
	if err != nil || string(decoded) != "RIFFwav-bytes" {
		t.Fatalf("inline data = %v (%v)", item["data"], err)
	}
	if len(captured.body) != 2 {
		t.Fatalf("body keys = %v, want only model and input", captured.body)
	}
}

func TestBatchRejectsPartialOutputFromIncompleteInteraction(t *testing.T) {
	t.Parallel()
	server, _ := newFakeInteractions(t, http.StatusOK, `{
		"status":"incomplete",
		"incomplete_details":{"reason":"max_output_tokens","detail":"private output"},
		"usage":{"total_input_tokens":3600,"total_output_tokens":8192},
		"output_text":"private output"
	}`)
	result, err := newBatchAdapter(t, server).Transcribe(context.Background(), batchRequest(server.URL, []byte("wav")))
	var failure *runtimepkg.ProviderError
	if result != nil || !errors.As(err, &failure) {
		t.Fatalf("result = %v, error = %v", result, err)
	}
	if failure.ProviderCode != "max_output_tokens" || failure.Error() != "Gemini transcription incomplete: max_output_tokens; output tokens 8192; input tokens 3600" {
		t.Fatalf("error = %#v", failure)
	}
	if got := string(failure.Extensions[batchExtensionID+"/diagnostic"]); got != `{"input_tokens":3600,"output_tokens":8192,"reason":"max_output_tokens"}` {
		t.Fatalf("diagnostic = %s", got)
	}
}

// Google's own SDK recomputes output_text from steps rather than trusting it,
// so the decoder prefers steps — but a response that carries only the flat
// field still yields a transcript.
func TestBatchFallsBackToOutputText(t *testing.T) {
	t.Parallel()
	server, _ := newFakeInteractions(t, http.StatusOK, `{"id":"i1","output_text":"flat transcript"}`)
	result, err := newBatchAdapter(t, server).Transcribe(context.Background(), batchRequest(server.URL, []byte("wav")))
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	if result.Text != "flat transcript" {
		t.Fatalf("Text = %q", result.Text)
	}
}

// Steps win over the flat field when both are present, matching how the SDK
// derives the value.
func TestBatchPrefersStepsOverOutputText(t *testing.T) {
	t.Parallel()
	server, _ := newFakeInteractions(t, http.StatusOK, `{"id":"i1","output_text":"stale","steps":[{"type":"model_output","content":[{"type":"text","text":"fresh"}]}]}`)
	result, err := newBatchAdapter(t, server).Transcribe(context.Background(), batchRequest(server.URL, []byte("wav")))
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	if result.Text != "fresh" {
		t.Fatalf("Text = %q, want the steps value", result.Text)
	}
}

// Diarization switches the request into verbatim mode — the only mode that
// carries speaker labels and word timings — and the word_info annotations that
// come back become timed, speaker-attributed segments.
func TestBatchDiarizationRequestsVerbatimModeAndBuildsSegments(t *testing.T) {
	t.Parallel()
	const response = `{"id":"i1","steps":[{"type":"model_output","content":[{"type":"text","text":"hello there friend","annotations":[
		{"type":"word_info","text":"hello","start_offset":"0s","end_offset":"0.400s","speaker":"spk_1"},
		{"type":"word_info","text":"there","start_offset":"0.400s","end_offset":"0.900s","speaker":"spk_1"},
		{"type":"url_citation","text":"ignored"},
		{"type":"word_info","text":"friend","start_offset":"1.100s","end_offset":"1.600s","speaker":"spk_2"}
	]}]}]}`
	server, captured := newFakeInteractions(t, http.StatusOK, response)
	request := batchRequest(server.URL, []byte("wav"))
	diarize := true
	request.Options.Language = ""
	request.Options.STT = &protocol.SttOptions{Diarization: &diarize}

	result, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	generation, _ := captured.body["generation_config"].(map[string]any)
	config, _ := generation["transcription_config"].(map[string]any)
	if _, present := config["language_codes"]; present {
		t.Fatalf("language_codes = %v", config["language_codes"])
	}
	if _, present := config["custom_vocabulary"]; present {
		t.Fatalf("custom_vocabulary = %v, want none when no keywords were asked", config["custom_vocabulary"])
	}
	mode, _ := config["mode"].(map[string]any)
	if mode["type"] != "verbatim" || mode["diarization_mode"] != "speaker" {
		t.Fatalf("mode = %v, want the verbatim mode object", config["mode"])
	}
	if granularities, _ := mode["timestamp_granularities"].([]any); len(granularities) != 1 || granularities[0] != "word" {
		t.Fatalf("timestamp_granularities = %v", mode["timestamp_granularities"])
	}
	// Deprecated root-level spellings must not be sent alongside the mode object.
	for _, deprecated := range []string{"diarization_mode", "timestamp_granularities", "adaptation_phrases"} {
		if _, present := config[deprecated]; present {
			t.Fatalf("deprecated root field %q was sent", deprecated)
		}
	}

	// A speaker change splits the segment; the non-word annotation is skipped.
	if len(result.Segments) != 2 {
		t.Fatalf("Segments = %+v, want two", result.Segments)
	}
	if result.Segments[0].Text != "hello there" || result.Segments[0].Speaker != "spk_1" || result.Segments[0].EndMS != 900 {
		t.Fatalf("first segment = %+v", result.Segments[0])
	}
	if result.Segments[1].Text != "friend" || result.Segments[1].Speaker != "spk_2" || result.Segments[1].StartMS != 1100 {
		t.Fatalf("second segment = %+v", result.Segments[1])
	}
	// Diarization alone exposes segments, not the per-word list.
	if len(result.Words) != 0 {
		t.Fatalf("Words = %+v, want none without a word_timestamps ask", result.Words)
	}
}

func TestBatchWordTimestampsRequestVerbatimModeAndReturnWords(t *testing.T) {
	t.Parallel()
	// Shape observed live on 2026-09-05: offsets are Duration strings, some
	// without a fractional part ("1s"), and speaker is absent without
	// diarization.
	const response = `{"id":"i2","steps":[{"type":"model_output","content":[{"type":"text","text":"salom dunyo","annotations":[
		{"type":"word_info","text":"salom","start_offset":"0.120s","end_offset":"0.480s","start_index":0,"end_index":5},
		{"type":"word_info","text":"dunyo","start_offset":"0.510s","end_offset":"1s","start_index":6,"end_index":11}
	]}]}]}`
	server, captured := newFakeInteractions(t, http.StatusOK, response)
	request := batchRequest(server.URL, []byte("wav"))
	words := true
	request.Options.Language = ""
	request.Options.STT = &protocol.SttOptions{WordTimestamps: &words}

	result, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	generation, _ := captured.body["generation_config"].(map[string]any)
	config, _ := generation["transcription_config"].(map[string]any)
	mode, _ := config["mode"].(map[string]any)
	if mode["type"] != "verbatim" {
		t.Fatalf("mode = %v, want the verbatim mode object", config["mode"])
	}
	if _, present := mode["diarization_mode"]; present {
		t.Fatalf("diarization_mode was sent without a diarization ask: %v", mode)
	}
	if granularities, _ := mode["timestamp_granularities"].([]any); len(granularities) != 1 || granularities[0] != "word" {
		t.Fatalf("timestamp_granularities = %v", mode["timestamp_granularities"])
	}
	if result.Text != "salom dunyo" {
		t.Fatalf("Text = %q", result.Text)
	}
	want := []runtimepkg.BatchWord{{Text: "salom", StartMS: 120, EndMS: 480}, {Text: "dunyo", StartMS: 510, EndMS: 1000}}
	if len(result.Words) != len(want) || result.Words[0] != want[0] || result.Words[1] != want[1] {
		t.Fatalf("Words = %+v, want %+v", result.Words, want)
	}
	// Segments are still grouped from the same annotations.
	if len(result.Segments) != 1 || result.Segments[0].Text != "salom dunyo" || result.Segments[0].EndMS != 1000 {
		t.Fatalf("Segments = %+v", result.Segments)
	}
}

// Google answers custom_vocabulary + timestamps with HTTP 400. The adapter
// refuses the combination itself, naming it, instead of sending the request
// or quietly dropping one ask.
func TestBatchRefusesKeywordsWithVerbatimModeAsks(t *testing.T) {
	t.Parallel()
	server, captured := newFakeInteractions(t, http.StatusOK, `{"id":"i3","output_text":"never"}`)
	for name, options := range map[string]*protocol.SttOptions{
		"diarization":     {Diarization: boolPointer(true), Keywords: []string{"Speko"}},
		"word timestamps": {WordTimestamps: boolPointer(true), Keywords: []string{"Speko"}},
	} {
		request := batchRequest(server.URL, []byte("wav"))
		request.Options.STT = options
		_, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
		var providerErr *runtimepkg.ProviderError
		if !errors.As(err, &providerErr) || providerErr.Code != "invalid_request" {
			t.Fatalf("%s: err = %v, want an invalid_request provider error", name, err)
		}
		if !strings.Contains(providerErr.Message, "keywords") {
			t.Fatalf("%s: message %q must name the conflicting ask", name, providerErr.Message)
		}
	}
	if captured.body != nil {
		t.Fatalf("a refused combination must not reach the service, sent %v", captured.body)
	}
}

func boolPointer(value bool) *bool { return &value }

// An offset the service omits or spells unexpectedly degrades the segment's
// timing rather than failing the transcription.
func TestOffsetMSToleratesMissingAndMalformedDurations(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		offset string
		want   int64
	}{{"", 0}, {"0s", 0}, {"1.5s", 1500}, {"12s", 12000}, {"  2.25s ", 2250}, {"garbage", 0}, {"1.5", 1500}} {
		if got := offsetMS(test.offset); got != test.want {
			t.Errorf("offsetMS(%q) = %d, want %d", test.offset, got, test.want)
		}
	}
}

func TestBatchRefusesLiveModelAndForeignProvider(t *testing.T) {
	t.Parallel()
	server, _ := newFakeInteractions(t, http.StatusOK, `{"id":"i1","output_text":"x"}`)
	adapter := newBatchAdapter(t, server)

	request := batchRequest(server.URL, []byte("wav"))
	request.Plan.Route.Model = "gemini-3.5-transcribe-live"
	if _, err := adapter.Transcribe(context.Background(), request); err == nil {
		t.Fatal("accepted the live-only model on the interactions endpoint")
	}
	request = batchRequest(server.URL, []byte("wav"))
	request.Plan.Route.Provider = "google"
	if _, err := adapter.Transcribe(context.Background(), request); err == nil {
		t.Fatal("accepted provider google — that is Cloud Speech, not Gemini")
	}
}

func TestBatchRefusesOversizedInlineRequest(t *testing.T) {
	t.Parallel()
	server, _ := newFakeInteractions(t, http.StatusOK, `{"id":"i1","output_text":"x"}`)
	request := batchRequest(server.URL, []byte("wav"))
	// Declared size crosses the ceiling once base64 expansion is applied, so
	// the refusal must happen before the file is read.
	request.AudioBytes = BatchMaxAudioBytes + 1
	_, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
	if err == nil || !strings.Contains(err.Error(), "inline request limit") {
		t.Fatalf("Transcribe error = %v, want an input_too_large refusal", err)
	}
}

func TestBatchClassifiesUpstreamFailure(t *testing.T) {
	t.Parallel()
	server, _ := newFakeInteractions(t, http.StatusTooManyRequests, `{"error":{"code":429,"message":"quota"}}`)
	_, err := newBatchAdapter(t, server).Transcribe(context.Background(), batchRequest(server.URL, []byte("wav")))
	var providerErr *runtimepkg.ProviderError
	if !errors.As(err, &providerErr) || providerErr.Code != "provider_rate_limited" {
		t.Fatalf("Transcribe error = %v, want provider_rate_limited", err)
	}
}

// An empty transcript is an empty success, not a failure: silent audio
// legitimately transcribes to nothing, and the caller is metered for the audio
// it sent regardless. The other batch adapters surface it as text "".
//
// The first case is the shape the service actually returns for speech-free
// audio, captured 2026-09-09 from v1beta/interactions for 30 s of digital
// silence and for a 440 Hz tone: status "completed", an audio-only usage block
// with zero output tokens, and NO steps key at all. Before this pin the
// decoder demanded a model_output step and turned every silent, musical or
// wrong-language chunk into a retryable 502 the caller could never retry past.
func TestBatchReturnsAnEmptyTranscriptForSilence(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"completed interaction without steps":           `{"id":"i1","status":"completed","usage":{"total_tokens":751,"total_input_tokens":751,"input_tokens_by_modality":[{"modality":"audio","tokens":750}],"total_output_tokens":0},"object":"interaction","model":"gemini-3.5-transcribe"}`,
		"completed interaction echoing only user_input": `{"id":"i1","status":"completed","steps":[{"type":"user_input","content":[{"type":"audio"}]}]}`,
		"model_output with whitespace-only text":        `{"id":"i1","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"   "}]}]}`,
	}
	for name, response := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server, _ := newFakeInteractions(t, http.StatusOK, response)
			request := batchRequest(server.URL, []byte("wav"))
			// Word timings are the ask that sends real callers down this path;
			// an empty transcript must carry none rather than fail the ask.
			request.Options.STT = &protocol.SttOptions{WordTimestamps: boolPointer(true)}
			result, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
			if err != nil {
				t.Fatalf("Transcribe: %v", err)
			}
			if result.Text != "" || len(result.Segments) != 0 || len(result.Words) != 0 || result.ProviderRequestID != "i1" {
				t.Fatalf("result = %+v, want an empty transcript with the interaction id preserved", result)
			}
		})
	}
}

// A decodable 200 that shows no evidence the model produced output is a
// response shape the adapter does not understand, not silence, and must not
// settle as an empty success: neither a body with no status and no steps, nor
// a completed interaction whose only step is of a kind this decoder does not
// read (a refusal, an error step, a future shape). The refusal names the
// status it saw so the next such shape is diagnosable.
func TestBatchRefusesAStructurallyIncompleteResponse(t *testing.T) {
	t.Parallel()
	cases := map[string]struct{ response, status string }{
		"no status and no steps":                   {`{"id":"i1"}`, `status ""`},
		"completed with only an unknown step kind": {`{"id":"i1","status":"completed","steps":[{"type":"refusal","content":[{"type":"text","text":"blocked"}]}]}`, `status "completed"`},
	}
	for name, testCase := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server, _ := newFakeInteractions(t, http.StatusOK, testCase.response)
			_, err := newBatchAdapter(t, server).Transcribe(context.Background(), batchRequest(server.URL, []byte("wav")))
			var providerErr *runtimepkg.ProviderError
			if !errors.As(err, &providerErr) || providerErr.Code != batchhttp.CodeProviderError || !providerErr.Retryable {
				t.Fatalf("err = %v, want a retryable provider error for the incomplete response", err)
			}
			if providerErr.Cause == nil || !strings.Contains(providerErr.Cause.Error(), testCase.status) {
				t.Fatalf("cause = %v, want %s named", providerErr.Cause, testCase.status)
			}
		})
	}
}

// The declared size gates the read, but the bytes actually delivered are
// checked too: a reader that outruns its declaration must not slip through.
func TestBatchRefusesAudioLongerThanItsDeclaration(t *testing.T) {
	t.Parallel()
	server, _ := newFakeInteractions(t, http.StatusOK, `{"id":"i1","output_text":"x"}`)
	request := batchRequest(server.URL, bytes.Repeat([]byte("a"), int(BatchMaxAudioBytes)+1))
	request.AudioBytes = 16
	_, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
	if err == nil || !strings.Contains(err.Error(), "inline request limit") {
		t.Fatalf("Transcribe error = %v, want an input_too_large refusal", err)
	}
}

// The byte ceiling is what the catalog restates and the connector pins.
func TestBatchLimitsFollowTheInlineRequestCeiling(t *testing.T) {
	t.Parallel()
	if want := batchRequestCeilingBytes/4*3 - (16 << 10); BatchMaxAudioBytes != want {
		t.Fatalf("BatchMaxAudioBytes = %d, want %d", BatchMaxAudioBytes, want)
	}
	// Eight minutes of 16 kHz mono s16le must fit inside the byte cap, or the
	// duration bound would be the lie rather than the slack.
	if seconds := BatchMaxAudioBytes / (16_000 * 2); seconds < BatchMaxDurationSeconds {
		t.Fatalf("byte cap holds only %d s of 16 kHz mono, less than the %d s duration bound", seconds, BatchMaxDurationSeconds)
	}
}

// A language hint alone used to travel as a transcription_config with no
// `mode`, which the Interactions API answers with a completed interaction and
// no output at all — measured empty for uz, en and tr on 2026-09-20. The
// smart mode is the pairing that transcribes, so it is pinned whenever the
// caller asked for something but not for verbatim.
func TestBatchLanguageHintPinsSmartMode(t *testing.T) {
	t.Parallel()
	server, captured := newFakeInteractions(t, http.StatusOK, `{"id":"i1","steps":[{"type":"model_output","content":[{"type":"text","text":"salom"}]}]}`)
	request := batchRequest(server.URL, []byte("wav"))
	request.Options.Language = "uz"

	if _, err := newBatchAdapter(t, server).Transcribe(context.Background(), request); err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	generation, _ := captured.body["generation_config"].(map[string]any)
	config, _ := generation["transcription_config"].(map[string]any)
	if languages, _ := config["language_codes"].([]any); len(languages) != 1 || languages[0] != "uz" {
		t.Fatalf("language_codes = %v", config["language_codes"])
	}
	mode, _ := config["mode"].(map[string]any)
	if mode["type"] != "smart" {
		t.Fatalf("mode = %v, want the smart mode object beside language_codes", config["mode"])
	}
	// Smart carries neither field, and sending them next to it is the
	// combination the Live API documents as incompatible.
	for _, absent := range []string{"timestamp_granularities", "diarization_mode"} {
		if _, present := mode[absent]; present {
			t.Fatalf("%s was sent on the smart mode: %v", absent, mode)
		}
	}
}

// Keywords travel without verbatim too, so they take the same pairing.
func TestBatchKeywordsPinSmartMode(t *testing.T) {
	t.Parallel()
	server, captured := newFakeInteractions(t, http.StatusOK, `{"id":"i1","steps":[{"type":"model_output","content":[{"type":"text","text":"salom"}]}]}`)
	request := batchRequest(server.URL, []byte("wav"))
	request.Options.STT = &protocol.SttOptions{Keywords: []string{"Speko"}}

	if _, err := newBatchAdapter(t, server).Transcribe(context.Background(), request); err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	generation, _ := captured.body["generation_config"].(map[string]any)
	config, _ := generation["transcription_config"].(map[string]any)
	mode, _ := config["mode"].(map[string]any)
	if mode["type"] != "smart" {
		t.Fatalf("mode = %v, want the smart mode object beside custom_vocabulary", config["mode"])
	}
}

// The verbatim ask still wins: smart is the default pairing, never an
// override of a mode the caller's asks require.
func TestBatchVerbatimAskIsNotOverriddenBySmart(t *testing.T) {
	t.Parallel()
	server, captured := newFakeInteractions(t, http.StatusOK, `{"id":"i1","steps":[{"type":"model_output","content":[{"type":"text","text":"salom"}]}]}`)
	request := batchRequest(server.URL, []byte("wav"))
	words := true
	request.Options.Language = ""
	request.Options.STT = &protocol.SttOptions{WordTimestamps: &words}

	if _, err := newBatchAdapter(t, server).Transcribe(context.Background(), request); err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	generation, _ := captured.body["generation_config"].(map[string]any)
	config, _ := generation["transcription_config"].(map[string]any)
	mode, _ := config["mode"].(map[string]any)
	if mode["type"] != "verbatim" {
		t.Fatalf("mode = %v, want verbatim to survive the smart default", config["mode"])
	}
}

// The customer shape behind tkt_d08d896faec844a9: an Uzbek hint plus word
// timings (and the diarization twin). Both asks travel together on the
// verbatim mode — refusing the pair broke every such request, and dropping
// the hint to satisfy it loses speech (20 of 58 words, read as Turkish;
// empty with diarization, measured 2026-10-12).
func TestBatchLanguageHintRidesWithVerbatimMode(t *testing.T) {
	t.Parallel()
	const response = `{"id":"i4","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"salom dunyo","annotations":[
		{"type":"word_info","text":"salom","start_offset":"0.120s","end_offset":"0.480s","speaker":"spk:0"},
		{"type":"word_info","text":"dunyo","start_offset":"0.510s","end_offset":"1s","speaker":"spk:0"}
	]}]}]}`
	for name, tc := range map[string]struct {
		language string
		options  *protocol.SttOptions
		diarize  bool
		words    bool
	}{
		"word timestamps":             {language: "uz", options: &protocol.SttOptions{WordTimestamps: boolPointer(true)}, words: true},
		"word timestamps, region tag": {language: "uz-UZ", options: &protocol.SttOptions{WordTimestamps: boolPointer(true)}, words: true},
		"diarization":                 {language: "uz", options: &protocol.SttOptions{Diarization: boolPointer(true)}, diarize: true},
		"both":                        {language: " uz ", options: &protocol.SttOptions{WordTimestamps: boolPointer(true), Diarization: boolPointer(true)}, diarize: true, words: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server, captured := newFakeInteractions(t, http.StatusOK, response)
			request := batchRequest(server.URL, []byte("wav"))
			request.Options.Language = tc.language
			request.Options.STT = tc.options

			result, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
			if err != nil {
				t.Fatalf("Transcribe: %v", err)
			}
			generation, _ := captured.body["generation_config"].(map[string]any)
			config, _ := generation["transcription_config"].(map[string]any)
			want := strings.TrimSpace(tc.language)
			if languages, _ := config["language_codes"].([]any); len(languages) != 1 || languages[0] != want {
				t.Fatalf("language_codes = %v, want [%s] beside the verbatim mode", config["language_codes"], want)
			}
			mode, _ := config["mode"].(map[string]any)
			if mode["type"] != "verbatim" {
				t.Fatalf("mode = %v, want verbatim beside the language hint", config["mode"])
			}
			if granularities, _ := mode["timestamp_granularities"].([]any); len(granularities) != 1 || granularities[0] != "word" {
				t.Fatalf("timestamp_granularities = %v", mode["timestamp_granularities"])
			}
			if value, present := mode["diarization_mode"]; present != tc.diarize || (present && value != "speaker") {
				t.Fatalf("diarization_mode = %v (present %v), want speaker only for a diarization ask", value, present)
			}
			if result.Text != "salom dunyo" || len(result.Segments) != 1 {
				t.Fatalf("result = %+v", result)
			}
			if got := len(result.Words); (got == 2) != tc.words || (got != 0 && got != 2) {
				t.Fatalf("Words = %+v, want them only for a word_timestamps ask", result.Words)
			}
		})
	}
}

type unreadAudio struct{}

func (unreadAudio) Read([]byte) (int, error) {
	panic("audio read before incompatible options were rejected")
}
func (unreadAudio) Seek(int64, int) (int64, error) {
	panic("audio seek before incompatible options were rejected")
}

// Keywords + timestamps is still a real provider 400 ("custom_vocabulary is
// incompatible with word timestamps", re-measured 2026-10-12), and a language
// hint beside them does not change that.
func TestBatchStillRefusesKeywordsWithTimestampsWhenLanguageIsSet(t *testing.T) {
	t.Parallel()
	server, captured := newFakeInteractions(t, http.StatusOK, `{"id":"unused","output_text":"never"}`)
	request := batchRequest(server.URL, []byte("wav"))
	request.Options.Language = "uz"
	request.Options.STT = &protocol.SttOptions{WordTimestamps: boolPointer(true), Keywords: []string{"Toshkent"}}
	request.Audio = unreadAudio{}
	_, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
	var providerErr *runtimepkg.ProviderError
	if !errors.As(err, &providerErr) || providerErr.Code != "invalid_request" || !strings.Contains(providerErr.Message, "keywords") {
		t.Fatalf("error = %v", err)
	}
	if captured.body != nil {
		t.Fatalf("refused combination reached provider: %+v", captured.body)
	}
}

// The service returns the opening word of longer recordings with a start past
// its own end ("10.300s" .. "0.400s" on every 40 s run, 2026-10-12). The word
// keeps its end and starts where the previous word ended — zero for the
// first — so neither the word nor the segment grouped from it begins ten
// seconds into the audio.
func TestBatchRepairsInvertedWordOffsets(t *testing.T) {
	t.Parallel()
	const response = `{"id":"i5","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"Assalomu alaykum hurmatli","annotations":[
		{"type":"word_info","text":"Assalomu","start_offset":"10.300s","end_offset":"0.400s"},
		{"type":"word_info","text":"alaykum","start_offset":"0.400s","end_offset":"1.100s"},
		{"type":"word_info","text":"hurmatli","start_offset":"9s","end_offset":"1.500s"}
	]}]}]}`
	server, _ := newFakeInteractions(t, http.StatusOK, response)
	request := batchRequest(server.URL, []byte("wav"))
	request.Options.Language = "uz"
	request.Options.STT = &protocol.SttOptions{WordTimestamps: boolPointer(true)}

	result, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	want := []runtimepkg.BatchWord{
		{Text: "Assalomu", StartMS: 0, EndMS: 400},
		{Text: "alaykum", StartMS: 400, EndMS: 1100},
		{Text: "hurmatli", StartMS: 1100, EndMS: 1500},
	}
	if len(result.Words) != len(want) {
		t.Fatalf("Words = %+v, want %+v", result.Words, want)
	}
	for i := range want {
		if result.Words[i] != want[i] {
			t.Fatalf("Words[%d] = %+v, want %+v", i, result.Words[i], want[i])
		}
	}
	if len(result.Segments) != 1 || result.Segments[0].StartMS != 0 || result.Segments[0].EndMS != 1500 {
		t.Fatalf("Segments = %+v, want one 0..1500 segment", result.Segments)
	}
}

// The repair never invents a span across a gap. An inversion deep in the
// audio, or after a long silence, keeps at most maxRepairedWordMS before its
// end, so a provider that dropped the middle of a recording still shows the
// hole to the relay's coverage checks instead of one stretched word.
func TestBatchInvertedWordRepairNeverBridgesAGap(t *testing.T) {
	t.Parallel()
	const response = `{"id":"i6","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"a b c","annotations":[
		{"type":"word_info","text":"a","start_offset":"0s","end_offset":"0.400s"},
		{"type":"word_info","text":"b","start_offset":"50s","end_offset":"44.500s"},
		{"type":"word_info","text":"c","start_offset":"44.500s","end_offset":"45s"}
	]}]}]}`
	server, _ := newFakeInteractions(t, http.StatusOK, response)
	request := batchRequest(server.URL, []byte("wav"))
	request.Options.STT = &protocol.SttOptions{WordTimestamps: boolPointer(true)}

	result, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	if len(result.Words) != 3 || result.Words[1].StartMS != 44_500-maxRepairedWordMS || result.Words[1].EndMS != 44_500 {
		t.Fatalf("Words = %+v, want b repaired to at most %d ms before its end", result.Words, maxRepairedWordMS)
	}
	if len(result.Segments) != 2 || result.Segments[0].EndMS != 400 || result.Segments[1].StartMS != 44_500-maxRepairedWordMS {
		t.Fatalf("Segments = %+v, want the 0.4 s .. 43 s hole kept between two segments", result.Segments)
	}
}

// A dropped head stays visible too: an inverted FIRST word far into the
// audio is not pulled back to zero.
func TestBatchInvertedWordRepairDoesNotHideADroppedHead(t *testing.T) {
	t.Parallel()
	const response = `{"id":"i7","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"b c","annotations":[
		{"type":"word_info","text":"b","start_offset":"50s","end_offset":"30s"},
		{"type":"word_info","text":"c","start_offset":"30s","end_offset":"30.500s"}
	]}]}]}`
	server, _ := newFakeInteractions(t, http.StatusOK, response)
	request := batchRequest(server.URL, []byte("wav"))
	request.Options.STT = &protocol.SttOptions{WordTimestamps: boolPointer(true)}

	result, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	if len(result.Words) != 2 || result.Words[0].StartMS != 30_000-maxRepairedWordMS {
		t.Fatalf("Words = %+v, want the first word to start %d ms before its end, not at zero", result.Words, maxRepairedWordMS)
	}
}

func TestBatchReportsTheInteractionUsageAsBilling(t *testing.T) {
	t.Parallel()
	server, _ := newFakeInteractions(t, http.StatusOK, `{"id":"interactions/abc","status":"completed","usage":{"total_input_tokens":199,"input_tokens_by_modality":[{"modality":"text","tokens":1},{"modality":"audio","tokens":198}],"total_output_tokens":29,"total_thought_tokens":0},"steps":[{"type":"model_output","content":[{"type":"text","text":"hello"}]}]}`)
	result, err := newBatchAdapter(t, server).Transcribe(context.Background(), batchRequest(server.URL, []byte("RIFFwav-bytes")))
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	if result.Billing == nil || !result.Billing.Complete || len(result.Billing.Operations) != 1 {
		t.Fatalf("Billing = %+v", result.Billing)
	}
	op := result.Billing.Operations[0]
	if op.Model != BatchModel || op.Mode != "batch" || op.Quantities["input_audio_tokens"] != 198_000 || op.Quantities["output_tokens"] != 29_000 {
		t.Fatalf("operation = %+v", op)
	}

	// A response with no usage block still transcribes, but its billing is
	// incomplete: settlement must not price a count Google never reported.
	bare, _ := newFakeInteractions(t, http.StatusOK, `{"id":"interactions/abc","steps":[{"type":"model_output","content":[{"type":"text","text":"hello"}]}]}`)
	result, err = newBatchAdapter(t, bare).Transcribe(context.Background(), batchRequest(bare.URL, []byte("RIFFwav-bytes")))
	if err != nil || result.Billing == nil || result.Billing.Complete {
		t.Fatalf("bare response: err=%v billing=%+v", err, result.Billing)
	}
}

// gemini-transcribe-1 is the stable successor to gemini-3.5-transcribe on the
// same Interactions request. The REST response names the served model and
// carries the transcript only in steps[].content[].text (no output_text).
func TestBatchServesGeminiTranscribe1(t *testing.T) {
	t.Parallel()
	server, captured := newFakeInteractions(t, http.StatusOK, `{"id":"interactions/t1","status":"completed","model":"gemini-transcribe-1","object":"interaction","usage":{"total_input_tokens":199,"input_tokens_by_modality":[{"modality":"text","tokens":1},{"modality":"audio","tokens":198}],"total_output_tokens":29,"total_thought_tokens":0},"steps":[{"type":"user_input","content":[{"type":"audio"}]},{"type":"model_output","content":[{"type":"text","text":"the whole transcript"}]}]}`)
	request := batchRequest(server.URL, []byte("RIFFwav-bytes"))
	request.Plan.Route.Model = BatchModelTranscribe1

	result, err := newBatchAdapter(t, server).Transcribe(context.Background(), request)
	if err != nil {
		t.Fatalf("Transcribe: %v", err)
	}
	if captured.body["model"] != "gemini-transcribe-1" {
		t.Fatalf("model = %v", captured.body["model"])
	}
	if result.Text != "the whole transcript" {
		t.Fatalf("Text = %q", result.Text)
	}
	if result.Billing == nil || !result.Billing.Complete || len(result.Billing.Operations) != 1 {
		t.Fatalf("Billing = %+v", result.Billing)
	}
	// The observation names the new model, so the relay prices it on the
	// gemini-transcribe-1 schedule rather than the 3.5 one.
	op := result.Billing.Operations[0]
	if op.Model != BatchModelTranscribe1 || op.Mode != "batch" || op.Quantities["input_audio_tokens"] != 198_000 || op.Quantities["output_tokens"] != 29_000 {
		t.Fatalf("operation = %+v", op)
	}
}

func TestBatchRefusesTranscribeLive1(t *testing.T) {
	t.Parallel()
	server, _ := newFakeInteractions(t, http.StatusOK, `{"id":"i1","output_text":"x"}`)
	request := batchRequest(server.URL, []byte("wav"))
	request.Plan.Route.Model = "gemini-transcribe-live-1"
	if _, err := newBatchAdapter(t, server).Transcribe(context.Background(), request); err == nil {
		t.Fatal("accepted the live-only gemini-transcribe-live-1 on the interactions endpoint")
	}
}
