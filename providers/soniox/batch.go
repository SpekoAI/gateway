package soniox

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/SpekoAI/gateway/internal/batchhttp"
	"github.com/SpekoAI/gateway/internal/upstream"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

const (
	// BatchAdapterID identifies the async transcription implementation.
	BatchAdapterID = "soniox.stt.batch.v1"
	// BatchEndpoint creates an async transcription; the files, status and
	// transcript resources hang off the same origin.
	BatchEndpoint = "https://api.soniox.com/v1/transcriptions"
	// BatchModel is the async counterpart of stt-rt-v6: the same v6
	// generation exposed through the file API. Soniox removes stt-async-v5 on
	// 2026-12-15 and routes it to stt-async-v6.
	BatchModel = "stt-async-v6"
	// BatchMaxDurationSeconds is the documented hard per-file cap (300 min).
	BatchMaxDurationSeconds int64 = 300 * 60

	batchAPIHost     = "api.soniox.com"
	batchFilesPath   = "/v1/files"
	batchExtensionID = "soniox.com/v1/transcriptions"
	defaultBatchPoll = 2 * time.Second
	// batchTokenGapMS splits segments on a pause longer than this between
	// tokens of one speaker.
	batchTokenGapMS = 800
)

// BatchConfig controls local transport limits for the async adapter.
type BatchConfig struct {
	AdapterID             string
	HTTPClient            *http.Client
	MaxResponseBytes      int64
	PollInterval          time.Duration
	AllowedEndpointHosts  []string
	AllowInsecureEndpoint bool
}

// BatchAdapter implements runtime.BatchTranscriber over Soniox's async API:
// upload the file, create a transcription against it, poll, fetch the
// transcript, then delete both resources — Soniox caps stored transcriptions
// per account, so leaving them behind eventually refuses new jobs.
type BatchAdapter struct {
	id               string
	httpClient       *http.Client
	maxResponseBytes int64
	pollInterval     time.Duration
	endpointPolicy   upstream.HTTPPolicy
}

// NewBatch creates the async adapter.
func NewBatch(config BatchConfig) (*BatchAdapter, error) {
	if config.AdapterID == "" {
		config.AdapterID = BatchAdapterID
	}
	if config.MaxResponseBytes == 0 {
		config.MaxResponseBytes = batchhttp.DefaultMaxResponseBytes
	}
	if config.PollInterval == 0 {
		config.PollInterval = defaultBatchPoll
	}
	if config.MaxResponseBytes < 1 || config.PollInterval < 0 {
		return nil, errors.New("soniox batch limits must be positive")
	}
	policy, err := upstream.NewHTTPPolicy(batchAPIHost, config.AllowedEndpointHosts, config.AllowInsecureEndpoint)
	if err != nil {
		return nil, err
	}
	return &BatchAdapter{id: config.AdapterID, httpClient: config.HTTPClient, maxResponseBytes: config.MaxResponseBytes, pollInterval: config.PollInterval, endpointPolicy: policy}, nil
}

func (a *BatchAdapter) ID() string { return a.id }

// Transcribe runs upload → create → poll → fetch → delete.
func (a *BatchAdapter) Transcribe(ctx context.Context, request runtimepkg.BatchTranscribeRequest) (*runtimepkg.BatchTranscription, error) {
	if request.Plan.Route.Provider != "soniox" {
		return nil, fmt.Errorf("soniox batch adapter cannot serve provider %q", request.Plan.Route.Provider)
	}
	model := strings.TrimSpace(request.Plan.Route.Model)
	if model == "" || strings.Contains(model, "-rt-") {
		return nil, fmt.Errorf("soniox batch adapter requires an async model, got %q", model)
	}
	credential, err := batchhttp.Credential(request.Plan)
	if err != nil {
		return nil, err
	}
	createURL, err := a.endpointPolicy.Parse(request.Plan.Route.Endpoint)
	if err != nil {
		return nil, err
	}
	authorize := func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer "+credential)
		r.Header.Set("Accept", "application/json")
	}
	exchange := func(r *http.Request) (*batchhttp.Response, error) {
		authorize(r)
		response, err := batchhttp.Do(a.httpClient, r, a.maxResponseBytes)
		if err != nil {
			return nil, err
		}
		if response.Status < 200 || response.Status >= 300 {
			failure := batchhttp.StatusError(batchExtensionID, response.Status, response.Body)
			failure.ProviderCode = batchErrorType(response.Body)
			return nil, failure
		}
		return response, nil
	}

	// Step 1: upload the container.
	filesURL := *createURL
	filesURL.Path = batchFilesPath
	body, contentType := batchhttp.Multipart(nil, "file", "audio.wav", "audio/wav", request.Audio)
	upload, err := http.NewRequestWithContext(ctx, http.MethodPost, filesURL.String(), body)
	if err != nil {
		body.Close()
		return nil, err
	}
	upload.Header.Set("Content-Type", contentType)
	uploaded, err := exchange(upload)
	if err != nil {
		return nil, err
	}
	var file struct {
		ID string `json:"id"`
	}
	if err := batchhttp.DecodeJSON(uploaded.Body, &file); err != nil {
		return nil, err
	}
	if strings.TrimSpace(file.ID) == "" {
		return nil, batchhttp.Malformed(errors.New("soniox upload returned no file id"))
	}
	fileURL := filesURL
	fileURL.Path = batchFilesPath + "/" + url.PathEscape(file.ID)
	defer a.deleteQuietly(ctx, fileURL.String(), authorize)

	// Step 2: create the transcription.
	creation := map[string]any{
		"file_id":                    file.ID,
		"model":                      model,
		"enable_speaker_diarization": request.Options.STT.Diarize(),
	}
	// The realtime socket's mapping, aliases included: Soniox lists Tagalog
	// as tl and Norwegian as no, never the platform's fil or nb.
	if hints := sttLanguageHints(request.Options.Language); len(hints) > 0 {
		creation["language_hints"] = hints
	} else {
		creation["enable_language_identification"] = true
	}
	if keywords := request.Options.STT.GetKeywords(); len(keywords) > 0 {
		creation["context"] = map[string]any{"terms": keywords}
	}
	// The async API takes the realtime socket's translation block verbatim.
	translating := false
	if translation := sttTranslationFor(request.Options.STT.TranslationTarget()); translation != nil {
		creation["translation"] = translation
		translating = true
	}
	// Batch is relay-only; use the same vendor length guard as realtime.
	if reference := reservationReferenceID(request.Plan.Reservation.ID); reference != "" {
		creation["client_reference_id"] = reference
	}
	for _, key := range request.Options.STT.ProviderKeys("soniox") {
		creation[key] = request.Options.STT.Provider("soniox")[key]
	}
	encoded, err := json.Marshal(creation)
	if err != nil {
		return nil, err
	}
	create, err := http.NewRequestWithContext(ctx, http.MethodPost, createURL.String(), bytes.NewReader(encoded))
	if err != nil {
		return nil, err
	}
	create.Header.Set("Content-Type", "application/json")
	created, err := exchange(create)
	if err != nil {
		return nil, err
	}
	var job batchJob
	if err := batchhttp.DecodeJSON(created.Body, &job); err != nil {
		return nil, err
	}
	if strings.TrimSpace(job.ID) == "" {
		return nil, batchhttp.Malformed(errors.New("soniox create returned no transcription id"))
	}
	statusURL := *createURL
	statusURL.Path = strings.TrimRight(createURL.Path, "/") + "/" + url.PathEscape(job.ID)
	defer a.deleteQuietly(ctx, statusURL.String(), authorize)

	// Step 3: poll.
	var final batchJob
	var finalBody []byte
	err = batchhttp.Poll(ctx, a.pollInterval, func(ctx context.Context) (bool, error) {
		poll, err := http.NewRequestWithContext(ctx, http.MethodGet, statusURL.String(), nil)
		if err != nil {
			return false, err
		}
		polled, err := exchange(poll)
		if err != nil {
			return false, err
		}
		var current batchJob
		if err := batchhttp.DecodeJSON(polled.Body, &current); err != nil {
			return false, err
		}
		switch current.Status {
		case "completed":
			final, finalBody = current, polled.Body
			return true, nil
		case "error":
			failure := batchhttp.Failed(batchExtensionID, current.ErrorMessage)
			failure.ProviderCode = current.ErrorType
			return false, failure
		case "queued", "processing", "":
			return false, nil
		default:
			return false, batchhttp.Malformed(fmt.Errorf("soniox transcription status %q", current.Status))
		}
	})
	if err != nil {
		// Soniox accepted the job, so it may have started on the audio, but
		// it stated no duration. Report the job as an incomplete operation:
		// that tells a dispatched request whose cost is unknown apart from
		// one that never ran.
		return &runtimepkg.BatchTranscription{Billing: batchObservation(model, job.ID, nil), ProviderRequestID: job.ID}, err
	}

	// Soniox has finished the job, so it has metered the audio: from here on
	// every return carries the job's billing report, a failed transcript
	// fetch included.
	billing := batchObservation(model, job.ID, finalBody)
	failed := func(err error) (*runtimepkg.BatchTranscription, error) {
		return &runtimepkg.BatchTranscription{Billing: billing, ProviderRequestID: job.ID}, err
	}

	// Step 4: fetch the transcript.
	transcriptURL := statusURL
	transcriptURL.Path += "/transcript"
	fetch, err := http.NewRequestWithContext(ctx, http.MethodGet, transcriptURL.String(), nil)
	if err != nil {
		return failed(err)
	}
	fetched, err := exchange(fetch)
	if err != nil {
		return failed(err)
	}
	var transcript struct {
		Text   string `json:"text"`
		Tokens []struct {
			Text     string  `json:"text"`
			StartMS  int64   `json:"start_ms"`
			EndMS    int64   `json:"end_ms"`
			Speaker  *string `json:"speaker"`
			Language string  `json:"language"`
			// TranslationStatus is "translation" on a translated token,
			// which carries no timestamps.
			TranslationStatus string `json:"translation_status"`
		} `json:"tokens"`
	}
	if err := batchhttp.DecodeJSON(fetched.Body, &transcript); err != nil {
		return failed(err)
	}
	result := &runtimepkg.BatchTranscription{
		Billing:           billing,
		Text:              strings.TrimSpace(transcript.Text),
		DurationMS:        final.AudioDurationMS,
		ProviderRequestID: job.ID,
		Extensions:        batchhttp.RawExtension(batchExtensionID, fetched.Body),
	}
	// Soniox tokens are sub-word pieces that carry their own leading spaces,
	// so segments are built by concatenation rather than space-joining.
	var current *runtimepkg.BatchSegment
	var buffer strings.Builder
	var original, translated strings.Builder
	flush := func() {
		if current != nil {
			current.Text = strings.TrimSpace(buffer.String())
			if current.Text != "" {
				result.Segments = append(result.Segments, *current)
			}
		}
		current = nil
		buffer.Reset()
	}
	for _, token := range transcript.Tokens {
		if token.TranslationStatus == sttTranslationStatusTranslation {
			// Never a segment: no timings, and not what was said.
			translated.WriteString(token.Text)
			continue
		}
		original.WriteString(token.Text)
		if strings.TrimSpace(token.Text) == "" && current == nil {
			continue
		}
		speaker := ""
		if token.Speaker != nil {
			speaker = *token.Speaker
		}
		if result.Language == "" && token.Language != "" {
			result.Language = token.Language
		}
		if current != nil && (speaker != current.Speaker || token.StartMS-current.EndMS > batchTokenGapMS) {
			flush()
		}
		if current == nil {
			current = &runtimepkg.BatchSegment{StartMS: token.StartMS, EndMS: token.EndMS, Speaker: speaker}
		}
		if token.EndMS > current.EndMS {
			current.EndMS = token.EndMS
		}
		buffer.WriteString(token.Text)
	}
	flush()
	if translating {
		// The transcript's top-level text is not documented as original-only
		// on a translated job, so it is rebuilt from the original tokens:
		// translated words must never reach Text.
		result.Text = strings.TrimSpace(original.String())
		result.Translation = strings.TrimSpace(translated.String())
	}
	if result.Text == "" {
		result.Text = batchhttp.JoinSegments(result.Segments)
	}
	return result, nil
}

type batchJob struct {
	ID              string `json:"id"`
	Status          string `json:"status"`
	ErrorType       string `json:"error_type"`
	ErrorMessage    string `json:"error_message"`
	AudioDurationMS int64  `json:"audio_duration_ms"`
}

// batchErrorType is the error_type of a REST error body
// ({"status_code":400,"error_type":"invalid_request","message":...}), the
// stable code Soniox names on every surface. SafeProviderCode does not read
// it from the kept body, so the adapter names it.
func batchErrorType(body []byte) string {
	var envelope struct {
		ErrorType string `json:"error_type"`
	}
	_ = json.Unmarshal(body, &envelope)
	return envelope.ErrorType
}

// deleteQuietly releases a stored file or transcription. Cleanup failures are
// swallowed: the transcript is already in hand and Soniox expires stored
// resources on its own schedule; a cleanup error must never fail the job.
func (a *BatchAdapter) deleteQuietly(ctx context.Context, target string, authorize func(*http.Request)) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(cleanup, http.MethodDelete, target, nil)
	if err != nil {
		return
	}
	authorize(request)
	// Through batchhttp.Do, never the raw client: the bearer is on this
	// request too, and only Do refuses the redirect that would replay it.
	_, _ = batchhttp.Do(a.httpClient, request, 1<<10)
}
