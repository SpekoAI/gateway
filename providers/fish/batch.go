package fish

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/SpekoAI/gateway/internal/batchhttp"
	"github.com/SpekoAI/gateway/internal/upstream"
	"github.com/SpekoAI/gateway/metering"
	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

const (
	// BatchAdapterID identifies the Fish Audio file-transcription implementation.
	BatchAdapterID = "fish.stt.batch.v1"
	// BatchEndpoint is Fish's synchronous ASR endpoint. All file models share it;
	// the model travels in the `model` HTTP header, never in the body.
	BatchEndpoint = "https://api.fish.audio/v1/asr"
	// BatchModel is the multi-speaker model: inline <|speaker:N|> markers and
	// emotion/vocal-event cues ([laughter]) in the text.
	BatchModel = "transcribe-1-pro"
	// BatchModelStandard is the general model Fish serves when the header is
	// omitted.
	BatchModelStandard = "transcribe-1"
	// BatchModelPro2 is the file model replacing transcribe-1 from 2027-01-01.
	BatchModelPro2 = "transcribe-2-pro"
	// BatchMaxDurationSeconds is deliberately below what Fish accepts. The
	// service refuses more than 600 s (400 APEX_ASR_MAX_AUDIO_SECONDS), but
	// measured on 2026-09-28 it silently returns no segments from roughly
	// 290 s, and transcribe-1-pro truncates its text at 5040 characters. With
	// no segments the relay cannot detect a truncated transcript. 180 s keeps
	// every request where alignment comes back and leaves Pro's text cap at
	// 28 characters per second, well above even dense speech (~18/s); the
	// jobs path chunks longer audio.
	BatchMaxDurationSeconds int64 = 180
	// batchPath is the one path this adapter posts to; a route naming any
	// other path on an approved host is a mis-route, refused before upload.
	batchPath = "/v1/asr"
	// BatchMaxAudioBytes is the measured body ceiling (a 44 MiB upload passed,
	// 52 MiB answered 413) less room for the multipart envelope.
	BatchMaxAudioBytes int64 = (44 << 20) - (16 << 10)

	batchExtensionID = "fish.audio/v1/asr"
	// proTextCapRunes is where transcribe-1-pro cut every long transcript
	// measured, mid-marker included, while still answering 200.
	proTextCapRunes = 5040
)

var batchModels = map[string]struct{}{BatchModel: {}, BatchModelStandard: {}, BatchModelPro2: {}}

var (
	speakerMarker = regexp.MustCompile(`<\|speaker:(\d+)\|>`)
	// cue matches the bracketed emotion and vocal-event annotations Pro keeps
	// in the text. They are transcript content, but Fish excludes them from
	// timestamp alignment, so alignment must too.
	cue = regexp.MustCompile(`\[[^\[\]]*\]`)
)

// BatchConfig controls local transport limits for the ASR adapter.
type BatchConfig struct {
	AdapterID             string
	HTTPClient            *http.Client
	MaxResponseBytes      int64
	AllowedEndpointHosts  []string
	AllowInsecureEndpoint bool
}

// BatchAdapter implements runtime.BatchTranscriber over POST /v1/asr: one
// multipart request, one JSON response.
type BatchAdapter struct {
	id               string
	httpClient       *http.Client
	maxResponseBytes int64
	endpointPolicy   upstream.HTTPPolicy
}

// NewBatch creates the Fish Audio ASR adapter.
func NewBatch(config BatchConfig) (*BatchAdapter, error) {
	if config.AdapterID == "" {
		config.AdapterID = BatchAdapterID
	}
	if config.MaxResponseBytes == 0 {
		config.MaxResponseBytes = batchhttp.DefaultMaxResponseBytes
	}
	if config.MaxResponseBytes < 1 {
		return nil, errors.New("fish batch maximum response bytes must be positive")
	}
	policy, err := upstream.NewHTTPPolicy(officialAPIHost, config.AllowedEndpointHosts, config.AllowInsecureEndpoint)
	if err != nil {
		return nil, err
	}
	return &BatchAdapter{id: config.AdapterID, httpClient: config.HTTPClient, maxResponseBytes: config.MaxResponseBytes, endpointPolicy: policy}, nil
}

func (a *BatchAdapter) ID() string { return a.id }

// Transcribe POSTs the WAV as the multipart `audio` part with timestamps on.
// Timestamps are always requested because the segments are the only evidence
// the relay has that the transcript covers the whole upload.
func (a *BatchAdapter) Transcribe(ctx context.Context, request runtimepkg.BatchTranscribeRequest) (*runtimepkg.BatchTranscription, error) {
	if request.Plan.Route.Provider != "fish" {
		return nil, fmt.Errorf("fish batch adapter cannot serve provider %q", request.Plan.Route.Provider)
	}
	// An unknown `model` header is not rejected: Fish silently runs
	// the default and bills it. Send only known file models. The planner
	// resolves dated retirements before admission, so the signed plan, vendor
	// request and billing observation all name the same model.
	model := strings.TrimSpace(request.Plan.Route.Model)
	if _, ok := batchModels[model]; !ok {
		return nil, fmt.Errorf("fish batch adapter requires %s, %s or %s, got %q", BatchModelStandard, BatchModel, BatchModelPro2, model)
	}
	if request.AudioBytes > BatchMaxAudioBytes {
		return nil, &runtimepkg.ProviderError{Code: batchhttp.CodeInputTooLarge, Message: "the upload exceeds Fish Audio's ASR body limit"}
	}
	// The relay applies the same bound from the catalog; a direct caller gets
	// it here, before Fish processes (and bills) audio whose result would be
	// refused as unverifiable.
	if seconds := pcmSeconds(request.Media, request.AudioBytes); seconds > float64(BatchMaxDurationSeconds) {
		return nil, &runtimepkg.ProviderError{Code: batchhttp.CodeInputTooLarge, Message: fmt.Sprintf("the recording is %.0f s; Fish ASR accepts %d s per request", seconds, BatchMaxDurationSeconds), Hint: "Split the recording or submit it as a transcription job."}
	}
	if err := checkOptions(model, request.Options); err != nil {
		return nil, err
	}
	credential, err := batchhttp.Credential(request.Plan)
	if err != nil {
		return nil, err
	}
	endpoint, err := a.endpointPolicy.Parse(request.Plan.Route.Endpoint)
	if err != nil {
		return nil, err
	}
	if endpoint.Path != batchPath {
		return nil, fmt.Errorf("fish batch adapter posts only to %s, got %q", batchPath, endpoint.Path)
	}
	fields := []batchhttp.MultipartField{{Name: "ignore_timestamps", Value: "false"}}
	// The language is a hint: detection still runs and an unknown code is
	// ignored rather than refused.
	if language := baseLanguage(request.Options.Language); language != "" {
		fields = append(fields, batchhttp.MultipartField{Name: "language", Value: language})
	}
	body, contentType := batchhttp.Multipart(fields, "audio", "audio.wav", "audio/wav", request.Audio)
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), body)
	if err != nil {
		body.Close()
		return nil, err
	}
	httpRequest.Header.Set("Content-Type", contentType)
	httpRequest.Header.Set("Accept", "application/json")
	httpRequest.Header.Set("Authorization", "Bearer "+credential)
	httpRequest.Header.Set("model", model)

	response, err := batchhttp.Do(a.httpClient, httpRequest, a.maxResponseBytes)
	if err != nil {
		return nil, err
	}
	if response.Status < 200 || response.Status >= 300 {
		return nil, batchhttp.StatusError(batchExtensionID, response.Status, response.Body)
	}
	var payload struct {
		Text         string  `json:"text"`
		Duration     float64 `json:"duration"`
		LanguageCode string  `json:"language_code"`
		Segments     []struct {
			Text  string  `json:"text"`
			Start float64 `json:"start"`
			End   float64 `json:"end"`
		} `json:"segments"`
	}
	if err := batchhttp.DecodeJSON(response.Body, &payload); err != nil {
		return nil, err
	}
	// A success body with no text, no segments and no duration is a shape this
	// adapter does not understand, not silence: Fish reports the duration it
	// processed even for a silent clip.
	if payload.Duration <= 0 && strings.TrimSpace(payload.Text) == "" && len(payload.Segments) == 0 {
		return nil, batchhttp.Malformed(errors.New("fish transcription carries neither duration, text nor segments"))
	}
	turns := parseTurns(payload.Text)
	text := joinTurns(turns)
	// Fish's segments are single words, except in scripts with combining marks,
	// where it drops the marks and splits the word at each one. They carry no
	// speaker; the speaker is recovered from the marker turns in text.
	words := make([]batchhttp.Word, 0, len(payload.Segments))
	for _, segment := range payload.Segments {
		if strings.TrimSpace(segment.Text) == "" {
			continue
		}
		words = append(words, batchhttp.Word{Text: strings.TrimSpace(segment.Text), StartMS: batchhttp.SecondsToMS(segment.Start), EndMS: batchhttp.SecondsToMS(segment.End)})
	}
	if text != "" && len(words) == 0 {
		// Text with no alignment cannot be checked against the audio it
		// claims to cover, and a truncated transcript looks exactly like this.
		return nil, batchhttp.Malformed(errors.New("fish transcript carries no timestamped segments"))
	}
	if model == BatchModel && utf8.RuneCountInString(payload.Text) >= proTextCapRunes {
		return nil, batchhttp.Malformed(fmt.Errorf("fish transcript reached the %d-character cap and is truncated", proTextCapRunes))
	}
	words = mergeMarkedWords(turns, words)
	diarize := request.Options.STT.Diarize()
	segments, aligned := alignedSegments(turns, words, diarize)
	if !aligned {
		segments = batchhttp.GroupWords(words, 0)
	}
	requestID := response.Header.Get("x-fish-trace-id")
	observation := metering.Duration("request", model, "batch", response.Body, 1000, "duration")
	observation.ProviderRequestID = requestID
	result := &runtimepkg.BatchTranscription{
		Billing:           metering.Report(observation),
		Text:              text,
		Segments:          segments,
		Language:          payload.LanguageCode,
		DurationMS:        batchhttp.SecondsToMS(payload.Duration),
		ProviderRequestID: requestID,
		Extensions:        batchhttp.RawExtension(batchExtensionID, response.Body),
	}
	if request.Options.STT.WantsWordTimestamps() {
		for _, word := range words {
			result.Words = append(result.Words, runtimepkg.BatchWord{Text: word.Text, StartMS: word.StartMS, EndMS: word.EndMS, Speaker: word.Speaker})
		}
	}
	return result, nil
}

// turn is one speaker's stretch of the transcript. Speaker is empty for
// transcribe-1, which emits no markers.
type turn struct {
	speaker string
	text    string
}

func parseTurns(raw string) []turn {
	var turns []turn
	add := func(speaker, text string) {
		if text = strings.Join(strings.Fields(text), " "); text != "" {
			turns = append(turns, turn{speaker: speaker, text: text})
		}
	}
	speaker, last := "", 0
	for _, match := range speakerMarker.FindAllStringSubmatchIndex(raw, -1) {
		add(speaker, raw[last:match[0]])
		speaker, last = raw[match[2]:match[3]], match[1]
	}
	add(speaker, raw[last:])
	return turns
}

func joinTurns(turns []turn) string {
	parts := make([]string, len(turns))
	for i, t := range turns {
		parts[i] = t.text
	}
	return strings.Join(parts, " ")
}

// position is a byte offset into one turn's text.
type position struct{ turn, offset int }

// span locates one Fish word in the turns: where its first and last letters or
// digits start. A word with neither is not placed.
type span struct {
	first, last position
	placed      bool
}

// alignWords walks Fish's word list through the turn texts, matching letters
// and digits only (punctuation, combining marks and cues are not aligned). It
// reports false when a word is not what the text holds at that point.
func alignWords(turns []turn, words []batchhttp.Word) ([]span, bool) {
	var stream []rune
	var at []position
	for index, t := range turns {
		masked := cue.ReplaceAllStringFunc(t.text, func(s string) string { return strings.Repeat(" ", len(s)) })
		for offset, r := range masked {
			if unicode.IsLetter(r) || unicode.IsDigit(r) {
				stream = append(stream, unicode.ToLower(r))
				at = append(at, position{index, offset})
			}
		}
	}
	spans := make([]span, len(words))
	cursor := 0
	for index, word := range words {
		first := cursor
		for _, r := range strings.ToLower(word.Text) {
			if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
				continue
			}
			if cursor >= len(stream) || stream[cursor] != r {
				return nil, false
			}
			cursor++
		}
		if cursor > first {
			spans[index] = span{first: at[first], last: at[cursor-1], placed: true}
		}
	}
	return spans, true
}

// markedScripts write combining marks inside words and spaces between them, so
// the text shows both what Fish dropped and where the word ends. Every other
// script keeps Fish's own word list: Latin words already arrive whole, and
// Japanese, Chinese or Thai text has no spaces to merge up to.
var markedScripts = []*unicode.RangeTable{
	unicode.Devanagari, unicode.Bengali, unicode.Gurmukhi, unicode.Gujarati, unicode.Oriya,
	unicode.Tamil, unicode.Telugu, unicode.Kannada, unicode.Malayalam, unicode.Sinhala,
	unicode.Arabic, unicode.Hebrew, unicode.Thaana,
}

// mergeMarkedWords restores words in scripts with combining marks. Fish
// returns the Hindi word "तुम" as "त" and "म", without the vowel sign between
// them. Fragments separated in the text by nothing but marks become one word, spelled
// as the text spells it (marks kept, surrounding punctuation left out, as for
// every other word) and timed from the first fragment to the last. Words with
// no such mark are returned untouched, as is the whole list when it does not
// align with the text.
func mergeMarkedWords(turns []turn, words []batchhttp.Word) []batchhttp.Word {
	spans, ok := alignWords(turns, words)
	if !ok {
		return words
	}
	// A fragment that runs across a turn or a cue cannot be respelled from the
	// text without taking the marker or the cue into the word.
	contiguous := func(s span) bool {
		return s.placed && s.first.turn == s.last.turn && !cue.MatchString(turns[s.first.turn].text[s.first.offset:s.last.offset])
	}
	merged := make([]batchhttp.Word, 0, len(words))
	for i := 0; i < len(words); {
		from, last := spans[i].first, spans[i].last
		if !contiguous(spans[i]) {
			merged = append(merged, words[i])
			i++
			continue
		}
		text := turns[from.turn].text
		end, next := marksEnd(text, last.offset)
		j := i + 1
		for j < len(words) && contiguous(spans[j]) && spans[j].first == (position{from.turn, next}) &&
			inMarkedScript(words[j-1].Text) && inMarkedScript(words[j].Text) {
			last = spans[j].last
			end, next = marksEnd(text, last.offset)
			j++
		}
		if spelled := text[from.offset:end]; hasScriptMark(spelled) {
			merged = append(merged, batchhttp.Word{Text: spelled, StartMS: words[i].StartMS, EndMS: words[j-1].EndMS})
		} else {
			merged = append(merged, words[i:j]...)
		}
		i = j
	}
	return merged
}

// marksEnd skips the letter at offset and the combining marks after it. end is
// just past the last mark; next is also past any zero-width joiners, which
// belong to the word only when more of it follows.
func marksEnd(text string, offset int) (end, next int) {
	_, size := utf8.DecodeRuneInString(text[offset:])
	end = offset + size
	next = end
	for next < len(text) {
		r, size := utf8.DecodeRuneInString(text[next:])
		switch {
		case unicode.IsMark(r):
			next += size
			end = next
		case r == '\u200c' || r == '\u200d':
			next += size
		default:
			return end, next
		}
	}
	return end, next
}

// inMarkedScript reports that every letter of a fragment is in a marked script.
// Digits belong to none and do not count against it.
func inMarkedScript(fragment string) bool {
	for _, r := range fragment {
		if unicode.IsLetter(r) && !unicode.In(r, markedScripts...) {
			return false
		}
	}
	return true
}

// hasScriptMark reports a combining mark on a letter of a marked script.
func hasScriptMark(text string) bool {
	base := false
	for _, r := range text {
		switch {
		case unicode.IsMark(r):
			if base {
				return true
			}
		case r != '\u200c' && r != '\u200d':
			base = unicode.IsLetter(r) && unicode.In(r, markedScripts...)
		}
	}
	return false
}

// alignedSegments places Fish's words in the turn texts and emits the turns in
// order. A timed turn is cut at every pause longer than 800 ms;
// each piece carries the turn's own span of text, so punctuation and cues
// survive, and the last piece runs to the end of the turn so untimed trailing
// text is kept. A turn with no timed words at all (a lone cue such as
// "[laughter]") becomes a zero-length segment where the previous speech
// ended, so neither its text nor its speaker disappears. A word the text does
// not contain where alignment expects it means the two disagree, and the
// caller falls back to plain word grouping without speakers rather than
// attributing speech to the wrong one. When diarize is set, the speaker is
// written onto each aligned word in place.
func alignedSegments(turns []turn, words []batchhttp.Word, diarize bool) ([]runtimepkg.BatchSegment, bool) {
	spans, ok := alignWords(turns, words)
	if !ok {
		return nil, false
	}
	type placed struct {
		word   *batchhttp.Word
		offset int
	}
	byTurn := make([][]placed, len(turns))
	for index, s := range spans {
		if s.placed {
			byTurn[s.first.turn] = append(byTurn[s.first.turn], placed{word: &words[index], offset: s.first.offset})
		}
	}
	var segments []runtimepkg.BatchSegment
	var lastEnd int64
	for index, t := range turns {
		speaker := ""
		if diarize {
			speaker = t.speaker
		}
		timed := byTurn[index]
		if len(timed) == 0 {
			segments = append(segments, runtimepkg.BatchSegment{Text: t.text, StartMS: lastEnd, EndMS: lastEnd, Speaker: speaker})
			continue
		}
		begin := 0
		for i := 1; i <= len(timed); i++ {
			if i < len(timed) && timed[i].word.StartMS-timed[i-1].word.EndMS <= 800 {
				continue
			}
			from, to := timed[begin].offset, len(t.text)
			if begin == 0 {
				from = 0 // a turn's leading cue belongs to its first segment
			}
			if i < len(timed) {
				to = timed[i].offset
			}
			segments = append(segments, runtimepkg.BatchSegment{Text: strings.TrimSpace(t.text[from:to]), StartMS: timed[begin].word.StartMS, EndMS: timed[i-1].word.EndMS, Speaker: speaker})
			lastEnd = timed[i-1].word.EndMS
			begin = i
		}
		if diarize {
			for _, p := range timed {
				p.word.Speaker = t.speaker
			}
		}
	}
	return segments, true
}

// checkOptions refuses asks Fish cannot honour, so a caller never gets a
// successful transcript without the behaviour it requested. Fish takes only a
// language hint; transcribe-1 does not label speakers.
func checkOptions(model string, options protocol.RequestOptions) error {
	stt := options.STT
	switch {
	case stt.Diarize() && model == BatchModelStandard:
		return &runtimepkg.ProviderError{Code: batchhttp.CodeInvalidRequest, Message: "Fish transcribe-1 does not label speakers", Hint: "Use transcribe-2-pro or transcribe-1-pro, or drop the diarization option."}
	case len(stt.GetKeywords()) > 0:
		return &runtimepkg.ProviderError{Code: batchhttp.CodeInvalidRequest, Message: "Fish ASR takes no keyword list", Hint: "Drop the keywords option or choose a provider that supports vocabulary biasing."}
	case stt.ReduceNoise():
		return &runtimepkg.ProviderError{Code: batchhttp.CodeInvalidRequest, Message: "Fish ASR has no noise-reduction option", Hint: "Drop the noise-reduction option."}
	case stt.TranslationTarget() != "":
		return &runtimepkg.ProviderError{Code: batchhttp.CodeInvalidRequest, Message: "Fish ASR does not translate", Hint: "Drop the translation option or choose a provider that translates."}
	case len(stt.ProviderKeys("fish")) > 0:
		return &runtimepkg.ProviderError{Code: batchhttp.CodeInvalidRequest, Message: "Fish ASR takes no provider-specific settings"}
	}
	return nil
}

// wavHeaderAllowance is the most container overhead a WAV may carry before
// its samples. The canonical header is 44 bytes, but LIST/fact chunks add
// more, so the duration check counts audio only after this allowance: a valid
// chunk split at the limit is never refused for its header.
const wavHeaderAllowance = 16 << 10

// pcmSeconds is a lower bound on the recording's duration from its byte
// length, or zero when the format does not say.
func pcmSeconds(media protocol.MediaFormat, audioBytes int64) float64 {
	perSecond := int64(media.SampleRateHz) * int64(media.Channels) * 2
	if perSecond <= 0 || audioBytes <= wavHeaderAllowance {
		return 0
	}
	return float64(audioBytes-wavHeaderAllowance) / float64(perSecond)
}

func baseLanguage(language string) string {
	lowered := strings.ToLower(strings.TrimSpace(language))
	if index := strings.IndexAny(lowered, "-_"); index > 0 {
		return lowered[:index]
	}
	return lowered
}
