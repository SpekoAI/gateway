package relayapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Multipart part names for POST /v1/stt/transcriptions. The audio always
// travels as an uploaded part, never as a URL: the relay fetches nothing on
// a caller's behalf. The parts are hashed for idempotency in order — see
// idempotency.go.
const (
	TranscriptionRequestPart = "request"
	TranscriptionAudioPart   = "audio"
)

// TranscriptionRequest is the JSON metadata part of a batch transcription.
// The audio container itself (WAV/PCM headers at launch) declares the media
// format, so the metadata carries only routing and options.
type TranscriptionRequest struct {
	Routing  Routing     `json:"routing"`
	Language string      `json:"language,omitempty"`
	Options  *STTOptions `json:"options,omitempty"`
}

// Validate checks the metadata part. Callers normalize Routing with
// NormalizeDefault first — an omitted routing object defaults to
// {mode: auto, objective: balanced}.
func (r TranscriptionRequest) Validate() error {
	if err := r.Routing.Validate(); err != nil {
		return fmt.Errorf("routing: %w", err)
	}
	if err := r.Options.validate(true); err != nil {
		return fmt.Errorf("options: %w", err)
	}
	if r.Options.IdentifyLanguage() {
		return fmt.Errorf("options: language_identification is only supported on streaming STT")
	}
	return nil
}

// TranscriptSegment is one time-aligned span of the transcript.
type TranscriptSegment struct {
	Text    string `json:"text"`
	StartMS int64  `json:"start_ms"`
	EndMS   int64  `json:"end_ms"`
	// Speaker is the vendor's own label, carried verbatim.
	Speaker string `json:"speaker,omitempty"`
	// Language is the provider's BCP-47 spoken-language label, when requested and known.
	Language string `json:"language,omitempty"`
}

// Validate checks that the span is a non-negative, ordered range.
func (s TranscriptSegment) Validate() error {
	if s.StartMS < 0 || s.EndMS < s.StartMS {
		return fmt.Errorf("start_ms and end_ms must form a non-negative ordered range")
	}
	if s.Language != "" && !ValidSTTLanguageTag(s.Language) {
		return fmt.Errorf("language: must be a BCP-47 language tag")
	}
	return nil
}

// TranscriptDeltaSegment is a speaker or language run in a provisional
// transcript. It carries its span only when the provider measured both ends.
type TranscriptDeltaSegment struct {
	Text    string `json:"text"`
	StartMS *int64 `json:"start_ms,omitempty"`
	EndMS   *int64 `json:"end_ms,omitempty"`
	// Speaker is the vendor's own label, carried verbatim.
	Speaker string `json:"speaker,omitempty"`
	// Language is the provider's provisional BCP-47 label, when requested and known.
	Language string `json:"language,omitempty"`
}

// Validate checks that the span, when present, is whole, non-negative and
// ordered.
func (s TranscriptDeltaSegment) Validate() error {
	if (s.StartMS == nil) != (s.EndMS == nil) {
		return fmt.Errorf("start_ms and end_ms must both be present or both absent")
	}
	if s.StartMS != nil && (*s.StartMS < 0 || *s.EndMS < *s.StartMS) {
		return fmt.Errorf("start_ms and end_ms must form a non-negative ordered range")
	}
	if s.Language != "" && !ValidSTTLanguageTag(s.Language) {
		return fmt.Errorf("language: must be a BCP-47 language tag")
	}
	return nil
}

// TranscriptWord is one word of the transcript with its own timing. Present
// when a live provider reports both ends, or on batch when requested and
// supported. The vendor's own speaker label rides along with diarization.
type TranscriptWord struct {
	Text       string   `json:"text"`
	StartMS    int64    `json:"start_ms"`
	EndMS      int64    `json:"end_ms"`
	Speaker    string   `json:"speaker,omitempty"`
	Confidence *float64 `json:"confidence,omitempty"`
}

// Validate checks that the word is a non-negative, ordered range with text.
func (w TranscriptWord) Validate() error {
	if strings.TrimSpace(w.Text) == "" {
		return fmt.Errorf("text is required")
	}
	if w.StartMS < 0 || w.EndMS < w.StartMS {
		return fmt.Errorf("start_ms and end_ms must form a non-negative ordered range")
	}
	return validateSTTConfidence(w.Confidence)
}

// validateSTTConfidence permits missing evidence and preserves a measured zero.
func validateSTTConfidence(confidence *float64) error {
	if confidence != nil && !(*confidence >= 0 && *confidence <= 1) {
		return fmt.Errorf("confidence: must be a number between 0 and 1")
	}
	return nil
}

// TranscriptionResponse is the batch transcription result. Usage carries the
// billed duration; there is deliberately no STT usage header.
type TranscriptionResponse struct {
	Text       string              `json:"text"`
	Confidence *float64            `json:"confidence,omitempty"`
	Segments   []TranscriptSegment `json:"segments,omitempty"`
	// Words are per-word timings, present only when word_timestamps was asked
	// for. Omitted otherwise, so every existing response is byte-identical.
	Words []TranscriptWord `json:"words,omitempty"`
	// Translation is the transcript translated into
	// options.translation.target_language, present only when translation
	// was asked for. Text stays the ORIGINAL spoken words, so a caller that
	// never asks reads a byte-identical response. Translated words carry no
	// timings (the vendor generates them after the words they translate),
	// so there are no translated segments.
	Translation string `json:"translation,omitempty"`
	Route       Route  `json:"route"`
	Usage       Usage  `json:"usage"`
}

// Validate checks segments, words, route, and usage. Text may be empty:
// silent audio legitimately transcribes to nothing.
func (r TranscriptionResponse) Validate() error {
	if err := validateSTTConfidence(r.Confidence); err != nil {
		return err
	}
	for i, segment := range r.Segments {
		if err := segment.Validate(); err != nil {
			return fmt.Errorf("segments[%d]: %w", i, err)
		}
	}
	for i, word := range r.Words {
		if err := word.Validate(); err != nil {
			return fmt.Errorf("words[%d]: %w", i, err)
		}
	}
	if err := r.Route.Validate(); err != nil {
		return fmt.Errorf("route: %w", err)
	}
	if err := r.Usage.Validate(); err != nil {
		return fmt.Errorf("usage: %w", err)
	}
	return nil
}

// STTControlType tags every client-to-server JSON text frame on
// GET /v1/stt/stream. Audio input travels in binary frames and is
// deliberately untyped here. The set is closed.
type STTControlType string

const (
	// STTControlSessionConfigure must be the first text frame on the
	// socket. Its exact frame bytes are the WebSocket idempotency content
	// hash (see idempotency.go); later frames are intentionally outside
	// the hash.
	STTControlSessionConfigure STTControlType = "session.configure"
	STTControlInputCommit      STTControlType = "input.commit"
	STTControlSessionClose     STTControlType = "session.close"
	// STTControlSessionUpdate changes a setting of the live session. Send it
	// only when session.ready advertised the setting.
	STTControlSessionUpdate STTControlType = "session.update"
)

// STTEventType tags every server-to-client JSON text frame on
// GET /v1/stt/stream. Exactly one terminal frame — session.closed or
// error — ends every session. The set is closed.
type STTEventType string

const (
	STTEventSessionReady    STTEventType = "session.ready"
	STTEventTranscriptDelta STTEventType = "transcript.delta"
	STTEventTranscriptFinal STTEventType = "transcript.final"
	STTEventUsageUpdated    STTEventType = "usage.updated"
	STTEventSessionClosed   STTEventType = "session.closed"
	STTEventError           STTEventType = "error"
	// STTEventSpeechEnded is the provider's own end of the speaker's turn.
	// Sent only to a session that asked for turn_events and whose
	// session.ready granted them.
	STTEventSpeechEnded STTEventType = "speech.ended"
)

// STTSessionConfigure opens a streaming transcription. Audio describes the
// raw binary frames the client will send: streamed audio has no container,
// so the format must be declared up front.
type STTSessionConfigure struct {
	Type     STTControlType `json:"type"`
	Routing  Routing        `json:"routing"`
	Audio    AudioConfig    `json:"audio"`
	Language string         `json:"language,omitempty"`
	Options  *STTOptions    `json:"options,omitempty"`
	// Continuation is nil on a session that does not take part in stream
	// continuation; see STTContinuation.
	Continuation *STTContinuation `json:"continuation,omitempty"`
	// TurnEvents asks for a speech.ended frame each time the provider itself
	// ends the speaker's turn. Absent or false: none is sent, and the frame
	// bytes are what they were before the field.
	TurnEvents bool `json:"turn_events,omitempty"`
}

// Validate checks the frame tag, routing, declared audio format, and option
// asks. The routing must already be normalized.
func (c STTSessionConfigure) Validate() error {
	if c.Type != STTControlSessionConfigure {
		return fmt.Errorf("type: got %q, want %q", c.Type, STTControlSessionConfigure)
	}
	if err := c.Routing.Validate(); err != nil {
		return fmt.Errorf("routing: %w", err)
	}
	if err := c.Audio.Validate(); err != nil {
		return fmt.Errorf("audio: %w", err)
	}
	if err := c.Options.Validate(); err != nil {
		return fmt.Errorf("options: %w", err)
	}
	if err := c.Continuation.Validate(); err != nil {
		return fmt.Errorf("continuation: %w", err)
	}
	return nil
}

// MaxContinuationOffsetMS bounds STTContinuation.AudioOffsetMS: 24 hours of
// audio, far past any vendor session limit, and small enough that adding it
// to a provider timestamp cannot overflow int64.
const MaxContinuationOffsetMS int64 = 24 * 60 * 60 * 1000

// MaxCoveredMS bounds STTTranscriptFinal.CoveredMS: the largest integer a
// JSON number holds exactly (2^53 - 1), far past any offset plus session.
const MaxCoveredMS int64 = 1<<53 - 1

// MaxContinuationOfLength bounds STTContinuation.Of.
const MaxContinuationOfLength = 128

// STTContinuation is how a client takes part in stream continuation: when a
// live session drops, the client opens a new session that continues the old
// one on the same timeline. The empty object asks for the feature on a first
// session. A continuing session names the session it continues in Of and the
// audio position it starts at in AudioOffsetMS; the server then adds that
// offset to every start_ms, end_ms and covered_ms it sends, so the client sees
// one timeline across both sessions. Of is a label for logs, never checked
// for ownership: the new session is an ordinary request in every other way.
type STTContinuation struct {
	// Of is the request_id of the session this one continues. Present
	// exactly when AudioOffsetMS is.
	Of string `json:"of,omitempty"`
	// malformed names what the decoded object carried that the schema
	// refuses (an unknown member, a null, an empty of), so Validate can
	// refuse it rather than read it as {}.
	malformed string
	// AudioOffsetMS is where this session's audio starts on the continued
	// session's timeline, in milliseconds. A pointer because 0 is a valid
	// offset and differs from absent.
	AudioOffsetMS *int64 `json:"audio_offset_ms,omitempty"`
}

// UnmarshalJSON decodes the object strictly, as the schema reads it: an
// unknown member, a null member or an empty of is recorded for Validate to
// refuse. Unlike elsewhere in relayapi a null is not absent here, because
// {} has a meaning of its own (ask for continuation) that a stray member
// must not take on.
func (c *STTContinuation) UnmarshalJSON(data []byte) error {
	var members map[string]json.RawMessage
	if err := json.Unmarshal(data, &members); err != nil {
		return err
	}
	*c = STTContinuation{}
	for _, name := range sortedKeys(members) {
		raw := members[name]
		if c.malformed == "" && bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			c.malformed = name + ": must not be null"
			continue
		}
		switch name {
		case "of":
			if err := json.Unmarshal(raw, &c.Of); err != nil {
				return err
			}
			if c.Of == "" && c.malformed == "" {
				c.malformed = fmt.Sprintf("of: want 1-%d characters of A-Z a-z 0-9 . _ : -", MaxContinuationOfLength)
			}
		case "audio_offset_ms":
			var offset int64
			if err := json.Unmarshal(raw, &offset); err != nil {
				return err
			}
			c.AudioOffsetMS = &offset
		default:
			if c.malformed == "" {
				c.malformed = fmt.Sprintf("%s: unknown member", name)
			}
		}
	}
	return nil
}

func sortedKeys(members map[string]json.RawMessage) []string {
	keys := make([]string, 0, len(members))
	for key := range members {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// Continuing reports whether the session continues an earlier one rather
// than only asking for the feature. Nil-safe.
func (c *STTContinuation) Continuing() bool {
	return c != nil && c.AudioOffsetMS != nil
}

// Validate checks that Of and AudioOffsetMS come together, the label's form,
// and the offset's bounds. Nil is valid: the session did not ask.
func (c *STTContinuation) Validate() error {
	if c == nil {
		return nil
	}
	if c.malformed != "" {
		return errors.New(c.malformed)
	}
	if (c.Of == "") != (c.AudioOffsetMS == nil) {
		return fmt.Errorf("of and audio_offset_ms: send both to continue a session, or neither to ask for continuation")
	}
	if c.AudioOffsetMS == nil {
		return nil
	}
	if !validContinuationOf(c.Of) {
		return fmt.Errorf("of: want 1-%d characters of A-Z a-z 0-9 . _ : -", MaxContinuationOfLength)
	}
	if offset := *c.AudioOffsetMS; offset < 0 || offset > MaxContinuationOffsetMS {
		return fmt.Errorf("audio_offset_ms: want 0 to %d", MaxContinuationOffsetMS)
	}
	return nil
}

// validContinuationOf accepts a request id: the commit id alphabet, up to
// MaxContinuationOfLength characters.
func validContinuationOf(of string) bool {
	if of == "" || len(of) > MaxContinuationOfLength {
		return false
	}
	for i := 0; i < len(of); i++ {
		switch c := of[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '.', c == '_', c == ':', c == '-':
		default:
			return false
		}
	}
	return true
}

// STTInputCommit marks the end of the audio the client wants finalized.
// Every commit is answered by exactly one transcript.final, which may be
// empty when nothing was left to finalize.
type STTInputCommit struct {
	Type STTControlType `json:"type"`
	// CommitID optionally names the commit; the transcript.final that
	// answers it carries the same id, so a client can tell its answer from
	// a final the provider sent on its own. See ValidCommitID for the form.
	CommitID string `json:"commit_id,omitempty"`
	// commitIDSent records a commit_id member on the wire, so Validate can
	// refuse "commit_id":"" instead of reading it as no id.
	commitIDSent bool
}

// UnmarshalJSON notes whether the frame carried commit_id. A null
// commit_id counts as absent, as a null member does everywhere in relayapi.
func (c *STTInputCommit) UnmarshalJSON(data []byte) error {
	type wire STTInputCommit
	var decoded struct {
		wire
		CommitID *string `json:"commit_id"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*c = STTInputCommit(decoded.wire)
	if decoded.CommitID != nil {
		c.CommitID, c.commitIDSent = *decoded.CommitID, true
	}
	return nil
}

// Validate checks the frame tag and, when present, the commit id.
func (c STTInputCommit) Validate() error {
	if c.Type != STTControlInputCommit {
		return fmt.Errorf("type: got %q, want %q", c.Type, STTControlInputCommit)
	}
	if (c.CommitID != "" || c.commitIDSent) && !ValidCommitID(c.CommitID) {
		return fmt.Errorf("commit_id: want 1-64 characters of A-Z a-z 0-9 . _ : -")
	}
	return nil
}

// MaxCommitIDLength bounds STTInputCommit.CommitID.
const MaxCommitIDLength = 64

// ValidCommitID reports whether id is a well-formed commit id: 1 to
// MaxCommitIDLength characters, each an ASCII letter or digit or one of
// . _ : -
func ValidCommitID(id string) bool {
	if id == "" || len(id) > MaxCommitIDLength {
		return false
	}
	for i := 0; i < len(id); i++ {
		switch c := id[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '.', c == '_', c == ':', c == '-':
		default:
			return false
		}
	}
	return true
}

// STTSessionClose asks the server to finish outstanding transcripts and end
// the session with a terminal session.closed frame.
type STTSessionClose struct {
	Type STTControlType `json:"type"`
}

// Validate checks the frame tag.
func (c STTSessionClose) Validate() error {
	if c.Type != STTControlSessionClose {
		return fmt.Errorf("type: got %q, want %q", c.Type, STTControlSessionClose)
	}
	return nil
}

// STTSessionUpdate changes a setting of the live session without a
// reconnect. Today it carries only TurnSilence. An update outside the
// server's bounds is refused as an invalid request, as any invalid control
// frame is. One the session's session.ready did not advertise is ignored:
// the session keeps the silences it opened with.
type STTSessionUpdate struct {
	Type        STTControlType  `json:"type"`
	TurnSilence *STTTurnSilence `json:"turn_silence,omitempty"`
}

// Validate checks the frame tag and the setting it carries.
func (c STTSessionUpdate) Validate() error {
	if c.Type != STTControlSessionUpdate {
		return fmt.Errorf("type: got %q, want %q", c.Type, STTControlSessionUpdate)
	}
	if c.TurnSilence == nil {
		return fmt.Errorf("turn_silence: required")
	}
	if err := c.TurnSilence.Validate(); err != nil {
		return fmt.Errorf("turn_silence: %w", err)
	}
	return nil
}

// STTTurnSilence is the silence, in milliseconds, after which a provider
// that ends turns itself ends the caller's turn: MinMS when it is confident
// the caller finished, MaxMS in any case. The server sets its own bounds on
// both; this type checks only their order.
type STTTurnSilence struct {
	MinMS int64 `json:"min_ms"`
	MaxMS int64 `json:"max_ms"`
}

// Validate checks that neither silence is negative and min_ms is at most
// max_ms.
func (s STTTurnSilence) Validate() error {
	if s.MinMS < 0 {
		return fmt.Errorf("min_ms: must not be negative")
	}
	if s.MaxMS < s.MinMS {
		return fmt.Errorf("max_ms: must not be below min_ms")
	}
	return nil
}

// STTSessionReady confirms admission and reports the concrete route. It is
// always the first event frame; the client must not send audio before it.
type STTSessionReady struct {
	Type      STTEventType `json:"type"`
	RequestID string       `json:"request_id"`
	Route     Route        `json:"route"`
	// CommitIDs is true when the server echoes each input.commit's commit_id
	// on the transcript.final that answers it, so a client can choose
	// correlated commits up front instead of guessing. False and absent both
	// mean no echo.
	CommitIDs bool `json:"commit_ids,omitempty"`
	// Continuation is true when the server honours the session.configure
	// continuation ask: it adds the requested audio_offset_ms to every
	// timestamp and may send covered_ms on finals. Absent means the client
	// must treat a reconnect as a plain new session.
	Continuation bool `json:"continuation,omitempty"`
	// TurnEvents is true when the session asked for turn_events and the
	// routed provider ends turns itself, so speech.ended frames follow.
	// Absent means none will: the client must end turns some other way.
	TurnEvents bool `json:"turn_events,omitempty"`
	// TurnSilenceUpdates is true when the routed provider takes a
	// session.update turn_silence mid-session. Absent means the server
	// ignores one: the session keeps the silences it opened with.
	TurnSilenceUpdates bool `json:"turn_silence_updates,omitempty"`
	// LeaseExpiresAt is the RFC 3339 UTC instant when a non-extendable
	// slot-backed stream's lease ends (or when a connected-time slot's funded
	// clock closes), so persistent STT clients can roll over cleanly before
	// the edge closes the stream. Absent on extendable sessions and older relays.
	LeaseExpiresAt string `json:"lease_expires_at,omitempty"`
	// FundedDurationMS is the funded stt_duration ceiling in milliseconds for
	// a non-extendable slot-backed stream, so persistent STT clients can roll
	// over before exhausting the slot's duration budget (including fast audio
	// bursts and per-utterance rounded billing). Absent on extendable sessions
	// and older relays.
	FundedDurationMS int64 `json:"funded_duration_ms,omitempty"`
}

// Validate checks the frame tag, request id, and route.
func (e STTSessionReady) Validate() error {
	if e.Type != STTEventSessionReady {
		return fmt.Errorf("type: got %q, want %q", e.Type, STTEventSessionReady)
	}
	if strings.TrimSpace(e.RequestID) == "" {
		return fmt.Errorf("request_id: required")
	}
	if err := e.Route.Validate(); err != nil {
		return fmt.Errorf("route: %w", err)
	}
	if e.FundedDurationMS < 0 {
		return fmt.Errorf("funded_duration_ms: must not be negative")
	}
	return nil
}

// STTTranscriptDelta is an interim hypothesis; later deltas and the next
// transcript.final supersede it.
type STTTranscriptDelta struct {
	Type STTEventType `json:"type"`
	Text string       `json:"text"`
	// Translation is the interim translation of the current span, present
	// only on a session that asked for one. It trails Text: the vendor
	// translates words after it recognises them, so a delta may carry
	// original words whose translation has not arrived yet, or only a
	// translation of words already recognised.
	Translation string `json:"translation,omitempty"`
	// Segments attributes the hypothesis to speakers or spoken languages when
	// requested and supported. It splits on changes in either requested
	// label and carries a span when both ends are measured. A later delta or
	// final may change any provisional label.
	Segments   []TranscriptDeltaSegment `json:"segments,omitempty"`
	Confidence *float64                 `json:"confidence,omitempty"`
	Words      []TranscriptWord         `json:"words,omitempty"`
}

// Validate checks the frame tag, segments, and that the delta says
// something — empty interim hypotheses are dropped at normalization, never
// forwarded. On a translating session a delta that advances only the
// translation is something.
func (e STTTranscriptDelta) Validate() error {
	if e.Type != STTEventTranscriptDelta {
		return fmt.Errorf("type: got %q, want %q", e.Type, STTEventTranscriptDelta)
	}
	if e.Text == "" && e.Translation == "" {
		return fmt.Errorf("text: required")
	}
	if err := validateSTTConfidence(e.Confidence); err != nil {
		return err
	}
	for i, segment := range e.Segments {
		if err := segment.Validate(); err != nil {
			return fmt.Errorf("segments[%d]: %w", i, err)
		}
	}
	for i, word := range e.Words {
		if err := word.Validate(); err != nil {
			return fmt.Errorf("words[%d]: %w", i, err)
		}
	}
	return nil
}

// STTTranscriptFinal is a finalized span of transcript with optional
// time-aligned segments.
type STTTranscriptFinal struct {
	Type     STTEventType        `json:"type"`
	Text     string              `json:"text"`
	Segments []TranscriptSegment `json:"segments,omitempty"`
	// Speaker labels the whole finalized turn; per-span attribution rides
	// Segments[].Speaker.
	Speaker string `json:"speaker,omitempty"`
	// Translation is the finalized translation delivered with this span,
	// present only on a session that asked for one. Text stays the original
	// words. The vendor's translation trails its transcript, so the last
	// words of a span can be translated in the NEXT final's Translation; a
	// caller rendering captions concatenates finals rather than pairing them
	// one to one.
	Translation string `json:"translation,omitempty"`
	// CommitID is the id of the input.commit this final answers, present
	// only when that commit carried one. A final the provider sent with no
	// commit pending carries none.
	CommitID string `json:"commit_id,omitempty"`
	// Interim marks an interim final: the provider closed part of a long
	// segment that is still being spoken, and more of the same segment
	// follows. It never answers an input.commit, so it never carries a
	// commit_id; the segment's last final does. Absent on every other final.
	Interim bool `json:"interim,omitempty"`
	// CoveredMS is a position on the session timeline: all audio before it
	// is reflected in finals already sent, this one included. It never goes
	// backwards within a session. Present only on a continuation session
	// whose route can prove the boundary; nil (absent) differs from 0.
	CoveredMS  *int64           `json:"covered_ms,omitempty"`
	Confidence *float64         `json:"confidence,omitempty"`
	Words      []TranscriptWord `json:"words,omitempty"`
}

// Validate checks the frame tag, segments and, when present, the commit id.
// Text may be empty: a finalized span of silence is legitimate.
func (e STTTranscriptFinal) Validate() error {
	if e.Type != STTEventTranscriptFinal {
		return fmt.Errorf("type: got %q, want %q", e.Type, STTEventTranscriptFinal)
	}
	if e.CommitID != "" && !ValidCommitID(e.CommitID) {
		return fmt.Errorf("commit_id: want 1-64 characters of A-Z a-z 0-9 . _ : -")
	}
	if e.Interim && e.CommitID != "" {
		return fmt.Errorf("commit_id: an interim final never answers a commit")
	}
	if e.CoveredMS != nil && (*e.CoveredMS < 0 || *e.CoveredMS > MaxCoveredMS) {
		return fmt.Errorf("covered_ms: want 0 to %d", MaxCoveredMS)
	}
	if err := validateSTTConfidence(e.Confidence); err != nil {
		return err
	}
	for i, segment := range e.Segments {
		if err := segment.Validate(); err != nil {
			return fmt.Errorf("segments[%d]: %w", i, err)
		}
	}
	for i, word := range e.Words {
		if err := word.Validate(); err != nil {
			return fmt.Errorf("words[%d]: %w", i, err)
		}
	}
	return nil
}

// STTUsageUpdated reports cumulative usage while the stream is live so
// callers can watch spend before the terminal frame.
type STTUsageUpdated struct {
	Type  STTEventType `json:"type"`
	Usage Usage        `json:"usage"`
}

// Validate checks the frame tag and usage.
func (e STTUsageUpdated) Validate() error {
	if e.Type != STTEventUsageUpdated {
		return fmt.Errorf("type: got %q, want %q", e.Type, STTEventUsageUpdated)
	}
	if err := e.Usage.Validate(); err != nil {
		return fmt.Errorf("usage: %w", err)
	}
	return nil
}

// STTSessionClosed is the clean terminal frame carrying final usage.
type STTSessionClosed struct {
	Type  STTEventType `json:"type"`
	Usage Usage        `json:"usage"`
}

// Validate checks the frame tag and usage.
func (e STTSessionClosed) Validate() error {
	if e.Type != STTEventSessionClosed {
		return fmt.Errorf("type: got %q, want %q", e.Type, STTEventSessionClosed)
	}
	if err := e.Usage.Validate(); err != nil {
		return fmt.Errorf("usage: %w", err)
	}
	return nil
}

// STTSpeechEnded is the provider's verdict that the speaker finished a turn
// (AssemblyAI's end_of_turn, Soniox's <end>, Meta's turn end). The finals of
// that turn were sent before it. It answers no commit and is never terminal.
type STTSpeechEnded struct {
	Type STTEventType `json:"type"`
	// AudioEndMS is where the provider says the speech ended, on the
	// session's audio timeline. Absent when the provider gives no time.
	AudioEndMS *int64 `json:"audio_end_ms,omitempty"`
	// ReceivedMS is how much of the session's audio the server had sent to
	// the provider when the verdict arrived, on the same timeline. Its
	// difference from audio_end_ms is how long the provider took to decide.
	ReceivedMS *int64 `json:"received_ms,omitempty"`
}

// Validate checks the frame tag and that both positions, when present, are
// on the session timeline.
func (e STTSpeechEnded) Validate() error {
	if e.Type != STTEventSpeechEnded {
		return fmt.Errorf("type: got %q, want %q", e.Type, STTEventSpeechEnded)
	}
	for _, position := range []struct {
		name  string
		value *int64
	}{{"audio_end_ms", e.AudioEndMS}, {"received_ms", e.ReceivedMS}} {
		if position.value != nil && (*position.value < 0 || *position.value > MaxCoveredMS) {
			return fmt.Errorf("%s: want 0 to %d", position.name, MaxCoveredMS)
		}
	}
	return nil
}
