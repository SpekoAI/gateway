package relayapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/SpekoAI/gateway/internal/jsonkeys"
)

// Meta Muse Realtime Voice on the Router's /v1/voice/realtime socket.
//
// The route mirrors the vendor's own wss://api.meta.ai/v1/voice/realtime, so a
// client written against Meta works by changing the host and the credential.
// Two things set the protocol apart from the other native routes:
//
//   - The first frame is a HANDSHAKE, not an event: {"model", "authorization",
//     "session"}. It fixes every setting for the life of the session (the
//     vendor has no session.update). The Router authenticates the caller on
//     the WebSocket upgrade like every route, so the handshake's
//     authorization member is accepted for compatibility and discarded; the
//     Router's connector supplies its own credential to the vendor.
//   - Every later event, in both directions, is an ENVELOPE: {"event_id",
//     "type", "message": {"type", …}}. The vendor acts on message.type, so
//     the Router classifies a client event by that tag and refuses one whose
//     two tags disagree.
const (
	// MetaRealtimeRoutePath serves Muse Realtime Voice. The first text frame
	// MUST be the handshake naming the model; its exact frame bytes are the
	// idempotency content hash, as session.start is on /v1/live.
	MetaRealtimeRoutePath = "/v1/voice/realtime"
	// MetaRealtimeAppendType is the client event that carries caller audio:
	// base64 PCM16 in message.audio. It rides the metered media path.
	MetaRealtimeAppendType = "input_audio_buffer.append"
	// MetaRealtimeSampleRateHz is the only rate the vendor speaks, in both
	// directions: 16-bit mono PCM at 24 kHz.
	MetaRealtimeSampleRateHz = 24_000
	// MetaRealtimeAudioFormatType is the vendor's format tag for raw PCM16.
	MetaRealtimeAudioFormatType = "audio/pcm"
	// MetaRealtimeDelegationClient hands delegated work to the caller, who
	// answers with a delegation_output conversation item.
	MetaRealtimeDelegationClient = "CLIENT"
	// MetaRealtimeDelegationResponses hands delegated work to a Muse model on
	// the vendor's Responses API, billed on the session's key.
	MetaRealtimeDelegationResponses = "RESPONSES"
	// MaxMetaRealtimeHandshakeBytes bounds the whole handshake frame. It
	// mirrors protocol.MaxMetaRealtimeSessionBytes (relayapi cannot import
	// protocol), so a frame this decoder accepts always fits the connector
	// handshake.
	MaxMetaRealtimeHandshakeBytes = 192 << 10
)

// Muse Realtime Voice handshake bounds. They bound what a caller can place on
// the wire, not what the vendor accepts: each sits above the vendor's token
// limit (16,384 instruction tokens, 4,096 delegation-instruction tokens,
// 8,192 history tokens in all) in every script, so they reject only abuse.
const (
	MaxMetaRealtimeInstructionsBytes           = 96 << 10
	MaxMetaRealtimeDelegationInstructionsBytes = 32 << 10
	MaxMetaRealtimeHistoryItems                = 256
	MaxMetaRealtimeHistoryBytes                = 64 << 10
	MaxMetaRealtimeResponsesBytes              = 96 << 10
	MaxMetaRealtimeVoiceBytes                  = 128
)

// RESPONSES delegation backends the Router prices. The vendor's default is
// muse-ember-1.1; the Router writes it, and the default output bound, into
// every RESPONSES handshake it forwards, so the reserved backend and bound are
// the ones the vendor applies.
const (
	MetaRealtimeResponsesDefaultModel = "muse-ember-1.1"
	// MetaRealtimeResponsesDefaultMaxOutputTokens is the vendor's default
	// responses.max_output_tokens (session.created echoes 8192).
	MetaRealtimeResponsesDefaultMaxOutputTokens = 8192
	// MaxMetaRealtimeResponsesOutputTokens bounds responses.max_output_tokens:
	// it is reserved per session, so it cannot be open-ended.
	MaxMetaRealtimeResponsesOutputTokens = 32_768
)

// MetaRealtimeResponsesModels are the backend models RESPONSES delegation may
// name.
var MetaRealtimeResponsesModels = []string{"muse-ember-1.1", "muse-spark-1.3"}

// ErrMetaRealtimeResponsesUnsupported marks a RESPONSES delegation the Router
// cannot price: a backend model it has no rate for, or a hosted tool (web
// search bills per query, and the vendor's usage does not count them). Only
// function tools, which the backend calls back through the caller, are
// accepted.
var ErrMetaRealtimeResponsesUnsupported = errors.New("unsupported RESPONSES delegation")

// MetaRealtimeEndpointingDelaysMS are the native_vad endpointing delays the
// vendor accepts.
var MetaRealtimeEndpointingDelaysMS = []int{200, 400, 600, 800, 1000}

// MetaRealtimeHandshake is the first text frame of a GET /v1/voice/realtime
// session: the vendor's own handshake. Unknown fields are refused so the
// Router forwards exactly what it validated.
type MetaRealtimeHandshake struct {
	// Model is the exact model id; auto selection is not offered here.
	Model string `json:"model"`
	// Authorization is accepted so a vendor client works unchanged, and
	// discarded: it never leaves the Router.
	Authorization json.RawMessage `json:"authorization,omitempty"`
	// Session is the vendor session, fixed for the life of the connection.
	Session MetaRealtimeSession `json:"session"`
}

// MetaRealtimeSession is the handshake's session object.
type MetaRealtimeSession struct {
	// Instructions steer the voice model; the vendor adds them to its own.
	Instructions string `json:"instructions,omitempty"`
	// Audio carries both formats (24 kHz PCM16 only), turn detection and the
	// output voice.
	Audio *MetaRealtimeAudio `json:"audio,omitempty"`
	// MaxOutputTokens caps each reply.
	MaxOutputTokens *int `json:"max_output_tokens,omitempty"`
	// Delegation selects CLIENT or RESPONSES delegation; omitted means none,
	// and the model answers from its own knowledge alone.
	Delegation *MetaRealtimeDelegation `json:"delegation,omitempty"`
	// DelegationInstructions tells the voice model what the backend can do.
	DelegationInstructions string `json:"delegation_instructions,omitempty"`
	// PreseededHistory seeds earlier text turns.
	PreseededHistory []MetaRealtimeHistoryItem `json:"preseeded_history,omitempty"`
}

// MetaRealtimeAudio is session.audio.
type MetaRealtimeAudio struct {
	Input  *MetaRealtimeAudioInput  `json:"input,omitempty"`
	Output *MetaRealtimeAudioOutput `json:"output,omitempty"`
}

// MetaRealtimeAudioInput is session.audio.input.
type MetaRealtimeAudioInput struct {
	Format        *MetaRealtimeAudioFormat   `json:"format,omitempty"`
	TurnDetection *MetaRealtimeTurnDetection `json:"turn_detection,omitempty"`
}

// MetaRealtimeAudioOutput is session.audio.output.
type MetaRealtimeAudioOutput struct {
	Format *MetaRealtimeAudioFormat `json:"format,omitempty"`
	// Voice is a vendor voice id. An id the vendor does not know is not an
	// error there: it speaks its default voice (jade) and reports the voice in
	// use on session.created.
	Voice string `json:"voice,omitempty"`
}

// MetaRealtimeAudioFormat is one audio format: {"type": "audio/pcm", "rate": 24000}.
type MetaRealtimeAudioFormat struct {
	Type string `json:"type"`
	Rate int    `json:"rate"`
}

// MetaRealtimeTurnDetection is session.audio.input.turn_detection.
type MetaRealtimeTurnDetection struct {
	// CreateResponse makes the model reply as soon as a turn ends; false holds
	// the reply until the caller sends response.create.
	CreateResponse *bool                    `json:"create_response,omitempty"`
	VADSettings    *MetaRealtimeVADSettings `json:"vad_settings,omitempty"`
}

// MetaRealtimeVADSettings selects who ends a turn.
type MetaRealtimeVADSettings struct {
	// Type is native_vad (the model ends turns) or manual_endpointing (the
	// caller ends each turn with input_audio_buffer.commit).
	Type string `json:"type"`
	// EndpointingDelayMS is native_vad's wait after the user goes quiet.
	EndpointingDelayMS *int `json:"endpointing_delay_ms,omitempty"`
}

// MetaRealtimeDelegation is session.delegation.
type MetaRealtimeDelegation struct {
	Type string `json:"type"`
	// Responses configures the Muse backend model of RESPONSES delegation.
	// Kept verbatim within its bound: its shape belongs to the vendor's
	// Responses API.
	Responses json.RawMessage `json:"responses,omitempty"`
}

// MetaRealtimeHistoryItem is one preseeded turn.
type MetaRealtimeHistoryItem struct {
	Role string `json:"role"`
	Text string `json:"text"`
}

// MetaRealtimeResponsesSummary is what the Router reads from a RESPONSES
// delegation's backend configuration to admit it: the backend model and the
// type of every tool. The rest stays opaque.
type MetaRealtimeResponsesSummary struct {
	Model     string
	ToolTypes []string
	// MaxOutputTokens is responses.max_output_tokens, or 0 when absent.
	MaxOutputTokens int
}

// DecodeMetaRealtimeHandshake decodes the first frame strictly: unknown fields
// anywhere outside the opaque responses object are refused, so a caller learns
// that the Router dropped nothing rather than discovering it at the vendor.
// Member names are matched exactly: a repeated member, or one spelled in
// another case (which encoding/json would quietly accept), is refused, and
// the session object is required.
func DecodeMetaRealtimeHandshake(raw []byte) (MetaRealtimeHandshake, error) {
	if len(raw) > MaxMetaRealtimeHandshakeBytes {
		return MetaRealtimeHandshake{}, fmt.Errorf("handshake frame is larger than %d bytes", MaxMetaRealtimeHandshakeBytes)
	}
	if err := jsonkeys.Walk(raw, exactHandshakeNames); err != nil {
		return MetaRealtimeHandshake{}, fmt.Errorf("handshake is not a valid frame: %w", err)
	}
	var members map[string]json.RawMessage
	if err := json.Unmarshal(raw, &members); err != nil {
		return MetaRealtimeHandshake{}, fmt.Errorf("handshake is not a valid frame: %w", err)
	}
	if !isJSONObject(members["session"]) {
		return MetaRealtimeHandshake{}, fmt.Errorf("session: a JSON object is required")
	}
	var handshake MetaRealtimeHandshake
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&handshake); err != nil {
		return MetaRealtimeHandshake{}, fmt.Errorf("handshake is not a valid frame: %w", err)
	}
	if err := decoder.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return MetaRealtimeHandshake{}, fmt.Errorf("handshake frame carries trailing content")
	}
	return handshake, nil
}

// exactHandshakeNames holds the handshake's member names to the vendor's
// spelling, which is lowercase throughout. The caller's authorization is
// discarded unread, and RESPONSES' backend configuration is the vendor's
// Responses API shape, so neither is held to it (the latter is still checked
// for repeats).
func exactHandshakeNames(path []string, name string) (bool, error) {
	if len(path) == 0 && name == "authorization" {
		return true, nil
	}
	// Below the RESPONSES object's own members (a tool's JSON Schema) the
	// names are the caller's; only repeats are refused there. The object's
	// own members are matched exactly like every handshake field, so a MODEL
	// cannot sit beside the model the Router pins.
	if len(path) >= 4 && path[0] == "session" && path[1] == "delegation" && path[2] == "responses" {
		return false, nil
	}
	for _, r := range name {
		if r != '_' && (r < 'a' || r > 'z') {
			return false, fmt.Errorf("member %q is not a handshake field", strings.Join(append(path[:len(path):len(path)], name), "."))
		}
	}
	return false, nil
}

// ModelID is the trimmed model id.
func (h MetaRealtimeHandshake) ModelID() string { return strings.TrimSpace(h.Model) }

// Validate checks the handshake.
func (h MetaRealtimeHandshake) Validate() error {
	model := h.ModelID()
	if model == "" || model == "auto" {
		return fmt.Errorf("model: an exact model id is required")
	}
	if len(model) > 128 || strings.ContainsAny(model, " \t\r\n/\\") {
		return fmt.Errorf("model: invalid model id")
	}
	if len(h.Authorization) > 0 && !isJSONObject(h.Authorization) && strings.TrimSpace(string(h.Authorization)) != "null" {
		return fmt.Errorf("authorization: must be a JSON object when present")
	}
	if err := h.Session.Validate(); err != nil {
		return fmt.Errorf("session: %w", err)
	}
	return nil
}

// Validate checks the session object.
func (s MetaRealtimeSession) Validate() error {
	if len(s.Instructions) > MaxMetaRealtimeInstructionsBytes {
		return fmt.Errorf("instructions: at most %d bytes", MaxMetaRealtimeInstructionsBytes)
	}
	if !utf8.ValidString(s.Instructions) {
		return fmt.Errorf("instructions: must be valid UTF-8")
	}
	if s.Audio != nil {
		if err := s.Audio.Validate(); err != nil {
			return fmt.Errorf("audio: %w", err)
		}
	}
	if s.MaxOutputTokens != nil && *s.MaxOutputTokens < 1 {
		return fmt.Errorf("max_output_tokens: must be positive when set")
	}
	if s.Delegation != nil {
		if err := s.Delegation.Validate(); err != nil {
			return fmt.Errorf("delegation: %w", err)
		}
	}
	if len(s.DelegationInstructions) > MaxMetaRealtimeDelegationInstructionsBytes {
		return fmt.Errorf("delegation_instructions: at most %d bytes", MaxMetaRealtimeDelegationInstructionsBytes)
	}
	if !utf8.ValidString(s.DelegationInstructions) {
		return fmt.Errorf("delegation_instructions: must be valid UTF-8")
	}
	if len(s.PreseededHistory) > MaxMetaRealtimeHistoryItems {
		return fmt.Errorf("preseeded_history: at most %d items", MaxMetaRealtimeHistoryItems)
	}
	total := 0
	for i, item := range s.PreseededHistory {
		switch item.Role {
		case "user", "assistant", "developer":
		default:
			return fmt.Errorf("preseeded_history[%d].role: must be user, assistant, or developer", i)
		}
		if strings.TrimSpace(item.Text) == "" {
			return fmt.Errorf("preseeded_history[%d].text: required", i)
		}
		if !utf8.ValidString(item.Text) {
			return fmt.Errorf("preseeded_history[%d].text: must be valid UTF-8", i)
		}
		total += len(item.Text)
	}
	if total > MaxMetaRealtimeHistoryBytes {
		return fmt.Errorf("preseeded_history: at most %d bytes in total", MaxMetaRealtimeHistoryBytes)
	}
	return nil
}

// Validate checks session.audio.
func (a MetaRealtimeAudio) Validate() error {
	if a.Input != nil {
		if err := a.Input.Format.validate(); err != nil {
			return fmt.Errorf("input.format: %w", err)
		}
		if detection := a.Input.TurnDetection; detection != nil && detection.VADSettings != nil {
			vad := detection.VADSettings
			switch vad.Type {
			case "native_vad":
				if vad.EndpointingDelayMS != nil && !containsInt(MetaRealtimeEndpointingDelaysMS, *vad.EndpointingDelayMS) {
					return fmt.Errorf("input.turn_detection.vad_settings.endpointing_delay_ms: must be one of 200, 400, 600, 800, 1000")
				}
			case "manual_endpointing":
				if vad.EndpointingDelayMS != nil {
					return fmt.Errorf("input.turn_detection.vad_settings.endpointing_delay_ms: applies to native_vad only")
				}
			default:
				return fmt.Errorf("input.turn_detection.vad_settings.type: must be native_vad or manual_endpointing")
			}
		}
	}
	if a.Output != nil {
		if err := a.Output.Format.validate(); err != nil {
			return fmt.Errorf("output.format: %w", err)
		}
		if len(a.Output.Voice) > MaxMetaRealtimeVoiceBytes || strings.ContainsAny(a.Output.Voice, " \t\r\n") {
			return fmt.Errorf("output.voice: invalid voice id")
		}
	}
	return nil
}

// validate checks an optional audio format: only 24 kHz PCM16 travels.
func (f *MetaRealtimeAudioFormat) validate() error {
	if f == nil {
		return nil
	}
	if f.Type != MetaRealtimeAudioFormatType || f.Rate != MetaRealtimeSampleRateHz {
		return fmt.Errorf("must be {\"type\": %q, \"rate\": %d}", MetaRealtimeAudioFormatType, MetaRealtimeSampleRateHz)
	}
	return nil
}

// Validate checks session.delegation's shape. Which modes and backends the
// Router admits is the edge's policy, not this contract's.
func (d MetaRealtimeDelegation) Validate() error {
	switch d.Type {
	case MetaRealtimeDelegationClient:
		if len(d.Responses) > 0 && strings.TrimSpace(string(d.Responses)) != "null" {
			return fmt.Errorf("responses: not valid for CLIENT delegation")
		}
	case MetaRealtimeDelegationResponses:
		if len(d.Responses) > MaxMetaRealtimeResponsesBytes {
			return fmt.Errorf("responses: at most %d bytes", MaxMetaRealtimeResponsesBytes)
		}
		if len(d.Responses) > 0 && !isJSONObject(d.Responses) {
			return fmt.Errorf("responses: must be a JSON object")
		}
		if _, err := d.ResponsesSummary(); err != nil {
			return fmt.Errorf("responses: %w", err)
		}
	default:
		return fmt.Errorf("type: must be CLIENT or RESPONSES")
	}
	return nil
}

// ResponsesSummary reads the backend model and tool types of a RESPONSES
// delegation. An absent responses object is an empty summary (the vendor
// picks a default model).
func (d MetaRealtimeDelegation) ResponsesSummary() (MetaRealtimeResponsesSummary, error) {
	if len(d.Responses) == 0 || strings.TrimSpace(string(d.Responses)) == "null" {
		return MetaRealtimeResponsesSummary{}, nil
	}
	var responses struct {
		Model           string            `json:"model"`
		Tools           []json.RawMessage `json:"tools"`
		MaxOutputTokens *int              `json:"max_output_tokens"`
	}
	if err := json.Unmarshal(d.Responses, &responses); err != nil {
		return MetaRealtimeResponsesSummary{}, fmt.Errorf("must be an object with a string model, a tools array and an integer max_output_tokens")
	}
	summary := MetaRealtimeResponsesSummary{Model: strings.TrimSpace(responses.Model)}
	if responses.MaxOutputTokens != nil {
		if *responses.MaxOutputTokens < 1 || *responses.MaxOutputTokens > MaxMetaRealtimeResponsesOutputTokens {
			return MetaRealtimeResponsesSummary{}, fmt.Errorf("max_output_tokens: must be 1 to %d", MaxMetaRealtimeResponsesOutputTokens)
		}
		summary.MaxOutputTokens = *responses.MaxOutputTokens
	}
	for i, tool := range responses.Tools {
		var tagged struct {
			Type string `json:"type"`
		}
		if !isJSONObject(tool) || json.Unmarshal(tool, &tagged) != nil || strings.TrimSpace(tagged.Type) == "" {
			return MetaRealtimeResponsesSummary{}, fmt.Errorf("tools[%d]: must be an object with a type", i)
		}
		summary.ToolTypes = append(summary.ToolTypes, strings.TrimSpace(tagged.Type))
	}
	return summary, nil
}

// WithPinnedResponses returns the session with a RESPONSES delegation's
// backend pinned: the model and max_output_tokens, defaulted when absent, are
// written into the responses object so the vendor applies exactly what the
// Router reserves and prices. It refuses, wrapping
// ErrMetaRealtimeResponsesUnsupported, a backend model the Router does not
// price or any tool that is not a function. Any other session is returned
// unchanged with an empty summary.
func (s MetaRealtimeSession) WithPinnedResponses() (MetaRealtimeSession, MetaRealtimeResponsesSummary, error) {
	if s.DelegationType() != MetaRealtimeDelegationResponses {
		return s, MetaRealtimeResponsesSummary{}, nil
	}
	summary, err := s.Delegation.ResponsesSummary()
	if err != nil {
		return s, summary, fmt.Errorf("delegation.responses: %w", err)
	}
	if summary.Model == "" {
		summary.Model = MetaRealtimeResponsesDefaultModel
	}
	if !slices.Contains(MetaRealtimeResponsesModels, summary.Model) {
		return s, summary, fmt.Errorf("%w: backend model %q is not offered; use one of %s", ErrMetaRealtimeResponsesUnsupported, summary.Model, strings.Join(MetaRealtimeResponsesModels, ", "))
	}
	for _, toolType := range summary.ToolTypes {
		if toolType != "function" {
			return s, summary, fmt.Errorf("%w: tool type %q is not offered; only function tools are", ErrMetaRealtimeResponsesUnsupported, toolType)
		}
	}
	if summary.MaxOutputTokens == 0 {
		summary.MaxOutputTokens = MetaRealtimeResponsesDefaultMaxOutputTokens
	}
	members := map[string]json.RawMessage{}
	if len(s.Delegation.Responses) > 0 && strings.TrimSpace(string(s.Delegation.Responses)) != "null" {
		if err := json.Unmarshal(s.Delegation.Responses, &members); err != nil {
			return s, summary, fmt.Errorf("delegation.responses: %w", err)
		}
	}
	members["model"], _ = json.Marshal(summary.Model)
	members["max_output_tokens"], _ = json.Marshal(summary.MaxOutputTokens)
	responses, err := marshalVerbatim(members)
	if err != nil {
		return s, summary, fmt.Errorf("delegation.responses: %w", err)
	}
	pinned := s
	delegation := *s.Delegation
	delegation.Responses = responses
	pinned.Delegation = &delegation
	return pinned, summary, nil
}

// DelegationType is the session's delegation mode: "", CLIENT or RESPONSES.
func (s MetaRealtimeSession) DelegationType() string {
	if s.Delegation == nil {
		return ""
	}
	return s.Delegation.Type
}

// Voice is the requested output voice, or "".
func (s MetaRealtimeSession) Voice() string {
	if s.Audio == nil || s.Audio.Output == nil {
		return ""
	}
	return strings.TrimSpace(s.Audio.Output.Voice)
}

// WithPinnedAudio returns a copy whose input and output formats are both the
// one format the vendor speaks. Every other member is shared with s.
func (s MetaRealtimeSession) WithPinnedAudio() MetaRealtimeSession {
	pinned := s
	audio := MetaRealtimeAudio{}
	if s.Audio != nil {
		audio = *s.Audio
	}
	input := MetaRealtimeAudioInput{}
	if audio.Input != nil {
		input = *audio.Input
	}
	output := MetaRealtimeAudioOutput{}
	if audio.Output != nil {
		output = *audio.Output
	}
	input.Format = &MetaRealtimeAudioFormat{Type: MetaRealtimeAudioFormatType, Rate: MetaRealtimeSampleRateHz}
	output.Format = &MetaRealtimeAudioFormat{Type: MetaRealtimeAudioFormatType, Rate: MetaRealtimeSampleRateHz}
	audio.Input = &input
	audio.Output = &output
	pinned.Audio = &audio
	return pinned
}

// MetaRealtimeEventTypes returns both type tags of a Muse Realtime Voice
// event: the envelope's outer type and the message.type the vendor acts on.
// ok is false when the frame is not an object or either tag is missing.
//
// Both tags are read exactly as the vendor reads them: a frame in which any
// object names a member twice, exactly or in another case, is refused, as is
// a tag with surrounding space. Otherwise the allowlist could pass a tag the
// vendor never acts on.
func MetaRealtimeEventTypes(payload []byte) (outer, inner string, ok bool) {
	if jsonkeys.Unambiguous(payload) != nil {
		return "", "", false
	}
	envelope, ok := exactMembers(payload)
	if !ok {
		return "", "", false
	}
	message, ok := exactMembers(envelope["message"])
	if !ok {
		return "", "", false
	}
	outer, okOuter := exactTag(envelope["type"])
	inner, okInner := exactTag(message["type"])
	return outer, inner, okOuter && okInner
}

// exactMembers decodes a JSON object's members by their exact names.
func exactMembers(raw json.RawMessage) (map[string]json.RawMessage, bool) {
	if !isJSONObject(raw) {
		return nil, false
	}
	var members map[string]json.RawMessage
	if json.Unmarshal(raw, &members) != nil {
		return nil, false
	}
	return members, true
}

// exactTag reads a non-empty string tag with no surrounding space.
func exactTag(raw json.RawMessage) (string, bool) {
	var tag string
	if len(raw) == 0 || json.Unmarshal(raw, &tag) != nil {
		return "", false
	}
	return tag, tag != "" && strings.TrimSpace(tag) == tag
}

// DecodeMetaRealtimeAudio returns the base64 audio of an
// input_audio_buffer.append event (message.audio). Unknown fields are
// tolerated: this is the hot media path.
//
// The member is matched exactly, as the vendor would.
func DecodeMetaRealtimeAudio(payload []byte) (string, bool) {
	envelope, ok := exactMembers(payload)
	if !ok {
		return "", false
	}
	message, ok := exactMembers(envelope["message"])
	if !ok {
		return "", false
	}
	var audio string
	if json.Unmarshal(message["audio"], &audio) != nil || audio == "" {
		return "", false
	}
	return audio, true
}

// Encode is the session as the Router forwards it (to the connector, and on
// to the vendor), refused when it exceeds the 192 KiB carrier limit
// (protocol.MaxMetaRealtimeSessionBytes). Decoding bounds what the caller
// sent; this bounds what the Router sends after pinning, which is larger:
// the pinned formats and backend add bytes, and encoding expands some
// characters (U+2028 and U+2029 are always written as 6-byte escapes). HTML
// characters stay verbatim, so '<' is not tripled into \u003c.
func (s MetaRealtimeSession) Encode() (json.RawMessage, error) {
	encoded, err := marshalVerbatim(s)
	if err != nil {
		return nil, err
	}
	if len(encoded) > MaxMetaRealtimeHandshakeBytes {
		return nil, fmt.Errorf("session: %d bytes once pinned and encoded; at most %d", len(encoded), MaxMetaRealtimeHandshakeBytes)
	}
	return encoded, nil
}

// Encode is the handshake as the Router replays it on a regional handoff,
// where it is decoded again: refused past the handshake frame limit.
func (h MetaRealtimeHandshake) Encode() (json.RawMessage, error) {
	encoded, err := marshalVerbatim(h)
	if err != nil {
		return nil, err
	}
	if len(encoded) > MaxMetaRealtimeHandshakeBytes {
		return nil, fmt.Errorf("handshake: %d bytes once pinned and encoded; at most %d", len(encoded), MaxMetaRealtimeHandshakeBytes)
	}
	return encoded, nil
}

// marshalVerbatim is json.Marshal without HTML escaping. The setting reaches
// the raw members inside v too (encoding/json compacts json.RawMessage with
// the encoder's own escaping), so a caller's '<' stays one byte throughout.
func marshalVerbatim(v any) ([]byte, error) {
	var buf bytes.Buffer
	encoder := json.NewEncoder(&buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v); err != nil {
		return nil, err
	}
	return bytes.TrimSuffix(buf.Bytes(), []byte("\n")), nil
}
