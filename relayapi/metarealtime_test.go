package relayapi_test

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"

	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/relayapi"
)

func TestMetaRealtimeRouteMatchesProtocol(t *testing.T) {
	t.Parallel()
	if got := protocol.SpeechProtocolMetaRealtimeV1.PublicRoute(); got != relayapi.MetaRealtimeRoutePath {
		t.Fatalf("protocol route %q != relayapi route %q", got, relayapi.MetaRealtimeRoutePath)
	}
	if relayapi.MaxMetaRealtimeHandshakeBytes != protocol.MaxMetaRealtimeSessionBytes {
		t.Fatal("the handshake frame bound must equal the forwarded session bound")
	}
}

// The fixture's frames are what a vendor client actually sends and receives;
// each must satisfy the published schema, and the handshake must decode and
// validate under the Router's own strict decoder.
func TestMetaRealtimeMessageSamplesMatchAsyncAPI(t *testing.T) {
	t.Parallel()
	doc := loadSpecDoc(t, "asyncapi.json")
	var frames []json.RawMessage
	decodeFixture(t, "ws-meta-realtime-messages.json", &frames)
	if len(frames) < 3 {
		t.Fatalf("fixture too short: %d frames", len(frames))
	}
	handshake, err := relayapi.DecodeMetaRealtimeHandshake(frames[0])
	if err != nil {
		t.Fatalf("decode handshake: %v", err)
	}
	if err := handshake.Validate(); err != nil {
		t.Fatalf("validate handshake: %v", err)
	}
	doc.validateAgainst(t, "MetaRealtimeHandshake", frames[0], "frame 0")
	for i, frame := range frames[1:] {
		path := "frame " + strconv.Itoa(i+1)
		var tagged struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(frame, &tagged); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if tagged.Type == relayapi.ErrorEventType {
			doc.validateAgainst(t, "ErrorEvent", frame, path)
			continue
		}
		doc.validateAgainst(t, "MetaRealtimeEvent", frame, path)
		if _, _, ok := relayapi.MetaRealtimeEventTypes(frame); !ok {
			t.Fatalf("%s: both type tags must be readable", path)
		}
	}
	if audio, ok := relayapi.DecodeMetaRealtimeAudio(frames[1]); !ok || audio != "AAAAAA==" {
		t.Fatalf("append audio = %q %v", audio, ok)
	}
}

func TestMetaRealtimeHandshakeDecodeIsStrict(t *testing.T) {
	t.Parallel()
	for name, frame := range map[string]string{
		"unknown top-level": `{"model":"muse-realtime-voice-1.0","session":{},"extra":1}`,
		"unknown session":   `{"model":"muse-realtime-voice-1.0","session":{"tools":[]}}`,
		"unknown audio":     `{"model":"muse-realtime-voice-1.0","session":{"audio":{"input":{"noise":true}}}}`,
		"trailing content":  `{"model":"muse-realtime-voice-1.0","session":{}}{}`,
		"not an object":     `[]`,
	} {
		if _, err := relayapi.DecodeMetaRealtimeHandshake([]byte(frame)); err == nil {
			t.Fatalf("%s: decoded", name)
		}
	}
	big := `{"model":"muse-realtime-voice-1.0","session":{"instructions":"` + strings.Repeat("a", relayapi.MaxMetaRealtimeHandshakeBytes) + `"}}`
	if _, err := relayapi.DecodeMetaRealtimeHandshake([]byte(big)); err == nil {
		t.Fatal("oversized frame decoded")
	}
}

func TestMetaRealtimeHandshakeValidate(t *testing.T) {
	t.Parallel()
	valid := func() relayapi.MetaRealtimeHandshake {
		handshake, err := relayapi.DecodeMetaRealtimeHandshake([]byte(`{"model":"muse-realtime-voice-1.0","session":{}}`))
		if err != nil {
			t.Fatal(err)
		}
		return handshake
	}
	if err := valid().Validate(); err != nil {
		t.Fatalf("minimal handshake refused: %v", err)
	}
	for name, frame := range map[string]string{
		"auto model":         `{"model":"auto","session":{}}`,
		"empty model":        `{"model":" ","session":{}}`,
		"16 kHz input":       `{"model":"m","session":{"audio":{"input":{"format":{"type":"audio/pcm","rate":16000}}}}}`,
		"mulaw output":       `{"model":"m","session":{"audio":{"output":{"format":{"type":"audio/pcmu","rate":24000}}}}}`,
		"bad vad":            `{"model":"m","session":{"audio":{"input":{"turn_detection":{"vad_settings":{"type":"server_vad"}}}}}}`,
		"bad delay":          `{"model":"m","session":{"audio":{"input":{"turn_detection":{"vad_settings":{"type":"native_vad","endpointing_delay_ms":500}}}}}}`,
		"delay on manual":    `{"model":"m","session":{"audio":{"input":{"turn_detection":{"vad_settings":{"type":"manual_endpointing","endpointing_delay_ms":600}}}}}}`,
		"voice with space":   `{"model":"m","session":{"audio":{"output":{"voice":"r ain"}}}}`,
		"zero max tokens":    `{"model":"m","session":{"max_output_tokens":0}}`,
		"lowercase client":   `{"model":"m","session":{"delegation":{"type":"client"}}}`,
		"client responses":   `{"model":"m","session":{"delegation":{"type":"CLIENT","responses":{"model":"muse-ember-1.1"}}}}`,
		"responses scalar":   `{"model":"m","session":{"delegation":{"type":"RESPONSES","responses":"x"}}}`,
		"untyped tool":       `{"model":"m","session":{"delegation":{"type":"RESPONSES","responses":{"tools":[{"name":"f"}]}}}}`,
		"history role":       `{"model":"m","session":{"preseeded_history":[{"role":"system","text":"x"}]}}`,
		"empty history text": `{"model":"m","session":{"preseeded_history":[{"role":"user","text":" "}]}}`,
		"auth scalar":        `{"model":"m","authorization":"Bearer x","session":{}}`,
	} {
		handshake, err := relayapi.DecodeMetaRealtimeHandshake([]byte(frame))
		if err != nil {
			t.Fatalf("%s: decode: %v", name, err)
		}
		if err := handshake.Validate(); err == nil {
			t.Fatalf("%s: validated", name)
		}
	}
}

func TestMetaRealtimeResponsesSummaryAndPinnedAudio(t *testing.T) {
	t.Parallel()
	handshake, err := relayapi.DecodeMetaRealtimeHandshake([]byte(`{"model":"muse-realtime-voice-1.0","session":{"audio":{"output":{"voice":"rain"}},"delegation":{"type":"RESPONSES","responses":{"model":"muse-ember-1.1","tools":[{"type":"function","name":"get_weather"},{"type":"web_search"}]}}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if err := handshake.Validate(); err != nil {
		t.Fatal(err)
	}
	if handshake.Session.DelegationType() != relayapi.MetaRealtimeDelegationResponses || handshake.Session.Voice() != "rain" {
		t.Fatalf("delegation %q voice %q", handshake.Session.DelegationType(), handshake.Session.Voice())
	}
	summary, err := handshake.Session.Delegation.ResponsesSummary()
	if err != nil || summary.Model != "muse-ember-1.1" || strings.Join(summary.ToolTypes, ",") != "function,web_search" {
		t.Fatalf("summary = %+v, %v", summary, err)
	}

	pinned := handshake.Session.WithPinnedAudio()
	if pinned.Audio.Input.Format.Rate != relayapi.MetaRealtimeSampleRateHz || pinned.Audio.Output.Format.Type != relayapi.MetaRealtimeAudioFormatType {
		t.Fatalf("formats not pinned: %+v", pinned.Audio)
	}
	if pinned.Audio.Output.Voice != "rain" {
		t.Fatal("pinning must keep the voice")
	}
	if handshake.Session.Audio.Input != nil {
		t.Fatal("pinning must not mutate the original session")
	}
	// The pinned session survives a strict round trip, so the adapter can
	// forward exactly what the Router validated.
	raw, err := json.Marshal(pinned)
	if err != nil {
		t.Fatal(err)
	}
	again, err := relayapi.DecodeMetaRealtimeHandshake([]byte(`{"model":"m","session":` + string(raw) + `}`))
	if err != nil {
		t.Fatalf("pinned session does not decode strictly: %v", err)
	}
	if err := again.Validate(); err != nil {
		t.Fatalf("pinned session does not validate: %v", err)
	}
}

func TestMetaRealtimeEventTypes(t *testing.T) {
	t.Parallel()
	outer, inner, ok := relayapi.MetaRealtimeEventTypes([]byte(`{"type":"response.create","message":{"type":"response.cancel"}}`))
	if !ok || outer != "response.create" || inner != "response.cancel" {
		t.Fatalf("got %q %q %v", outer, inner, ok)
	}
	for _, frame := range []string{`{"type":"x"}`, `{"message":{"type":"x"}}`, `{"type":"x","message":null}`, `nope`} {
		if _, _, ok := relayapi.MetaRealtimeEventTypes([]byte(frame)); ok {
			t.Fatalf("%s: accepted", frame)
		}
	}
	if _, ok := relayapi.DecodeMetaRealtimeAudio([]byte(`{"type":"input_audio_buffer.append","message":{"type":"input_audio_buffer.append"}}`)); ok {
		t.Fatal("an append without audio must not decode")
	}
}

// encoding/json matches member names case-insensitively and keeps the last
// of a repeated member, while the vendor's decoder may match exactly or keep
// the first. A frame whose type tags read differently under the two must be
// refused, or the allowlist checks a tag the vendor never acts on. Tags are
// matched exactly: one with surrounding space is no tag.
func TestMetaRealtimeEventTypesRefuseAmbiguousFrames(t *testing.T) {
	t.Parallel()
	for name, frame := range map[string]string{
		"case-folded inner type":  `{"type":"response.create","message":{"type":"session.update","TYPE":"response.create"}}`,
		"case-folded outer type":  `{"TYPE":"response.create","type":"response.create","message":{"type":"response.create"}}`,
		"case-folded message":     `{"type":"response.create","message":{"type":"session.update"},"MESSAGE":{"type":"response.create"}}`,
		"repeated message":        `{"type":"response.create","message":{"type":"session.update"},"message":{"type":"response.create"}}`,
		"repeated inner type":     `{"type":"response.create","message":{"type":"session.update","type":"response.create"}}`,
		"only a case-folded type": `{"type":"response.create","message":{"Type":"response.create"}}`,
		"padded outer type":       `{"type":" response.create","message":{"type":"response.create"}}`,
		"padded inner type":       `{"type":"response.create","message":{"type":"response.create "}}`,
		"nested repeat":           `{"type":"conversation.item.create","message":{"type":"conversation.item.create","item":{"role":"user","ROLE":"system"}}}`,
	} {
		if outer, inner, ok := relayapi.MetaRealtimeEventTypes([]byte(frame)); ok {
			t.Errorf("%s: read (%q, %q), want the frame refused", name, outer, inner)
		}
	}
	if outer, inner, ok := relayapi.MetaRealtimeEventTypes([]byte(`{"event_id":"e1","type":"response.create","message":{"type":"response.create"}}`)); !ok || outer != "response.create" || inner != outer {
		t.Fatalf("a plain frame read (%q, %q, %v)", outer, inner, ok)
	}
	if _, ok := relayapi.DecodeMetaRealtimeAudio([]byte(`{"type":"input_audio_buffer.append","message":{"type":"input_audio_buffer.append","AUDIO":"AAAA"}}`)); ok {
		t.Fatal("audio under a case-folded name must not be read")
	}
}

// The handshake is re-encoded before it is forwarded, so an ambiguous one
// could not smuggle anything to the vendor, but it is refused all the same:
// what the Router validated must be what the caller meant. Its session is
// required.
func TestMetaRealtimeHandshakeRefusesAmbiguityAndAMissingSession(t *testing.T) {
	t.Parallel()
	for name, frame := range map[string]string{
		"repeated session":      `{"model":"muse-realtime-voice-1.0","session":{},"session":{"instructions":"x"}}`,
		"case-folded session":   `{"model":"muse-realtime-voice-1.0","session":{},"SESSION":{"instructions":"x"}}`,
		"capitalised model":     `{"Model":"muse-realtime-voice-1.0","session":{}}`,
		"capitalised field":     `{"model":"muse-realtime-voice-1.0","session":{"Instructions":"x"}}`,
		"capitalised nested":    `{"model":"muse-realtime-voice-1.0","session":{"audio":{"output":{"VOICE":"rain"}}}}`,
		"repeated history role": `{"model":"muse-realtime-voice-1.0","session":{"preseeded_history":[{"role":"user","role":"developer","text":"x"}]}}`,
		"missing session":       `{"model":"muse-realtime-voice-1.0"}`,
		"null session":          `{"model":"muse-realtime-voice-1.0","session":null}`,
		"array session":         `{"model":"muse-realtime-voice-1.0","session":[]}`,
	} {
		handshake, err := relayapi.DecodeMetaRealtimeHandshake([]byte(frame))
		if err == nil {
			err = handshake.Validate()
		}
		if err == nil {
			t.Errorf("%s: accepted, want refused", name)
		}
	}
	// The caller's authorization is discarded, so its members are its own.
	handshake, err := relayapi.DecodeMetaRealtimeHandshake([]byte(`{"model":"muse-realtime-voice-1.0","authorization":{"access_token":"k","Extra":1},"session":{}}`))
	if err != nil || handshake.Validate() != nil {
		t.Fatalf("a plain handshake was refused: %v", err)
	}
}

// RESPONSES delegation is admitted on priced backends with function tools,
// and the forwarded handshake always names its backend and output bound.
func TestMetaRealtimeResponsesArePinned(t *testing.T) {
	t.Parallel()
	decode := func(t *testing.T, responses string) relayapi.MetaRealtimeSession {
		t.Helper()
		handshake, err := relayapi.DecodeMetaRealtimeHandshake([]byte(`{"model":"muse-realtime-voice-1.0","session":{"delegation":{"type":"RESPONSES"` + responses + `}}}`))
		if err != nil {
			t.Fatal(err)
		}
		if err := handshake.Validate(); err != nil {
			t.Fatal(err)
		}
		return handshake.Session
	}
	pinned, summary, err := decode(t, "").WithPinnedResponses()
	if err != nil || summary.Model != "muse-ember-1.1" || summary.MaxOutputTokens != 8192 {
		t.Fatalf("defaults: %+v, %v", summary, err)
	}
	if got := string(pinned.Delegation.Responses); got != `{"max_output_tokens":8192,"model":"muse-ember-1.1"}` {
		t.Fatalf("pinned responses = %s", got)
	}
	pinned, summary, err = decode(t, `,"responses":{"model":"muse-spark-1.3","max_output_tokens":512,"reasoning":{"effort":"low"},"tools":[{"type":"function","name":"f","parameters":{"type":"object"}}]}`).WithPinnedResponses()
	if err != nil || summary.Model != "muse-spark-1.3" || summary.MaxOutputTokens != 512 || !strings.Contains(string(pinned.Delegation.Responses), `"reasoning":{"effort":"low"}`) {
		t.Fatalf("explicit: %+v, %s, %v", summary, pinned.Delegation.Responses, err)
	}
	for name, responses := range map[string]string{
		"unpriced model": `,"responses":{"model":"muse-other-9"}`,
		"web search":     `,"responses":{"tools":[{"type":"web_search"}]}`,
	} {
		if _, _, err := decode(t, responses).WithPinnedResponses(); !errors.Is(err, relayapi.ErrMetaRealtimeResponsesUnsupported) {
			t.Errorf("%s: err = %v, want unsupported", name, err)
		}
	}
	if _, err := relayapi.DecodeMetaRealtimeHandshake([]byte(`{"model":"muse-realtime-voice-1.0","session":{"delegation":{"type":"RESPONSES","responses":{"max_output_tokens":0}}}}`)); err == nil {
		handshake, _ := relayapi.DecodeMetaRealtimeHandshake([]byte(`{"model":"muse-realtime-voice-1.0","session":{"delegation":{"type":"RESPONSES","responses":{"max_output_tokens":0}}}}`))
		if handshake.Validate() == nil {
			t.Error("a zero max_output_tokens was accepted")
		}
	}
	// A session without RESPONSES is untouched.
	plain := relayapi.MetaRealtimeSession{Instructions: "x"}
	if same, summary, err := plain.WithPinnedResponses(); err != nil || summary.Model != "" || same.Instructions != "x" {
		t.Fatalf("plain session: %+v %v", summary, err)
	}
}

// The RESPONSES object's own member names are matched exactly, so a caller's
// MODEL cannot slip past the edge and collide with the pinned model after
// admission. Names below it (a tool's JSON Schema) stay the caller's own.
func TestMetaRealtimeHandshakeRefusesMiscasedResponsesFields(t *testing.T) {
	t.Parallel()
	for _, responses := range []string{
		`{"MODEL":"muse-spark-1.3"}`,
		`{"Max_Output_Tokens":100}`,
		`{"model":"muse-ember-1.1","Tools":[]}`,
	} {
		raw := `{"model":"muse-realtime-voice-1.0","session":{"delegation":{"type":"RESPONSES","responses":` + responses + `}}}`
		if _, err := relayapi.DecodeMetaRealtimeHandshake([]byte(raw)); err == nil {
			t.Errorf("responses %s was accepted", responses)
		}
	}
	schema := `{"model":"muse-realtime-voice-1.0","session":{"delegation":{"type":"RESPONSES","responses":{"tools":[{"type":"function","name":"lookup","parameters":{"type":"object","properties":{"cityName":{"type":"string"}}}}]}}}}`
	if _, err := relayapi.DecodeMetaRealtimeHandshake([]byte(schema)); err != nil {
		t.Errorf("a tool schema's own names must pass: %v", err)
	}
}

// A tool schema nested 8,000 levels deep (48 KiB) is refused before any
// decode, at the bounded nesting depth.
func TestMetaRealtimeHandshakeRefusesDeepNesting(t *testing.T) {
	t.Parallel()
	schema := strings.Repeat(`{"a":`, 8000) + `null` + strings.Repeat(`}`, 8000)
	raw := `{"model":"muse-realtime-voice-1.0","session":{"delegation":{"type":"RESPONSES","responses":{"tools":[{"type":"function","name":"deep","parameters":` + schema + `}]}}}}`
	if _, err := relayapi.DecodeMetaRealtimeHandshake([]byte(raw)); err == nil || !strings.Contains(err.Error(), "nests deeper") {
		t.Fatalf("deep handshake: %v", err)
	}
}

// The pinned session is re-encoded for the connector, and the carrier caps
// it at 192 KiB. Encoding keeps HTML characters verbatim, so 40,000 '<' stay
// 40,000 bytes instead of becoming 240,000 (\u003c), and the size is checked
// on the encoded bytes, which catches what encoding still expands: U+2028 is
// always written as a 6-byte escape.
func TestMetaRealtimeSessionEncodesWithinTheCarrierLimit(t *testing.T) {
	t.Parallel()
	pinned := func(instructions, delegationInstructions string) (relayapi.MetaRealtimeHandshake, relayapi.MetaRealtimeSession) {
		t.Helper()
		// Written by hand: the characters arrive raw, as a client sends them.
		raw := `{"model":"muse-realtime-voice-1.0","session":{"instructions":"` + instructions + `","delegation_instructions":"` + delegationInstructions + `"}}`
		handshake, err := relayapi.DecodeMetaRealtimeHandshake([]byte(raw))
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		withResponses, _, err := handshake.Session.WithPinnedResponses()
		if err != nil {
			t.Fatal(err)
		}
		return handshake, withResponses.WithPinnedAudio()
	}
	handshake, session := pinned(strings.Repeat("<", 40_000), "")
	encoded, err := session.Encode()
	if err != nil {
		t.Fatalf("40,000 '<': %v", err)
	}
	if len(encoded) > relayapi.MaxMetaRealtimeHandshakeBytes || !strings.Contains(string(encoded), strings.Repeat("<", 40_000)) {
		t.Fatalf("encoded session is %d bytes, want the '<' verbatim", len(encoded))
	}
	handshake.Session = session
	if replay, err := handshake.Encode(); err != nil || len(replay) > relayapi.MaxMetaRealtimeHandshakeBytes {
		t.Fatalf("replay handshake: %d bytes, %v", len(replay), err)
	}
	_, expanded := pinned(strings.Repeat("\u2028", 32_000), strings.Repeat("\u2028", 2_000))
	if encoded, err := expanded.Encode(); err == nil {
		t.Fatalf("a session encoding to %d bytes passed the carrier limit", len(encoded))
	}
}
