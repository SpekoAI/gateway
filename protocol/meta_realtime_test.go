package protocol_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/SpekoAI/gateway/protocol"
)

func TestMetaRealtimeProtocolRouteAndControls(t *testing.T) {
	t.Parallel()
	meta := protocol.SpeechProtocolMetaRealtimeV1
	if !protocol.ValidSpeechProtocol(meta) {
		t.Fatal("meta.realtime.v1 must be valid")
	}
	if got := meta.PublicRoute(); got != "/v1/voice/realtime" {
		t.Fatalf("route = %q, want /v1/voice/realtime", got)
	}
	want := []string{
		"conversation.item.create",
		"delegation.item.create",
		"delegation.response.create",
		"input_audio_buffer.commit",
		"response.cancel",
		"response.create",
	}
	if got := protocol.ProviderControlTypes(meta); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("control types = %v, want %v", got, want)
	}
	// The media path, the handshake, and commands the vendor does not have
	// are never forwardable controls.
	for _, name := range []string{"input_audio_buffer.append", "session.update", "conversation.item.truncate", "input_audio_buffer.clear", "conversation.item.delete", "session.close"} {
		if protocol.ProviderControlAllowed(meta, name) {
			t.Fatalf("meta realtime must refuse %s", name)
		}
	}
	// Delegation controls stay Meta-only.
	if protocol.ProviderControlAllowed(protocol.SpeechProtocolOpenAIRealtimeV1, "delegation.item.create") {
		t.Fatal("openai realtime must refuse delegation.item.create")
	}
}

func TestMetaRealtimeControlRequiresMatchingMessageType(t *testing.T) {
	t.Parallel()
	meta := protocol.SpeechProtocolMetaRealtimeV1
	ok := protocol.ProviderControl{Type: "response.create", Payload: json.RawMessage(`{"event_id":"e1","type":"response.create","message":{"type":"response.create"}}`)}
	if err := ok.Validate(meta); err != nil {
		t.Fatalf("valid control refused: %v", err)
	}
	for name, payload := range map[string]string{
		"inner differs": `{"type":"response.create","message":{"type":"session.update"}}`,
		"no message":    `{"type":"response.create"}`,
		"message array": `{"type":"response.create","message":[]}`,
		"no inner type": `{"type":"response.create","message":{}}`,
	} {
		control := protocol.ProviderControl{Type: "response.create", Payload: json.RawMessage(payload)}
		if err := control.Validate(meta); err == nil {
			t.Fatalf("%s: control accepted", name)
		}
	}
}

func TestMetaRealtimeConfigureCarriesSessionOnlyOnItsProtocol(t *testing.T) {
	t.Parallel()
	media := protocol.MediaFormat{Encoding: "pcm_s16le", SampleRateHz: 24_000, Channels: 1}
	configure := protocol.VoiceSessionConfigure{
		Protocol:     protocol.SpeechProtocolMetaRealtimeV1,
		Media:        media,
		OutputMedia:  media,
		MetaRealtime: &protocol.MetaRealtimeOptions{Session: json.RawMessage(`{"instructions":"hi"}`)},
	}
	if err := configure.Validate(); err != nil {
		t.Fatalf("configure refused: %v", err)
	}
	options := configure.Options()
	if options.S2S == nil || options.S2S.MetaRealtime == nil || string(options.S2S.MetaRealtime.Session) != `{"instructions":"hi"}` {
		t.Fatalf("Options() dropped the session: %+v", options.S2S)
	}

	wrong := configure
	wrong.Protocol = protocol.SpeechProtocolOpenAIRealtimeV1
	if err := wrong.Validate(); err == nil {
		t.Fatal("a Meta session on another protocol must be refused")
	}
	scalar := configure
	scalar.MetaRealtime = &protocol.MetaRealtimeOptions{Session: json.RawMessage(`"hi"`)}
	if err := scalar.Validate(); err == nil {
		t.Fatal("a non-object session must be refused")
	}
	huge := configure
	huge.MetaRealtime = &protocol.MetaRealtimeOptions{Session: json.RawMessage(`{"instructions":"` + strings.Repeat("a", protocol.MaxMetaRealtimeSessionBytes) + `"}`)}
	if err := huge.Validate(); err == nil {
		t.Fatal("an oversized session must be refused")
	}
}

func TestMetaRealtimeEventTags(t *testing.T) {
	t.Parallel()
	if outer, inner, ok := protocol.MetaRealtimeEventTags([]byte(`{"type":"x","message":{"type":"response.create"}}`)); !ok || outer != "x" || inner != "response.create" {
		t.Fatalf("got %q %q %v", outer, inner, ok)
	}
	for _, payload := range []string{`{}`, `{"type":"x","message":null}`, `{"type":"x","message":{"type":""}}`, `{"message":{"type":"x"}}`, `[]`, `{"type":"x","message":{"type":" x "}}`} {
		if _, _, ok := protocol.MetaRealtimeEventTags([]byte(payload)); ok {
			t.Fatalf("%s: accepted", payload)
		}
	}
}

// The adapter re-checks every forwarded control with Validate, so it must
// read the type tags the way the vendor does: exactly, and once.
func TestMetaRealtimeControlRefusesAmbiguousTags(t *testing.T) {
	t.Parallel()
	for name, payload := range map[string]string{
		"case-folded inner type": `{"type":"response.create","message":{"type":"session.update","TYPE":"response.create"}}`,
		"case-folded outer type": `{"type":"session.update","TYPE":"response.create","message":{"type":"response.create"}}`,
		"case-folded message":    `{"type":"response.create","message":{"type":"session.update"},"MESSAGE":{"type":"response.create"}}`,
		"repeated inner type":    `{"type":"response.create","message":{"type":"session.update","type":"response.create"}}`,
		"padded inner type":      `{"type":"response.create","message":{"type":" response.create"}}`,
	} {
		control := protocol.ProviderControl{Type: "response.create", Payload: json.RawMessage(payload)}
		if err := control.Validate(protocol.SpeechProtocolMetaRealtimeV1); err == nil {
			t.Errorf("%s: accepted, want refused", name)
		}
	}
	plain := protocol.ProviderControl{Type: "response.create", Payload: json.RawMessage(`{"event_id":"e","type":"response.create","message":{"type":"response.create"}}`)}
	if err := plain.Validate(protocol.SpeechProtocolMetaRealtimeV1); err != nil {
		t.Fatalf("a plain control was refused: %v", err)
	}
}
