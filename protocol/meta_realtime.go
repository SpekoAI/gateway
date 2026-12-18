package protocol

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/SpekoAI/gateway/internal/jsonkeys"
)

// MaxMetaRealtimeSessionBytes bounds the Muse Realtime Voice handshake
// session forwarded from the public /v1/voice/realtime socket.
// relayapi.MaxMetaRealtimeHandshakeBytes mirrors it on the whole first
// frame, so a session the route accepts always fits through here; the two
// must move together. The vendor's own limits (16,384 instruction tokens,
// 4,096 delegation-instruction tokens, 8,192 history tokens) sit well below
// it in every script.
const MaxMetaRealtimeSessionBytes = 192 << 10

// MetaRealtimeOptions carries the caller's own Muse Realtime Voice handshake
// session from the public /v1/voice/realtime socket through to the adapter.
//
// Like BidiOptions it exists because the route is native passthrough: the
// caller wrote a vendor session object, the Router validated and bounded it,
// and the adapter must send THAT. The model and the credential are not taken
// from here: the adapter pins the admitted model and the connector's own key,
// and it pins both audio formats to the one rate the vendor speaks.
type MetaRealtimeOptions struct {
	// Session is the validated handshake `session` object, forwarded verbatim
	// apart from the pinned audio formats.
	Session json.RawMessage `json:"session,omitempty"`
}

// Validate bounds the forwarded session document.
func (o MetaRealtimeOptions) Validate() error {
	if len(o.Session) > MaxMetaRealtimeSessionBytes {
		return fmt.Errorf("session: at most %d bytes", MaxMetaRealtimeSessionBytes)
	}
	if len(o.Session) > 0 && !isJSONObject(o.Session) {
		return fmt.Errorf("session: must be a JSON object")
	}
	return nil
}

// MetaRealtimeEventTags returns a Muse Realtime Voice event's two type tags:
// the envelope's and the one inside its message object, which is the one the
// vendor acts on. Both are read exactly as the vendor reads them: ok is false
// when any object in the frame names a member twice, exactly or in another
// case (encoding/json would match either), when the frame has no message
// object, or when either tag is missing, empty or padded with space.
func MetaRealtimeEventTags(payload []byte) (outer, inner string, ok bool) {
	if jsonkeys.Unambiguous(payload) != nil {
		return "", "", false
	}
	var envelope map[string]json.RawMessage
	if !isJSONObject(payload) || json.Unmarshal(payload, &envelope) != nil || !isJSONObject(envelope["message"]) {
		return "", "", false
	}
	var message map[string]json.RawMessage
	if json.Unmarshal(envelope["message"], &message) != nil {
		return "", "", false
	}
	outer, okOuter := exactTypeTag(envelope["type"])
	inner, okInner := exactTypeTag(message["type"])
	return outer, inner, okOuter && okInner
}

func exactTypeTag(raw json.RawMessage) (string, bool) {
	var tag string
	if len(raw) == 0 || json.Unmarshal(raw, &tag) != nil {
		return "", false
	}
	return tag, tag != "" && strings.TrimSpace(tag) == tag
}
