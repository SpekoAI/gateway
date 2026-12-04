package runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"math"

	"github.com/SpekoAI/gateway/protocol"
)

type anonymousFormatError string

func (e anonymousFormatError) Error() string { return string(e) }

const (
	anonymousRuntimeFormatError anonymousFormatError = "invalid_anonymous_runtime_events"
	anonymousTurnFormatError    anonymousFormatError = "invalid_anonymous_turn_events"
	anonymousRedaction                               = "redacted"
)

// A schema rejection on an anonymous endpoint means the receiver has
// rejected the entire batch before committing any events.
func anonymousFormatRejection(path string, body io.Reader) error {
	var expected anonymousFormatError
	switch path {
	case "/v1/anonymous-runtime-events":
		expected = anonymousRuntimeFormatError
	case "/v1/anonymous-turn-events":
		expected = anonymousTurnFormatError
	default:
		return nil
	}
	var envelope struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.NewDecoder(io.LimitReader(body, 1024)).Decode(&envelope); err != nil || envelope.Error.Code != string(expected) {
		return nil
	}
	return expected
}

func legacyAnonymousEvents(rejection error, events []protocol.Event) []protocol.Event {
	switch rejection {
	case anonymousRuntimeFormatError:
		return legacyAnonymousRuntime(events)
	case anonymousTurnFormatError:
		return legacyAnonymousTurns(events)
	default:
		return nil
	}
}

func legacyAnonymousRuntime(events []protocol.Event) []protocol.Event {
	legacy := make([]protocol.Event, 0, len(events))
	for _, event := range events {
		name := string(event.Type)
		switch event.Type {
		case protocol.EventError:
			name = "session.failed"
		case protocol.EventUsageObserved:
			event.Data = json.RawMessage(`{"provider_request_id":"redacted"}`)
		case "session.opened", protocol.EventSessionClosed, protocol.EventUsageReported, protocol.EventUsageFinalized, "agent.event":
		default:
			return nil
		}
		id := "tel_" + event.AttemptID + "_" + name
		if event.Type != protocol.EventSessionClosed {
			// Use the anonymous occurrence ID for a stable legacy suffix.
			digest := sha256.Sum256([]byte(event.EventID))
			id += "_" + hex.EncodeToString(digest[:8])
		}
		event.EventID = id
		legacy = append(legacy, event)
	}
	return legacy
}

func legacyAnonymousTurns(events []protocol.Event) []protocol.Event {
	legacy := make([]protocol.Event, 0, len(events))
	changed := false
	for _, event := range events {
		if event.Type != "conversation.started" && event.Type != "leg.attached" {
			legacy = append(legacy, event)
			continue
		}
		changed = true
		var marker struct {
			Seq    uint64 `json:"seq"`
			MonoMS *int64 `json:"mono_ms"`
			Kind   string `json:"kind"`
		}
		if err := json.Unmarshal(event.Data, &marker); err != nil || marker.Seq == 0 ||
			marker.Seq > math.MaxInt64 || marker.MonoMS == nil || *marker.MonoMS < 0 {
			return nil
		}
		data := map[string]any{"seq": marker.Seq, "mono_ms": *marker.MonoMS}
		if event.Type == "conversation.started" {
			data["integration"] = anonymousRedaction
			data["integration_version"] = anonymousRedaction
		} else {
			data["kind"] = marker.Kind
			switch marker.Kind {
			case "stt", "tts":
				data["session_id"] = anonymousRedaction
				data["attempt_id"] = anonymousRedaction
			case "llm":
				data["request_id"] = anonymousRedaction
			case "evaluation":
				// The older receiver has no evaluation marker.
				continue
			default:
				return nil
			}
		}
		event.Data, _ = json.Marshal(data)
		legacy = append(legacy, event)
	}
	if !changed {
		return nil
	}
	return legacy
}
