package openai

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/SpekoAI/gateway/protocol"
)

func TestTTSInstructionsRideTheSpeechRequestOnModelsThatTakeThem(t *testing.T) {
	t.Parallel()
	text, err := ttsInstructions("gpt-4o-mini-tts", map[string]any{"instructions": " Speak warmly.\nSlow down for numbers. "})
	if err != nil || text != "Speak warmly.\nSlow down for numbers." {
		t.Fatalf("instructions = %q, %v", text, err)
	}
	body, _ := json.Marshal(ttsSpeechRequest{Model: "gpt-4o-mini-tts", Input: "Hi", Voice: "coral", Instructions: text})
	if !strings.Contains(string(body), `"instructions":"Speak warmly.\nSlow down for numbers."`) {
		t.Fatalf("request = %s", body)
	}
	none, _ := json.Marshal(ttsSpeechRequest{Model: "gpt-4o-mini-tts", Input: "Hi", Voice: "coral"})
	if strings.Contains(string(none), "instructions") {
		t.Fatalf("no instructions must leave the field off: %s", none)
	}
	var refusal *protocol.TtsOptionError
	for _, settings := range []map[string]any{
		{"speed": 1.2},
		{"instructions": 7.0},
		{"instructions": strings.Repeat("x", protocol.MaxTtsInstructions+1)},
	} {
		if _, err := ttsInstructions("gpt-4o-mini-tts", settings); !errors.As(err, &refusal) {
			t.Fatalf("settings %v = %v, want a refusal", settings, err)
		}
	}
	for _, model := range []string{"tts-1", "tts-1-hd"} {
		if err := ValidateTTSOptions(model, map[string]any{"instructions": "Speak warmly."}); !errors.As(err, &refusal) {
			t.Fatalf("%s instructions = %v, want a refusal", model, err)
		}
	}
}
