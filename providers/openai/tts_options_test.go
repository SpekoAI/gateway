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
	text, speed, err := ttsSettings("gpt-4o-mini-tts", map[string]any{"instructions": " Speak warmly.\nSlow down for numbers. "})
	if err != nil || text != "Speak warmly.\nSlow down for numbers." || speed != 0 {
		t.Fatalf("instructions = %q, speed %g, %v", text, speed, err)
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
		{"pitch": 1.2},
		{"instructions": 7.0},
		{"instructions": strings.Repeat("x", protocol.MaxTtsInstructions+1)},
	} {
		if _, _, err := ttsSettings("gpt-4o-mini-tts", settings); !errors.As(err, &refusal) {
			t.Fatalf("settings %v = %v, want a refusal", settings, err)
		}
	}
	for _, model := range []string{"tts-1", "tts-1-hd"} {
		if err := ValidateTTSOptions(model, map[string]any{"instructions": "Speak warmly."}); !errors.As(err, &refusal) {
			t.Fatalf("%s instructions = %v, want a refusal", model, err)
		}
	}
}

// The speed rides CreateSpeechRequest.speed on every model, tts-1 and tts-1-hd
// included, and stays off the request when the caller set none.
func TestTTSSpeedRidesTheSpeechRequestOnEveryModel(t *testing.T) {
	t.Parallel()
	for _, model := range []string{"gpt-4o-mini-tts", "tts-1", "tts-1-hd"} {
		for _, value := range []any{0.25, 1.25, 4.0, 2} {
			_, speed, err := ttsSettings(model, map[string]any{"speed": value})
			want, _ := protocol.TtsOptionNumber(value)
			if err != nil || speed != want {
				t.Fatalf("%s speed %v = %g, %v", model, value, speed, err)
			}
		}
	}
	body, _ := json.Marshal(ttsSpeechRequest{Model: "tts-1", Input: "Hi", Voice: "coral", Speed: 1.25})
	if !strings.Contains(string(body), `"speed":1.25`) {
		t.Fatalf("request = %s", body)
	}
	var refusal *protocol.TtsOptionError
	for _, value := range []any{0.24, 4.01, "fast", true, nil} {
		err := ValidateTTSOptions("tts-1", map[string]any{"speed": value})
		if !errors.As(err, &refusal) || refusal.Key != "speed" || refusal.Detail != "must be a number from 0.25 to 4" {
			t.Fatalf("speed %v = %v, want a refusal naming the range", value, err)
		}
	}
}
