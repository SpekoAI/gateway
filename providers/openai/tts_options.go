package openai

import (
	"strings"

	"github.com/SpekoAI/gateway/protocol"
)

// The caller-tunable OpenAI synthesis settings are CreateSpeechRequest's
// instructions ("Control the voice of your generated audio with additional
// instructions. Does not work with tts-1 or tts-1-hd.") and speed ("The speed
// of the generated audio. Select a value from 0.25 to 4.0. 1.0 is the
// default."), which the schema puts on every speech model.
// developers.openai.com/api/docs/api-reference/audio/createSpeech, read 2026-12-06.
const (
	ttsSpeedKey = "speed"
	ttsMinSpeed = 0.25
	ttsMaxSpeed = 4.0
)

// TTSNeutral is how OpenAI takes the SDKs' neutral settings: a speed on every
// model, and instructions on every model but tts-1 and tts-1-hd.
var TTSNeutral = protocol.TtsNeutral{
	Speed: &protocol.TtsNeutralSpeed{Key: ttsSpeedKey, Min: ttsMinSpeed, Max: ttsMaxSpeed},
	Instructions: &protocol.TtsNeutralInstructions{
		Key:              protocol.TtsInstructionsKey,
		TtsNeutralModels: protocol.TtsNeutralModels{ExceptModels: []string{"tts-1"}},
	},
}

// TTSOptions is every option ValidateTTSOptions takes (ttsoptions Options).
var TTSOptions = map[string]protocol.TtsOption{
	protocol.TtsInstructionsKey: {Type: protocol.TtsTypeInstructions, TtsNeutralModels: TTSNeutral.Instructions.TtsNeutralModels},
	ttsSpeedKey: func() protocol.TtsOption {
		min, max := protocol.TtsRange(ttsMinSpeed, ttsMaxSpeed)
		return protocol.TtsOption{Type: protocol.TtsTypeNumber, Min: min, Max: max}
	}(),
}

// ValidateTTSOptions reports whether every setting addressed to OpenAI can be
// honored by this model. Shared by the local gateway's route check, the relay
// edge's routing check, and the adapter itself.
func ValidateTTSOptions(model string, settings map[string]any) error {
	_, _, err := ttsSettings(model, settings)
	return err
}

// ttsSettings validates settings and returns the instructions and the speed
// to send: "" and 0 where the caller set none.
func ttsSettings(model string, settings map[string]any) (string, float64, error) {
	for key := range settings {
		if key != protocol.TtsInstructionsKey && key != ttsSpeedKey {
			return "", 0, refuseTTS(key, "OpenAI TTS accepts only instructions and speed")
		}
	}
	instructions := ""
	if raw, ok := settings[protocol.TtsInstructionsKey]; ok {
		text, ok := raw.(string)
		if !ok || !protocol.ValidTtsInstructions(text) {
			return "", 0, refuseTTS(protocol.TtsInstructionsKey, "must be a string of at most 4096 characters")
		}
		if !TTSNeutral.Instructions.Serves(model) {
			return "", 0, refuseTTS(protocol.TtsInstructionsKey, "tts-1 and tts-1-hd take no instructions")
		}
		instructions = strings.TrimSpace(text)
	}
	speed := 0.0
	if raw, ok := settings[ttsSpeedKey]; ok {
		number, ok := protocol.TtsOptionNumber(raw)
		if !ok || !(number >= ttsMinSpeed && number <= ttsMaxSpeed) {
			return "", 0, refuseTTS(ttsSpeedKey, "must be a number from 0.25 to 4")
		}
		speed = number
	}
	return instructions, speed, nil
}

func refuseTTS(key, detail string) *protocol.TtsOptionError {
	return &protocol.TtsOptionError{Provider: "openai", Key: key, Detail: detail}
}
