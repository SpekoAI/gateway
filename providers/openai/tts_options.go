package openai

import (
	"strings"

	"github.com/SpekoAI/gateway/protocol"
)

// The one caller-tunable OpenAI synthesis setting is CreateSpeechRequest's
// instructions: "Control the voice of your generated audio with additional
// instructions. Does not work with tts-1 or tts-1-hd."
// platform.openai.com/docs/api-reference/audio/createSpeech

// TTSNeutral is how OpenAI takes the SDKs' neutral settings: instructions on
// every model but tts-1 and tts-1-hd, and no speed (the speed parameter is
// not honored by gpt-4o-mini-tts).
var TTSNeutral = protocol.TtsNeutral{
	Instructions: &protocol.TtsNeutralInstructions{
		Key:              protocol.TtsInstructionsKey,
		TtsNeutralModels: protocol.TtsNeutralModels{ExceptModels: []string{"tts-1"}},
	},
}

// TTSOptions is every option ValidateTTSOptions takes (ttsoptions Options).
var TTSOptions = map[string]protocol.TtsOption{
	protocol.TtsInstructionsKey: {Type: protocol.TtsTypeInstructions, TtsNeutralModels: TTSNeutral.Instructions.TtsNeutralModels},
}

// ValidateTTSOptions reports whether every setting addressed to OpenAI can be
// honored by this model. Shared by the local gateway's route check, the relay
// edge's routing check, and the adapter itself.
func ValidateTTSOptions(model string, settings map[string]any) error {
	_, err := ttsInstructions(model, settings)
	return err
}

// ttsInstructions validates settings and returns the instructions to send, or
// "" when the caller set none.
func ttsInstructions(model string, settings map[string]any) (string, error) {
	for key := range settings {
		if key != protocol.TtsInstructionsKey {
			return "", refuseTTS(key, "OpenAI TTS accepts only instructions")
		}
	}
	raw, ok := settings[protocol.TtsInstructionsKey]
	if !ok {
		return "", nil
	}
	text, ok := raw.(string)
	if !ok || !protocol.ValidTtsInstructions(text) {
		return "", refuseTTS(protocol.TtsInstructionsKey, "must be a string of at most 4096 characters")
	}
	if !TTSNeutral.Instructions.Serves(model) {
		return "", refuseTTS(protocol.TtsInstructionsKey, "tts-1 and tts-1-hd take no instructions")
	}
	return strings.TrimSpace(text), nil
}

func refuseTTS(key, detail string) *protocol.TtsOptionError {
	return &protocol.TtsOptionError{Provider: "openai", Key: key, Detail: detail}
}
