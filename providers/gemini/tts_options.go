package gemini

import (
	"strings"

	"github.com/SpekoAI/gateway/protocol"
)

// The one caller-tunable Gemini synthesis setting is a voice direction,
// spelled provider_options.gemini.instructions. The stable 3.8 pair reads its
// input as a verbatim transcript, so the direction rides the part's
// speechMetadata.style; the preview refuses speechMetadata and takes the
// direction as a prefix, '{instructions}:\n"{text}"', as LiveKit's Gemini TTS
// plugin sends it (ai.google.dev/gemini-api/docs/speech-generation).

// TTSNeutral is how Gemini takes the SDKs' neutral settings: instructions on
// every model it serves, and no speed.
var TTSNeutral = protocol.TtsNeutral{
	Instructions: &protocol.TtsNeutralInstructions{Key: protocol.TtsInstructionsKey},
}

// TTSOptions is every option ValidateTTSOptions takes (ttsoptions Options).
var TTSOptions = map[string]protocol.TtsOption{
	protocol.TtsInstructionsKey: {Type: protocol.TtsTypeInstructions},
}

// ttsStyleModels take the direction in speechMetadata.style.
var ttsStyleModels = map[string]struct{}{TTSModelFlash38: {}, TTSModelFlashLite38: {}}

// ValidateTTSOptions reports whether every setting addressed to Gemini can be
// honored. Shared by the local gateway's route check, the relay edge's
// routing check, and the adapter itself.
func ValidateTTSOptions(_ string, settings map[string]any) error {
	_, err := ttsInstructions(settings)
	return err
}

// ttsInstructions validates settings and returns the direction to send, or ""
// when the caller set none.
func ttsInstructions(settings map[string]any) (string, error) {
	for key := range settings {
		if key != protocol.TtsInstructionsKey {
			return "", refuseTTS(key, "Gemini TTS accepts only instructions")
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
	return strings.TrimSpace(text), nil
}

// ttsPart is the request's one content part: the text, directed as the model
// takes a direction.
func ttsPart(model, instructions, text string) map[string]any {
	if instructions == "" {
		return map[string]any{"text": text}
	}
	if _, style := ttsStyleModels[model]; style {
		return map[string]any{"text": text, "speechMetadata": map[string]any{"style": instructions}}
	}
	return map[string]any{"text": instructions + ":\n\"" + text + "\""}
}

func refuseTTS(key, detail string) *protocol.TtsOptionError {
	return &protocol.TtsOptionError{Provider: ProviderName, Key: key, Detail: detail}
}
