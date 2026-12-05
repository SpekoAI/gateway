package fish

import "github.com/SpekoAI/gateway/protocol"

// The live socket's start request takes prosody.speed on every model:
// "Speaking rate multiplier. Valid range: 0.5 to 2.0. 1.0 = normal speed."
// docs.fish.audio/api-reference/endpoint/websocket/tts-live, read 2026-12-06.
const (
	speedKey = "speed"
	minSpeed = 0.5
	maxSpeed = 2.0
)

// TTSNeutral maps the SDK's speaking rate to the Fish setting.
var TTSNeutral = protocol.TtsNeutral{
	Speed: &protocol.TtsNeutralSpeed{Key: speedKey, Min: minSpeed, Max: maxSpeed},
}

// TTSOptions is the public table of settings ValidateTTSOptions accepts.
var TTSOptions = map[string]protocol.TtsOption{
	speedKey: func() protocol.TtsOption {
		min, max := protocol.TtsRange(minSpeed, maxSpeed)
		return protocol.TtsOption{Type: protocol.TtsTypeNumber, Min: min, Max: max}
	}(),
}

// ValidateTTSOptions checks the settings every Fish model shares.
func ValidateTTSOptions(_ string, settings map[string]any) error {
	_, err := TTSSpeed(settings)
	return err
}

// TTSSpeed validates settings and returns the speaking rate to send as
// prosody.speed, or 0 when the caller set none. Exported for the hosted
// relay's own Fish adapter, so both send what this validator admits.
func TTSSpeed(settings map[string]any) (float64, error) {
	speed := 0.0
	for key, value := range settings {
		if key != speedKey {
			return 0, &protocol.TtsOptionError{Provider: "fish", Key: key, Detail: "Fish Audio TTS accepts only speed"}
		}
		number, ok := protocol.TtsOptionNumber(value)
		if !ok || !(number >= minSpeed && number <= maxSpeed) {
			return 0, &protocol.TtsOptionError{Provider: "fish", Key: key, Detail: "must be a number from 0.5 to 2"}
		}
		speed = number
	}
	return speed, nil
}
