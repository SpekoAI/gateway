package minimax

import "github.com/SpekoAI/gateway/protocol"

// The T2A WebSocket task_start carries voice_setting.speed. The vendor's T2A
// schema uses a multiple of normal from 0.5 to 2 across the speech models.
const (
	speedKey = "speed"
	minSpeed = 0.5
	maxSpeed = 2.0
)

// TTSNeutral maps the SDK's speaking rate to the MiniMax setting.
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

// ValidateTTSOptions checks the settings shared by the supported T2A models.
func ValidateTTSOptions(_ string, settings map[string]any) error {
	_, err := ttsSpeed(settings)
	return err
}

func ttsSpeed(settings map[string]any) (float64, error) {
	speed := 1.0
	for key, value := range settings {
		if key != speedKey {
			return 0, &protocol.TtsOptionError{Provider: "minimax", Key: key, Detail: "MiniMax TTS accepts only speed"}
		}
		number, ok := protocol.TtsOptionNumber(value)
		if !ok || !(number >= minSpeed && number <= maxSpeed) {
			return 0, &protocol.TtsOptionError{Provider: "minimax", Key: key, Detail: "must be a number from 0.5 to 2"}
		}
		speed = number
	}
	return speed, nil
}
