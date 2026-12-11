package smallest

import "github.com/SpekoAI/gateway/protocol"

// Accept the same speaking-rate range as legacy agent authoring.
const (
	speedKey = "speed"
	minSpeed = 0.5
	maxSpeed = 2.0
)

var TTSNeutral = protocol.TtsNeutral{Speed: &protocol.TtsNeutralSpeed{Key: speedKey, Min: minSpeed, Max: maxSpeed}}

var TTSOptions = map[string]protocol.TtsOption{
	speedKey: func() protocol.TtsOption {
		min, max := protocol.TtsRange(minSpeed, maxSpeed)
		return protocol.TtsOption{Type: protocol.TtsTypeNumber, Min: min, Max: max}
	}(),
}

func ValidateTTSOptions(_ string, settings map[string]any) error {
	_, err := ttsSpeed(settings)
	return err
}

func ttsSpeed(settings map[string]any) (float64, error) {
	var speed float64
	for key, raw := range settings {
		if key != speedKey {
			return 0, &protocol.TtsOptionError{Provider: "smallest", Key: key, Detail: "this route accepts only speed"}
		}
		number, ok := protocol.TtsOptionNumber(raw)
		if !ok || !(number >= minSpeed && number <= maxSpeed) {
			return 0, &protocol.TtsOptionError{Provider: "smallest", Key: key, Detail: "must be a number from 0.5 to 2"}
		}
		speed = number
	}
	return speed, nil
}
