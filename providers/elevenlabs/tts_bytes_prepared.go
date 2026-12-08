package elevenlabs

import (
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

const (
	BytesTTSAdapterID     = "elevenlabs.tts.bytes.v1"
	BytesTTSEndpoint      = "https://api.elevenlabs.io/v1/text-to-speech"
	BytesDialogueEndpoint = "https://api.elevenlabs.io/v1/text-to-dialogue/stream"
	bytesSpeechPath       = "/v1/text-to-speech"
	bytesDialoguePath     = "/v1/text-to-dialogue/stream"
)

// PreparedBytesTTSInput holds private, immutable vendor input. Only
// PrepareInput can produce a value accepted by OpenPrepared.
type PreparedBytesTTSInput interface {
	Text() string
	preparedBytesTTSInput()
}

type preparedBytesTTSInput struct {
	text       string
	payload    string
	model      string
	voice      string
	sampleRate int
	characters int64
}

func (p preparedBytesTTSInput) Text() string         { return p.text }
func (preparedBytesTTSInput) preparedBytesTTSInput() {}

type bytesSpeechBody struct {
	Text          string         `json:"text"`
	Model         string         `json:"model_id"`
	Language      string         `json:"language_code,omitempty"`
	VoiceSettings map[string]any `json:"voice_settings,omitempty"`
}

type bytesDialogueInput struct {
	Text  string `json:"text"`
	Voice string `json:"voice_id"`
}

type bytesDialogueBody struct {
	Inputs   []bytesDialogueInput `json:"inputs"`
	Model    string               `json:"model_id"`
	Language string               `json:"language_code,omitempty"`
	Settings map[string]any       `json:"settings,omitempty"`
}

func bytesTTSModel(model string) bool {
	switch model {
	case "eleven_flash_v2", "eleven_flash_v2_5", "eleven_multilingual_v2",
		"eleven_v3", "eleven_v3_conversational", "eleven_v4", "eleven_v4_turbo":
		return true
	}
	return false
}

// PrepareInput validates the full text and snapshots exactly what the vendor
// will receive. The voice may be blank during preparation before admission.
func (a *BytesTTSAdapter) PrepareInput(request runtimepkg.AdapterRequest, text string) (PreparedBytesTTSInput, error) {
	model := request.Plan.Route.Model
	if a == nil || request.Kind != protocol.SessionKindTTS || request.Plan.Route.Provider != "elevenlabs" || request.Plan.Route.Transport != protocol.TransportHTTP || !bytesTTSModel(model) {
		return nil, errors.New("elevenlabs bytes tts: unsupported route")
	}
	media := request.Media
	if media == nil || media.Encoding != "pcm_s16le" || media.Channels != 1 {
		return nil, errors.New("elevenlabs bytes tts: output must be mono pcm_s16le")
	}
	switch media.SampleRateHz {
	case 8_000, 16_000, 22_050, 24_000, 32_000, 44_100, 48_000:
	default:
		return nil, errors.New("elevenlabs bytes tts: unsupported PCM sample rate")
	}
	if len(text) > a.config.MaxInputBytes || !utf8.ValidString(text) || strings.TrimSpace(text) == "" {
		return nil, errors.New("elevenlabs bytes tts: invalid or oversized text")
	}
	characters := int64(utf8.RuneCountInString(text))
	limit := request.Options.MaxInputCharacters
	if limit < 0 || limit > 0 && characters > limit {
		return nil, errors.New("elevenlabs bytes tts: invalid character limit")
	}
	voice := request.Options.Voice
	if voice != "" && (len(voice) > 200 || !bytesVoiceID.MatchString(voice)) {
		return nil, errors.New("elevenlabs bytes tts: invalid voice identifier")
	}
	settings, err := ttsVoiceSettings(model, request.Options.TTS.Provider("elevenlabs"))
	if err != nil {
		return nil, err
	}
	language := ttsLanguageCode(request.Options.Language)
	if len(language) != 2 || model == "eleven_multilingual_v2" {
		// The legacy HTTP path lets the vendor detect three-letter hints.
		// Multilingual v2 detects language from the full input.
		language = ""
	}
	var payload []byte
	if ServesModel(model) {
		payload, err = json.Marshal(bytesDialogueBody{
			Inputs: []bytesDialogueInput{{Text: text, Voice: voice}},
			Model:  model, Language: language, Settings: settings,
		})
	} else {
		payload, err = json.Marshal(bytesSpeechBody{Text: text, Model: model, Language: language, VoiceSettings: settings})
	}
	if err != nil {
		return nil, errors.New("elevenlabs bytes tts: could not prepare input")
	}
	return preparedBytesTTSInput{text: text, payload: string(payload), voice: voice, model: model, sampleRate: media.SampleRateHz, characters: characters}, nil
}
