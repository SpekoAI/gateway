package gemini

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"unicode/utf8"

	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

// PreparedTTSInput holds an immutable Gemini content part and request body.
type PreparedTTSInput interface {
	Text() string
	Style() string
	preparedTTSInput()
}

type preparedTTSInput struct {
	text    string
	style   string
	payload string
	model   string
}

func (p preparedTTSInput) Text() string    { return p.text }
func (p preparedTTSInput) Style() string   { return p.style }
func (preparedTTSInput) preparedTTSInput() {}

func geminiTTSBody(settings ttsInputSettings, part map[string]any) ([]byte, error) {
	speechConfig := map[string]any{
		"voiceConfig": map[string]any{
			"prebuiltVoiceConfig": map[string]any{"voiceName": settings.voice},
		},
	}
	if settings.languageCode != "" {
		speechConfig["languageCode"] = settings.languageCode
	}
	return json.Marshal(map[string]any{
		"contents": []map[string]any{{"parts": []map[string]any{part}}},
		"generationConfig": map[string]any{
			"responseModalities": []string{responseModalityAudio},
			"speechConfig":       speechConfig,
		},
	})
}

// PrepareInput preserves the transcript for the reviewed Gemini 3.8 models.
// Their direction rides in speechMetadata.style, outside the transcript.
func (a *TTSAdapter) PrepareInput(request runtimepkg.AdapterRequest, text string) (PreparedTTSInput, error) {
	settings, err := geminiTTSSettings(request)
	if a == nil || err != nil || !utf8.ValidString(text) || !utf8.ValidString(settings.instructions) || strings.TrimSpace(text) == "" {
		return nil, errors.New("gemini tts: invalid prepared input")
	}
	if _, ok := ttsStyleModels[settings.model]; !ok {
		return nil, errors.New("gemini tts: unsupported prepared model")
	}
	characters := int64(utf8.RuneCountInString(text))
	ceiling := request.Options.MaxInputCharacters
	if characters > ttsMaxInputCharacters || ceiling < 0 || ceiling > 0 && characters > ceiling {
		return nil, errors.New("gemini tts: invalid prepared character count")
	}
	part := ttsPart(settings.model, settings.instructions, text)
	if part["text"] != text {
		return nil, errors.New("gemini tts: prepared part rewrites the transcript")
	}
	payload, err := geminiTTSBody(settings, part)
	if err != nil {
		return nil, errors.New("gemini tts: could not prepare body")
	}
	return preparedTTSInput{text: text, style: settings.instructions, payload: string(payload), model: settings.model}, nil
}

// OpenPrepared preserves the existing SSE vs unary operation choice and
// provider token report, with one request for the immutable transcript.
func (a *TTSAdapter) OpenPrepared(ctx context.Context, request runtimepkg.AdapterRequest, input PreparedTTSInput) (runtimepkg.ProviderStream, error) {
	prepared, ok := input.(preparedTTSInput)
	if !ok || prepared.payload == "" {
		return nil, errors.New("gemini tts: missing prepared input")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	actual, err := a.PrepareInput(request, prepared.text)
	if err != nil || actual != prepared {
		return nil, errors.New("gemini tts: prepared input differs from funded settings")
	}
	stream, err := a.openTTS(ctx, request)
	if err != nil {
		return nil, err
	}
	stream.prepared = true
	client := *stream.httpClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	stream.httpClient = &client
	if err := stream.commitText(ctx, &prepared); err != nil {
		stream.cancel()
		return nil, err
	}
	return stream, nil
}
