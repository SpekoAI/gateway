package munsit

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

// PreparedTTSInput holds the immutable text and provider payload.
type PreparedTTSInput interface {
	Text() string
	munsitPreparedInput()
}

type preparedTTSInput struct {
	text    string
	payload string
}

func (p preparedTTSInput) Text() string       { return p.text }
func (preparedTTSInput) munsitPreparedInput() {}

// PrepareInput performs no I/O. Voice and media enter the immutable JSON.
func (a *TTSAdapter) PrepareInput(request runtimepkg.AdapterRequest, text string) (PreparedTTSInput, error) {
	route := request.Plan.Route
	if a == nil || request.Kind != protocol.SessionKindTTS || route.Provider != ProviderName ||
		route.Model != DefaultTTSModel || route.Transport != protocol.TransportHTTP ||
		request.Media == nil || request.Media.Encoding != "pcm_s16le" || request.Media.Channels != 1 ||
		!utf8.ValidString(text) || strings.TrimSpace(text) == "" {
		return nil, errors.New("munsit tts invalid prepared input")
	}
	language := baseLanguage(request.Options.Language)
	if _, ok := ttsLanguages[language]; !ok {
		return nil, errors.New("munsit tts unsupported prepared language")
	}
	if _, ok := ttsSampleRates[request.Media.SampleRateHz]; !ok {
		return nil, errors.New("munsit tts unsupported prepared sample rate")
	}
	characters := int64(utf8.RuneCountInString(text))
	limit := request.Options.MaxInputCharacters
	if characters > maxInputRunes || limit < 0 || limit > 0 && characters > limit {
		return nil, errors.New("munsit tts prepared text exceeds its allowance")
	}
	payload, err := json.Marshal(speechRequest{
		Text: text, VoiceID: ttsVoice(request.Options.Voice, route.Voice, language), Stability: stability,
		Streaming: true, SampleRate: request.Media.SampleRateHz,
	})
	if err != nil {
		return nil, errors.New("munsit tts could not prepare the request body")
	}
	return preparedTTSInput{text: text, payload: string(payload)}, nil
}

// OpenPrepared sends the exact prepared body once on the funded route.
func (a *TTSAdapter) OpenPrepared(ctx context.Context, request runtimepkg.AdapterRequest, input PreparedTTSInput) (runtimepkg.ProviderStream, error) {
	prepared, ok := input.(preparedTTSInput)
	if !ok || prepared.payload == "" {
		return nil, errors.New("munsit tts missing prepared input")
	}
	actual, err := a.PrepareInput(request, prepared.text)
	if err != nil || actual != prepared {
		return nil, errors.New("munsit tts prepared input differs from funded settings")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	stream, err := a.open(request)
	if err != nil {
		return nil, err
	}
	stream.retainCompletedBilling = true
	if err := stream.AppendText(ctx, prepared.text); err != nil {
		stream.cancel()
		return nil, err
	}
	if err := stream.commitText(ctx, &prepared); err != nil {
		stream.cancel()
		return nil, err
	}
	return stream, nil
}
