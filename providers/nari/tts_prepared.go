package nari

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"unicode/utf8"

	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

// PreparedTTSInput holds the exact private text and vendor JSON.
type PreparedTTSInput interface {
	Text() string
	preparedTTSInput()
}

type preparedTTSInput struct {
	text       string
	payload    string
	characters int64
}

func (p preparedTTSInput) Text() string    { return p.text }
func (preparedTTSInput) preparedTTSInput() {}

func nariTTSBody(model, voice, text string) ([]byte, error) {
	return json.Marshal(speechRequest{Model: model, Input: text, Voice: voice, Stream: true, ResponseFormat: "pcm"})
}

// PrepareInput validates the vendor input without credentials, endpoint or I/O.
// Nari trims during synthesis and charges the trimmed count. The POST itself
// preserves the complete original text.
func (a *TTSAdapter) PrepareInput(request runtimepkg.AdapterRequest, text string) (PreparedTTSInput, error) {
	model, err := nariTTSModel(request)
	if a == nil || err != nil || !utf8.ValidString(text) {
		return nil, errors.New("nari tts: invalid prepared input")
	}
	characters := int64(utf8.RuneCountInString(strings.TrimSpace(text)))
	maximumCharacters := request.Options.MaxInputCharacters
	if characters < 1 || characters > maxInputCodePoints || maximumCharacters < 0 ||
		maximumCharacters > 0 && int64(utf8.RuneCountInString(text)) > maximumCharacters {
		return nil, errors.New("nari tts: invalid prepared character count")
	}
	voice := ttsVoice(request.Options.Voice, request.Plan.Route.Voice)
	payload, err := nariTTSBody(model, voice, text)
	if err != nil || len(payload) > 64<<10 {
		return nil, errors.New("nari tts: invalid or oversized prepared body")
	}
	return preparedTTSInput{text: text, payload: string(payload), characters: characters}, nil
}

// OpenPrepared starts exactly one prepared request. It compares the actual
// funded settings to the snapshot before touching the provider.
func (a *TTSAdapter) OpenPrepared(ctx context.Context, request runtimepkg.AdapterRequest, input PreparedTTSInput) (runtimepkg.ProviderStream, error) {
	prepared, ok := input.(preparedTTSInput)
	if !ok || prepared.payload == "" {
		return nil, errors.New("nari tts: missing prepared input")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	actual, err := a.PrepareInput(request, prepared.text)
	if err != nil || actual != prepared {
		return nil, errors.New("nari tts: prepared input differs from funded settings")
	}
	stream, err := a.open(ctx, request)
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
