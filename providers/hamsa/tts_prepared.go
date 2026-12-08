package hamsa

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"unicode/utf8"

	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

// PreparedTTSInput holds the exact private speaker payload.
type PreparedTTSInput interface {
	Text() string
	preparedTTSInput()
}

type preparedTTSInput struct {
	text    string
	payload string
}

func (p preparedTTSInput) Text() string    { return p.text }
func (preparedTTSInput) preparedTTSInput() {}

// PrepareInput snapshots the actual vendor JSON before a relay starts I/O.
func (a *TTSAdapter) PrepareInput(request runtimepkg.AdapterRequest, text string) (PreparedTTSInput, error) {
	body, err := hamsaTTSRequest(request)
	if a == nil || err != nil || !utf8.ValidString(text) || strings.TrimSpace(text) == "" {
		return nil, errors.New("hamsa tts: invalid prepared input")
	}
	characters := int64(utf8.RuneCountInString(text))
	ceiling := request.Options.MaxInputCharacters
	if characters > maxInputCharacters || ceiling < 0 || ceiling > 0 && characters > ceiling {
		return nil, errors.New("hamsa tts: invalid prepared character count")
	}
	body.Text = text
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, errors.New("hamsa tts: could not prepare body")
	}
	return preparedTTSInput{text: text, payload: string(payload)}, nil
}

// OpenPrepared starts one request while retaining Hamsa's original duration
// evidence and provider-request lifetime.
func (a *TTSAdapter) OpenPrepared(ctx context.Context, request runtimepkg.AdapterRequest, input PreparedTTSInput) (runtimepkg.ProviderStream, error) {
	prepared, ok := input.(preparedTTSInput)
	if !ok || prepared.payload == "" {
		return nil, errors.New("hamsa tts: missing prepared input")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	actual, err := a.PrepareInput(request, prepared.text)
	if err != nil || actual != prepared {
		return nil, errors.New("hamsa tts: prepared input differs from funded settings")
	}
	stream, err := a.open(ctx, request)
	if err != nil {
		return nil, err
	}
	stream.prepared = true
	if err := stream.commitText(ctx, &prepared); err != nil {
		stream.cancel()
		return nil, err
	}
	return stream, nil
}
