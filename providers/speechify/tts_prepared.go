package speechify

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/SpekoAI/gateway/internal/ttshttp"
	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

const PreparedTTSEndpoint = "https://api.speechify.ai/v1/audio/stream"

type PreparedTTSInput interface {
	Text() string
	preparedTTSInput()
}

type preparedTTSInput struct {
	text, payload, voice string
	characters           int64
}

func (p preparedTTSInput) Text() string    { return p.text }
func (preparedTTSInput) preparedTTSInput() {}

type speechInput struct {
	Input    string `json:"input"`
	Voice    string `json:"voice_id"`
	Model    string `json:"model"`
	Language string `json:"language,omitempty"`
}

// PrepareInput snapshots only plain text. The endpoint automatically
// recognizes SSML, whose aliases can expand the billable spoken text.
func (a *Adapter) PrepareInput(request runtimepkg.AdapterRequest, text string) (PreparedTTSInput, error) {
	route, media := request.Plan.Route, request.Media
	if a == nil || request.Kind != protocol.SessionKindTTS || route.Provider != "speechify" ||
		(route.Model != "simba-3.2" && route.Model != "simba-3.5") || route.Transport != protocol.TransportHTTP ||
		media == nil || media.Encoding != "pcm_s16le" || media.SampleRateHz != outputSampleRateHz || media.Channels != 1 {
		return nil, errors.New("speechify: unsupported prepared TTS route")
	}
	count, err := ttshttp.Scalars(text, request.Options.MaxInputCharacters, maxInputCharacters, true)
	if err != nil {
		return nil, err
	}
	body := speechInput{Input: text, Voice: request.Options.Voice, Model: route.Model, Language: strings.TrimSpace(request.Options.Language)}
	if body.Language == "auto" {
		body.Language = ""
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	return preparedTTSInput{text: text, payload: string(payload), voice: body.Voice, characters: count}, nil
}

func (a *Adapter) OpenPrepared(ctx context.Context, request runtimepkg.AdapterRequest, input PreparedTTSInput) (runtimepkg.ProviderStream, error) {
	prepared, ok := input.(preparedTTSInput)
	if !ok || prepared.payload == "" || strings.TrimSpace(prepared.voice) == "" {
		return nil, errors.New("speechify: missing prepared TTS input or granted voice")
	}
	actual, err := a.PrepareInput(request, prepared.text)
	if err != nil || actual != prepared {
		return nil, errors.New("speechify: prepared TTS differs from granted settings")
	}
	endpoint, err := a.endpointPolicy.parse(request.Plan.Route.Endpoint)
	if err != nil || endpoint.EscapedPath() != streamPath {
		return nil, errors.New("speechify: unsupported prepared endpoint")
	}
	credential, err := ttshttp.RelayCredential(request.Plan)
	if err != nil {
		return nil, err
	}
	config := ttshttp.Config{Client: a.httpClient, MaxResponseBytes: a.maxResponseBytes, Timeout: a.gracefulCloseIdleTimeout}
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+credential)
	headers.Set("Accept", "audio/pcm")
	headers.Set("Speechify-Version", apiVersion)
	return ttshttp.Open(ctx, config, ttshttp.Request{
		Endpoint: endpoint, Payload: prepared.payload, Model: request.Plan.Route.Model,
		SampleRate: outputSampleRateHz, Characters: prepared.characters, Headers: headers,
		RequestIDHeaders: []string{"Speechify-Request-Id", "X-Request-Id"},
		ValidateResponse: func(response *http.Response) bool {
			return len(response.Header.Values("Content-Type")) == 1 && validateAudioResponse(response) == nil
		},
	})
}
