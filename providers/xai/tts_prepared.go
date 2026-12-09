package xai

import (
	"context"
	"encoding/json"
	"errors"
	"mime"
	"net/http"
	"strconv"
	"strings"

	"github.com/SpekoAI/gateway/internal/ttshttp"
	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

const PreparedTTSEndpoint = "https://api.x.ai/v1/tts"

// PreparedTTSInput is the immutable vendor input. Preparation requires no
// endpoint, credential or I/O. Admission can fill in the voice later.
type PreparedTTSInput interface {
	Text() string
	preparedTTSInput()
}

type preparedTTSInput struct {
	text, payload, voice string
	sampleRate           int
	characters           int64
}

func (p preparedTTSInput) Text() string    { return p.text }
func (preparedTTSInput) preparedTTSInput() {}

func (a *Adapter) PrepareInput(request runtimepkg.AdapterRequest, text string) (PreparedTTSInput, error) {
	route := request.Plan.Route
	if a == nil || request.Kind != protocol.SessionKindTTS || route.Provider != "xai" ||
		route.Model != "grok-tts" || route.Transport != protocol.TransportHTTP || request.Media == nil {
		return nil, errors.New("xai: unsupported prepared TTS route")
	}
	options, err := validateGenerationOptions(route.Model, request.Options, *request.Media, a.latency)
	if err != nil {
		return nil, err
	}
	count, err := ttshttp.Scalars(text, request.Options.MaxInputCharacters, maxTextCharacters, false)
	if err != nil {
		return nil, err
	}
	payload, err := json.Marshal(synthesis{
		Text: text, VoiceID: options.voice, Language: options.language,
		OutputFormat: outputFormat{Codec: pcmCodec, SampleRate: options.sampleRate}, OptimizeStreamingLatency: options.latency,
	})
	if err != nil {
		return nil, err
	}
	return preparedTTSInput{text: text, payload: string(payload), voice: options.voice, sampleRate: options.sampleRate, characters: count}, nil
}

func (a *Adapter) OpenPrepared(ctx context.Context, request runtimepkg.AdapterRequest, input PreparedTTSInput) (runtimepkg.ProviderStream, error) {
	prepared, ok := input.(preparedTTSInput)
	if !ok || prepared.payload == "" || prepared.voice == "" || prepared.voice != request.Options.Voice {
		return nil, errors.New("xai: missing prepared TTS input or granted voice")
	}
	actual, err := a.PrepareInput(request, prepared.text)
	if err != nil || actual != prepared {
		return nil, errors.New("xai: prepared TTS differs from granted settings")
	}
	endpoint, err := a.httpPolicy.parse(request.Plan.Route.Endpoint)
	if err != nil || endpoint.EscapedPath() != ttsPath {
		return nil, errors.New("xai: unsupported prepared endpoint")
	}
	credential, err := ttshttp.RelayCredential(request.Plan)
	if err != nil {
		return nil, err
	}
	return ttshttp.Open(ctx, a.prepared, ttshttp.Request{
		Endpoint: endpoint, Payload: prepared.payload, Model: request.Plan.Route.Model,
		SampleRate: prepared.sampleRate, Characters: prepared.characters,
		Headers:          http.Header{"Authorization": {"Bearer " + credential}, "Accept": {"audio/pcm"}},
		RequestIDHeaders: []string{"X-Request-Id"},
		ValidateResponse: func(response *http.Response) bool {
			contentType, params, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
			return err == nil && len(response.Header.Values("Content-Type")) == 1 && strings.EqualFold(contentType, "audio/pcm") &&
				(params["rate"] == "" || params["rate"] == strconv.Itoa(prepared.sampleRate)) &&
				(params["channels"] == "" || params["channels"] == "1")
		},
	})
}
