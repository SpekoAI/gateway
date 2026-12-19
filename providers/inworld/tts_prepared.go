package inworld

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strings"

	"github.com/SpekoAI/gateway/internal/ttshttp"
	"github.com/SpekoAI/gateway/protocol"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
)

const (
	PreparedTTSAdapterID = "inworld.tts.prepared.v1"
	PreparedTTSEndpoint  = "https://api.inworld.ai/tts/v1/voice:stream"
	preparedTTSPath      = "/tts/v1/voice:stream"
	maxPreparedUnits     = 4_000
)

type PreparedTTSInput interface {
	Text() string
	preparedTTSInput()
}

type preparedTTSInput struct {
	text, payload, voice, model string
	sampleRate                  int
	characters, utf16Units      int64
}

func (p preparedTTSInput) Text() string    { return p.text }
func (preparedTTSInput) preparedTTSInput() {}

type preparedSpeechPayload struct {
	Text     string              `json:"text"`
	Voice    string              `json:"voiceId"`
	Model    string              `json:"modelId"`
	Language string              `json:"language,omitempty"`
	Audio    preparedAudioConfig `json:"audioConfig"`
}

type preparedAudioConfig struct {
	AudioEncoding   string `json:"audioEncoding"`
	SampleRateHertz int    `json:"sampleRateHertz"`
}

// Only the three exact spellings emitted by the reviewed pause renderer are
// allowed. Do not accept arbitrary SSML, attributes or encoded markup.
func validPreparedPauses(text string) bool {
	if strings.Contains(text, "&lt;") || strings.Contains(text, "&#") {
		return false
	}
	for count := 0; ; count++ {
		_, rest, found := strings.Cut(text, "<")
		if !found {
			return true
		}
		if count >= 20 {
			return false
		}
		matched := false
		for _, tag := range [...]string{`break time="300ms" />`, `break time="500ms" />`, `break time="1s" />`} {
			if tail, ok := strings.CutPrefix(rest, tag); ok {
				text, matched = tail, true
				break
			}
		}
		if !matched {
			return false
		}
	}
}

// PrepareInput proves the vendor input-unit ceiling before provider I/O. A
// supplementary Unicode scalar occupies two UTF-16 units, every other one
// occupies one. Rendered breaks count in full against both limits.
func (a *Adapter) PrepareInput(request runtimepkg.AdapterRequest, text string) (PreparedTTSInput, error) {
	route := request.Plan.Route
	if a == nil || request.Kind != protocol.SessionKindTTS || route.Provider != "inworld" ||
		(route.Model != "inworld-tts-2" && route.Model != "inworld-tts-2-flash") || route.Transport != protocol.TransportHTTP ||
		request.Media == nil || validateMedia(*request.Media) != nil {
		return nil, errors.New("inworld: unsupported prepared TTS route")
	}
	count, err := ttshttp.Scalars(text, request.Options.MaxInputCharacters, maxPreparedUnits, false)
	if err != nil {
		return nil, err
	}
	if !validPreparedPauses(text) {
		return nil, errors.New("inworld: unsupported prepared markup")
	}
	units := count
	for _, scalar := range text {
		if scalar > 0xFFFF {
			units++
		}
	}
	if units > maxPreparedUnits || units > 2*count {
		return nil, errors.New("inworld: prepared text exceeds UTF-16 unit limit")
	}
	language := strings.TrimSpace(request.Options.Language)
	if language == "auto" {
		language = ""
	}
	body := preparedSpeechPayload{
		Text: text, Voice: request.Options.Voice, Model: route.Model, Language: language,
		Audio: preparedAudioConfig{AudioEncoding: "PCM", SampleRateHertz: request.Media.SampleRateHz},
	}
	payload, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	return preparedTTSInput{text: text, payload: string(payload), voice: body.Voice, model: body.Model,
		sampleRate: request.Media.SampleRateHz, characters: count, utf16Units: units}, nil
}

func (a *Adapter) OpenPrepared(ctx context.Context, request runtimepkg.AdapterRequest, input PreparedTTSInput) (runtimepkg.ProviderStream, error) {
	prepared, ok := input.(preparedTTSInput)
	if !ok || prepared.payload == "" || strings.TrimSpace(prepared.voice) == "" {
		return nil, errors.New("inworld: missing prepared TTS input or granted voice")
	}
	actual, err := a.PrepareInput(request, prepared.text)
	if err != nil || actual != prepared {
		return nil, errors.New("inworld: prepared TTS differs from granted settings")
	}
	endpoint, err := a.httpEndpointPolicy.Parse(request.Plan.Route.Endpoint)
	if err != nil || endpoint.EscapedPath() != preparedTTSPath {
		return nil, errors.New("inworld: unsupported prepared endpoint")
	}
	credential, err := ttshttp.RelayCredential(request.Plan)
	if err != nil {
		return nil, err
	}
	config := ttshttp.Config{Client: a.httpClient, MaxResponseBytes: a.maxPreparedResponseBytes, Timeout: a.gracefulCloseIdleTimeout}
	return ttshttp.Open(ctx, config, ttshttp.Request{
		Endpoint: endpoint, Payload: prepared.payload, Model: prepared.model,
		SampleRate: prepared.sampleRate, Characters: prepared.characters,
		Headers:          http.Header{"Authorization": {"Basic " + credential}, "Accept": {"application/json"}},
		RequestIDHeaders: []string{"X-Request-Id", "Inworld-Request-Id"},
		ValidateResponse: func(response *http.Response) bool {
			contentType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
			return err == nil && len(response.Header.Values("Content-Type")) == 1 &&
				(contentType == "application/json" || contentType == "application/x-ndjson" || contentType == "application/ndjson")
		},
		ReadAudio: prepared.readNDJSON,
	})
}

type preparedHTTPReply struct {
	Error  *rpcStatus
	Result *preparedHTTPResult
}

type preparedHTTPResult struct {
	Audio string
	Usage *preparedHTTPUsage
}

type preparedHTTPUsage struct {
	Units *int64
	Model string
}

func (r *preparedHTTPReply) UnmarshalJSON(data []byte) error {
	return decodePreparedObject(data, map[string]any{"error": &r.Error, "result": &r.Result})
}

func (r *preparedHTTPResult) UnmarshalJSON(data []byte) error {
	return decodePreparedObject(data, map[string]any{"audioContent": &r.Audio, "usage": &r.Usage})
}

func (u *preparedHTTPUsage) UnmarshalJSON(data []byte) error {
	return decodePreparedObject(data, map[string]any{"processedCharactersCount": &u.Units, "modelId": &u.Model})
}

// Completion fields must occur at most once and use their documented names.
// Unknown fields can be added by the provider without changing the evidence.
func decodePreparedObject(data []byte, fields map[string]any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	if opening, err := decoder.Token(); err != nil || opening != json.Delim('{') {
		return errors.New("inworld: expected a prepared TTS response object")
	}
	for decoder.More() {
		key, err := decoder.Token()
		if err != nil {
			return err
		}
		name, ok := key.(string)
		if !ok {
			return errors.New("inworld: invalid prepared TTS response field")
		}
		var ignored json.RawMessage
		var target any = &ignored
		for canonical, destination := range fields {
			if !strings.EqualFold(name, canonical) {
				continue
			}
			if name != canonical || destination == nil {
				return errors.New("inworld: ambiguous prepared TTS response field")
			}
			target = destination
			fields[canonical] = nil
			break
		}
		if err := decoder.Decode(target); err != nil {
			return err
		}
	}
	_, err := decoder.Token()
	return err
}

// The documented count is carried once, with zeroes on subsequent chunks.
// A malformed response, provider fault, or count mismatch has unknown usage.
func (p preparedTTSInput) readNDJSON(reader io.Reader, emit func([]byte) bool) error {
	lines := bufio.NewScanner(reader)
	lines.Buffer(make([]byte, 32<<10), 8<<20)
	countConfirmed := false
	for lines.Scan() {
		line := bytes.TrimSpace(lines.Bytes())
		if len(line) == 0 {
			continue
		}
		var message preparedHTTPReply
		if err := json.Unmarshal(line, &message); err != nil || message.Error != nil || message.Result == nil {
			return errors.New("inworld: unsuccessful prepared TTS response")
		}
		result := message.Result
		if usage := result.Usage; usage != nil {
			if usage.Model != "" && usage.Model != p.model {
				return errors.New("inworld: prepared TTS response model mismatch")
			}
			if usage.Units != nil {
				count := *usage.Units
				if count < 0 || count > 0 && (countConfirmed || count != p.utf16Units) {
					return errors.New("inworld: prepared TTS response has conflicting input counts")
				}
				if count > 0 {
					countConfirmed = true
				}
			}
		}
		if result.Audio != "" {
			audio, err := base64.StdEncoding.Strict().DecodeString(result.Audio)
			if err != nil {
				return errors.New("inworld: malformed prepared TTS audio")
			}
			// Inworld places a complete WAV header at the start of a chunk
			// for WAV and LINEAR16. Prepared speech requests raw PCM.
			if ttshttp.IsWAVEContainer(audio) {
				return errors.New("inworld: unexpected WAV container in prepared PCM")
			}
			if !emit(audio) {
				return context.Canceled
			}
		}
	}
	if err := lines.Err(); err != nil {
		return err
	}
	if !countConfirmed {
		return errors.New("inworld: prepared TTS response lacks its input count")
	}
	return nil
}
