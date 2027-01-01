package gateway

import (
	"net/http"
	"sort"
	"strings"

	"github.com/SpekoAI/gateway/protocol"
)

// CatalogEntry is one thing this build can actually do: a provider, a modality,
// the adapter that implements it, and the default model and endpoint used when a
// caller names neither.
//
// This table is the single source for BOTH standalone route construction and the
// published catalog. Keeping them separate is what lets a catalog claim a provider
// the binary cannot open — the failure mode is a customer reading the list, wiring
// the id, and getting a route error. Adding a provider here makes it routable and
// published in one edit, or neither.
type CatalogEntry struct {
	Provider     string               `json:"provider"`
	Kind         protocol.SessionKind `json:"kind"`
	Adapter      string               `json:"adapter"`
	DefaultModel string               `json:"default_model"`
	// Models lists every concrete model this adapter accepts when a provider
	// exposes several models on the same wire surface. Empty means the default
	// is the only published model. Local planning still uses DefaultModel when
	// the caller sends auto; /v1/models expands this list so explicit choices do
	// not disappear behind a single provider row.
	Models []string `json:"models,omitempty"`
	// DefaultVoice is used only in standalone BYOK mode. Several TTS vendors
	// REFUSE to open without a voice — Rime and Gradium among them — and
	// the local planner has no benchmark board to choose from, so without this a
	// perfectly good adapter fails at open with a vendor error the operator cannot
	// act on. Empty means the vendor supplies its own default.
	DefaultVoice string             `json:"default_voice,omitempty"`
	Transport    protocol.Transport `json:"transport"`
	Endpoint     string             `json:"endpoint"`
	// ModelRoutes selects a different vendor endpoint for model families that
	// share one provider/kind adapter but are served on a versioned path. It is
	// local-planner metadata, not another published provider row. The first
	// matching prefix wins; unmatched models retain Endpoint.
	ModelRoutes []CatalogModelRoute `json:"-"`
	// Protocol names the native speech protocol a realtime entry speaks. It
	// is what lets two OpenAI realtime adapters coexist: the openai/realtime
	// pair has one row per protocol, and resolution reads the requested model
	// to pick between them. Empty for stt and tts.
	Protocol protocol.SpeechProtocol `json:"protocol,omitempty"`
	// RequiresDeploymentConfig, when non-empty, says this row cannot be dialled as
	// written and names what an operator must supply: a vendor whose path embeds
	// the caller's own account resource, so no static endpoint is correct for
	// anybody. (Google Cloud Speech V2, the one such row, was withdrawn with
	// Google Cloud Chirp on 2026-10-26; no row sets it today.)
	//
	// The row stays published because the catalog answers "what does this build
	// implement", and hiding a supported vendor would be its own lie. But the
	// planner refuses it until configured rather than dialling a literal
	// PROJECT_ID and handing back a vendor 404 an operator cannot act on.
	RequiresDeploymentConfig string `json:"requires_deployment_config,omitempty"`
}

type CatalogModelRoute struct {
	ModelPrefix string
	Endpoint    string
}

var providerCatalog = []CatalogEntry{
	{Provider: "deepgram", Kind: protocol.SessionKindSTT, Adapter: "deepgram.stt.v1", DefaultModel: "flux-general-en", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.deepgram.com/v2/listen", ModelRoutes: []CatalogModelRoute{{ModelPrefix: "flux-", Endpoint: "wss://api.deepgram.com/v2/listen"}, {ModelPrefix: "", Endpoint: "wss://api.deepgram.com/v1/listen"}}},
	{Provider: "deepgram", Kind: protocol.SessionKindTTS, Adapter: "deepgram.tts.v1", DefaultModel: "flux-haley-en", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.deepgram.com/v2/speak", ModelRoutes: []CatalogModelRoute{{ModelPrefix: "flux-", Endpoint: "wss://api.deepgram.com/v2/speak"}, {ModelPrefix: "", Endpoint: "wss://api.deepgram.com/v1/speak"}}},
	// The realtime Scribe family, NOT the batch `scribe_v2` and `scribe_v3`:
	// only these ids stream over /v1/speech-to-text/realtime. scribe_v3_live
	// shares the socket and is listed so an explicit pin resolves and
	// discovery shows it; scribe_v2_realtime stays the default a bare pin gets.
	{Provider: "elevenlabs", Kind: protocol.SessionKindSTT, Adapter: "elevenlabs.stt.v1", DefaultModel: "scribe_v2_realtime", Models: []string{"scribe_v2_realtime", "scribe_v3_live"}, Transport: protocol.TransportWebSocket, Endpoint: "wss://api.elevenlabs.io/v1/speech-to-text/realtime"},
	{Provider: "elevenlabs", Kind: protocol.SessionKindTTS, Adapter: "elevenlabs.tts.v1", DefaultModel: "eleven_flash_v2_5", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.elevenlabs.io/v1/text-to-speech"},
	// v3/v4 stream only on the text-to-dialogue socket, a separate adapter. The
	// row sits after the text-to-speech one so a bare or `auto` model keeps
	// resolving to flash; only these model ids select it.
	{Provider: "elevenlabs", Kind: protocol.SessionKindTTS, Adapter: "elevenlabs.dialogue.v1", DefaultModel: "eleven_v4_turbo", Models: []string{"eleven_v4_turbo", "eleven_v4", "eleven_v3_conversational", "eleven_v3"}, Transport: protocol.TransportWebSocket, Endpoint: "wss://api.elevenlabs.io/v1/text-to-dialogue/stream-input"},
	{Provider: "cartesia", Kind: protocol.SessionKindSTT, Adapter: "cartesia.stt.v1", DefaultModel: "ink-2", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.cartesia.ai/stt/websocket"},
	{Provider: "cartesia", Kind: protocol.SessionKindTTS, Adapter: "cartesia.tts.v1", DefaultModel: "sonic-3", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.cartesia.ai/tts/websocket"},
	// universal-3-6-pro (2026-09-29) and assemblyai-stt-3-7-realtime-agent
	// (2026-11-17) share the socket and parameters with 3.5 Pro. AssemblyAI
	// retires realtime 3.5 Pro on 2027-02-01 and names the 3.7 Realtime Agent
	// as its replacement, so a bare pin gets 3.7; 3.5 Pro stays listed for
	// explicit pins until then.
	{Provider: "assemblyai", Kind: protocol.SessionKindSTT, Adapter: "assemblyai.stt.v1", DefaultModel: "assemblyai-stt-3-7-realtime-agent", Models: []string{"universal-3-5-pro", "universal-3-6-pro", "assemblyai-stt-3-7-realtime-agent"}, Transport: protocol.TransportWebSocket, Endpoint: "wss://streaming.assemblyai.com/v3/ws"},
	// Modulate selects its two streaming transcription models by endpoint path,
	// not a model query field. English Fast is the conversational default;
	// multilingual remains explicitly selectable through the same adapter.
	{Provider: "modulate", Kind: protocol.SessionKindSTT, Adapter: "modulate.stt.v1", DefaultModel: "velma-2-stt-streaming-english-v2", Transport: protocol.TransportWebSocket, Endpoint: "wss://platform.modulate.ai/api/velma-2-stt-streaming-english-v2", ModelRoutes: []CatalogModelRoute{{ModelPrefix: "velma-2-stt-streaming-english-v2", Endpoint: "wss://platform.modulate.ai/api/velma-2-stt-streaming-english-v2"}, {ModelPrefix: "velma-2-stt-streaming", Endpoint: "wss://platform.modulate.ai/api/velma-2-stt-streaming"}}},
	// Gladia discovers its real socket at runtime: an init call returns
	// a URL with the session token already embedded. The endpoint here is the
	// nominal one a plan carries — the adapter derives the init call from it (BYOK)
	// or ignores it in favour of the credential (managed).
	{Provider: "gladia", Kind: protocol.SessionKindSTT, Adapter: "gladia.stt.v1", DefaultModel: "solaria-1", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.gladia.io/v2/live"},
	{Provider: "minimax", Kind: protocol.SessionKindTTS, Adapter: "minimax.tts.v1", DefaultModel: "speech-2.8-hd", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.minimax.io/ws/v1/t2a_v2"},
	{Provider: "xai", Kind: protocol.SessionKindTTS, Adapter: "xai.tts.v1", DefaultModel: "tts", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.x.ai/v1/tts"},
	// Alibaba's realtime socket is one path serving both modalities; the model id
	// selects which. International host — the mainland twin is a separate account.
	{Provider: "alibaba", Kind: protocol.SessionKindSTT, Adapter: "alibaba.stt.v1", DefaultModel: "qwen3-asr-flash-realtime", Transport: protocol.TransportWebSocket, Endpoint: "wss://dashscope-intl.aliyuncs.com/api-ws/v1/realtime"},
	{Provider: "alibaba", Kind: protocol.SessionKindTTS, Adapter: "alibaba.tts.v1", DefaultModel: "qwen3-tts-flash-realtime", Transport: protocol.TransportWebSocket, Endpoint: "wss://dashscope-intl.aliyuncs.com/api-ws/v1/realtime"},
	// Gemini speech is a SEPARATE provider from google: the AI Studio surface
	// authenticates with an API key and is global. This row is the Live API transcription socket; the
	// prerecorded siblings (gemini-3.5-transcribe, gemini-transcribe-1) are a
	// BatchTranscriber, which this catalog does not publish.
	// gemini-transcribe-live-1 is the stable successor (December 2026) on the
	// same BidiGenerateContent protocol; 3.5 stays the default so a bare or auto
	// pin does not move.
	{Provider: "gemini", Kind: protocol.SessionKindSTT, Adapter: "gemini.stt.v1", DefaultModel: "gemini-3.5-transcribe-live", Models: []string{"gemini-3.5-transcribe-live", "gemini-transcribe-live-1"}, Transport: protocol.TransportWebSocket, Endpoint: "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"},
	// Gemini speech generation on the same AI Studio surface and credential.
	// The endpoint is the bare models collection: the adapter appends the
	// model id and picks the arm per utterance — SSE streaming for short text,
	// the non-streaming blob for text long enough to hit the streaming arm's
	// >60s truncation. The 3.8 pair shares the body, roster and credential;
	// the preview stays the default because it is the one the boards measured.
	{Provider: "gemini", Kind: protocol.SessionKindTTS, Adapter: "gemini.tts.v1", DefaultModel: "gemini-3.1-flash-tts-preview", Models: []string{"gemini-3.1-flash-tts-preview", "gemini-3.8-flash-tts", "gemini-3.8-flash-lite-tts"}, DefaultVoice: "Aoede", Transport: protocol.TransportHTTP, Endpoint: "https://generativelanguage.googleapis.com/v1beta/models"},
	{Provider: "gradium", Kind: protocol.SessionKindSTT, Adapter: "gradium.stt.v1", DefaultModel: "default", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.gradium.ai/api/speech/asr"},
	{Provider: "gradium", Kind: protocol.SessionKindTTS, Adapter: "gradium.tts.v1", DefaultModel: "default", DefaultVoice: "YTpq7expH9539ERJ", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.gradium.ai/api/speech/tts"},
	// Hamsa's realtime socket takes one WHOLE-UTTERANCE WAV per message — the
	// adapter buffers each turn and answers with a single final transcript, so
	// latency behaves like batch. Arabic-first; s2 selects the prior generation
	// through the same socket.
	{Provider: "hamsa", Kind: protocol.SessionKindSTT, Adapter: "hamsa.stt.v1", DefaultModel: "s3", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.tryhamsa.com/v1/realtime/ws"},
	// Hamsa TTS streams bare PCM over chunked HTTP. The session language picks
	// the Arabic dialect (ar-EG -> egy, bare ar -> MSA); the API takes no model.
	{Provider: "hamsa", Kind: protocol.SessionKindTTS, Adapter: "hamsa.tts.v1", DefaultModel: "default", DefaultVoice: "Salem", Transport: protocol.TransportHTTP, Endpoint: "https://api.tryhamsa.com/v1/realtime/tts-stream"},
	{Provider: "rime", Kind: protocol.SessionKindTTS, Adapter: "rime.tts.v1", DefaultModel: "coda", DefaultVoice: "astra", Transport: protocol.TransportWebSocket, Endpoint: "wss://users-ws.rime.ai/ws3"},
	{Provider: "fish", Kind: protocol.SessionKindTTS, Adapter: "fish.tts.v1", DefaultModel: "s2.1-pro", Models: []string{"s2.1-pro", "drama-3", "s2-pro", "s1", "s2.1-pro-free"}, DefaultVoice: "802e3bc2b27e49c2995d23ef70e6ac89", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.fish.audio/v1/tts/live"},
	{Provider: "inworld", Kind: protocol.SessionKindSTT, Adapter: "inworld.stt.v1", DefaultModel: "inworld-stt-1", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.inworld.ai/stt/v1/transcribe:streamBidirectional"},
	{Provider: "xai", Kind: protocol.SessionKindSTT, Adapter: "xai.stt.v1", DefaultModel: "stt", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.x.ai/v1/stt"},
	{Provider: "openai", Kind: protocol.SessionKindSTT, Adapter: "openai.stt.v1", DefaultModel: "gpt-live-transcribe", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.openai.com/v1/realtime"},
	{Provider: "openai", Kind: protocol.SessionKindRealtime, Adapter: "openai.realtime.v1", Protocol: protocol.SpeechProtocolOpenAIRealtimeV1, DefaultModel: "gpt-realtime-2.1", Models: []string{"gpt-realtime-2.1", "gpt-realtime-2.1-mini", "gpt-realtime-2", "gpt-realtime-1.5", "gpt-realtime", "gpt-realtime-mini"}, DefaultVoice: "marin", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.openai.com/v1/realtime"},
	// GPT-Live is a SECOND OpenAI realtime row, not another model on the
	// Realtime row: it speaks a different protocol on a different socket
	// (session.start on /v1/live/sessions with no query parameters, continuous
	// audio without commits, delegation instead of tool calls). The model is
	// explicitly selectable only — it never joins automatic selection — so
	// resolution reaches each model by name. gpt-live-1.2 (developers.openai.com
	// models/gpt-live-1.2, read 2026-12-19) is the same Live wire and $0.05/min
	// audio rate; its video input rides WebRTC only, which this WebSocket row
	// never carries, so its $0.07/min video rate cannot apply here.
	{Provider: "openai", Kind: protocol.SessionKindRealtime, Adapter: "openai.live.v1", Protocol: protocol.SpeechProtocolOpenAILiveV1, DefaultModel: "gpt-live-1", Models: []string{"gpt-live-1", "gpt-live-1.2"}, DefaultVoice: "marin", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.openai.com/v1/live/sessions"},
	// Gemini 3.8 Live is Google's current Live API generation (ai.google.dev
	// models, 2026-09-16): gemini-3.8-live is the low-latency default and
	// gemini-3.8-live-extended-thinking the reasoning tier, both on the SAME
	// BidiGenerateContent surface and wire protocol as the 3.1 preview, so
	// they are models on this row rather than a second adapter. Google labels
	// gemini-3.1-flash-live-preview legacy, but it stays the row default here:
	// it is the only Gemini Live id the S2S board has measured, and moving the
	// default is a routing change, not a table growth.
	{Provider: "google", Kind: protocol.SessionKindRealtime, Adapter: "google.live.v1", Protocol: protocol.SpeechProtocolGoogleLiveV1, DefaultModel: "gemini-3.1-flash-live-preview", Models: []string{"gemini-3.1-flash-live-preview", "gemini-3.8-live", "gemini-3.8-live-extended-thinking"}, DefaultVoice: "Puck", Transport: protocol.TransportWebSocket, Endpoint: "wss://generativelanguage.googleapis.com/ws/google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContentConstrained"},
	// Grok Voice 3.0 is xAI's current speech-to-speech generation
	// (docs.x.ai speech-to-speech guide, 2026-10-15): the same
	// wss://api.x.ai/v1/realtime socket, session fields, events and price as
	// 2.0, so it is a model on this row rather than a second adapter. The
	// grok-voice-latest alias already resolves to it; the pin is listed so a
	// caller can hold 3.0 when the alias moves on. reasoning.effort defaults
	// to "high" on 3.0 and is the caller's session.update field to lower.
	{Provider: "xai", Kind: protocol.SessionKindRealtime, Adapter: "xai.realtime.v1", Protocol: protocol.SpeechProtocolXAIRealtimeV1, DefaultModel: "grok-voice-latest", Models: []string{"grok-voice-latest", "grok-voice-3.0", "grok-voice-think-fast-2.0", "grok-voice-think-fast-1.0", "grok-voice-fast-1.0"}, DefaultVoice: "eve", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.x.ai/v1/realtime"},
	// No OpenAI TTS row: OpenAI shuts down tts-1, tts-1-hd and gpt-4o-mini-tts on
	// 2027-01-06 and names no speech model to replace them on /v1/audio/speech.
	// The adapter stays for hosted plans that name it until that date.
	// stt-rt-v6 shares the socket, start frame and endpoint knobs with v5 and is
	// the default a bare or auto pin gets: Soniox removes v5 on 2026-12-15 and
	// routes v5 requests to v6 at the same price. An explicit stt-rt-v5 pin
	// still resolves here. Unlisted ids (stt-rt-v4, preview ids) also resolve
	// to this row.
	{Provider: "soniox", Kind: protocol.SessionKindSTT, Adapter: "soniox.stt.v1", DefaultModel: "stt-rt-v6", Models: []string{"stt-rt-v6", "stt-rt-v5"}, Transport: protocol.TransportWebSocket, Endpoint: "wss://stt-rt.soniox.com/transcribe-websocket"},
	{Provider: "soniox", Kind: protocol.SessionKindTTS, Adapter: "soniox.tts.v1", DefaultModel: "tts-rt-v2", Transport: protocol.TransportWebSocket, Endpoint: "wss://tts-rt.soniox.com/tts-websocket"},
	{Provider: "smallest", Kind: protocol.SessionKindSTT, Adapter: "smallest.stt.v1", DefaultModel: "pulse", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.smallest.ai/waves/v1/stt/live"},
	{Provider: "smallest", Kind: protocol.SessionKindTTS, Adapter: "smallest.tts.v1", DefaultModel: "lightning_v3.1", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.smallest.ai/waves/v1/tts/live"},
	{Provider: "inworld", Kind: protocol.SessionKindTTS, Adapter: "inworld.tts.v2", DefaultModel: "inworld-tts-2", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.inworld.ai/tts/v1/voice:streamBidirectional"},
	{Provider: "palabra", Kind: protocol.SessionKindSTT, Adapter: "palabra.stt.v1", DefaultModel: "default", Transport: protocol.TransportWebSocket, Endpoint: "wss://stream.palabra.ai/asr/v1/speech-to-text/stream"},
	{Provider: "palabra", Kind: protocol.SessionKindTTS, Adapter: "palabra.tts.v1", DefaultModel: "auto", DefaultVoice: "default_low", Transport: protocol.TransportWebSocket, Endpoint: "wss://stream.palabra.ai/tts-api/v1/text-to-speech/stream"},
	// Meta Muse Voice Transcribe: realtime ASR over a JSON-handshake socket
	// with binary PCM frames, bearer API key carried in the handshake. The
	// prerecorded sibling (POST /v1/asr/transcribe) is a BatchTranscriber,
	// which this catalog does not publish.
	{Provider: "meta", Kind: protocol.SessionKindSTT, Adapter: "meta.stt.v1", DefaultModel: "muse-voice-transcribe-1.0", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.meta.ai/v1/asr/realtime"},
	{Provider: "speechify", Kind: protocol.SessionKindTTS, Adapter: "speechify.tts.v1", DefaultModel: "simba-3.0", Models: []string{"simba-3.5", "simba-3.2", "simba-3.0", "simba-multilingual", "simba-english"}, DefaultVoice: "geffen_32", Transport: protocol.TransportHTTP, Endpoint: "https://api.speechify.ai/v1/audio/stream"},
	// Nari Labs serves Qwen3-ASR and Qwen3-TTS in two serving classes each;
	// the realtime socket adds intent=transcription itself.
	{Provider: "nari", Kind: protocol.SessionKindSTT, Adapter: "nari.stt.v1", DefaultModel: "qwen3-asr-fast", Models: []string{"qwen3-asr-fast", "qwen3-asr"}, Transport: protocol.TransportWebSocket, Endpoint: "wss://api.narilabs.com/v1/realtime"},
	{Provider: "nari", Kind: protocol.SessionKindTTS, Adapter: "nari.tts.v1", DefaultModel: "qwen3-tts-fast", Models: []string{"qwen3-tts-fast", "qwen3-tts"}, DefaultVoice: "claire", Transport: protocol.TransportHTTP, Endpoint: "https://api.narilabs.com/v1/audio/speech"},
	// Paxa Labs paxa-tts-flash-v1 and v2 on the native endpoint, which carries
	// the reading language; the adapter routes v1 for en and th, v2 for en,
	// th and zh.
	{Provider: "paxa", Kind: protocol.SessionKindTTS, Adapter: "paxa.tts.v1", DefaultModel: "paxa-tts-flash-v1", Models: []string{"paxa-tts-flash-v1", "paxa-tts-flash-v2"}, DefaultVoice: "nomyen", Transport: protocol.TransportHTTP, Endpoint: "https://api.paxalabs.com/v1/tts"},
	// Munsit: Arabic-only munsit and the Arabic/English code-switching
	// munsit-en-ar share one listen socket, keyed by an x-api-key header. The
	// prerecorded sibling (POST /api/v1/audio/transcribe) is a
	// BatchTranscriber, which this catalog does not publish. Synthesis puts
	// the model id in the path; English sessions with no voice get the
	// adapter's English default instead of this Najdi one.
	{Provider: "munsit", Kind: protocol.SessionKindSTT, Adapter: "munsit.stt.v1", DefaultModel: "munsit", Models: []string{"munsit", "munsit-en-ar"}, Transport: protocol.TransportWebSocket, Endpoint: "wss://api.munsit.com/api/v1/listen"},
	{Provider: "munsit", Kind: protocol.SessionKindTTS, Adapter: "munsit.tts.v1", DefaultModel: "faseeh-v1-preview", DefaultVoice: "ar-najdi-male-2", Transport: protocol.TransportHTTP, Endpoint: "https://api.munsit.com/api/v1/text-to-speech/faseeh-v1-preview"},
	// Hopper: English-only nemotron-asr over a listen socket keyed by a
	// bearer header; the prerecorded sibling (POST /v1/audio/transcriptions)
	// is a BatchTranscriber, which this catalog does not publish. qwen3-tts
	// streams 24 kHz PCM and refuses requests without a voice.
	{Provider: "hopper", Kind: protocol.SessionKindSTT, Adapter: "hopper.stt.v1", DefaultModel: "nemotron-asr", Transport: protocol.TransportWebSocket, Endpoint: "wss://api.withhopper.com/stt/websocket"},
	{Provider: "hopper", Kind: protocol.SessionKindTTS, Adapter: "hopper.tts.v1", DefaultModel: "qwen3-tts", DefaultVoice: "elena", Transport: protocol.TransportHTTP, Endpoint: "https://api.withhopper.com/v1/audio/speech"},
	// FonadaLabs: Klone v3 Flash streams 24 kHz PCM and refuses requests
	// without a voice. Kapture v3 (POST /v3/asr/transcribe) is a
	// BatchTranscriber, which this catalog does not publish.
	{Provider: "fonada", Kind: protocol.SessionKindTTS, Adapter: "fonada.tts.v1", DefaultModel: "klone_v3_flash", DefaultVoice: "oWtnGZeg", Transport: protocol.TransportHTTP, Endpoint: "https://api.fonada.ai/v1/text-to-speech/stream"},
	// Omi Health: omi-medical-1 and omi-medical-2 over the US (Ohio) realtime
	// socket, with the key inside the JSON start frame. 16 kHz mono PCM16
	// only. omi-medical-2 is the default since Omi retired omi-medical-1
	// (2026-12-10); omi-medical-1 stays accepted. The prerecorded sibling (POST
	// /v1/audio/transcriptions) is a BatchTranscriber, which this catalog
	// does not publish.
	{Provider: "omi", Kind: protocol.SessionKindSTT, Adapter: "omi.stt.v1", DefaultModel: "omi-medical-2", Models: []string{"omi-medical-2", "omi-medical-1"}, Transport: protocol.TransportWebSocket, Endpoint: "wss://api.us.omi.health/v1/stream"},
	{Provider: "speechmatics", Kind: protocol.SessionKindSTT, Adapter: "speechmatics.stt.v1", DefaultModel: "standard", Models: []string{"standard", "enhanced"}, Transport: protocol.TransportWebSocket, Endpoint: "wss://global.rt.speechmatics.com/v2/"},
}

// Catalog returns every (provider, modality) this build implements, ordered so the
// published list is stable across restarts.
func Catalog() []CatalogEntry {
	entries := append([]CatalogEntry(nil), providerCatalog...)
	for index := range entries {
		entries[index].Models = append([]string(nil), entries[index].Models...)
		entries[index].ModelRoutes = append([]CatalogModelRoute(nil), entries[index].ModelRoutes...)
	}
	// Stable: a provider may publish several rows for one kind (openai
	// realtime vs live), and catalog order between them is what resolution
	// and automatic selection read.
	sort.SliceStable(entries, func(i, j int) bool {
		if entries[i].Provider != entries[j].Provider {
			return entries[i].Provider < entries[j].Provider
		}
		return entries[i].Kind < entries[j].Kind
	})
	return entries
}

// catalogHasProvider reports whether any modality of this provider is implemented.
func catalogHasProvider(provider string) bool {
	for _, entry := range providerCatalog {
		if entry.Provider == provider {
			return true
		}
	}
	return false
}

// catalogEntryFor resolves the catalog row for a (kind, provider, model)
// request. A provider may publish several rows for one kind when its models
// speak different protocols (openai realtime vs live), so the model decides:
// an exact model match wins; an empty or "auto" model takes the provider's
// FIRST row for the kind, which is the row that participates in automatic
// selection (rows added for explicit-only models come after it); a model no
// row lists resolves to the first row so that provider-local model ids the
// catalog does not enumerate keep working exactly as before.
func catalogEntryFor(kind protocol.SessionKind, provider, model string) (CatalogEntry, bool) {
	model = strings.TrimSpace(model)
	var first *CatalogEntry
	for index := range providerCatalog {
		entry := &providerCatalog[index]
		if entry.Provider != provider || entry.Kind != kind {
			continue
		}
		if first == nil {
			first = entry
		}
		if model != "" && model != "auto" && entry.ServesModel(model) {
			return *entry, true
		}
	}
	if first == nil {
		return CatalogEntry{}, false
	}
	return *first, true
}

// catalogEntriesFor returns every row a provider publishes for a kind, in
// catalog order.
func catalogEntriesFor(kind protocol.SessionKind, provider string) []CatalogEntry {
	var entries []CatalogEntry
	for _, entry := range providerCatalog {
		if entry.Provider == provider && entry.Kind == kind {
			entries = append(entries, entry)
		}
	}
	return entries
}

// ServesModel reports whether the row lists the model explicitly (its
// default or one of Models).
func (e CatalogEntry) ServesModel(model string) bool {
	if model == e.DefaultModel {
		return true
	}
	for _, candidate := range e.Models {
		if candidate == model {
			return true
		}
	}
	return false
}

func catalogEntryForAdapter(adapter string) (CatalogEntry, bool) {
	for _, entry := range providerCatalog {
		if entry.Adapter == adapter {
			return entry, true
		}
	}
	return CatalogEntry{}, false
}

// catalogModel is one published model row.
type catalogModel struct {
	ID        string                  `json:"id"`
	Provider  string                  `json:"provider"`
	Kind      protocol.SessionKind    `json:"kind"`
	Adapter   string                  `json:"adapter"`
	Protocol  protocol.SpeechProtocol `json:"protocol,omitempty"`
	Transport protocol.Transport      `json:"transport"`
	// Installed reports whether THIS process has the adapter loaded. A model can be
	// in the catalog and absent from a given deployment, and a caller needs to tell
	// those apart before wiring an id: only an installed row can open a session
	// here. Reporting the row rather than hiding it keeps the published list the
	// same shape everywhere while staying honest about this instance.
	Installed bool `json:"installed"`
	// RequiresConfig repeats the catalog's reason so a caller reading this list
	// learns the row needs deployment config BEFORE wiring the id, rather than
	// from a failed session.
	RequiresConfig string `json:"requires_config,omitempty"`
}

// models publishes the catalog. Unauthenticated on purpose: it names no customer,
// carries no credential, and an integrator has to be able to read it before the
// first session exists. It is exactly the data a `/gateway/models` page renders.
func (s *Server) models(writer http.ResponseWriter, request *http.Request) {
	installed := make(map[string]struct{}, len(s.runtime.Adapters))
	for _, adapter := range s.runtime.Adapters {
		installed[adapter] = struct{}{}
	}
	kindFilter := strings.ToLower(strings.TrimSpace(request.URL.Query().Get("kind")))
	providerFilter := strings.ToLower(strings.TrimSpace(request.URL.Query().Get("provider")))

	rows := make([]catalogModel, 0, len(providerCatalog))
	for _, entry := range Catalog() {
		if kindFilter != "" && string(entry.Kind) != kindFilter {
			continue
		}
		if providerFilter != "" && entry.Provider != providerFilter {
			continue
		}
		_, present := installed[entry.Adapter]
		models := entry.Models
		if len(models) == 0 {
			models = []string{entry.DefaultModel}
		}
		for _, model := range models {
			rows = append(rows, catalogModel{
				ID:             entry.Provider + ":" + model,
				Provider:       entry.Provider,
				Kind:           entry.Kind,
				Adapter:        entry.Adapter,
				Protocol:       entry.Protocol,
				Transport:      entry.Transport,
				Installed:      present,
				RequiresConfig: entry.RequiresDeploymentConfig,
			})
		}
	}
	writeJSON(writer, http.StatusOK, map[string]any{
		"protocol":          protocol.VoiceV0,
		"protocol_revision": protocol.CurrentRevision,
		"runtime": map[string]string{
			"name":      s.runtime.Name,
			"version":   s.runtime.Version,
			"placement": string(s.runtime.Placement),
		},
		"models": rows,
	})
}
