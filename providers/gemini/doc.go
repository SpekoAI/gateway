// Package gemini is the relay's integration for Google's AI Studio speech
// surface: the Gemini Transcribe family (speech-to-text, live and
// prerecorded: gemini-3.5-transcribe-live / gemini-3.5-transcribe and their
// stable successors gemini-transcribe-live-1 / gemini-transcribe-1) and Gemini Flash speech generation (text-to-speech), on
// provider "gemini": the AI Studio generative surface, a global endpoint
// authenticated with a raw API key in x-goog-api-key. Provider "google" is a
// separate key; it once carried Cloud Speech V2 and Cloud Text-to-Speech
// (Chirp, withdrawn 2026-10-26) and now serves only Gemini Live realtime.
//
// The split keeps one adapter per (provider, kind) — the shape the relay
// connector dispatches on — with one credential type per provider. The measured
// board already spells the split this way, keying Gemini speech rows under
// their own provider name.
//
// # Why this package exists at all
//
// Cloud Speech V2 has no streaming STT the relay can reach: its
// Speech.StreamingRecognize is bidirectional-streaming gRPC with no HTTP/JSON
// binding (the discovery probe was documented in the since-deleted
// providers/google/stt.go). That is why the relay had no live Google
// transcription route.
// Gemini's Live API is a plain WebSocket and closes that gap.
//
// # Wire facts this package is built on
//
// Verified against the live v1beta discovery document (revision 20260829) and
// by probing the live service on 2026-08-30:
//
//   - BidiGenerateContentSetup publishes inputAudioTranscription as an
//     AudioTranscriptionConfig, whose fields are diarization (bool),
//     wordTimestamp (bool), languageCodes ([]string, BCP-47), customVocabulary
//     ([]string) and mode (VERBATIM and siblings). languageHints,
//     languageAuto and adaptationPhrases are marked deprecated in the same
//     document and are therefore not sent.
//   - The live socket is the same BidiGenerateContent path the s2s adapter
//     dials. Streaming input is raw 16 kHz mono little-endian PCM carried as
//     base64 on realtimeInput.audio with mimeType "audio/pcm;rate=16000".
//   - The batch surface is POST /v1beta/interactions. It is absent from every
//     published discovery document (v1, v1alpha, v1beta, v1beta2, all at
//     revision 20260829), so its existence was established by probe rather
//     than assumed: POST /v1beta/interactions answers 403 "Method doesn't
//     allow unregistered callers" — the path routed, the credential did not —
//     while POST /v1beta/nonexistentsurface answers 404. That is the same
//     403-vs-404 discrimination the google STT adapter used to prove
//     :streamingRecognize does NOT exist over REST, read in the opposite
//     direction.
//
// # Where the Interactions schema comes from
//
// The REST discovery documents publish no Interactions surface, so its request
// and response field names are taken from the generated types in Google's own
// genai SDK (google-genai 2.20.0, google/genai/_gaos/types/interactions),
// which is machine-readable and versioned. Three things it settles that the
// prose documentation does not:
//
//   - Transcription settings ride generation_config.transcription_config, not
//     the request root.
//   - Within TranscriptionConfig, language_codes and custom_vocabulary are
//     current, while adaptation_phrases and the root-level diarization_mode and
//     timestamp_granularities are deprecated in favour of a discriminated
//     `mode` object. Only the verbatim mode carries diarization and word
//     timestamps; the smart mode carries neither.
//   - output_text is documented as the concatenated last model output, but the
//     SDK recomputes it from `steps` on every parse rather than trusting it, so
//     the decoder here reads steps first and falls back to the flat field.
//
// # Speech generation
//
// TTS rides the same surface and credential as everything above, on the
// generateContent pair: `:streamGenerateContent?alt=sse` streams the clip as
// base64 16-bit mono 24 kHz PCM chunks, and `:generateContent` returns it
// whole. The streaming arm intermittently truncates generations past ~60s of
// speech (finishReason OTHER on HTTP 200), so the adapter streams short
// utterances for time-to-first-audio and routes long text through the
// non-streaming arm — the same split the platform's google-gemini-tts adapter
// ships. Voice selection is prebuiltVoiceConfig only. RequestOptions.Language
// rides speechConfig.languageCode when it is a well-formed tag. The portable
// options carry no speaking style for TTS, so none is sent.
//
// Neither model id is routable until its live canary passes, which is the gate
// that catches a wrong id before a customer pays admission latency for it.
package gemini
