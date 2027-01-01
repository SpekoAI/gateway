// Package fonada implements the FonadaLabs (api.fonada.ai) speech adapters:
// Kapture v3 speech to text and Klone v3 Flash text to speech.
//
// # Kapture v3
//
// FonadaLabs documents one prerecorded endpoint, POST /v3/asr/transcribe, and
// no streaming endpoint, so transcription has a BatchTranscriber only.
//
// The request is multipart: the audio as `file` and a required `language_id`
// from ten codes (en, bn, gu, hi, kn, ml, mr, pa, ta, te). FonadaLabs
// refuses any other code with 400 unsupported_language before it charges, and
// the adapter refuses it before upload. The response carries the whole
// transcript, chunk-level timings and the processed duration. It has no word
// timings, no speaker labels and no confidence.
//
// FonadaLabs bills ₹6 per audio hour, per second of audio, so the adapter
// reports the response's audio_duration_s as duration_seconds.
//
// Docs: https://fonadalabs.ai/docs/speech-to-text/kapture-v3 (read 2026-11-17).
//
// # Klone v3 Flash
//
// POST /v1/text-to-speech/stream takes one utterance of at most 5,000
// characters as a multipart form (text, model, language, share_id,
// output_audio_codec) and streams headerless 24 kHz mono PCM16. The language is
// required, from twelve codes (bn, en, gu, hi, kn, ml, mr, or, pa, ta, te, ur).
// The adapter sends hi when the caller names none.
//
// FonadaLabs bills ₹6 per 10,000 input characters once audio starts, and
// refunds a request that fails before. The adapter reports characters. A paid
// Voice Arena voice multiplies the rate, so a managed session takes only the
// voices known to cost 1x.
//
// A 429 has two meanings. rate_limit_exceeded is retryable and puts the delay
// in the body, not in a Retry-After header. credits_exhausted means that the
// account is empty, which no retry fixes.
//
// Docs: https://fonadalabs.ai/docs/text-to-speech/klone-v3-flash (read
// 2027-01-01).
package fonada
