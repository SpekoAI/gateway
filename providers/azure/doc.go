// Package azure is the relay's integration for Microsoft's Azure Speech and Foundry
// speech models. It carries three adapters:
//
//   - BatchAdapter: MAI-Transcribe-2 and MAI-Transcribe-2.5 prerecorded
//     speech-to-text through the Azure Speech fast-transcription REST endpoint
//     in "enhanced mode" (batch.go; wire facts below).
//   - RealtimeAdapter: MAI-Transcribe-2-Streaming realtime speech-to-text
//     through the Microsoft Foundry Realtime API (realtime.go).
//   - TTSAdapter: DragonHDLatestNeural, MAI-Voice-2.1 and MAI-Voice-2.1-Flash synthesis
//     through the Speech service's SSML REST action (tts.go).
//
// The batch and TTS adapters authenticate with an Azure Speech resource key;
// the realtime adapter with the key of a Foundry resource that DEPLOYS the
// streaming model, which is a different credential (see realtime.go).
//
// # MAI-Transcribe-2-Streaming wire facts
//
// Taken from learn.microsoft.com/azure/ai-services/speech-service/
// mai-transcribe-2-streaming-realtime (read 2026-10-02; public preview):
//
//   - wss://{resource}.services.ai.azure.com/mai/v1/realtime?intent=transcription,
//     with the resource key in an `api-key` handshake header (a Microsoft
//     Entra bearer is the documented alternative). The protocol is
//     OpenAI-Realtime-like JSON.
//   - session.update{session:{type:"transcription", audio:{input:{format:
//     {type:"audio/pcm", rate:16000|24000}, transcription:{model:<deployment
//     name>, language:<code> or omitted}, turn_detection:null,
//     noise_reduction:null}}}} before any audio; settings lock at the first
//     append.
//   - input_audio_buffer.append carries base64 PCM16 mono. There is no
//     server-side speech detection: input_audio_buffer.commit asks for a
//     final ("completed") of everything since the previous commit.
//   - Server events: `delta` is newly FINALIZED text (concatenated verbatim),
//     `intermediate` (MAI-specific) is the provisional suffix after the last
//     delta, replacing the previous one; `completed` carries the commit
//     window's transcript. No word timings, confidence or language ids.
//   - Sessions last at most one hour. Sixty languages (the batch table), with
//     multilingual auto-detection when language is OMITTED — live, the
//     service refuses an explicit null, and its language enum is not the
//     batch table (tl, no; no as/bn/gu/ml/or/pa/te/yue). Served globally from
//     swedencentral, centralus, southindia/southeastasia (eastus2 coming).
//     Introductory price $0.54 per audio hour through 2026-12-31.
//
// # Dragon HD synthesis
//
// DragonHDLatestNeural uses the Azure Speech SSML REST action with a
// subscription key. Omitted voices select en-US-Ava. The SSML voice ends
// in :DragonHDLatestNeural, including when a caller supplies a bare persona.
// A voice from another tier is refused before synthesis. The managed Speech
// key is populated; its live access to Dragon HD has not been verified.
//
// # MAI-Voice-2.1 wire facts
//
// Taken from learn.microsoft.com/azure/ai-services/speech-service/mai-voices
// (read 2026-10-02; public preview): the same SSML action as every Azure
// prebuilt voice, POST https://{region}.tts.speech.microsoft.com/
// cognitiveservices/v1 with Ocp-Apim-Subscription-Key and
// X-Microsoft-OutputFormat. The MODEL is the voice-name suffix
// (`en-US-Harper:MAI-Voice-2.1`, `…:MAI-Voice-2.1-Flash`); every persona
// serves both models. 2.1 is the long-form, highest-fidelity tier ($22 per 1M
// characters), Flash the low-latency agent tier ($15 per 1M).
//
// # MAI-Transcribe-2 (batch) wire facts
//
// # Wire facts this package is built on
//
// Taken from learn.microsoft.com/azure/ai-services/speech-service/mai-transcribe
// and the fast-transcription / LLM Speech REST guides (read 2026-09-03):
//
//   - One synchronous call: POST https://{host}/speechtotext/transcriptions:transcribe
//     with the query api-version=2025-10-15. {host} is either the regional
//     Speech host {region}.api.cognitive.microsoft.com or a resource's own
//     {resource}.cognitiveservices.azure.com. MAI-Transcribe is served in
//     eastus, northeurope, southeastasia and westus; the catalog row names
//     the eastus regional host.
//   - Authentication is the Speech resource key in the
//     Ocp-Apim-Subscription-Key header (an Entra bearer is the documented
//     alternative; the relay holds a key).
//   - The body is multipart/form-data: an `audio` file part (WAV, MP3 or
//     FLAC; the relay always sends RIFF/WAVE) and a `definition` text part
//     holding JSON. enhancedMode.enabled=true plus enhancedMode.model
//     selects a MAI model; without it the request runs Azure's classic fast
//     transcription. Optional: locales (ONE bare ISO-639-1 code for MAI, the
//     model auto-detects and code-switches otherwise), diarization.enabled,
//     phraseList.phrases (keyword biasing), modelOptions.timestamps
//     ("word" | "segment" | "none", default none) and
//     modelOptions.transcribeStyle ("verbatim" default | "clean").
//   - The answer is {durationMilliseconds, combinedPhrases: [{channel,
//     text}], phrases: [{channel, speaker, offsetMilliseconds,
//     durationMilliseconds, text, locale, confidence, words: [...]}]}.
//     confidence is always 0 in enhanced mode, speaker is present only when
//     diarization was asked for, and word timings only for timestamps=word.
//   - Limits: audio under 300 MB and five hours; 400 is an unsupported or
//     over-long file, 413 an oversized body, 429 a quota or concurrency
//     limit. Launch list price is $0.10 per hour of audio.
//   - Sixty languages. locales takes bare codes ("en", "yue"), so a caller's
//     BCP-47 tag is reduced to its primary subtag and dropped when the model
//     does not list it.
//
// # MAI-Transcribe-2.5 (batch)
//
// Public preview from 2026-12-03 (learn.microsoft.com/azure/ai-services/
// speech-service/mai-transcribe, updated that day; techcommunity launch post
// "MAI-Transcribe-2.5: #1 on multilingual accuracy and speed, at $0.10 per
// hour of audio"). It is the same call as MAI-Transcribe-2 with
// enhancedMode.model "MAI-Transcribe-2.5": same action, api-version, key and
// definition fields. What differs:
//
//   - 65 languages: MAI-Transcribe-2's sixty plus cy, hr, jv, my and sr. The
//     adapter sends those five only to 2.5 (language.go).
//   - phraseList takes up to 10,000 terms.
//   - The MAI page no longer states file limits; it defers to the
//     Transcriptions - Transcribe reference, "shorter than 2 hours in audio
//     duration and smaller than 250 MB in size". The adapter holds 2.5 under
//     both (BatchLimits: 7,199 s, 250,000,000 bytes less the multipart
//     reserve) and leaves MAI-Transcribe-2 on its launch figures.
//   - The regions table's "Transcribe with MAI-Transcribe" column lists
//     centralindia, centralus, eastus, northeurope, southeastasia,
//     swedencentral, westeurope, westus and westus2; the catalog row names the
//     eastus host, as for MAI-Transcribe-2.
//   - Microsoft's model page says 2.5 diarizes and returns word timestamps;
//     the MAI page's own examples still name MAI-Transcribe-2.
//
// There is no 2.5 streaming model. Realtime MAI transcription is still
// MAI-Transcribe-2-Streaming.
//
// # Why MAI-Transcribe-2 is batch only
//
// MAI-Transcribe-2 has no realtime endpoint of its own. Voice Live can run
// `mai-transcribe` as its input transcriber, but that needs a chat model on
// the session, so it cannot stand behind the relay's streaming STT
// contract. Realtime MAI transcription is the separate
// MAI-Transcribe-2-Streaming model above, which the batch adapter refuses.
//
// The route is not routable until its live canary passes, which is the gate
// that catches a wrong model id or a changed definition schema before a
// customer pays admission latency for it.
package azure
