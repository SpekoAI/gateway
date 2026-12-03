package soniox

import (
	"encoding/json"

	"github.com/SpekoAI/gateway/metering"
	"github.com/SpekoAI/gateway/protocol"
)

// Billing operations. Soniox bills tokens, and no socket or job response
// carries a token count: the realtime finished frame reports
// total_audio_proc_ms and a completed async job reports audio_duration_ms.
// Both are Soniox's own measure of the audio it processed, so each attempt
// reports one duration_seconds operation in milliseconds of that audio, keyed
// by the model id Speko dialed and the execution mode. The relay prices that
// duration per audio second; the per-request usage log, when Speko can read
// it, still outranks this report.
//
// An operation carries no language and no features. Soniox has no per-language
// rate, and translation, diarization and context terms add no separate line
// item: the same duration is billed whether or not they are on.
const (
	sttStreamOperationID = "stream"
	batchOperationID     = "request"
)

// sttStreamObservation reports the processed audio of one realtime stream.
// complete is true only for the finished frame, which states the stream's
// total. Any other end (an error frame, a socket closed before finished, a
// graceful close that timed out) reports the latest total_audio_proc_ms Soniox
// sent as an incomplete operation: it is a lower bound on what Soniox
// processed, not proof of the full amount, so the relay keeps the attempt
// unresolved rather than settling it as complete.
func sttStreamObservation(model, requestID string, processedMS int64, seen, complete bool) *protocol.BillingObservation {
	observation := &protocol.BillingObservation{
		OperationID:       sttStreamOperationID,
		ProviderRequestID: requestID,
		Model:             model,
		Mode:              "streaming",
		Quantities:        map[string]int64{},
	}
	if seen {
		observation.Quantities["duration_seconds"] = processedMS
		observation.Complete = complete
	}
	return observation
}

// batchObservation reports the audio_duration_ms of a completed async job.
// A job body without the field, or no body at all (a job that never reached
// completed), yields an incomplete operation, never a zero-second one.
func batchObservation(model, transcriptionID string, job json.RawMessage) *protocol.BillingReport {
	observation := metering.Duration(batchOperationID, model, "batch", job, 1, "audio_duration_ms")
	observation.ProviderRequestID = transcriptionID
	return metering.Report(observation)
}
