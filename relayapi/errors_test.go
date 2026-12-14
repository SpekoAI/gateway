package relayapi_test

import (
	"strings"
	"testing"

	"github.com/SpekoAI/gateway/relayapi"
)

func TestErrorCodeSetIsClosedAndValid(t *testing.T) {
	t.Parallel()

	codes := relayapi.ErrorCodes()
	if len(codes) != 20 {
		t.Fatalf("closed code set has %d codes, want 20", len(codes))
	}
	seen := make(map[relayapi.ErrorCode]bool, len(codes))
	for _, code := range codes {
		if seen[code] {
			t.Fatalf("duplicate error code %q", code)
		}
		seen[code] = true
		body := relayapi.ErrorBody{Code: code, Message: "detail", Hint: relayapi.DefaultErrorHint(code)}
		if err := body.Validate(); err != nil {
			t.Fatalf("code %q must validate: %v", code, err)
		}
	}
}

func TestErrorEnvelopeValidation(t *testing.T) {
	t.Parallel()

	var envelope relayapi.ErrorEnvelope
	decodeFixture(t, "error-envelope.json", &envelope)

	mutated := envelope
	mutated.Error.Code = "provider_meltdown"
	assertInvalid(t, mutated.Validate(), "code: unsupported value")

	mutated = envelope
	mutated.Error.Message = " "
	assertInvalid(t, mutated.Validate(), "message: required")

	mutated = envelope
	mutated.Error.Hint = " "
	assertInvalid(t, mutated.Validate(), "hint: required")

	mutated = envelope
	mutated.Error.Hint = "line one\nline two"
	assertInvalid(t, mutated.Validate(), "trimmed single line")

	mutated = envelope
	mutated.Error.Hint = strings.Repeat("a", relayapi.MaxErrorHintBytes+1)
	assertInvalid(t, mutated.Validate(), "at most 512 bytes")
}

func TestErrorEventValidation(t *testing.T) {
	t.Parallel()

	event := relayapi.ErrorEvent{
		Type:  relayapi.ErrorEventType,
		Error: relayapi.ErrorBody{Code: relayapi.ErrorCodeRelayError, Message: "detail", Hint: relayapi.DefaultErrorHint(relayapi.ErrorCodeRelayError), Retryable: true},
	}
	if err := event.Validate(); err != nil {
		t.Fatalf("valid error event must validate: %v", err)
	}

	event.Type = "session.error"
	assertInvalid(t, event.Validate(), `got "session.error"`)

	event.Type = relayapi.ErrorEventType
	event.Error.Message = ""
	assertInvalid(t, event.Validate(), "message: required")
}

func TestCancelledAdmissionIsBoundToAnUnidentifiedTimeout(t *testing.T) {
	good := relayapi.ErrorBody{Code: relayapi.ErrorCodeRequestTimeout, Message: "Admission cancelled", Hint: "Check the open key", AdmissionCancelledSHA256: strings.Repeat("a", 64)}
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*relayapi.ErrorBody){
		func(b *relayapi.ErrorBody) { b.Retryable = true },
		func(b *relayapi.ErrorBody) { b.RequestID = "req" },
		func(b *relayapi.ErrorBody) { b.Code = relayapi.ErrorCodeRelayError },
		func(b *relayapi.ErrorBody) { b.AdmissionCancelledSHA256 = "a" },
		func(b *relayapi.ErrorBody) { b.AdmissionCancelledSHA256 = strings.Repeat("A", 64) },
		func(b *relayapi.ErrorBody) { b.AdmissionCancelledSHA256 = strings.Repeat("g", 64) },
	} {
		bad := good
		change(&bad)
		if bad.Validate() == nil {
			t.Fatal("invalid cancellation accepted")
		}
	}
}
