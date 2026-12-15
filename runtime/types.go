package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/SpekoAI/gateway/controlplane"
	"github.com/SpekoAI/gateway/protocol"
)

var (
	// ErrBackpressure means a bounded session queue is full. The caller retains
	// ownership of the rejected AudioInput and may retry or release it.
	ErrBackpressure = errors.New("runtime: backpressure")
	// ErrFrameTooLarge means a frame cannot ever fit in the configured bounded
	// audio queue. The caller retains ownership of the rejected input.
	ErrFrameTooLarge = errors.New("runtime: audio frame exceeds queue limit")
	// ErrSessionClosed means an input was submitted after the session started
	// closing. The caller retains ownership of any rejected audio input.
	ErrSessionClosed = errors.New("runtime: session is closed")
	// ErrNothingToCommit means a text commit found no open utterance to end:
	// nothing was appended since the last one, or it was already committed.
	// The provider stream stays usable.
	ErrNothingToCommit = errors.New("runtime: nothing to commit")
	// ErrSessionAborted means the runtime force-terminated the provider stream
	// because its local consumer or transport could not continue safely.
	ErrSessionAborted = errors.New("runtime: session aborted")
	// ErrSessionLeaseExpired means the session reached its fixed deadline.
	ErrSessionLeaseExpired = errors.New("runtime: session lease expired")
	// ErrUsageLimitExceeded means accepting the input would exceed the fixed
	// provider-usage allowance in the signed reservation. Lease renewal cannot
	// increase this allowance.
	ErrUsageLimitExceeded = errors.New("runtime: authorized usage exceeded")
	// ErrUnsupportedOperation means the selected kind cannot accept that input.
	ErrUnsupportedOperation = errors.New("runtime: unsupported session operation")
	// ErrOutputBackpressure means the consumer did not drain canonical events
	// within the configured bound. The session emits a terminal error event.
	ErrOutputBackpressure = errors.New("runtime: event consumer is too slow")
	// ErrPlanUnverified prevents accidental use of a plan without a configured
	// signature verifier.
	ErrPlanUnverified = errors.New("runtime: session plan was not verified")
)

// Limits bounds all session-owned buffering. Values are per active session.
type Limits struct {
	MaxInputMessages int
	MaxInputBytes    int
	MaxOutputEvents  int
}

// DefaultLimits are intentionally small enough that a misbehaving local
// caller cannot consume unbounded memory, while allowing normal audio frames.
func DefaultLimits() Limits {
	return Limits{
		MaxInputMessages: 64,
		MaxInputBytes:    1 << 20,
		MaxOutputEvents:  64,
	}
}

func (l Limits) validate() error {
	if l.MaxInputMessages < 1 {
		return errors.New("max input messages must be positive")
	}
	if l.MaxInputBytes < 1 {
		return errors.New("max input bytes must be positive")
	}
	if l.MaxOutputEvents < 1 {
		return errors.New("max output events must be positive")
	}
	return nil
}

// OpenRequest supplies the operation-specific information omitted from a
// signed SessionPlan because the plan is also used by local and remote APIs.
type OpenRequest struct {
	// Called synchronously after verification and before provider I/O. Metrics
	// consumers receive only the nonsecret, signed accounting projection.
	OnVerifiedCapacity func(*protocol.CapacityAttribution, protocol.CredentialSource)
	// TrackVerifiedCapacity acquires local physical capacity after verification,
	// before provider I/O. Its release runs only after provider teardown returns
	// and its event channel closes, independently of public session termination.
	TrackVerifiedCapacity func(*protocol.CapacityAttribution, protocol.CredentialSource) (release func(), err error)
	Kind                  protocol.SessionKind
	Plan                  protocol.SessionPlan
	Options               protocol.RequestOptions
	Media                 *protocol.MediaFormat
	Delivery              AudioDeliveryMode
	// RefreshCredential is passed through to AdapterRequest unchanged.
	RefreshCredential CredentialRefresher
	// Entitlements enables SQL-clock lease checks and bounded continuation when
	// the adapter permits it. Managed Google resumption currently stays refused.
	// No caller-supplied replacement plan or allowance is accepted.
	Entitlements EntitlementClient
}

// EntitlementClient is implemented by the hosted control-plane client.
type EntitlementClient interface {
	EntitlementClock(context.Context, protocol.SessionPlan) (time.Time, error)
	RenewEntitlement(context.Context, protocol.SessionPlan, controlplane.EntitlementRenewalRequest, string) (controlplane.EntitlementRenewal, string, error)
}

// ResumableProviderStream keeps one event source across funded socket changes.
// Detach must promptly stop the current socket, independently of an in-flight
// HTTP renewal or Resume. Resume must wait for provider setup acknowledgment.
type ResumableProviderStream interface {
	ProviderStream
	CanResume() bool
	Detach()
	// TightenPhysicalDeadline is concurrent and nonblocking. It may only
	// shorten this socket's Engine-derived cap, never extend or renew it.
	TightenPhysicalDeadline(time.Time)
	Resume(context.Context, protocol.DelegatedCredential) error
}

var ErrResumptionUnavailable = errors.New("runtime: provider resumption handle unavailable")

// CredentialRefresher obtains a fresh delegated credential for the SAME plan
// attempt: same route, same reservation, no new attempt. It exists for
// providers whose managed credential is single-use per connection, so an
// adapter that must redial mid-session (ElevenLabs dialogue after a Cancel)
// can authenticate the new socket.
type CredentialRefresher func(context.Context) (protocol.DelegatedCredential, error)

// LocalCredential is a customer-owned provider credential installed in the
// local runtime. It is deliberately separate from SessionPlan:
// BYOK secrets are never sent to, signed by, or logged by the control plane.
type LocalCredential struct {
	Kind protocol.CredentialKind
	// Exactly one of Value and ValueFile is configured. ValueFile is reread for
	// every session so an external OAuth refresher can rotate short-lived tokens
	// without restarting the Gateway.
	Value     string
	ValueFile string
}

// Adapter is the one provider-specific implementation point in the embedded
// engine. Framework integrations must use Session rather than this interface.
type Adapter interface {
	ID() string
	Open(context.Context, AdapterRequest) (ProviderStream, error)
}

// GoogleRealtimeAdapter identifies an installed Google realtime implementation
// for any installed ID. Wrappers return their underlying implementation's
// capability, and return false when it is absent or refused. This capability
// promises physical cap retention; it does not enable managed resumption.
type GoogleRealtimeAdapter interface {
	Adapter
	GoogleRealtimeAdapter() bool
}

type providerPhysicalDeadlineKey struct{}

// ProviderPhysicalDeadline returns the Engine's already validated monotonic
// replacement cap. It is independent of a caller/setup context's deadline and
// must be retained through setup, handoff and physical teardown. A zero value
// means the Engine did not supply a funded replacement cap. A SQL refresh may
// shorten this same pending cap; reading it never renews its original lifetime.
func ProviderPhysicalDeadline(ctx context.Context) time.Time {
	if current, ok := ctx.Value(providerPhysicalDeadlineKey{}).(func() time.Time); ok {
		return current()
	}
	deadline, _ := ctx.Value(providerPhysicalDeadlineKey{}).(time.Time)
	return deadline
}

// AdapterRequest contains the concrete, already-validated execution choice.
type AdapterRequest struct {
	// Continuation requests a stable ResumableProviderStream event source.
	Continuation bool
	// PhysicalDeadline is an optional monotonic cap derived by the Engine from
	// verified funding. It survives setup-context cancellation and a delayed
	// Open return. It never creates authority or extends signed time bounds.
	PhysicalDeadline time.Time
	Kind             protocol.SessionKind
	Plan             protocol.SessionPlan
	Options          protocol.RequestOptions
	Media            *protocol.MediaFormat
	// Delivery identifies whether audio is arriving at real-time cadence or
	// from a buffered upload. Adapters that require real-time pacing use it to
	// pace only buffered input and avoid adding latency to live streams.
	Delivery AudioDeliveryMode
	// RefreshCredential, when non-nil, mints a fresh credential for this
	// attempt. It is set only for managed provider-direct plans; BYOK and relay
	// credentials are permanent keys an adapter can simply reuse.
	RefreshCredential CredentialRefresher
	// TurnEvents is set by a relay that granted the session the provider's own
	// end of turn (relayapi turn_events). An adapter whose provider ends turns
	// only in a mode it otherwise keeps off (Nari's server VAD) turns that mode
	// on and sends protocol.EventSpeechEnded; every other adapter ignores it.
	TurnEvents bool

	// SilentCoverage asks a supporting STT adapter to report finalized silence
	// in provider event order. Only direct adapter consumers opt in.
	SilentCoverage bool
}

// EventSTTSilentCoverage is internal to the adapter's event stream. Data
// carries covered_ms and the finalized audio window on the same clock as
// transcript.final. It carries no transcript and never ends a turn by itself.
const EventSTTSilentCoverage protocol.EventType = "stt.silent_coverage"

// AudioDeliveryMode describes the cadence of audio supplied to an adapter.
type AudioDeliveryMode string

const (
	AudioDeliveryLive     AudioDeliveryMode = "live"
	AudioDeliveryBuffered AudioDeliveryMode = "buffered"
)

// ProviderStream is serialized by the runtime: WriteAudio, control methods,
// and Close never run concurrently for one session. Events may arrive
// concurrently from the provider implementation.
type ProviderStream interface {
	Events() <-chan ProviderEvent
	WriteAudio(context.Context, []byte) error
	CommitAudio(context.Context) error
	AppendText(context.Context, string) error
	CommitText(context.Context) error
	Cancel(context.Context) error
	Close(context.Context) error
}

// AbortingProviderStream provides serialized teardown after the runtime
// becomes terminal. Immediate concurrent physical interruption uses the
// separate InterruptingProviderStream capability. Normal input draining uses
// ProviderStream.Close first; cleanup joins teardown before capacity release.
type AbortingProviderStream interface {
	Abort(context.Context) error
}

// InterruptingProviderStream stops physical I/O promptly without joining a
// reader, waiting for an event consumer, or acquiring the runtime provider
// mutex. Interrupt must be safe concurrently with every provider operation.
// Serialized Abort/Close and event-channel closure still provide teardown
// evidence; Interrupt alone never releases tracked capacity.
type InterruptingProviderStream interface {
	Interrupt()
}

// ProviderControlStream is an optional capability of speech-to-speech
// streams: forwarding one bounded, protocol-allowlisted native provider
// command (protocol.ProviderControl) upstream. Streams without it refuse
// controls with ErrUnsupportedOperation.
type ProviderControlStream interface {
	SendProviderControl(context.Context, protocol.ProviderControl) error
}

// AgentTextProviderStream is an optional capability of STT streams: the
// provider takes what the voice agent is saying as recognition context.
// When AgentTextEnabled reports true, the session forwards AppendText (the
// agent's next spoken words) and CommitText (the end of the agent's turn or
// its interruption) to the stream. Every other STT stream refuses text before
// anything is queued, so an unsupported append cannot fail the transcription.
// AgentTextEnabled must be fixed for the stream's lifetime.
type AgentTextProviderStream interface {
	AgentTextEnabled() bool
}

// MaxAgentTextAppendRunes bounds one agent-text append on an STT session. An
// agent's turn arrives a word or a sentence at a time; the bound keeps a
// caller from writing an unbounded frame onto the provider socket.
const MaxAgentTextAppendRunes = 4096

// TurnSilenceProviderStream is an optional capability of STT streams whose
// provider ends the caller's turn on its own silences: changing them on the
// open stream, without a reconnect. minMS is the silence after which the
// provider ends a turn it is confident about, maxMS the silence after which
// it ends any turn. Callers own the bounds; the stream sends what it is given.
type TurnSilenceProviderStream interface {
	UpdateTurnSilence(ctx context.Context, minMS, maxMS int64) error
}

// TerminalErrorProviderStream preserves a terminal failure independently of
// the bounded event queue. Runtimes check it when Events closes so downstream
// backpressure cannot turn a dropped terminal event into clean completion.
type TerminalErrorProviderStream interface {
	TerminalError() error
}

// ProviderEvent is a provider adapter's normalized output. The adapter grants
// ownership of Data, Extensions, and Audio to the runtime when sending the
// event; it must not mutate any of them after delivery. Err terminates the
// attempt and is never emitted as a normal event.
type ProviderEvent struct {
	// Billing is trusted normalized usage, independent of public event forwarding.
	Billing *protocol.BillingObservation `json:"-"`

	Type       protocol.EventType
	Data       json.RawMessage
	Extensions map[string]json.RawMessage
	Audio      []byte
	Err        error
}

// ProviderError preserves the stable protocol classification when an adapter
// cannot continue an upstream stream. It must not contain credentials or raw
// request URLs.
type ProviderError struct {
	Code    string
	Message string
	// Hint is optional inside the gateway. When set it must be a fixed,
	// caller-safe remediation string; raw provider messages belong only in
	// Extensions. The relay edge supplies a code-based fallback when absent.
	Hint           string
	Retryable      bool
	ProviderStatus int
	Cause          error
	// Extensions may retain a provider's raw error payload for the local
	// canonical error event. Telemetry never copies this field; it reads the
	// provider's error code out of it through SafeProviderCode only.
	Extensions map[string]json.RawMessage
	// ProviderCode is optional: the provider's own machine-readable error
	// code, set by an adapter whose vendor names it where SafeProviderCode's
	// generic reading of Extensions would not look (a frame's type, a header
	// object, a mapped numeric code). Leave it empty otherwise.
	ProviderCode string
}

func (e *ProviderError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Cause != nil {
		return e.Cause.Error()
	}
	return "provider error"
}

func (e *ProviderError) Unwrap() error { return e.Cause }

// SafeHint exposes only the adapter-authored, caller-safe remediation. Relay
// versions that predate the concrete Hint field can discover it through this
// interface without coupling their provider-error classifier to a particular
// gateway release.
func (e *ProviderError) SafeHint() string {
	if e == nil {
		return ""
	}
	return e.Hint
}

// PlanVerifier verifies a SessionPlan signature against its trusted issuer.
// Managed routing uses control-plane keys; local routing uses a process-local
// signer. An engine refuses to open sessions without a verifier.
type PlanVerifier interface {
	Verify(context.Context, protocol.SessionPlan) error
}

// ClockedPlanVerifier authenticates the exact JWS, issuer and audience before
// invoking clock and fences the nonce with monotonic retention. It then
// validates all time bounds against SQL time. Renewable funded roots require
// this capability.
type ClockedPlanVerifier interface {
	PlanVerifier
	VerifyWithClock(context.Context, protocol.SessionPlan, func(context.Context) (time.Time, error)) error
}

// PlanVerifierFunc adapts a function into a PlanVerifier.
type PlanVerifierFunc func(context.Context, protocol.SessionPlan) error

func (f PlanVerifierFunc) Verify(ctx context.Context, plan protocol.SessionPlan) error {
	return f(ctx, plan)
}

// TelemetryEvent captures local experience metadata only. It intentionally
// contains no media, transcripts, or provider credentials.
//
// EventID identifies one event occurrence and stays stable across delivery
// retries, so an at-least-once exporter can be deduplicated by the receiver.
// The Engine assigns IDs at creation; the exporter assigns a missing ID once
// before enqueueing. Destination is empty for
// anonymous local routing or carries the plan-scoped contract for an
// authenticated attempt; Destination.Token is a credential and must never be
// logged or persisted by a sink. Data carries a redacted, provider-neutral
// payload for events that have one (for example usage.observed's provider
// request ID).
type TelemetryEvent struct {
	Name        string
	SessionID   string
	AttemptID   string
	At          time.Time
	EventID     string
	Destination protocol.Telemetry
	Data        json.RawMessage
	// Required marks the minimal terminal/usage events needed to meter a
	// managed route. Optional telemetry controls never suppress these events.
	Required bool
}

// TelemetrySink must return without waiting for network or disk I/O. Returning
// false reports a dropped event; it never affects session delivery.
type TelemetrySink interface {
	TryRecord(TelemetryEvent) bool
}

// NopTelemetry discards all telemetry and is safe for tests and local use.
type NopTelemetry struct{}

func (NopTelemetry) TryRecord(TelemetryEvent) bool { return true }

// Stats is a snapshot of bounded-buffer and terminal-session state.
type Stats struct {
	InputMessages    int
	InputBytes       int
	TelemetryDropped uint64
	EventSequence    uint64
}
