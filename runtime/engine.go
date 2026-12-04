package runtime

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/SpekoAI/gateway/protocol"
)

// Config configures an embedded Engine. Verifier is required because a runtime
// must not trust a customer-provided plan merely because it is well formed.
type Config struct {
	// MaxReplayEntries bounds retained attempts. Zero uses DefaultMaxReplayEntries.
	MaxReplayEntries int
	Adapters         []Adapter
	Verifier         PlanVerifier
	// LocalCredentials maps a signed provider name to a customer-owned BYOK
	// credential. The engine copies a matching credential only into the
	// ephemeral adapter request; the verified plan and session retain no secret.
	LocalCredentials map[string]LocalCredential
	Telemetry        TelemetrySink
	Limits           Limits
	Now              func() time.Time
}

// Engine opens provider-neutral sessions through registered provider adapters.
type Engine struct {
	adapters             map[string]Adapter
	verifier             PlanVerifier
	localCredentials     map[string]LocalCredential
	telemetry            TelemetrySink
	limits               Limits
	now                  func() time.Time
	admissionNow         func() time.Time
	maxReplayEntries     int
	planUsesMu           sync.Mutex
	planUses             map[planUseKey]*planUse
	fundedRetiredThrough time.Time // signed expiry cutoff, protected by planUsesMu
}

type planUseKey struct{ planID, attemptID [32]byte }
type planUse struct {
	expiresAt       time.Time
	wallClock       bool
	signedExpiresAt time.Time
}

// A custom verifier may validate signatures without consuming a replay cache.
// An Engine still admits only one successful stream for each issued attempt.
// A failed open with no stream can retry; an acquired stream remains spent even
// if its setup fails. This is local lifecycle tracking, not provider authority.
func (e *Engine) claimPlanUse(plan protocol.SessionPlan, current func() time.Time) (func(bool), error) {
	e.planUsesMu.Lock()
	defer e.planUsesMu.Unlock()
	now := current()
	// Verification may block or yield past expiry. Check again at the fence's
	// admission point before removing old uses or acquiring a provider stream.
	if err := plan.Validate(now); err != nil {
		return nil, fmt.Errorf("invalid session plan after verification: %w", err)
	}
	retentionNow := time.Now()
	var wallNow time.Time
	for key, use := range e.planUses {
		expiryNow := retentionNow
		if use.wallClock {
			if wallNow.IsZero() {
				wallNow = e.admissionNow()
			}
			expiryNow = wallNow
		}
		if !use.expiresAt.After(expiryNow) {
			// Forget the digest only after retaining its signed expiry cutoff.
			// Fresh SQL time may roll backwards; retirement must remain terminal.
			if use.signedExpiresAt.After(e.fundedRetiredThrough) {
				e.fundedRetiredThrough = use.signedExpiresAt
			}
			delete(e.planUses, key)
		}
	}
	key := planUseKey{sha256.Sum256([]byte(plan.PlanID)), sha256.Sum256([]byte(plan.AttemptID))}
	if e.planUses[key] != nil {
		return nil, ErrPlanReplay
	}
	if fundedGoogle(plan) && !plan.ExpiresAt.After(e.fundedRetiredThrough) {
		return nil, ErrPlanReplay
	}
	if len(e.planUses) >= e.maxReplayEntries {
		return nil, ErrReplayCacheFull
	}
	use := &planUse{expiresAt: plan.ExpiresAt, wallClock: !fundedGoogle(plan)}
	if !use.wallClock {
		use.signedExpiresAt = plan.ExpiresAt.UTC() // the signed claim, not a caller's monotonic annotation
		use.expiresAt = retentionNow.Add(plan.ExpiresAt.Sub(now))
	}
	e.planUses[key] = use
	return func(spent bool) {
		if spent {
			return
		}
		e.planUsesMu.Lock()
		defer e.planUsesMu.Unlock()
		if e.planUses[key] == use {
			delete(e.planUses, key)
		}
	}, nil
}

// New constructs an Engine with fixed per-session limits.
func New(config Config) (*Engine, error) {
	if config.MaxReplayEntries < 0 {
		return nil, errors.New("runtime: replay entry limit must be positive")
	}
	if config.MaxReplayEntries == 0 {
		config.MaxReplayEntries = DefaultMaxReplayEntries
	}
	limits := config.Limits
	if limits == (Limits{}) {
		limits = DefaultLimits()
	}
	if err := limits.validate(); err != nil {
		return nil, fmt.Errorf("runtime limits: %w", err)
	}
	if config.Verifier == nil {
		return nil, ErrPlanUnverified
	}
	adapters := make(map[string]Adapter, len(config.Adapters))
	for _, adapter := range config.Adapters {
		if adapter == nil || strings.TrimSpace(adapter.ID()) == "" {
			return nil, errors.New("runtime adapter must have an id")
		}
		if _, exists := adapters[adapter.ID()]; exists {
			return nil, fmt.Errorf("duplicate runtime adapter %q", adapter.ID())
		}
		adapters[adapter.ID()] = adapter
	}
	if config.Telemetry == nil {
		config.Telemetry = NopTelemetry{}
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	localCredentials := make(map[string]LocalCredential, len(config.LocalCredentials))
	for provider, credential := range config.LocalCredentials {
		provider = strings.TrimSpace(provider)
		credential.Value = strings.TrimSpace(credential.Value)
		credential.ValueFile = strings.TrimSpace(credential.ValueFile)
		if provider == "" || credential.Kind == "" || (credential.Value == "") == (credential.ValueFile == "") {
			return nil, errors.New("runtime local credentials need a provider, kind, and exactly one value source")
		}
		if _, err := resolveLocalCredential(credential); err != nil {
			return nil, fmt.Errorf("runtime local credential for provider %q: %w", provider, err)
		}
		localCredentials[provider] = credential
	}
	return &Engine{
		adapters:         adapters,
		verifier:         config.Verifier,
		localCredentials: localCredentials,
		telemetry:        config.Telemetry,
		limits:           limits,
		now:              config.Now,
		admissionNow:     newAdmissionClock(config.Now).now,
		maxReplayEntries: config.MaxReplayEntries,
		planUses:         make(map[planUseKey]*planUse),
	}, nil
}

// Open verifies a concrete session plan, opens its selected adapter, and emits
// session.ready only after the upstream stream is ready to accept work.
func (e *Engine) Open(ctx context.Context, request OpenRequest) (session *Session, err error) {
	authenticated := false
	var clock *fundedClock
	current := e.admissionNow
	defer func() {
		if err != nil && authenticated && !errors.Is(err, ErrPlanReplay) {
			at := e.now()
			if clock != nil {
				if trusted := clock.timestamp(); !trusted.IsZero() {
					at = trusted
				}
			}
			e.recordOpenFailure(request, err, at)
		}
	}()
	if fundedGoogle(request.Plan) {
		// The capability is required by the verified plan family, not selected by
		// the caller's optional callback. No local-clock/uncapped fallback exists.
		verifier, ok := e.verifier.(ClockedPlanVerifier)
		if !ok {
			return nil, errors.New("runtime: funded Google plans require a SQL-clock verifier")
		}
		clock = &fundedClock{client: request.Entitlements, plan: request.Plan, wall: e.now}
		err = verifier.VerifyWithClock(ctx, request.Plan, func(ctx context.Context) (time.Time, error) {
			authenticated = true
			if !e.supportsFundedGoogle(request.Plan) {
				return time.Time{}, ErrFundedGoogleAdapter
			}
			if !renewableGoogle(request.Plan) {
				return time.Time{}, ErrFundedGoogleClockAuthority
			}
			if request.Entitlements == nil {
				return time.Time{}, errors.New("runtime: funded Google plans require SQL-clock authority")
			}
			if _, err := clock.synchronize(ctx); err != nil {
				return time.Time{}, err
			}
			return clock.now(), nil
		})
		if err != nil {
			return nil, fmt.Errorf("verify funded session plan: %w", err)
		}
		current = clock.timestamp
	} else {
		if err := validateOpenRequest(request, current()); err != nil {
			return nil, err
		}
		if err := e.verifier.Verify(ctx, request.Plan); err != nil {
			return nil, fmt.Errorf("verify session plan: %w", err)
		}
		authenticated = true
	}
	if err := validateOpenRequest(request, current()); err != nil {
		return nil, err
	}
	adapter, ok := e.adapters[request.Plan.Route.Adapter]
	if !ok {
		return nil, fmt.Errorf("runtime adapter %q is not installed", request.Plan.Route.Adapter)
	}
	finishUse, err := e.claimPlanUse(request.Plan, current)
	if err != nil {
		return nil, err
	}
	spent := false
	defer func() { finishUse(spent) }()

	sessionCtx, cancel := context.WithCancel(context.Background())
	openStarted := e.now()
	adapterPlan := request.Plan
	if request.Plan.Execution.CredentialSource == protocol.CredentialsBYOK {
		credential, ok := e.localCredentials[request.Plan.Route.Provider]
		if !ok {
			cancel()
			return nil, fmt.Errorf("runtime: BYOK credential for provider %q is not configured", request.Plan.Route.Provider)
		}
		value, err := resolveLocalCredential(credential)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("runtime: load BYOK credential for provider %q: %w", request.Plan.Route.Provider, err)
		}
		adapterPlan.Route.Credential = &protocol.DelegatedCredential{
			Kind: credential.Kind, Value: value, ExpiresAt: request.Plan.ExpiresAt,
		}
	}
	// The caller's own voice always wins; the signed route only fills a blank.
	// Without this, `provider: "auto"` plus TTS is unusable: every voice-taking
	// adapter rejects an empty voice id, and a caller that delegated the vendor
	// choice has no way to know which vendor's id space to send one from.
	adapterOptions := request.Options
	// Paxa, Munsit and Hamsa resolve language-specific defaults and must
	// distinguish the caller's explicit voice from the signed plan's fallback.
	languageVoice := adapterPlan.Route.Provider == "paxa" || adapterPlan.Route.Provider == "munsit" || adapterPlan.Route.Provider == "hamsa"
	if strings.TrimSpace(adapterOptions.Voice) == "" && (!languageVoice || strings.TrimSpace(adapterOptions.Language) == "") {
		adapterOptions.Voice = adapterPlan.Route.Voice
	}
	var capacity *protocol.CapacityAttribution
	if request.Plan.Capacity != nil {
		value := *request.Plan.Capacity
		capacity = &value
	}
	release := func() {}
	if request.TrackVerifiedCapacity != nil {
		tracked, err := request.TrackVerifiedCapacity(capacity, request.Plan.Execution.CredentialSource)
		if err != nil {
			cancel()
			return nil, err
		}
		var once sync.Once
		release = func() {
			once.Do(func() {
				if tracked != nil {
					tracked()
				}
			})
		}
	}
	if request.OnVerifiedCapacity != nil {
		request.OnVerifiedCapacity(capacity, request.Plan.Execution.CredentialSource)
	}
	providerCtx := ctx
	cancelOpen := func() {}
	var fundedDeadline time.Time
	var fundedHorizon time.Time
	if clock != nil {
		fundedHorizon = request.Plan.Reservation.LeaseExpiresAt
		if credential := request.Plan.Route.Credential; credential != nil && credential.ExpiresAt.Before(fundedHorizon) {
			fundedHorizon = credential.ExpiresAt
		}
		if end := request.Plan.Reservation.Billing.RenewableUntil; end.Before(fundedHorizon) {
			fundedHorizon = end
		}
		anchored := time.Now()
		fundedDeadline = anchored.Add(fundedHorizon.Sub(clock.now()))
		providerCtx, cancelOpen = context.WithDeadlineCause(ctx, fundedDeadline, ErrSessionLeaseExpired)
	}
	defer cancelOpen()
	if providerCtx.Err() != nil {
		cancel()
		release()
		return nil, context.Cause(providerCtx)
	}
	stream, err := adapter.Open(providerCtx, AdapterRequest{Kind: request.Kind, Plan: adapterPlan, Options: adapterOptions, Media: request.Media, Delivery: request.Delivery, RefreshCredential: request.RefreshCredential, Continuation: clock != nil, PhysicalDeadline: fundedDeadline})
	if providerCtx.Err() != nil {
		err = context.Cause(providerCtx)
	}
	if clock != nil && (!time.Now().Before(fundedDeadline) || !clock.now().Before(fundedHorizon)) {
		err = ErrSessionLeaseExpired
	}
	if err != nil {
		cancel()
		if stream == nil {
			release()
		} else {
			spent = true
			go stopOpenedProvider(stream, release)
		}
		return nil, fmt.Errorf("open provider stream: %w", err)
	}
	openLatency := e.now().Sub(openStarted)
	if stream == nil {
		cancel()
		release()
		return nil, errors.New("provider stream is required")
	}
	providerEvents := stream.Events()
	if providerEvents == nil {
		spent = true
		cancel()
		go stopOpenedProvider(stream, release)
		return nil, errors.New("provider stream must expose an events channel")
	}

	spent = true
	session = &Session{
		kind:            request.Kind,
		plan:            request.Plan,
		stream:          stream,
		providerEvents:  providerEvents,
		ctx:             sessionCtx,
		cancel:          cancel,
		input:           newInputQueue(e.limits.MaxInputMessages, e.limits.MaxInputBytes),
		events:          make(chan protocol.Event, e.limits.MaxOutputEvents+1),
		done:            make(chan struct{}),
		eventsStopped:   make(chan struct{}),
		physicalStopped: make(chan struct{}),
		releasePhysical: release,
		limits:          e.limits,
		telemetry:       e.telemetry,
		now:             e.now,
	}
	if request.Media != nil {
		session.media = *request.Media
	}
	if clock != nil {
		resumable, ok := stream.(ResumableProviderStream)
		if !ok {
			err = errors.New("runtime: funded stream cannot continue")
		}
		if !clock.now().Before(request.Plan.Reservation.LeaseExpiresAt) {
			err = ErrSessionLeaseExpired
		}
		if err != nil {
			cancel()
			go stopOpenedProvider(stream, release)
			return nil, err
		}
		session.now = clock.timestamp
		continuationCtx, continuationCancel := context.WithCancel(sessionCtx)
		session.continuation = &continuation{ctx: continuationCtx, cancel: continuationCancel, session: session, client: request.Entitlements, clock: clock, stream: resumable, expires: request.Plan.Reservation.LeaseExpiresAt, authorizedUnits: request.Plan.Reservation.Usage.AuthorizedUnits, changed: make(chan struct{})}
		// A shorter caller setup context limits Open only, not execution.
		session.continuation.hardDeadline = fundedDeadline
		session.continuation.horizon = fundedHorizon
	}
	session.setLeaseDeadline(request.Plan.Reservation.LeaseExpiresAt)
	session.emitRegular(protocol.EventSessionReady, nil, nil, nil)
	session.record("session.opened", openLatencyData(openLatency))
	go session.runInput()
	go session.runEvents()
	if session.continuation != nil {
		go session.continuation.run()
	}
	return session, nil
}

const maxLocalCredentialBytes = 64 << 10

func resolveLocalCredential(credential LocalCredential) (string, error) {
	if credential.ValueFile == "" {
		if credential.Value == "" {
			return "", errors.New("credential value is empty")
		}
		return credential.Value, nil
	}
	file, err := os.Open(credential.ValueFile)
	if err != nil {
		return "", err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxLocalCredentialBytes+1))
	if err != nil {
		return "", err
	}
	if len(data) > maxLocalCredentialBytes {
		return "", fmt.Errorf("credential file exceeds %d bytes", maxLocalCredentialBytes)
	}
	value := strings.TrimSpace(string(data))
	if value == "" {
		return "", errors.New("credential file is empty")
	}
	return value, nil
}

func validateOpenRequest(request OpenRequest, now time.Time) error {
	if c := request.Plan.Capacity; c != nil {
		expected := string(request.Kind) + "_streams"
		if request.Kind == protocol.SessionKindRealtime {
			expected = "realtime_sessions"
		}
		if c.Capability != expected {
			return fmt.Errorf("invalid signed capacity kind")
		}
	}
	if err := request.Plan.Validate(now); err != nil {
		return fmt.Errorf("invalid session plan: %w", err)
	}
	switch request.Kind {
	case protocol.SessionKindSTT, protocol.SessionKindRealtime:
		if request.Plan.Reservation.Usage.Unit != protocol.UsageUnitDurationSeconds {
			return fmt.Errorf("invalid session plan: %s requires duration_seconds usage", request.Kind)
		}
		if request.Media == nil {
			return fmt.Errorf("media is required for %s", request.Kind)
		}
		if err := request.Media.Validate(); err != nil {
			return fmt.Errorf("invalid media: %w", err)
		}
	case protocol.SessionKindTTS:
		if request.Plan.Reservation.Usage.Unit != protocol.UsageUnitCharacters {
			return fmt.Errorf("invalid session plan: tts requires characters usage")
		}
		if request.Media == nil {
			return fmt.Errorf("media is required for %s", request.Kind)
		}
		if err := request.Media.Validate(); err != nil {
			return fmt.Errorf("invalid media: %w", err)
		}
	case protocol.SessionKindLLM:
		if request.Plan.Reservation.Usage.Unit != protocol.UsageUnitDurationSeconds {
			return fmt.Errorf("invalid session plan: llm requires duration_seconds usage")
		}
		if request.Media != nil {
			return fmt.Errorf("media is not valid for llm sessions")
		}
	default:
		return fmt.Errorf("unsupported session kind %q", request.Kind)
	}
	return nil
}

// Session is an active, single-provider attempt. Its methods are safe to call
// from multiple goroutines; provider calls remain serialized by runInput.
type Session struct {
	continuation    *continuation
	kind            protocol.SessionKind
	media           protocol.MediaFormat
	plan            protocol.SessionPlan
	stream          ProviderStream
	providerEvents  <-chan ProviderEvent
	ctx             context.Context
	cancel          context.CancelFunc
	input           *inputQueue
	events          chan protocol.Event
	done            chan struct{}
	eventsStopped   chan struct{}
	physicalStopped chan struct{}
	releasePhysical func()
	limits          Limits
	telemetry       TelemetrySink
	now             func() time.Time

	sequence         atomic.Uint64
	telemetryDropped atomic.Uint64

	errMu sync.RWMutex
	err   error

	providerMu         sync.Mutex
	finishOnce         sync.Once
	providerOnce       sync.Once
	outputMu           sync.Mutex
	outputClosed       bool
	leaseMu            sync.Mutex
	leaseTimer         *time.Timer
	leaseDeadline      time.Time
	leaseSequence      uint64
	usageMu            sync.Mutex
	usedUnits          int64
	acceptedAudioBytes int64
	audioInFlight      bool
	audioUncertain     bool
	usageSealed        bool
	usageOnce          sync.Once

	// agentTextMu orders agent-text input. agentTurnEndPending is an STT
	// agent end of turn that found the input queue full; it goes ahead of
	// the next agent text, ahead of the next caller input when both fit, or
	// last before the provider closes. agentTextRunes counts the agent text
	// queued, which managed sessions bound (AgentTextRunesPerAuthorizedSecond).
	agentTextMu         sync.Mutex
	agentTurnEndPending atomic.Bool
	agentTextRunes      int64
}

// AudioInput transfers ownership of Data to the session after SubmitAudio
// returns nil. Release is called once when the provider consumes or the
// runtime discards the input. When SubmitAudio returns an error, the caller
// retains ownership and Release is not invoked.
type AudioInput struct {
	Data    []byte
	Release func()
}

// Events contains canonical events in provider order. It closes after a
// terminal event. The session owns event Audio buffers until delivery.
func (s *Session) Events() <-chan protocol.Event { return s.events }

// Done closes when the session becomes terminal. Events may still contain the
// already-enqueued terminal event and should be drained independently.
func (s *Session) Done() <-chan struct{} { return s.done }

// Err returns the terminal error, if the session ended abnormally.
func (s *Session) Err() error {
	s.errMu.RLock()
	defer s.errMu.RUnlock()
	return s.err
}

// Wait blocks until the session is terminal or ctx expires.
func (s *Session) Wait(ctx context.Context) error {
	select {
	case <-s.done:
		return s.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

// SubmitAudio enqueues an audio frame without copying it.
func (s *Session) SubmitAudio(input AudioInput) error {
	if s.kind != protocol.SessionKindSTT && s.kind != protocol.SessionKindRealtime {
		return ErrUnsupportedOperation
	}
	if len(input.Data) == 0 {
		return fmt.Errorf("runtime: audio input is empty")
	}
	return s.pushAfterPendingAgentTurnEnd(inputMessage{kind: inputAudio, audio: audioInput{data: input.Data, release: input.Release}})
}

// CommitAudio marks an STT boundary after all earlier audio frames.
func (s *Session) CommitAudio() error {
	if s.kind != protocol.SessionKindSTT && s.kind != protocol.SessionKindRealtime {
		return ErrUnsupportedOperation
	}
	return s.pushAfterPendingAgentTurnEnd(inputMessage{kind: inputAudioCommit})
}

// AgentTextRunesPerAuthorizedSecond bounds the agent text a managed STT
// session sends: Soniox bills agent text as input text tokens, which the
// session's audio-duration reservation does not cover. An agent speaking
// without pause says about 15 characters a second; text past the bound is
// dropped. BYOK sessions are not bounded.
const AgentTextRunesPerAuthorizedSecond = 25

// pushAfterPendingAgentTurnEnd queues caller input, preceded by an agent end
// of turn that found the input queue full, so the provider hears the turn
// end before the caller's later audio. The two are queued together or the
// turn end keeps waiting: it never takes the slot the caller's input needs,
// which would fail the session with ErrBackpressure.
func (s *Session) pushAfterPendingAgentTurnEnd(message inputMessage) error {
	if s.agentTurnEndPending.Load() {
		s.agentTextMu.Lock()
		if s.agentTurnEndPending.Load() {
			err := s.input.tryPushPair(inputMessage{kind: inputTextCommit}, message)
			if !errors.Is(err, ErrBackpressure) {
				if err == nil {
					s.agentTurnEndPending.Store(false)
				}
				s.agentTextMu.Unlock()
				return err
			}
		}
		s.agentTextMu.Unlock()
	}
	return s.input.tryPush(message)
}

// queuePendingAgentTurnEndLocked queues an agent end of turn that found the
// input queue full, ahead of the agent text that follows it. It reports
// false while the queue still has no room. A turn end still held when input
// closes is sent after the last queued input, before the provider closes.
func (s *Session) queuePendingAgentTurnEndLocked() bool {
	if !s.agentTurnEndPending.Load() {
		return true
	}
	if s.input.tryPush(inputMessage{kind: inputTextCommit}) != nil {
		return false
	}
	s.agentTurnEndPending.Store(false)
	return true
}

// AppendText queues TTS or LLM input after prior session input. On an STT
// session it queues the voice agent's next spoken words, in order with the
// caller's audio, when the stream was opened with agent text on
// (AgentTextProviderStream); every other STT session refuses it here, before
// anything is queued. Agent text is context, not input the transcript is
// made of: while the provider is slow to take input (the queue a quarter
// full) it is dropped rather than queued, so it can neither crowd out the
// caller's audio nor fail the session with ErrBackpressure.
func (s *Session) AppendText(text string) error {
	if s.kind == protocol.SessionKindSTT {
		if !s.agentText() {
			return ErrUnsupportedOperation
		}
		if text == "" {
			return fmt.Errorf("runtime: text input is empty")
		}
		if utf8.RuneCountInString(text) > MaxAgentTextAppendRunes {
			return fmt.Errorf("runtime: agent text input exceeds %d characters", MaxAgentTextAppendRunes)
		}
		runes := int64(utf8.RuneCountInString(text))
		s.agentTextMu.Lock()
		defer s.agentTextMu.Unlock()
		// The last turn's end comes first. While it still finds no room, this
		// text is dropped with it waiting, never joined to that turn.
		if !s.queuePendingAgentTurnEndLocked() {
			return nil
		}
		if s.plan.Execution.CredentialSource == protocol.CredentialsManaged &&
			s.agentTextRunes+runes > s.plan.Reservation.Usage.AuthorizedUnits*AgentTextRunesPerAuthorizedSecond {
			return nil
		}
		queued, err := s.input.tryPushOptional(inputMessage{kind: inputTextAppend, text: text})
		if queued {
			s.agentTextRunes += runes
		}
		return err
	}
	if s.kind != protocol.SessionKindTTS && s.kind != protocol.SessionKindLLM && s.kind != protocol.SessionKindRealtime {
		return ErrUnsupportedOperation
	}
	if text == "" {
		return fmt.Errorf("runtime: text input is empty")
	}
	if s.kind != protocol.SessionKindTTS {
		return s.input.tryPush(inputMessage{kind: inputTextAppend, text: text})
	}
	units := int64(utf8.RuneCountInString(text))
	s.usageMu.Lock()
	defer s.usageMu.Unlock()
	if units <= 0 || units > s.plan.Reservation.Usage.AuthorizedUnits-s.usedUnits {
		return ErrUsageLimitExceeded
	}
	if err := s.input.tryPush(inputMessage{kind: inputTextAppend, text: text}); err != nil {
		return err
	}
	s.usedUnits += units
	return nil
}

// CommitText marks a TTS or LLM utterance boundary. On an STT session with
// agent text on, it marks the end of the agent's turn, or the point where the
// agent was interrupted. It may use the whole queue, unlike agent text, since
// a lost end of turn joins the agent's next turn to this one. One that finds
// the queue full does not fail the session: it is kept and queued ahead of
// the next agent text.
func (s *Session) CommitText() error {
	if s.kind == protocol.SessionKindSTT {
		if !s.agentText() {
			return ErrUnsupportedOperation
		}
		s.agentTextMu.Lock()
		defer s.agentTextMu.Unlock()
		if s.agentTurnEndPending.Load() {
			// The turn already has its end waiting; this one adds nothing.
			s.queuePendingAgentTurnEndLocked()
			return nil
		}
		err := s.input.tryPush(inputMessage{kind: inputTextCommit})
		if errors.Is(err, ErrBackpressure) {
			s.agentTurnEndPending.Store(true)
			return nil
		}
		return err
	}
	if s.kind != protocol.SessionKindTTS && s.kind != protocol.SessionKindLLM && s.kind != protocol.SessionKindRealtime {
		return ErrUnsupportedOperation
	}
	return s.input.tryPush(inputMessage{kind: inputTextCommit})
}

// agentText reports whether this STT session's stream takes agent text. The
// stream is fixed at Open, so the answer never changes for a session.
func (s *Session) agentText() bool {
	stream, ok := s.stream.(AgentTextProviderStream)
	return ok && stream.AgentTextEnabled()
}

// Cancel requests best-effort cancellation after all earlier queued input.
func (s *Session) Cancel() error {
	return s.input.tryPush(inputMessage{kind: inputCancel})
}

// SendProviderControl queues one native provider command for a realtime
// session. The envelope is validated against the route's speech protocol
// before it is queued, so a Realtime-only control on a Live session — or an
// unknown command on either — is refused synchronously with
// ErrUnsupportedOperation rather than reaching the provider.
func (s *Session) SendProviderControl(control protocol.ProviderControl) error {
	if s.kind != protocol.SessionKindRealtime {
		return ErrUnsupportedOperation
	}
	if _, ok := s.stream.(ProviderControlStream); !ok {
		return ErrUnsupportedOperation
	}
	if err := control.Validate(protocol.SpeechProtocol(s.plan.Route.Adapter)); err != nil {
		return fmt.Errorf("%w: %v", ErrUnsupportedOperation, err)
	}
	return s.input.tryPush(inputMessage{kind: inputProviderControl, control: control})
}

// Close begins a graceful close. Queued input is sent in order and the stream
// then receives Close. It never waits for provider or telemetry I/O.
func (s *Session) Close() {
	if s.continuation != nil && s.continuation.close() {
		s.finish(nil)
		return
	}
	s.input.close()
}

// Abort claims terminal failure and interrupts physical I/O immediately when
// supported, then joins provider teardown asynchronously. Use it when a local
// transport has failed and graceful draining has no viable consumer.
func (s *Session) Abort() {
	s.fail(ErrSessionAborted)
}

func (s *Session) setLeaseDeadline(deadline time.Time) {
	s.leaseMu.Lock()
	s.setLeaseDeadlineLocked(deadline)
	s.leaseMu.Unlock()
}

func (s *Session) setLeaseDeadlineLocked(deadline time.Time) {
	s.leaseSequence++
	sequence := s.leaseSequence
	s.leaseDeadline = deadline
	if s.leaseTimer != nil {
		s.leaseTimer.Stop()
	}
	now := s.now()
	if s.continuation != nil {
		now = s.continuation.clock.now()
	}
	delay := deadline.Sub(now)
	if s.continuation != nil {
		delay = min(delay, time.Until(s.continuation.hardDeadline))
	}
	if delay < 0 {
		delay = 0
	}
	s.leaseTimer = time.AfterFunc(delay, func() {
		s.leaseMu.Lock()
		expired := sequence == s.leaseSequence
		s.leaseMu.Unlock()
		if expired {
			if s.continuation != nil {
				s.continuation.expire(deadline)
			} else {
				s.fail(ErrSessionLeaseExpired)
			}
		}
	})
}

func (s *Session) stopLeaseTimer() {
	s.leaseMu.Lock()
	s.leaseSequence++
	if s.leaseTimer != nil {
		s.leaseTimer.Stop()
	}
	s.leaseMu.Unlock()
}

// Stats returns a point-in-time view of bounded queue usage.
func (s *Session) Stats() Stats {
	messages, bytes := s.input.stats()
	return Stats{
		InputMessages:    messages,
		InputBytes:       bytes,
		TelemetryDropped: s.telemetryDropped.Load(),
		EventSequence:    s.sequence.Load(),
	}
}

func (s *Session) runInput() {
	for {
		message, ok := s.input.pop(s.ctx)
		if !ok {
			if s.ctx.Err() == nil {
				// An agent end of turn still held when input closed (the
				// queue had no room for it) goes last, before the close.
				if s.agentTurnEndPending.Swap(false) {
					if err := s.dispatch(inputMessage{kind: inputTextCommit}); err != nil {
						s.fail(err)
						return
					}
				}
				s.closeProvider()
			}
			return
		}
		if err := s.dispatch(message); err != nil {
			s.fail(err)
			return
		}
	}
}

func (s *Session) dispatch(message inputMessage) error {
	for {
		if s.continuation != nil {
			if err := s.continuation.beforeIO(); err != nil {
				if message.kind == inputAudio && message.audio.release != nil {
					message.audio.release()
				}
				return err
			}
		}
		s.providerMu.Lock()
		if s.continuation == nil || s.continuation.ready() {
			break
		}
		s.providerMu.Unlock()
	}
	defer s.providerMu.Unlock()

	switch message.kind {
	case inputAudio:
		s.usageMu.Lock()
		if s.continuation != nil && !s.continuation.audioFits(s.acceptedAudioBytes, int64(len(message.audio.data))) {
			s.usageMu.Unlock()
			if message.audio.release != nil {
				message.audio.release()
			}
			return ErrUsageLimitExceeded
		}
		if s.usageSealed {
			s.usageMu.Unlock()
			if message.audio.release != nil {
				message.audio.release()
			}
			return ErrSessionClosed
		}
		s.audioInFlight = true
		s.usageMu.Unlock()
		err := s.stream.WriteAudio(s.ctx, message.audio.data)
		s.usageMu.Lock()
		s.audioInFlight = false
		if err == nil {
			if frameBytes := int64(len(message.audio.data)); frameBytes > math.MaxInt64-s.acceptedAudioBytes {
				s.acceptedAudioBytes = math.MaxInt64
			} else {
				s.acceptedAudioBytes += frameBytes
			}
		} else {
			// A failed transport write may already have reached the provider.
			s.audioUncertain = true
		}
		s.usageMu.Unlock()
		if message.audio.release != nil {
			message.audio.release()
		}
		return err
	case inputAudioCommit:
		return s.stream.CommitAudio(s.ctx)
	case inputTextAppend:
		return s.stream.AppendText(s.ctx, message.text)
	case inputTextCommit:
		// An adapter that reports a commit with nothing to commit keeps its
		// session: the commit is answered with nothing (see the provider note
		// on cartesia.Adapter).
		if err := s.stream.CommitText(s.ctx); !errors.Is(err, ErrNothingToCommit) {
			return err
		}
		return nil
	case inputCancel:
		return s.stream.Cancel(s.ctx)
	case inputProviderControl:
		controls, ok := s.stream.(ProviderControlStream)
		if !ok {
			return ErrUnsupportedOperation
		}
		return controls.SendProviderControl(s.ctx, message.control)
	default:
		return errors.New("runtime: unknown input message")
	}
}

func (s *Session) runEvents() {
	defer close(s.eventsStopped)
	for {
		select {
		case <-s.ctx.Done():
			return
		case event, ok := <-s.providerEvents:
			if !ok {
				if terminal, ok := s.stream.(TerminalErrorProviderStream); ok {
					if err := terminal.TerminalError(); err != nil {
						s.fail(fmt.Errorf("provider stream: %w", err))
						return
					}
				}
				s.finish(nil)
				return
			}
			if event.Err != nil {
				s.fail(fmt.Errorf("provider stream: %w", event.Err))
				return
			}
			if s.continuation != nil {
				if err := s.continuation.beforeIO(); err != nil {
					s.fail(err)
					return
				}
			}
			// Hosted billing evidence is internal; it must not create a new public
			// usage event when an adapter has no client-facing correlation payload.
			if event.Type == protocol.EventUsageObserved && event.Billing != nil && len(event.Data) == 0 && len(event.Extensions) == 0 && len(event.Audio) == 0 {
				continue
			}
			if event.Type == "" {
				s.fail(errors.New("provider emitted an event without a type"))
				return
			}
			// usage.observed carries content-free provider correlation/processed
			// duration metadata, or no data for Gemini. Native extensions never
			// enter telemetry; other event payloads may carry customer content.
			if event.Type == protocol.EventUsageObserved {
				s.record("usage.observed", event.Data)
			}
			if event.Type == protocol.EventTranscriptFinal {
				event.Data = withoutCoveredMS(event.Data)
			}
			s.emitRegular(event.Type, event.Data, event.Extensions, event.Audio)
		}
	}
}

// withoutCoveredMS drops an STT adapter's covered_ms from final data. It is
// evidence for the relay's stream continuation, which a client must ask for;
// this session's clients have no way to ask, so they never see it. Data that
// does not decode as an object, or has no covered_ms, passes through as is.
func withoutCoveredMS(data json.RawMessage) json.RawMessage {
	if !bytes.Contains(data, []byte(`"covered_ms"`)) {
		return data
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return data
	}
	if _, ok := fields["covered_ms"]; !ok {
		return data
	}
	delete(fields, "covered_ms")
	stripped, err := json.Marshal(fields)
	if err != nil {
		return data
	}
	return stripped
}

func (s *Session) closeProvider() {
	s.providerOnce.Do(func() {
		s.providerMu.Lock()
		err := s.stream.Close(context.Background())
		s.providerMu.Unlock()
		if err != nil {
			s.fail(fmt.Errorf("close provider stream: %w", err))
		}
	})
}

func (s *Session) abortProvider() {
	if aborter, ok := s.stream.(AbortingProviderStream); ok {
		s.providerMu.Lock()
		_ = aborter.Abort(context.Background())
		s.providerMu.Unlock()
		return
	}
	s.closeProvider()
}

func stopOpenedProvider(stream ProviderStream, release func()) {
	releaseAfterProviderStop(stream.Events(), func() {
		if aborter, ok := stream.(AbortingProviderStream); ok {
			_ = aborter.Abort(context.Background())
		} else {
			_ = stream.Close(context.Background())
		}
	}, release)
}

func releaseAfterProviderStop(events <-chan ProviderEvent, stop, release func()) {
	// Teardown may synchronously publish final events. Consume them before
	// waiting for stop, then retain capacity until both boundaries complete.
	drained := make(chan struct{})
	if events != nil {
		go func() {
			for range events {
			}
			close(drained)
		}()
	}
	stop()
	// A broken adapter with no closure evidence cannot release physical use.
	if events == nil {
		return
	}
	<-drained
	release()
}

func (s *Session) finishPhysical() {
	defer close(s.physicalStopped)
	<-s.eventsStopped
	// runEvents has left the channel, so the teardown drain becomes its sole
	// consumer. Public Done alone does not prove physical termination.
	releaseAfterProviderStop(s.providerEvents, s.abortProvider, s.releasePhysical)
}

// Claiming a terminal result must never wait for callbacks, a provider mutex,
// or an event consumer. Physical interruption follows the claim immediately;
// the regular teardown path still joins everything before releasing capacity.
func (s *Session) claimFinish(err error) bool {
	claimed := false
	s.finishOnce.Do(func() {
		s.errMu.Lock()
		s.err = err
		s.errMu.Unlock()
		claimed = true
	})
	return claimed
}

func (s *Session) interruptProvider() {
	if stream, ok := s.stream.(InterruptingProviderStream); ok {
		stream.Interrupt()
	}
}

func (s *Session) fail(err error) {
	if err == nil {
		return
	}
	if s.continuation != nil && s.continuation.terminalLeaseExpired.Load() {
		err = ErrSessionLeaseExpired
	}
	claimed := s.claimFinish(err)
	s.cancel()
	s.interruptProvider()
	if !claimed {
		return
	}
	s.stopLeaseTimer()
	s.input.abort()
	s.recordUsageFinalized()
	s.record("session.failed", telemetryErrorData(err))
	s.emitTerminal(protocol.EventError, errorData(err), providerErrorExtensions(err), nil)
	go s.finishPhysical()
}

func (s *Session) finish(err error) {
	if err == nil && s.continuation != nil && s.continuation.terminalLeaseExpired.Load() {
		err = ErrSessionLeaseExpired
	}
	if err != nil {
		s.fail(err)
		return
	}
	if !s.claimFinish(nil) {
		return
	}
	s.stopLeaseTimer()
	s.cancel()
	s.input.abort()
	s.recordUsageFinalized()
	s.record("session.closed", nil)
	s.emitTerminal(protocol.EventSessionClosed, nil, nil, nil)
	go s.finishPhysical()
}

func (s *Session) emitRegular(kind protocol.EventType, data json.RawMessage, extensions map[string]json.RawMessage, audio []byte) {
	s.outputMu.Lock()
	if s.outputClosed {
		s.outputMu.Unlock()
		return
	}
	if len(s.events) >= s.limits.MaxOutputEvents {
		s.outputMu.Unlock()
		s.fail(ErrOutputBackpressure)
		return
	}
	event := s.newEvent(kind, data, extensions, audio)
	s.events <- event
	s.outputMu.Unlock()
	s.recordAgentEvent(event)
}

func (s *Session) emitTerminal(kind protocol.EventType, data json.RawMessage, extensions map[string]json.RawMessage, audio []byte) {
	s.outputMu.Lock()
	defer s.outputMu.Unlock()
	if s.outputClosed {
		return
	}
	// The channel reserves one slot beyond MaxOutputEvents for this event.
	s.events <- s.newEvent(kind, data, extensions, audio)
	close(s.events)
	s.outputClosed = true
	close(s.done)
}

func (s *Session) newEvent(kind protocol.EventType, data json.RawMessage, extensions map[string]json.RawMessage, audio []byte) protocol.Event {
	sequence := s.sequence.Add(1)
	return protocol.Event{
		Type:        kind,
		EventID:     fmt.Sprintf("evt_%s_%s_%d", s.plan.SessionID, s.plan.AttemptID, sequence),
		SessionID:   s.plan.SessionID,
		AttemptID:   s.plan.AttemptID,
		Sequence:    sequence,
		CreatedAtMS: s.now().UnixMilli(),
		Data:        data,
		Extensions:  extensions,
		Audio:       audio,
	}
}

func (s *Session) record(name string, data json.RawMessage) {
	if !s.telemetry.TryRecord(TelemetryEvent{
		Name:        name,
		SessionID:   s.plan.SessionID,
		AttemptID:   s.plan.AttemptID,
		At:          s.now(),
		EventID:     newTelemetryEventID(s.plan.Telemetry.Token == ""),
		Destination: s.plan.Telemetry,
		Data:        data,
		Required:    s.plan.Execution.CredentialSource == protocol.CredentialsManaged && requiredMeteringEvent(name),
	}) {
		s.telemetryDropped.Add(1)
	}
}

// recordAgentEvent exports content-free canonical timing markers. The same
// event names work across LiveKit, Pipecat, and custom workers; payloads from
// providers and frameworks are deliberately not copied into telemetry.
func (s *Session) recordAgentEvent(event protocol.Event) {
	switch event.Type {
	case protocol.EventSpeechStarted,
		protocol.EventSpeechEnded,
		protocol.EventTranscriptFinal,
		protocol.EventResponseStarted,
		protocol.EventTextDone,
		protocol.EventToolCall,
		protocol.EventResponseDone,
		protocol.EventResponseCanceled,
		protocol.EventAudioStarted,
		protocol.EventAudioDone:
	default:
		return
	}
	s.record("agent.event", json.RawMessage(fmt.Sprintf(`{"event_type":%q,"sequence":%d}`, event.Type, event.Sequence)))
}

func requiredMeteringEvent(name string) bool {
	return name == "usage.observed" || name == "usage.reported" || name == "usage.finalized" || name == "session.closed" || name == "session.failed"
}

func (s *Session) recordUsageFinalized() {
	s.usageOnce.Do(func() {
		s.usageMu.Lock()
		s.usageSealed = true
		usedUnits := s.usedUnits
		acceptedAudioBytes := s.acceptedAudioBytes
		unknown := s.audioInFlight || s.audioUncertain
		s.usageMu.Unlock()
		// Public termination never waits for a stalled provider. An unresolved
		// write or compressed duration remains unknown evidence for settlement.
		if unknown || s.kind == protocol.SessionKindLLM || (acceptedAudioBytes > 0 && s.media.Encoding != "pcm_s16le") {
			return
		}
		s.record("usage.finalized", usageReportedData(s.kind, s.media, usedUnits, acceptedAudioBytes))
	})
}

func (e *Engine) recordOpenFailure(request OpenRequest, openErr error, at time.Time) {
	for _, event := range []TelemetryEvent{
		{
			Name: "session.failed", SessionID: request.Plan.SessionID, AttemptID: request.Plan.AttemptID,
			At: at, EventID: newTelemetryEventID(request.Plan.Telemetry.Token == ""),
			Destination: request.Plan.Telemetry, Data: telemetryErrorData(openErr),
			Required: request.Plan.Execution.CredentialSource == protocol.CredentialsManaged,
		},
	} {
		e.telemetry.TryRecord(event)
	}
}

func usageReportedData(kind protocol.SessionKind, media protocol.MediaFormat, usedUnits, acceptedAudioBytes int64) json.RawMessage {
	unit := protocol.UsageUnitDurationSeconds
	quantityMillis := int64(0)
	if kind == protocol.SessionKindTTS {
		unit = protocol.UsageUnitCharacters
		if usedUnits > 0 {
			quantityMillis = (math.MaxInt64 / 1_000) * 1_000
			if usedUnits <= math.MaxInt64/1_000 {
				quantityMillis = usedUnits * 1_000
			}
		}
	} else if media.Encoding == "pcm_s16le" && media.SampleRateHz > 0 && media.Channels > 0 && acceptedAudioBytes > 0 {
		bytesPerFrame := int64(media.Channels * 2)
		completeFrames := acceptedAudioBytes / bytesPerFrame
		sampleRate := int64(media.SampleRateHz)
		wholeSeconds, remainingFrames := completeFrames/sampleRate, completeFrames%sampleRate
		remainingMillis := remainingFrames * 1_000 / sampleRate
		quantityMillis = math.MaxInt64
		if wholeSeconds <= (math.MaxInt64-remainingMillis)/1_000 {
			quantityMillis = wholeSeconds*1_000 + remainingMillis
		}
	}
	payload, err := json.Marshal(map[string]any{"unit": unit, "quantity_millis": quantityMillis})
	if err != nil {
		return json.RawMessage(`{"unit":"duration_seconds","quantity_millis":0}`)
	}
	return payload
}

// A process nonce plus a monotonic occurrence counter also distinguishes
// repeated data-free provider observations and retries of a failed open. IDs
// are allocated at creation and retained by the exporter across delivery retries.
var telemetryProcessID = rand.Text()
var telemetryEventSequence atomic.Uint64
var anonymousTelemetryProcessID = rand.Text()
var anonymousTelemetryEventSequence atomic.Uint64

func newTelemetryEventID(anonymous bool) string {
	if anonymous {
		return "tel_" + anonymousTelemetryProcessID + "_" + strconv.FormatUint(anonymousTelemetryEventSequence.Add(1), 10)
	}
	return "tel_" + telemetryProcessID + "_" + strconv.FormatUint(telemetryEventSequence.Add(1), 10)
}

func openLatencyData(latency time.Duration) json.RawMessage {
	if latency < 0 {
		latency = 0
	}
	return json.RawMessage(fmt.Sprintf(`{"provider_open_ms":%d}`, latency.Milliseconds()))
}

// telemetryErrorData exports the failure classification without the error
// message: provider messages can quote request content, and telemetry must
// never carry media, transcripts, or credentials.
func telemetryErrorData(err error) json.RawMessage {
	code := "internal"
	source := "runtime"
	retryable := false
	providerStatus := 0
	if errors.Is(err, ErrSessionLeaseExpired) {
		code = "session_lease_expired"
		retryable = true
	}
	var providerError *ProviderError
	if errors.As(err, &providerError) {
		code = providerError.Code
		if code == "" {
			code = "provider_unavailable"
		}
		source = "provider"
		retryable = providerError.Retryable
		providerStatus = providerError.ProviderStatus
	}
	payload := map[string]any{
		"code":      code,
		"retryable": retryable,
		"terminal":  true,
		"source":    source,
	}
	if providerStatus != 0 {
		payload["provider_status"] = providerStatus
	}
	data, marshalErr := json.Marshal(payload)
	if marshalErr != nil {
		return json.RawMessage(`{"code":"internal","terminal":true,"source":"runtime"}`)
	}
	return data
}

func errorData(err error) json.RawMessage {
	code := "internal"
	source := "runtime"
	retryable := false
	providerStatus := 0
	message := err.Error()
	if errors.Is(err, ErrSessionLeaseExpired) {
		code = "session_lease_expired"
		retryable = true
	}
	var providerError *ProviderError
	if errors.As(err, &providerError) {
		code = providerError.Code
		if code == "" {
			code = "provider_unavailable"
		}
		source = "provider"
		retryable = providerError.Retryable
		providerStatus = providerError.ProviderStatus
		message = providerError.Error()
	}
	payload := map[string]any{
		"code":      code,
		"message":   message,
		"retryable": retryable,
		"terminal":  true,
		"source":    source,
	}
	if providerStatus != 0 {
		payload["provider_status"] = providerStatus
	}
	data, marshalErr := json.Marshal(payload)
	if marshalErr != nil {
		return json.RawMessage(`{"code":"internal","terminal":true,"source":"runtime"}`)
	}
	return data
}

func providerErrorExtensions(err error) map[string]json.RawMessage {
	var providerError *ProviderError
	if !errors.As(err, &providerError) || len(providerError.Extensions) == 0 {
		return nil
	}
	return providerError.Extensions
}
