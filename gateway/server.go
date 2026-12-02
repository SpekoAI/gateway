// Package gateway exposes the canonical Speko Voice Protocol to local
// cross-language clients. It is intentionally a thin transport wrapper around
// runtime.Engine: provider routing and credentials remain in the signed plan.
package gateway

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SpekoAI/gateway/controlplane"
	"github.com/SpekoAI/gateway/protocol"
	"github.com/SpekoAI/gateway/providers/ttsoptions"
	runtimepkg "github.com/SpekoAI/gateway/runtime"
	"github.com/coder/websocket"
)

const (
	// WebSocketSubprotocol is the only streaming wire format supported by this
	// development revision.
	WebSocketSubprotocol      = "speko.voice.v0.r3"
	defaultMaxSessions        = 100
	defaultAttachTimeout      = 30 * time.Second
	defaultStreamWriteTimeout = 15 * time.Second
	defaultSetupTimeout       = 30 * time.Second
	maxRequestBytes           = 64 << 10
)

// PlanClient is the setup-only planning contract consumed by a gateway. It is
// implemented by the Speko client for managed routing and LocalPlanner for
// local routing, and is deliberately absent from runtime.Engine's hot path.
type PlanClient interface {
	CreateSessionPlan(context.Context, protocol.SessionPlanRequest, controlplane.CreateOptions) (protocol.SessionPlan, string, error)
	// CreateSessionPlanBatch issues several plans in one round trip so a
	// PlanPool can keep them warm. A planner with no hosted control plane
	// behind it — LocalPlanner — returns an error and is simply never pooled.
	CreateSessionPlanBatch(context.Context, protocol.SessionPlanRequest, int, controlplane.CreateOptions) ([]protocol.SessionPlan, string, error)
	// ExchangeFallbackPlan performs the signed one-per-attempt fallback
	// exchange when provider opening fails before any output was produced.
	ExchangeFallbackPlan(context.Context, protocol.SessionPlan, controlplane.FallbackRequest, string) (protocol.SessionPlan, string, error)
}

// CredentialRefresher is an optional PlanClient capability: re-credential a
// live managed attempt so an adapter whose provider credential is single-use
// per connection can redial mid-session. The hosted client implements it.
type CredentialRefresher interface {
	RefreshCredential(context.Context, protocol.SessionPlan, controlplane.CredentialRefreshRequest) (protocol.DelegatedCredential, string, error)
}

// Config builds a local gateway service. LocalAuthToken is mandatory even for
// a Unix socket: a mounted socket can otherwise be reached by another process
// in the same host or container namespace.
type Config struct {
	Engine *runtimepkg.Engine
	Plans  PlanClient
	// WarmPlans is optional. When set, a managed provider-direct create takes
	// an already-signed plan out of memory and dials the provider immediately,
	// with no control-plane call on the path. A miss falls through to Plans.
	WarmPlans      *PlanPool
	Runtime        protocol.RuntimeDescriptor
	Workload       *protocol.Workload
	LocalAuthToken string
	MaxSessions    int
	// AttachTimeout bounds the time a newly-created provider session may wait
	// for its local WebSocket client. A zero value uses a conservative default.
	AttachTimeout time.Duration
	// StreamWriteTimeout bounds one canonical event write to a local client.
	// A zero value uses a conservative default.
	StreamWriteTimeout time.Duration
	// SetupTimeout bounds control-plane plan issuance and provider opening.
	// A zero value uses a conservative default.
	SetupTimeout time.Duration
	// Now exists for deterministic lease scheduling tests. Production uses the
	// process wall clock.
	Now func() time.Time
	// Telemetry receives validated turn markers from POST /v1/turn-events.
	// A nil sink discards them, keeping the route harmless for embedders that
	// never wire an exporter.
	Telemetry runtimepkg.TelemetrySink
	// TurnEvents selects the export destination for turn markers. Empty
	// destinations leave the exporter's own anonymous default in charge.
	TurnEvents TurnEventDestinations
}

// Server serves REST setup, canonical WebSocket streaming, readiness/drain,
// and Prometheus metrics. It holds no permanent provider credential.
type Server struct {
	engine    *runtimepkg.Engine
	plans     PlanClient
	warmPlans *PlanPool
	runtime   protocol.RuntimeDescriptor
	workload  *protocol.Workload
	telemetry runtimepkg.TelemetrySink
	// turnEventDestinations is fixed at construction: the destination for a
	// turn marker must never be influenced by request data.
	turnEventDestinations TurnEventDestinations
	localAuthHash         [sha256.Size]byte
	maxSessions           int
	attachTimeout         time.Duration
	streamWriteTimeout    time.Duration
	setupTimeout          time.Duration
	now                   func() time.Time

	mu              sync.Mutex
	sessions        map[string]*localSession
	idempotency     map[string]idempotencyRecord
	inflight        map[string]*inflightCreate
	physical        map[*physicalCapacity]struct{}
	pendingSessions int
	draining        bool
	drained         chan struct{}
	drainedClosed   bool
	sessionsActive  atomic.Int64
	sessionsTotal   atomic.Uint64
	authFailures    atomic.Uint64
}

// Stats is the bounded, content-free process state safe to report to the
// hosted customer control plane. It intentionally excludes local socket
// paths, host resources, request bodies, and session identifiers.
type Stats struct {
	Capacity        protocol.CapacitySnapshot
	ActiveSessions  int64
	PendingSessions int
	SessionCapacity int
	SessionsTotal   uint64
	Draining        bool
}

// localSession keeps local lifecycle state that must be updated atomically
// with the session registry. Provider events remain owned by runtime.Session.
type localSession struct {
	session         *runtimepkg.Session
	idempotencyKey  string
	attached        bool
	attachDeadline  time.Time
	attachmentTimer *time.Timer
}

// inflightCreate represents the single setup operation permitted for an
// idempotency key while the control plane and provider are being contacted.
// Its result is published before done is closed, so concurrent local retries
// can reuse the leader's outcome without opening another provider session.
type inflightCreate struct {
	current     *physicalCapacity
	pending     bool
	done        chan struct{}
	fingerprint [sha256.Size]byte
	outcome     createOutcome
}

// idempotencyRecord is retained only while its provider session is active.
// The fingerprint prevents a key from being reused for a different request.
type idempotencyRecord struct {
	response    createResponse
	fingerprint [sha256.Size]byte
}

type createOutcome struct {
	response      createResponse
	status        int
	code          string
	message       string
	requestID     string
	providerError *providerOpenError
}

// Only classified fields cross the local API boundary; causes and provider
// payloads may contain credentials or user content.
type providerOpenError struct {
	Code      string `json:"code"`
	Status    int    `json:"status,omitempty"`
	Retryable bool   `json:"retryable"`
}

// CreateSessionRequest contains caller-selectable, provider-neutral data.
// Runtime identity is configured by the gateway and cannot be supplied by the
// local caller.
type CreateSessionRequest struct {
	Kind        protocol.SessionKind      `json:"kind"`
	Integration *protocol.Integration     `json:"integration,omitempty"`
	Execution   protocol.ExecutionRequest `json:"execution"`
	Request     protocol.RequestOptions   `json:"request"`
	Media       *protocol.MediaFormat     `json:"media,omitempty"`
}

type createResponse struct {
	SessionID string             `json:"session_id"`
	AttemptID string             `json:"attempt_id"`
	Execution protocol.Execution `json:"execution"`
	Route     selectedRoute      `json:"route"`
	StreamURL string             `json:"stream_url"`
	RequestID string             `json:"control_plane_request_id,omitempty"`
}

// selectedRoute is safe to return to a local caller. It intentionally omits
// endpoint query data and any delegated provider credential.
type selectedRoute struct {
	Provider  string             `json:"provider"`
	Model     string             `json:"model"`
	Region    string             `json:"region,omitempty"`
	Adapter   string             `json:"adapter"`
	Transport protocol.Transport `json:"transport"`
}

type clientCommand struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data,omitempty"`
}

// New validates static gateway configuration.
func New(config Config) (*Server, error) {
	if config.Engine == nil || config.Plans == nil {
		return nil, errors.New("gateway: engine and plan client are required")
	}
	if strings.TrimSpace(config.LocalAuthToken) == "" {
		return nil, errors.New("gateway: local auth token is required")
	}
	if config.Runtime.Placement != protocol.PlacementSidecar || strings.TrimSpace(config.Runtime.Name) == "" || strings.TrimSpace(config.Runtime.Version) == "" || strings.TrimSpace(config.Runtime.InstanceID) == "" || len(config.Runtime.ProviderRoutes) != 1 || config.Runtime.ProviderRoutes[0] != protocol.RouteProviderDirect {
		return nil, errors.New("gateway: runtime must be a complete provider-direct descriptor")
	}
	if config.Workload != nil {
		if err := config.Workload.Validate(); err != nil {
			return nil, fmt.Errorf("gateway: invalid workload: %w", err)
		}
	}
	if config.MaxSessions == 0 {
		config.MaxSessions = defaultMaxSessions
	}
	if config.MaxSessions < 1 {
		return nil, errors.New("gateway: max sessions must be positive")
	}
	if config.AttachTimeout == 0 {
		config.AttachTimeout = defaultAttachTimeout
	}
	if config.AttachTimeout < 0 {
		return nil, errors.New("gateway: attach timeout must not be negative")
	}
	if config.StreamWriteTimeout == 0 {
		config.StreamWriteTimeout = defaultStreamWriteTimeout
	}
	if config.StreamWriteTimeout < 0 {
		return nil, errors.New("gateway: stream write timeout must not be negative")
	}
	if config.SetupTimeout == 0 {
		config.SetupTimeout = defaultSetupTimeout
	}
	if config.SetupTimeout < 0 {
		return nil, errors.New("gateway: setup timeout must not be negative")
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.Telemetry == nil {
		config.Telemetry = runtimepkg.NopTelemetry{}
	}
	return &Server{
		engine:                config.Engine,
		plans:                 config.Plans,
		warmPlans:             config.WarmPlans,
		runtime:               config.Runtime,
		workload:              config.Workload,
		telemetry:             config.Telemetry,
		turnEventDestinations: config.TurnEvents,
		localAuthHash:         sha256.Sum256([]byte(config.LocalAuthToken)),
		maxSessions:           config.MaxSessions,
		attachTimeout:         config.AttachTimeout,
		streamWriteTimeout:    config.StreamWriteTimeout,
		setupTimeout:          config.SetupTimeout,
		now:                   config.Now,
		sessions:              make(map[string]*localSession),
		idempotency:           make(map[string]idempotencyRecord),
		inflight:              make(map[string]*inflightCreate),
		physical:              make(map[*physicalCapacity]struct{}),
		drained:               make(chan struct{}),
	}, nil
}

// Handler returns the local HTTP handler. Bind it only to a Unix socket or
// loopback listener; Handler itself intentionally does not make a public
// network listener safe.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.health)
	mux.HandleFunc("GET /readyz", s.ready)
	mux.HandleFunc("GET /metrics", s.metrics)
	mux.HandleFunc("GET /v1/models", s.models)
	mux.HandleFunc("POST /v1/sessions", s.createSession)
	mux.HandleFunc("GET /v1/sessions/{session_id}/stream", s.streamSession)
	mux.HandleFunc("DELETE /v1/sessions/{session_id}", s.deleteSession)
	mux.HandleFunc("POST /v1/turn-events", s.recordTurnEvents)
	return mux
}

// Stats returns a point-in-time snapshot for instance heartbeats and local
// operational tooling. Active/Pending include physical provider teardown;
// detaching a local session does not make that upstream resource available.
func (s *Server) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	capacity := s.capacityLocked()
	active := capacity.BYOKActive + capacity.UnknownActive
	pending := capacity.BYOKPending + capacity.UnknownPending
	for _, row := range capacity.Accounts {
		active += row.Active
		pending += row.Pending
	}
	draining := s.draining
	return Stats{
		Capacity:        capacity,
		ActiveSessions:  active,
		PendingSessions: int(pending),
		SessionCapacity: s.maxSessions,
		SessionsTotal:   s.sessionsTotal.Load(),
		Draining:        draining,
	}
}

// BeginDrain atomically stops new session creation without waiting for active
// sessions. Callers can report the draining state before they wait or exit.
func (s *Server) BeginDrain() {
	s.mu.Lock()
	if !s.draining {
		s.draining = true
		s.closeDrainedLocked()
	}
	s.mu.Unlock()
}

// sessionCloseGrace is how long Drain lets gracefully closed sessions settle
// their in-flight provider writes before it aborts them.
const sessionCloseGrace = 2 * time.Second

// Drain stops new session creation, allows existing sessions to finish, and
// returns once all are gone or ctx expires. Existing WebSockets remain active
// until then. On ctx expiry, open sessions are closed gracefully so in-flight
// writes resolve and usage.finalized carries a known quantity; any still open
// after sessionCloseGrace are aborted, which also records usage.finalized.
func (s *Server) Drain(ctx context.Context) error {
	s.BeginDrain()
	s.mu.Lock()
	drained := s.drained
	s.mu.Unlock()
	select {
	case <-drained:
		return nil
	case <-ctx.Done():
	}
	open := s.openSessions()
	if len(open) == 0 {
		return ctx.Err()
	}
	for _, session := range open {
		session.Close()
	}
	select {
	case <-drained:
	case <-time.After(sessionCloseGrace):
		for _, session := range open {
			session.Abort()
		}
	}
	log.Printf("drain timed out; finalized %d open sessions", len(open))
	return ctx.Err()
}

// openSessions snapshots the registered sessions.
func (s *Server) openSessions() []*runtimepkg.Session {
	s.mu.Lock()
	defer s.mu.Unlock()
	open := make([]*runtimepkg.Session, 0, len(s.sessions))
	for _, local := range s.sessions {
		open = append(open, local.session)
	}
	return open
}

func (s *Server) health(writer http.ResponseWriter, _ *http.Request) {
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) ready(writer http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	draining := s.draining
	s.mu.Unlock()
	if draining {
		writeJSON(writer, http.StatusServiceUnavailable, map[string]string{"status": "draining"})
		return
	}
	writeJSON(writer, http.StatusOK, map[string]string{"status": "ready"})
}

func (s *Server) metrics(writer http.ResponseWriter, request *http.Request) {
	if !s.authorize(writer, request) {
		return
	}
	s.mu.Lock()
	draining := s.draining
	var inputMessages, inputBytes, telemetryDropped uint64
	for _, local := range s.sessions {
		stats := local.session.Stats()
		inputMessages += uint64(stats.InputMessages)
		inputBytes += uint64(stats.InputBytes)
		telemetryDropped += stats.TelemetryDropped
	}
	s.mu.Unlock()
	writer.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_sessions_active Active local sessions.\n# TYPE speko_gateway_sessions_active gauge\nspeko_gateway_sessions_active %d\n", s.sessionsActive.Load())
	_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_sessions_total Sessions opened by this process.\n# TYPE speko_gateway_sessions_total counter\nspeko_gateway_sessions_total %d\n", s.sessionsTotal.Load())
	_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_draining Whether new sessions are refused.\n# TYPE speko_gateway_draining gauge\nspeko_gateway_draining %d\n", boolMetric(draining))
	_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_auth_failures_total Rejected local authentication attempts.\n# TYPE speko_gateway_auth_failures_total counter\nspeko_gateway_auth_failures_total %d\n", s.authFailures.Load())
	_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_input_queue_messages Total queued session input messages.\n# TYPE speko_gateway_input_queue_messages gauge\nspeko_gateway_input_queue_messages %d\n", inputMessages)
	_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_input_queue_bytes Total queued session input bytes.\n# TYPE speko_gateway_input_queue_bytes gauge\nspeko_gateway_input_queue_bytes %d\n", inputBytes)
	_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_telemetry_dropped_total Telemetry events dropped under pressure.\n# TYPE speko_gateway_telemetry_dropped_total counter\nspeko_gateway_telemetry_dropped_total %d\n", telemetryDropped)
	if s.warmPlans != nil {
		// The miss counter is the one that matters. Every miss is a session
		// that paid a control-plane round trip before its provider socket
		// opened, which is precisely the latency this is meant to remove.
		pool := s.warmPlans.Metrics()
		_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_warm_plan_hits_total Sessions created from a prefetched plan.\n# TYPE speko_gateway_warm_plan_hits_total counter\nspeko_gateway_warm_plan_hits_total %d\n", pool.Hits)
		_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_warm_plan_misses_total Sessions that required a synchronous control-plane call.\n# TYPE speko_gateway_warm_plan_misses_total counter\nspeko_gateway_warm_plan_misses_total %d\n", pool.Misses)
		_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_warm_plan_expired_total Prefetched plans discarded before use.\n# TYPE speko_gateway_warm_plan_expired_total counter\nspeko_gateway_warm_plan_expired_total %d\n", pool.Expired)
		_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_warm_plan_refill_failures_total Failed warm-pool refills.\n# TYPE speko_gateway_warm_plan_refill_failures_total counter\nspeko_gateway_warm_plan_refill_failures_total %d\n", pool.Failures)
		_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_warm_plan_depth Prefetched plans currently held.\n# TYPE speko_gateway_warm_plan_depth gauge\nspeko_gateway_warm_plan_depth %d\n", pool.Depth)
		_, _ = fmt.Fprintf(writer, "# HELP speko_gateway_warm_plan_routes Distinct route shapes being kept warm.\n# TYPE speko_gateway_warm_plan_routes gauge\nspeko_gateway_warm_plan_routes %d\n", pool.Routes)
	}
}

func (s *Server) createSession(writer http.ResponseWriter, request *http.Request) {
	if !s.authorize(writer, request) {
		return
	}
	idempotencyKey := request.Header.Get("Idempotency-Key")
	if strings.TrimSpace(idempotencyKey) == "" {
		writeError(writer, http.StatusBadRequest, "idempotency_key_required", "Idempotency-Key is required")
		return
	}
	var body CreateSessionRequest
	decoder := json.NewDecoder(io.LimitReader(request.Body, maxRequestBytes+1))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&body); err != nil {
		writeError(writer, http.StatusBadRequest, "invalid_request", "invalid session request")
		return
	}
	if body.Request.STT != nil {
		if body.Kind != protocol.SessionKindSTT {
			writeError(writer, http.StatusBadRequest, "invalid_stt_options", "stt options are valid only on stt sessions")
			return
		}
		// Normalize before fingerprinting, so replays of one raw body cannot
		// disagree about case-folded provider names.
		if err := body.Request.STT.Normalize(); err != nil {
			writeError(writer, http.StatusBadRequest, "invalid_stt_options", err.Error())
			return
		}
		if err := validateSttOptionProviders(body.Request.STT); err != nil {
			writeError(writer, http.StatusBadRequest, "invalid_stt_options", err.Error())
			return
		}
	}
	if body.Request.TTS != nil {
		if body.Kind != protocol.SessionKindTTS {
			writeError(writer, http.StatusBadRequest, "invalid_tts_options", "tts options are valid only on tts sessions")
			return
		}
		if err := body.Request.TTS.Normalize(); err != nil {
			writeError(writer, http.StatusBadRequest, "invalid_tts_options", err.Error())
			return
		}
		// Every named provider, not just the routed one: a misspelled name
		// would otherwise validate and then match nothing.
		for provider := range body.Request.TTS.ProviderOptions {
			if !ttsoptions.Accepts(provider) {
				writeError(writer, http.StatusBadRequest, "invalid_tts_options", fmt.Sprintf("provider_options.%s: no speech provider by this name accepts settings; providers that do: %s", provider, strings.Join(ttsoptions.Providers(), ", ")))
				return
			}
		}
	}
	if body.Request.S2S != nil {
		if body.Kind != protocol.SessionKindRealtime {
			writeError(writer, http.StatusBadRequest, "invalid_realtime_options", "s2s options are valid only on realtime sessions")
			return
		}
		if body.Request.S2S.OutputMedia == nil {
			writeError(writer, http.StatusBadRequest, "invalid_realtime_options", "output_media is required for realtime sessions")
			return
		}
		if err := body.Request.S2S.OutputMedia.Validate(); err != nil {
			writeError(writer, http.StatusBadRequest, "invalid_realtime_options", err.Error())
			return
		}
		if body.Request.S2S.Live != nil {
			if err := body.Request.S2S.Live.Validate(); err != nil {
				writeError(writer, http.StatusBadRequest, "invalid_realtime_options", "live: "+err.Error())
				return
			}
		}
	} else if body.Kind == protocol.SessionKindRealtime {
		writeError(writer, http.StatusBadRequest, "invalid_realtime_options", "s2s options are required for realtime sessions")
		return
	}
	fingerprint, err := fingerprintCreateRequest(body)
	if err != nil {
		writeError(writer, http.StatusInternalServerError, "request_fingerprint_failed", "session request could not be fingerprinted")
		return
	}
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		writeError(writer, http.StatusServiceUnavailable, "gateway_draining", "gateway is draining")
		return
	}
	if record, exists := s.idempotency[idempotencyKey]; exists {
		if record.fingerprint != fingerprint {
			s.mu.Unlock()
			writeIdempotencyConflict(writer)
			return
		}
		s.mu.Unlock()
		writeJSON(writer, http.StatusOK, record.response)
		return
	}
	if inflight, exists := s.inflight[idempotencyKey]; exists {
		if inflight.fingerprint != fingerprint {
			s.mu.Unlock()
			writeIdempotencyConflict(writer)
			return
		}
		s.mu.Unlock()
		s.waitForCreate(writer, request, inflight)
		return
	}
	if s.physicalSlotsLocked() >= s.maxSessions {
		s.mu.Unlock()
		writeError(writer, http.StatusTooManyRequests, "local_concurrency_exhausted", "gateway session limit reached")
		return
	}
	inflight := &inflightCreate{done: make(chan struct{}), fingerprint: fingerprint, pending: true}
	s.inflight[idempotencyKey] = inflight
	s.pendingSessions++
	s.mu.Unlock()
	defer s.finishPendingSession(inflight)
	// Creation is shared by all callers with this idempotency key. It must not
	// inherit cancellation from whichever request happened to become leader.
	setupCtx, cancel := context.WithTimeout(context.Background(), s.setupTimeout)
	defer cancel()
	planRequest := planRequestFor(body, s.runtime, s.workload)
	plan, requestID, err := s.sessionPlan(setupCtx, planRequest, idempotencyKey)
	if err != nil {
		outcome := planFailure(err, requestID)
		s.finishCreate(idempotencyKey, inflight, outcome)
		writeCreateOutcome(writer, outcome, false)
		return
	}
	session, plan, requestID, err := s.openWithFallback(setupCtx, body, plan, requestID, idempotencyKey, inflight)
	if err != nil {
		outcome := createOutcome{status: http.StatusBadGateway, code: "session_open_failed", message: "provider session could not be opened", requestID: requestID}
		var providerError *runtimepkg.ProviderError
		if errors.As(err, &providerError) {
			outcome.providerError = &providerOpenError{Code: providerError.Code, Status: providerError.ProviderStatus, Retryable: providerError.Retryable}
		}
		// A refused STT ask is the caller's to fix, not a provider outage:
		// answer 422 with the option named instead of a generic bad-gateway.
		var supportError *SttSupportError
		if errors.As(err, &supportError) {
			outcome = createOutcome{status: http.StatusUnprocessableEntity, code: "stt_option_unsupported", message: supportError.Error()}
		}
		var ttsOptionError *protocol.TtsOptionError
		if errors.As(err, &ttsOptionError) {
			outcome = createOutcome{status: http.StatusUnprocessableEntity, code: "tts_option_unsupported", message: ttsOptionError.Error()}
		}
		s.finishCreate(idempotencyKey, inflight, outcome)
		writeCreateOutcome(writer, outcome, false)
		return
	}
	response := createResponse{
		SessionID: plan.SessionID, AttemptID: plan.AttemptID, Execution: plan.Execution,
		Route:     selectedRoute{Provider: plan.Route.Provider, Model: plan.Route.Model, Region: plan.Route.Region, Adapter: plan.Route.Adapter, Transport: plan.Route.Transport},
		StreamURL: "/v1/sessions/" + url.PathEscape(plan.SessionID) + "/stream", RequestID: requestID,
	}
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		session.Close()
		outcome := createOutcome{status: http.StatusServiceUnavailable, code: "gateway_draining", message: "gateway is draining"}
		s.finishCreate(idempotencyKey, inflight, outcome)
		writeCreateOutcome(writer, outcome, false)
		return
	}
	if existing, exists := s.sessions[plan.SessionID]; exists {
		s.mu.Unlock()
		session.Close()
		_ = existing
		outcome := createOutcome{status: http.StatusConflict, code: "duplicate_session", message: "control plane returned an active session"}
		s.finishCreate(idempotencyKey, inflight, outcome)
		writeCreateOutcome(writer, outcome, false)
		return
	}
	local := &localSession{
		session:        session,
		idempotencyKey: idempotencyKey,
		attachDeadline: s.now().Add(s.attachTimeout),
	}
	s.finishPendingLocked(inflight)
	s.sessions[plan.SessionID] = local
	s.idempotency[idempotencyKey] = idempotencyRecord{response: response, fingerprint: fingerprint}
	s.sessionsActive.Add(1)
	s.sessionsTotal.Add(1)
	local.attachmentTimer = time.AfterFunc(s.attachTimeout, func() {
		s.expireUnattached(plan.SessionID, session)
	})
	s.mu.Unlock()
	go s.removeWhenDone(plan.SessionID, session)
	outcome := createOutcome{response: response, status: http.StatusCreated}
	s.finishCreate(idempotencyKey, inflight, outcome)
	writeCreateOutcome(writer, outcome, false)
}

// sessionPlan returns a plan for this create, preferring one already signed and
// waiting in memory.
//
// This is the whole of the zero-overhead change on the customer side. On a warm
// hit nothing leaves the process before the provider is dialed, so the setup
// cost of using the Gateway is the provider handshake and nothing else. On a
// miss — a cold process, an unseen route shape, a drained pool — the behavior is
// exactly what it was before, which is why the pool can be a pure optimization
// rather than a new dependency.
func (s *Server) sessionPlan(ctx context.Context, request protocol.SessionPlanRequest, idempotencyKey string) (protocol.SessionPlan, string, error) {
	if s.warmPlans != nil {
		if plan, warm := s.warmPlans.Take(request); warm {
			return plan, "", nil
		}
	}
	return s.plans.CreateSessionPlan(ctx, request, controlplane.CreateOptions{IdempotencyKey: idempotencyKey})
}

// openWithFallback opens the provider session and performs at most one
// control-plane fallback exchange when a provider-classified opening failure
// occurs before any output. Non-provider failures (plan validation, signature
// verification, adapter wiring) never consume the single exchange, and the
// whole recovery stays inside the caller's bounded setup context. A failed
// exchange reports the original open failure; a failed reopen is terminal.
func (s *Server) openWithFallback(ctx context.Context, body CreateSessionRequest, plan protocol.SessionPlan, requestID, idempotencyKey string, inflight *inflightCreate) (*runtimepkg.Session, protocol.SessionPlan, string, error) {
	session, err := s.openSession(ctx, body, plan, inflight)
	if err == nil {
		return session, plan, requestID, nil
	}
	var providerError *runtimepkg.ProviderError
	if !errors.As(err, &providerError) {
		return nil, plan, requestID, err
	}
	// A second warm plan is a genuinely new attempt with its own credential and
	// its own identifiers, which is exactly what the fallback exchange exists to
	// produce — except it is already signed and in memory. Preferring it keeps
	// recovery as fast as the first attempt was, and keeps the one-per-attempt
	// exchange in reserve for when the pool cannot help.
	// Funded roots require the platform's predecessor lifecycle; a different
	// warm session cannot substitute for that authorization.
	if s.warmPlans != nil && !plan.UsesFundedContinuation() {
		if retryPlan, warm := s.warmPlans.Take(planRequestFor(body, s.runtime, s.workload)); warm {
			retrySession, retryErr := s.openSession(ctx, body, retryPlan, inflight)
			if retryErr == nil {
				return retrySession, retryPlan, requestID, nil
			}
		}
	}
	if plan.Fallback == nil {
		return nil, plan, requestID, err
	}
	// The exchange needs its own idempotency key: the create key already
	// identifies the plan-issuance request in a different ledger.
	fallbackKey := idempotencyKey + ":fallback:" + plan.AttemptID
	if plan.UsesFundedContinuation() {
		fallbackKey = fmt.Sprintf("fallback:%x", sha256.Sum256([]byte(fallbackKey)))
	}
	fallbackPlan, fallbackRequestID, exchangeErr := s.plans.ExchangeFallbackPlan(ctx, plan, controlplane.FallbackRequest{
		AttemptID:      plan.AttemptID,
		Reason:         "provider_open_failed",
		ProviderCode:   providerError.Code,
		ProviderStatus: providerError.ProviderStatus,
	}, fallbackKey)
	if exchangeErr != nil {
		return nil, plan, requestID, err
	}
	if fallbackRequestID == "" {
		fallbackRequestID = requestID
	}
	session, retryErr := s.openSession(ctx, body, fallbackPlan, inflight)
	if retryErr != nil {
		return nil, fallbackPlan, fallbackRequestID, retryErr
	}
	return session, fallbackPlan, fallbackRequestID, nil
}

// openSession opens a provider session, first failing closed on any caller
// STT ask the PLANNED provider cannot honor. The check runs per plan rather
// than per create because failover may answer from a different provider than
// the first attempt — every provider actually dialed must pass it.
func (s *Server) openSession(ctx context.Context, body CreateSessionRequest, plan protocol.SessionPlan, inflight *inflightCreate) (*runtimepkg.Session, error) {
	if body.Kind == protocol.SessionKindSTT {
		if err := validateSttRouteSupport(plan.Route.Provider, plan.Route.Model, body.Request.STT); err != nil {
			return nil, err
		}
		if err := validateSttExecutionSupport(plan.Execution.ProviderRoute, plan.Route.Provider, body.Request.STT); err != nil {
			return nil, err
		}
	}
	if body.Kind == protocol.SessionKindTTS {
		if err := ttsoptions.Validate(plan.Route.Provider, plan.Route.Model, body.Request.TTS); err != nil {
			return nil, err
		}
	}
	var resource *physicalCapacity
	open := runtimepkg.OpenRequest{Kind: body.Kind, Plan: plan, Options: body.Request, Media: body.Media,
		TrackVerifiedCapacity: func(c *protocol.CapacityAttribution, source protocol.CredentialSource) (func(), error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.physicalSlotsLocked() > s.maxSessions {
				return nil, errors.New("gateway: provider teardown still holds capacity")
			}
			resource = &physicalCapacity{capacity: verifiedCapacity(c, source), pending: true}
			s.physical[resource] = struct{}{}
			inflight.current = resource
			return func() {
				s.mu.Lock()
				defer s.mu.Unlock()
				delete(s.physical, resource)
				if inflight.current == resource {
					inflight.current = nil
				}
				s.closeDrainedLocked()
			}, nil
		},
	}
	if refresher, ok := s.plans.(CredentialRefresher); ok && plan.Execution.CredentialSource == protocol.CredentialsManaged && plan.Execution.ProviderRoute == protocol.RouteProviderDirect {
		open.RefreshCredential = func(ctx context.Context) (protocol.DelegatedCredential, error) {
			credential, _, err := refresher.RefreshCredential(ctx, plan, controlplane.CredentialRefreshRequest{Reason: "provider_reconnect"})
			return credential, err
		}
	}
	if entitlements, ok := s.plans.(runtimepkg.EntitlementClient); ok {
		open.Entitlements = entitlements
	}
	session, err := s.engine.Open(ctx, open)
	s.mu.Lock()
	if err != nil {
		if inflight.current == resource {
			inflight.current = nil
		}
	} else if resource != nil {
		resource.pending = false
	}
	s.mu.Unlock()
	return session, err
}

func (s *Server) streamSession(writer http.ResponseWriter, request *http.Request) {
	if !s.authorize(writer, request) {
		return
	}
	if !requestedSubprotocol(request, WebSocketSubprotocol) {
		writeError(writer, http.StatusBadRequest, "unsupported_protocol", "canonical WebSocket subprotocol is required")
		return
	}
	session, found, claimed := s.claimSession(request.PathValue("session_id"))
	if !found {
		writeError(writer, http.StatusNotFound, "session_not_found", "session does not exist")
		return
	}
	if !claimed {
		writeError(writer, http.StatusConflict, "stream_already_attached", "session stream is already attached")
		return
	}
	connection, err := websocket.Accept(writer, request, &websocket.AcceptOptions{Subprotocols: []string{WebSocketSubprotocol}})
	if err != nil {
		s.releaseSessionAttachment(request.PathValue("session_id"), session)
		return
	}
	defer connection.Close(websocket.StatusNormalClosure, "")
	writeDone := make(chan error, 1)
	go func() { writeDone <- s.writeSessionEvents(request.Context(), connection, session) }()
	readDone := make(chan error, 1)
	go func() { readDone <- readSessionInput(request.Context(), connection, session) }()
	var readErr, writeErr error
	select {
	case readErr = <-readDone:
		if readErr != nil {
			session.Abort()
		} else {
			session.Close()
		}
		writeErr = <-writeDone
	case writeErr = <-writeDone:
		if writeErr != nil {
			session.Abort()
		} else {
			session.Close()
		}
		_ = connection.Close(websocket.StatusNormalClosure, "session ended")
		readErr = <-readDone
	}
	if readErr != nil || writeErr != nil {
		return
	}
}

func (s *Server) deleteSession(writer http.ResponseWriter, request *http.Request) {
	if !s.authorize(writer, request) {
		return
	}
	session, ok := s.detachSession(request.PathValue("session_id"), nil)
	if !ok {
		writeError(writer, http.StatusNotFound, "session_not_found", "session does not exist")
		return
	}
	session.Abort()
	writer.WriteHeader(http.StatusNoContent)
}

func (s *Server) removeWhenDone(sessionID string, session *runtimepkg.Session) {
	<-session.Done()
	s.mu.Lock()
	_, _ = s.detachSessionLocked(sessionID, session)
	s.mu.Unlock()
}

// detachSession removes a session from every replayable local registry before
// caller-controlled teardown begins. A retry after DELETE therefore cannot
// receive a stream URL for a session that is closing in the provider.
func (s *Server) detachSession(sessionID string, expected *runtimepkg.Session) (*runtimepkg.Session, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.detachSessionLocked(sessionID, expected)
}

func (s *Server) detachSessionLocked(sessionID string, expected *runtimepkg.Session) (*runtimepkg.Session, bool) {
	local, exists := s.sessions[sessionID]
	if !exists || (expected != nil && local.session != expected) {
		return nil, false
	}
	if local.attachmentTimer != nil {
		local.attachmentTimer.Stop()
	}
	delete(s.sessions, sessionID)
	if record, exists := s.idempotency[local.idempotencyKey]; exists && record.response.SessionID == sessionID {
		delete(s.idempotency, local.idempotencyKey)
	}
	s.sessionsActive.Add(-1)
	s.closeDrainedLocked()
	return local.session, true
}

func (s *Server) finishPendingLocked(inflight *inflightCreate) {
	if inflight.pending {
		inflight.pending = false
		s.pendingSessions--
		s.closeDrainedLocked()
	}
}
func (s *Server) finishPendingSession(inflight *inflightCreate) {
	s.mu.Lock()
	s.finishPendingLocked(inflight)
	s.mu.Unlock()
}

func (s *Server) closeDrainedLocked() {
	if s.draining && !s.drainedClosed && len(s.sessions)+s.pendingSessions+len(s.physical) == 0 {
		s.drainedClosed = true
		close(s.drained)
	}
}

func (s *Server) getSession(id string) (*runtimepkg.Session, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	local, ok := s.sessions[id]
	if !ok {
		return nil, false
	}
	return local.session, true
}

// claimSession makes a canonical WebSocket stream single-consumer. The claim
// is made before the upgrade so two racing requests cannot split Event reads.
func (s *Server) claimSession(id string) (*runtimepkg.Session, bool, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	local, found := s.sessions[id]
	if !found {
		return nil, false, false
	}
	if local.attached {
		return nil, true, false
	}
	local.attached = true
	if local.attachmentTimer != nil {
		local.attachmentTimer.Stop()
	}
	return local.session, true, true
}

// releaseSessionAttachment restores the creation-time attachment deadline if
// the HTTP upgrade fails before a WebSocket has been established.
func (s *Server) releaseSessionAttachment(id string, session *runtimepkg.Session) {
	var expired *runtimepkg.Session
	s.mu.Lock()
	if local, exists := s.sessions[id]; exists && local.session == session && local.attached {
		local.attached = false
		if remaining := local.attachDeadline.Sub(s.now()); remaining > 0 {
			local.attachmentTimer = time.AfterFunc(remaining, func() {
				s.expireUnattached(id, session)
			})
		} else {
			expired, _ = s.detachSessionLocked(id, session)
		}
	}
	s.mu.Unlock()
	if expired != nil {
		expired.Abort()
	}
}

// expireUnattached reclaims capacity from a caller that created a session but
// never established its required canonical stream.
func (s *Server) expireUnattached(id string, session *runtimepkg.Session) {
	s.mu.Lock()
	local, exists := s.sessions[id]
	var expired *runtimepkg.Session
	if exists && local.session == session && !local.attached {
		expired, _ = s.detachSessionLocked(id, session)
	}
	s.mu.Unlock()
	if expired != nil {
		expired.Abort()
	}
}

// waitForCreate waits only for the leader associated with this idempotency
// key. A waiting request may be canceled without affecting the leader.
func (s *Server) waitForCreate(writer http.ResponseWriter, request *http.Request, inflight *inflightCreate) {
	select {
	case <-inflight.done:
		writeCreateOutcome(writer, inflight.outcome, true)
	case <-request.Context().Done():
	}
}

// planRequestFor builds the control-plane request for one local create. Runtime
// identity and workload come from gateway configuration and are never
// caller-supplied.
func planRequestFor(body CreateSessionRequest, runtime protocol.RuntimeDescriptor, workload *protocol.Workload) protocol.SessionPlanRequest {
	// STT and realtime S2S options are data-plane concerns: adapters read them from the local
	// request, and this gateway — not the control plane — enforces support.
	// Stripping them here keeps every managed plan-request body byte-identical
	// to what an older control plane already parses, and lets one warm plan
	// serve sessions that differ only in options. The cost is that managed
	// routing cannot narrow on an ask yet; callers who need a guarantee pin
	// the provider, and the refusal tells them so.
	request := body.Request
	request.STT = nil
	// TTS provider options are data-plane settings in the same way.
	request.TTS = nil
	// Instructions and other realtime configuration are customer content. A
	// hosted plan needs only provider/model/media capability metadata; it must
	// never receive the prompt merely to choose a route or mint a credential.
	request.S2S = nil
	return protocol.SessionPlanRequest{
		Kind: body.Kind, Protocol: protocol.VoiceV0, ProtocolRevision: protocol.CurrentRevision,
		Runtime: runtime, Workload: workload, Integration: body.Integration,
		Execution: body.Execution, Request: request, Media: body.Media,
	}
}

func fingerprintCreateRequest(request CreateSessionRequest) ([sha256.Size]byte, error) {
	canonical, err := json.Marshal(request)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(canonical), nil
}

func writeIdempotencyConflict(writer http.ResponseWriter) {
	writeError(writer, http.StatusConflict, "idempotency_key_conflict", "Idempotency-Key is already associated with a different session request")
}

func (s *Server) finishCreate(idempotencyKey string, inflight *inflightCreate, outcome createOutcome) {
	s.mu.Lock()
	if current, exists := s.inflight[idempotencyKey]; exists && current == inflight {
		current.outcome = outcome
		s.finishPendingLocked(current)
		delete(s.inflight, idempotencyKey)
		close(current.done)
	}
	s.mu.Unlock()
}

func planFailure(err error, requestID string) createOutcome {
	status := http.StatusBadGateway
	code := "control_plane_unavailable"
	message := "control plane did not issue a session plan"
	if errors.Is(err, context.DeadlineExceeded) {
		status = http.StatusGatewayTimeout
		code = "control_plane_timeout"
	}
	var controlError *controlplane.HTTPError
	if errors.As(err, &controlError) {
		status = controlError.Status
		code = "control_plane_rejected"
		// Surface the control plane's own refusal code: a pinned provider it
		// cannot serve returns `no_eligible_route`, and hiding that behind a
		// generic message made a working pin read as a gateway outage.
		if controlError.Code != "" {
			code = controlError.Code
			message = "control plane refused the session plan: " + controlError.Code
			if controlError.Code == "no_eligible_route" {
				message += " — no route serves this provider/model on this credential source; pin a provider the deployment supports, or run it BYOK"
			}
		}
	}
	return createOutcome{
		status: status, code: code, message: message, requestID: requestID,
	}
}

func writeCreateOutcome(writer http.ResponseWriter, outcome createOutcome, replay bool) {
	if outcome.code != "" {
		if outcome.requestID != "" {
			writer.Header().Set("X-Control-Plane-Request-ID", outcome.requestID)
		}
		if outcome.providerError != nil {
			writeJSON(writer, outcome.status, map[string]any{"error": map[string]any{
				"code": outcome.code, "message": outcome.message, "source": "provider",
				"retryable": outcome.providerError.Retryable, "provider": outcome.providerError,
			}})
		} else {
			writeError(writer, outcome.status, outcome.code, outcome.message)
		}
		return
	}
	status := outcome.status
	if replay {
		status = http.StatusOK
	}
	writeJSON(writer, status, outcome.response)
}

func (s *Server) authorize(writer http.ResponseWriter, request *http.Request) bool {
	provided := request.Header.Get("Authorization")
	if !strings.HasPrefix(provided, "Bearer ") {
		s.authFailures.Add(1)
		writer.Header().Set("WWW-Authenticate", "Bearer")
		writeError(writer, http.StatusUnauthorized, "local_auth_required", "local gateway authentication is required")
		return false
	}
	providedHash := sha256.Sum256([]byte(strings.TrimPrefix(provided, "Bearer ")))
	if subtle.ConstantTimeCompare(providedHash[:], s.localAuthHash[:]) != 1 {
		s.authFailures.Add(1)
		writer.Header().Set("WWW-Authenticate", "Bearer")
		writeError(writer, http.StatusUnauthorized, "local_auth_required", "local gateway authentication is required")
		return false
	}
	return true
}

func requestedSubprotocol(request *http.Request, wanted string) bool {
	for _, candidate := range strings.Split(request.Header.Get("Sec-WebSocket-Protocol"), ",") {
		if strings.TrimSpace(candidate) == wanted {
			return true
		}
	}
	return false
}

func readSessionInput(ctx context.Context, connection *websocket.Conn, session *runtimepkg.Session) error {
	for {
		messageType, payload, err := connection.Read(ctx)
		if err != nil {
			return err
		}
		if messageType == websocket.MessageBinary {
			if err := session.SubmitAudio(runtimepkg.AudioInput{Data: payload}); err != nil {
				return err
			}
			continue
		}
		if messageType != websocket.MessageText {
			return errors.New("gateway: unsupported websocket message")
		}
		var command clientCommand
		if err := json.Unmarshal(payload, &command); err != nil {
			return errors.New("gateway: invalid websocket command")
		}
		switch command.Type {
		case "audio.commit":
			err = session.CommitAudio()
		case "text.append":
			var data struct {
				Text string `json:"text"`
			}
			if json.Unmarshal(command.Data, &data) != nil {
				return errors.New("gateway: text.append requires data.text")
			}
			err = session.AppendText(data.Text)
		case "text.commit":
			err = session.CommitText()
		case "response.cancel":
			err = session.Cancel()
		case "provider.control":
			// A bounded native provider command on a realtime session:
			// {"type":"provider.control","data":{"type":"<native type>","payload":{...}}}.
			// The runtime validates the envelope against the route's speech
			// protocol; a refused control fails the command, not the session.
			if len(command.Data) > protocol.MaxProviderControlBytes+1024 {
				return errors.New("gateway: provider.control exceeds the control size bound")
			}
			var control protocol.ProviderControl
			if json.Unmarshal(command.Data, &control) != nil {
				return errors.New("gateway: provider.control requires data.type and data.payload")
			}
			err = session.SendProviderControl(control)
		case "session.close":
			session.Close()
			return nil
		default:
			return errors.New("gateway: unsupported websocket command")
		}
		if err != nil {
			return err
		}
	}
}

func (s *Server) writeSessionEvents(ctx context.Context, connection *websocket.Conn, session *runtimepkg.Session) error {
	for event := range session.Events() {
		if event.Type == protocol.EventAudioFrame {
			if err := s.writeStreamMessage(ctx, connection, websocket.MessageBinary, event.Audio); err != nil {
				return err
			}
			continue
		}
		payload, err := json.Marshal(event)
		if err != nil {
			return err
		}
		if err := s.writeStreamMessage(ctx, connection, websocket.MessageText, payload); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) writeStreamMessage(ctx context.Context, connection *websocket.Conn, messageType websocket.MessageType, payload []byte) error {
	writeCtx, cancel := context.WithTimeout(ctx, s.streamWriteTimeout)
	defer cancel()
	return connection.Write(writeCtx, messageType, payload)
}

func writeError(writer http.ResponseWriter, status int, code, message string) {
	writeJSON(writer, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

func writeJSON(writer http.ResponseWriter, status int, value any) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(status)
	_ = json.NewEncoder(writer).Encode(value)
}

func boolMetric(value bool) int {
	if value {
		return 1
	}
	return 0
}

// ListenUnix creates an owner-only Unix socket listener. It will not remove an
// existing filesystem entry, avoiding an accidental unlink of an unexpected
// path during service startup.
func ListenUnix(socketPath string) (net.Listener, error) {
	if strings.TrimSpace(socketPath) == "" || !path.IsAbs(socketPath) {
		return nil, errors.New("gateway: unix socket path must be absolute")
	}
	listener, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, fmt.Errorf("gateway: listen unix socket: %w", err)
	}
	if err := setSocketMode(socketPath); err != nil {
		_ = listener.Close()
		return nil, err
	}
	return listener, nil
}

func setSocketMode(socketPath string) error {
	// Kept in one small function so non-Unix builds can replace this behavior
	// without changing the HTTP server contract.
	return setSocketPermissions(socketPath)
}

// Serve serves listener connections. Calling Drain controls readiness and
// active sessions; callers own listener shutdown after draining completes.
func (s *Server) Serve(listener net.Listener) error {
	server := &http.Server{Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}
	return server.Serve(listener)
}
