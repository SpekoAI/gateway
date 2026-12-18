package protocol

import (
	"fmt"
	"strings"
	"time"
)

const (
	// RelayRevision is the protocol revision claimed by relay plans. It is
	// deliberately separate from CurrentRevision: relay plans carry their own
	// execution contract, including the credential owner that connectors must
	// use. A connector that does not understand this revision rejects the plan
	// outright instead of guessing how to authenticate to a provider.
	RelayRevision = 5
	// RelayBillingRevision requires operation metering. Revision 5 remains
	// accepted for already-issued plans and routes not yet converted.
	RelayBillingRevision = 6
	// RelayPlanJWSType is the protected-header typ required on a relay-plan
	// compact JWS. Even under a shared signing key, the typ check stops a
	// session-plan signature from authorizing a relay dispatch and a
	// relay-plan signature from opening a provider session.
	RelayPlanJWSType = "speko.relay-plan+jws"
	// RelayPlanAudience is the aud claim relay verifiers require. Relay
	// connectors are the sole intended consumers of relay plans; the distinct
	// audience keeps a plan minted for the runtime fleet from verifying at a
	// connector even before the typ check is reached.
	RelayPlanAudience = "speko-relay"
)

// RelayUsageUnit identifies a provider quantity metered by the relay ledger.
// It is a separate enum from the rev-3 UsageUnit on purpose: rev-3 settlement
// exact-matches the two session-plan units, and widening that enum would
// change revision-3 acceptance behavior. Units appear on reservation and
// usage lines; the signed plan itself carries budgets keyed by
// RelayBudgetGroup.
type RelayUsageUnit string

const (
	RelayUsageUnitDurationSeconds   RelayUsageUnit = "duration_seconds"
	RelayUsageUnitCharacters        RelayUsageUnit = "characters"
	RelayUsageUnitInputTokens       RelayUsageUnit = "input_tokens"
	RelayUsageUnitCachedInputTokens RelayUsageUnit = "cached_input_tokens"
	// Cache writes are disjoint from ordinary input and cache reads. They
	// consume the same input budget, with prices depending on retention.
	RelayUsageUnitCacheWrite5mTokens RelayUsageUnit = "cache_write_5m_tokens"
	RelayUsageUnitCacheWrite1hTokens RelayUsageUnit = "cache_write_1h_tokens"
	RelayUsageUnitOutputTokens       RelayUsageUnit = "output_tokens"
	RelayUsageUnitReasoningTokens    RelayUsageUnit = "reasoning_tokens"
	// RelayUsageUnitToolCalls counts billable hosted tool invocations (web
	// search) a delegated GPT-Live backend performs. One call is one unit.
	RelayUsageUnitToolCalls RelayUsageUnit = "tool_calls"
)

// RelayBudgetGroup names an authorized spend bucket in a relay plan. Groups
// are deliberately coarser than units: settlement can split one group across
// several usage-line units (llm_input covers fresh input, cache reads and writes),
// but authorization is granted and capped per group.
type RelayBudgetGroup string

const (
	RelayBudgetGroupSTTDuration     RelayBudgetGroup = "stt_duration"
	RelayBudgetGroupTTSCharacters   RelayBudgetGroup = "tts_characters"
	RelayBudgetGroupLLMInput        RelayBudgetGroup = "llm_input"
	RelayBudgetGroupLLMOutput       RelayBudgetGroup = "llm_output"
	RelayBudgetGroupEvaluationInput RelayBudgetGroup = "evaluation_input"
	// RelayBudgetGroupS2SDuration authorizes connected seconds of a
	// speech-to-speech session, denominated in duration_seconds like STT. The
	// session is metered by wall clock from provider connect to close: vendor
	// audio-token counts differ per vendor and cannot be guarded before the
	// audio is sent, so they stay telemetry evidence rather than the unit.
	RelayBudgetGroupS2SDuration RelayBudgetGroup = "s2s_duration"
	// RelayBudgetGroupBackendInput and RelayBudgetGroupBackendOutput authorize
	// the token spend of a GPT-Live Responses backend, denominated like the
	// llm groups (fresh + cached input; output + reasoning). They are separate
	// groups from s2s_duration so a Live reservation carries the voice lease
	// and the backend exposure as distinct, separately settled ceilings, and
	// separate from llm_input/llm_output so an s2s plan can never be read as
	// an LLM plan.
	RelayBudgetGroupBackendInput  RelayBudgetGroup = "backend_input"
	RelayBudgetGroupBackendOutput RelayBudgetGroup = "backend_output"
	// RelayBudgetGroupBackendTools authorizes billable hosted tool calls of a
	// GPT-Live Responses backend, in tool_calls.
	RelayBudgetGroupBackendTools RelayBudgetGroup = "backend_tools"
	// The s2s component groups meter a speech-to-speech session from the
	// vendor's per-response usage (Inworld Realtime's response.done) instead
	// of the wall clock: LLM input and output tokens, TTS characters and STT
	// seconds, each its own ceiling. An inworld.realtime.v1 plan carries all
	// four and nothing else; no other plan carries them.
	RelayBudgetGroupS2SLLMInput      RelayBudgetGroup = "s2s_llm_input"
	RelayBudgetGroupS2SLLMOutput     RelayBudgetGroup = "s2s_llm_output"
	RelayBudgetGroupS2STTSCharacters RelayBudgetGroup = "s2s_tts_characters"
	RelayBudgetGroupS2SSTTDuration   RelayBudgetGroup = "s2s_stt_duration"
)

var s2sComponentGroups = []RelayBudgetGroup{RelayBudgetGroupS2SLLMInput, RelayBudgetGroupS2SLLMOutput, RelayBudgetGroupS2STTSCharacters, RelayBudgetGroupS2SSTTDuration}

// RelayBudget is one signed spend ceiling. The ceiling is the connector's
// defense-in-depth guard and the ledger's settlement cap. Streaming sessions
// may extend a group later through lease slices or top-ups; extensions never
// edit the signed plan, so the plan always records what admission authorized.
type RelayBudget struct {
	Group        RelayBudgetGroup `json:"group"`
	CeilingUnits int64            `json:"ceiling_units"`
}

// RelayPlan is the signed relay execution decision. It is issued by the
// control plane at admission, carried by the edge, and consumed exactly once
// by the provider connector named in it. Endpoint is an assertion the
// connector checks against its embedded catalog, never a dial input, so a
// signed plan cannot redirect a connector to an attacker-chosen host.
// Signature verification is intentionally separate from structural
// validation.
type RelayPlan struct {
	PlanID        string `json:"plan_id"`
	RequestID     string `json:"request_id"`
	SessionID     string `json:"session_id"`
	AttemptID     string `json:"attempt_id"`
	ReservationID string `json:"reservation_id"`
	// OrganizationID and PrincipalID identify the paying customer.
	// PrincipalID is the credential identifier, never the key itself: relay
	// plans are content-free and safe to persist in the ledger.
	OrganizationID string `json:"organization_id"`
	PrincipalID    string `json:"principal_id"`
	// Kind is limited to stt, tts, llm, and s2s; the local gateway's realtime
	// kind has no relay execution contract.
	Kind SessionKind `json:"kind"`
	// Region is the Speko relay region (an AWS region identifier) whose
	// connector fleet must execute this plan, not a provider residency claim.
	Region    string    `json:"region"`
	Provider  string    `json:"provider"`
	Model     string    `json:"model"`
	Endpoint  string    `json:"endpoint"`
	Transport Transport `json:"transport"`
	// Protocol names the native speech protocol the model speaks; required
	// for s2s plans and absent otherwise. The connector verifies it against
	// its embedded catalog descriptor before any credential is read and
	// dispatches the matching adapter, so a plan can never make a Realtime
	// connector speak Live or vice versa.
	Protocol SpeechProtocol `json:"protocol,omitempty"`
	// CatalogDigest pins the release catalog the endpoint and model were
	// selected from, in "sha256:<64 hex>" form. A connector running a
	// different catalog release rejects the plan instead of guessing.
	CatalogDigest string `json:"catalog_digest"`
	// RateCardVersion records the rate card frozen into the attempt's price
	// lines at admission so settlement disputes are reconstructible.
	RateCardVersion string `json:"rate_card_version"`
	// CredentialSource names who owns the provider credential. It is signed
	// with every relay plan and must be managed or byok.
	CredentialSource CredentialSource `json:"credential_source"`
	// Budgets carries at least one group with a positive ceiling; groups are
	// unique and must be legal for Kind.
	Budgets []RelayBudget `json:"budgets"`
	// BackendModel is the delegated backend admitted with an S2S session
	// (its backend_* budgets above), empty without one. A connector binds
	// the session's delegation to it, so an edge cannot run a backend the
	// reservation did not price.
	BackendModel string `json:"backend_model,omitempty"`
	// Lease is present for streaming sessions, whose accounting horizon is
	// extended in slices rather than reserved up front.
	Lease *RelayLease `json:"lease,omitempty"`
	// RelayAccess is the random one-use bearer the edge presents on the
	// connector handshake. It is bound into the signature so it cannot be
	// swapped onto another plan.
	RelayAccess RelayAccessCredential `json:"relay_access"`
	// ControlToken authorizes the edge's session-scoped follow-up calls to
	// the control plane (status, usage reports, renewals, top-ups, fallback).
	ControlToken RelayControlToken `json:"control_token"`
	ExpiresAt    time.Time         `json:"expires_at"`
	Requirements RelayRequirements `json:"requirements"`
	// Signature is a compact JWS over a RelayPlanEnvelope containing this
	// plan with Signature omitted. It is deliberately opaque to callers: only
	// a relay plan verifier may interpret it.
	Signature string `json:"signature,omitempty"`
}

// RelayAccessCredential is the one-use bearer that admits the edge to the
// connector named in the plan. Callers must never log Value, which is omitted
// by its String method.
type RelayAccessCredential struct {
	Value     string    `json:"value"`
	ExpiresAt time.Time `json:"expires_at"`
}

func (c RelayAccessCredential) String() string {
	return fmt.Sprintf("relay_access(redacted, expires_at=%s)", c.ExpiresAt.UTC().Format(time.RFC3339))
}

// RelayControlToken authenticates content-free follow-up control-plane calls
// for one relay session. The control plane stores only its hash. Callers must
// never log Value, which is omitted by its String method.
type RelayControlToken struct {
	Value     string    `json:"value"`
	ExpiresAt time.Time `json:"expires_at"`
}

func (t RelayControlToken) String() string {
	return fmt.Sprintf("relay_control_token(redacted, expires_at=%s)", t.ExpiresAt.UTC().Format(time.RFC3339))
}

// RelayLease describes the first renewable accounting slice of a streaming
// relay session. Renewal extends accounting only, exactly like the rev-3
// session lease: the provider stream and the relay access bearer are never
// reissued by a renewal. TopUpURL is present only when the session's budget
// groups can be extended mid-stream (TTS character top-ups).
type RelayLease struct {
	DurationSeconds int       `json:"duration_seconds"`
	ExpiresAt       time.Time `json:"expires_at"`
	RenewalURL      string    `json:"renewal_url"`
	TopUpURL        string    `json:"top_up_url,omitempty"`
}

// RelayRequirements binds a relay plan to its exact protocol contract. It
// deliberately exact-matches RelayRevision rather than CurrentRevision so the
// rev-3 Requirements validator stays untouched and neither artifact can
// masquerade as the other.
type RelayRequirements struct {
	Protocol         string `json:"protocol"`
	ProtocolRevision int    `json:"protocol_revision"`
}

// RelayPlanEnvelope is the payload of the compact JWS carried in
// RelayPlan.Signature. The control plane signs the full unsigned plan so a
// caller cannot transplant a valid signature onto a modified route, budget,
// or bearer.
//
// The JSON field names intentionally follow registered JWT claim names even
// though this is a JWS envelope rather than a bearer identity token.
type RelayPlanEnvelope struct {
	Issuer    string    `json:"iss"`
	Audience  []string  `json:"aud"`
	IssuedAt  time.Time `json:"iat"`
	ExpiresAt time.Time `json:"exp"`
	ID        string    `json:"jti"`
	Plan      RelayPlan `json:"plan"`
}

// Unsigned returns the exact plan representation that is signed inside a
// RelayPlanEnvelope. It is useful to control-plane code and test fixtures,
// but it deliberately does not attempt to create a signature.
func (p RelayPlan) Unsigned() RelayPlan {
	p.Signature = ""
	return p
}

// Validate verifies structural and time-bound invariants. It does not verify
// the signature; callers must do that with a trusted control-plane key first.
func (p RelayPlan) Validate(now time.Time) error {
	if strings.TrimSpace(p.PlanID) == "" || strings.TrimSpace(p.RequestID) == "" || strings.TrimSpace(p.SessionID) == "" || strings.TrimSpace(p.AttemptID) == "" || strings.TrimSpace(p.ReservationID) == "" {
		return fmt.Errorf("plan_id, request_id, session_id, attempt_id, and reservation_id are required")
	}
	if strings.TrimSpace(p.OrganizationID) == "" || strings.TrimSpace(p.PrincipalID) == "" {
		return fmt.Errorf("organization_id and principal_id are required")
	}
	if !validRelayKind(p.Kind) {
		return fmt.Errorf("kind: unsupported value %q", p.Kind)
	}
	if strings.TrimSpace(p.Region) == "" {
		return fmt.Errorf("region: required")
	}
	if strings.TrimSpace(p.Provider) == "" || strings.TrimSpace(p.Model) == "" {
		return fmt.Errorf("provider and model are required")
	}
	if !validTransport(p.Transport) {
		return fmt.Errorf("transport: unsupported value %q", p.Transport)
	}
	if err := validateEndpoint(p.Endpoint, p.Transport); err != nil {
		return fmt.Errorf("endpoint: %w", err)
	}
	if p.Kind == SessionKindS2S {
		if !ValidSpeechProtocol(p.Protocol) {
			return fmt.Errorf("protocol: s2s plans require a known speech protocol, got %q", p.Protocol)
		}
	} else if p.Protocol != "" {
		return fmt.Errorf("protocol: valid only for s2s plans")
	}
	if err := validateCatalogDigest(p.CatalogDigest); err != nil {
		return fmt.Errorf("catalog_digest: %w", err)
	}
	if strings.HasPrefix(p.RateCardVersion, "list-plus-5-billing-") && (!strings.HasPrefix(p.RateCardVersion, "list-plus-5-billing-v1:") || p.Requirements.ProtocolRevision != RelayBillingRevision) {
		return fmt.Errorf("rate_card_version: unsupported billing contract")
	}
	if strings.TrimSpace(p.RateCardVersion) == "" {
		return fmt.Errorf("rate_card_version: required")
	}
	if p.ExpiresAt.IsZero() || !p.ExpiresAt.After(now) {
		return fmt.Errorf("expires_at: plan is expired")
	}
	if err := validateRelayBudgets(p.Kind, p.Protocol, p.Budgets); err != nil {
		return fmt.Errorf("budgets: %w", err)
	}
	if p.Lease != nil {
		if err := p.Lease.validate(now); err != nil {
			return fmt.Errorf("lease: %w", err)
		}
	}
	if err := validateRelayCredential(p.RelayAccess.Value, p.RelayAccess.ExpiresAt, now, p.ExpiresAt); err != nil {
		return fmt.Errorf("relay_access: %w", err)
	}
	if err := validateRelayCredential(p.ControlToken.Value, p.ControlToken.ExpiresAt, now, p.ExpiresAt); err != nil {
		return fmt.Errorf("control_token: %w", err)
	}
	if err := p.Requirements.validate(); err != nil {
		return fmt.Errorf("requirements: %w", err)
	}
	if err := p.validateCredentialSource(); err != nil {
		return fmt.Errorf("credential_source: %w", err)
	}
	if strings.TrimSpace(p.Signature) == "" {
		return fmt.Errorf("signature: required")
	}
	return nil
}

// Validate checks envelope claims that are independent of the signature. A
// verifier must first verify the JWS and then call this method before using
// any endpoint or bearer in the enclosed plan.
func (e RelayPlanEnvelope) Validate(now time.Time, issuer, audience string, clockSkew time.Duration) error {
	if strings.TrimSpace(e.Issuer) == "" || strings.TrimSpace(e.ID) == "" {
		return fmt.Errorf("iss and jti are required")
	}
	if e.Issuer != issuer {
		return fmt.Errorf("iss: got %q, want %q", e.Issuer, issuer)
	}
	if !containsString(e.Audience, audience) {
		return fmt.Errorf("aud: missing %q", audience)
	}
	if e.IssuedAt.IsZero() || e.ExpiresAt.IsZero() {
		return fmt.Errorf("iat and exp are required")
	}
	if e.IssuedAt.After(now.Add(clockSkew)) {
		return fmt.Errorf("iat: issued in the future")
	}
	if !e.ExpiresAt.After(now.Add(-clockSkew)) {
		return fmt.Errorf("exp: envelope is expired")
	}
	if !e.Plan.ExpiresAt.Equal(e.ExpiresAt) {
		return fmt.Errorf("exp: must match plan expires_at")
	}
	if strings.TrimSpace(e.Plan.Signature) != "" {
		return fmt.Errorf("plan.signature: must be omitted from the signed envelope")
	}
	return nil
}

func (l RelayLease) validate(now time.Time) error {
	if l.DurationSeconds <= 0 {
		return fmt.Errorf("duration_seconds: must be positive")
	}
	if l.ExpiresAt.IsZero() || !l.ExpiresAt.After(now) {
		return fmt.Errorf("lease is expired")
	}
	if err := validateSecureURL(l.RenewalURL, "https"); err != nil {
		return fmt.Errorf("renewal_url: %w", err)
	}
	if l.TopUpURL != "" {
		if err := validateSecureURL(l.TopUpURL, "https"); err != nil {
			return fmt.Errorf("top_up_url: %w", err)
		}
	}
	return nil
}

func (r RelayRequirements) validate() error {
	if r.Protocol != VoiceV0 {
		return fmt.Errorf("protocol: got %q, want %q", r.Protocol, VoiceV0)
	}
	if r.ProtocolRevision != RelayRevision && r.ProtocolRevision != RelayBillingRevision {
		return fmt.Errorf("protocol_revision: got %d, want %d", r.ProtocolRevision, RelayRevision)
	}
	return nil
}

func (p RelayPlan) validateCredentialSource() error {
	if p.CredentialSource != CredentialsManaged && p.CredentialSource != CredentialsBYOK {
		return fmt.Errorf("must be %q or %q", CredentialsManaged, CredentialsBYOK)
	}
	return nil
}

// validateRelayCredential is shared by the relay access bearer and the
// control token: both are opaque values whose lifetime must sit inside the
// plan's, so an expired plan leaves no live credential behind.
func validateRelayCredential(value string, expiresAt, now, planExpiresAt time.Time) error {
	if strings.TrimSpace(value) == "" || expiresAt.IsZero() {
		return fmt.Errorf("value and expires_at are required")
	}
	if !expiresAt.After(now) {
		return fmt.Errorf("credential is expired")
	}
	if expiresAt.After(planExpiresAt) {
		return fmt.Errorf("expiry must not outlive the plan")
	}
	return nil
}

func validateRelayBudgets(kind SessionKind, speechProtocol SpeechProtocol, budgets []RelayBudget) error {
	if len(budgets) == 0 {
		return fmt.Errorf("at least one budget group is required")
	}
	seen := make(map[RelayBudgetGroup]bool, len(budgets))
	for _, budget := range budgets {
		if !validRelayBudgetGroup(budget.Group) {
			return fmt.Errorf("group: unsupported value %q", budget.Group)
		}
		if seen[budget.Group] {
			return fmt.Errorf("group %q appears more than once", budget.Group)
		}
		seen[budget.Group] = true
		if budget.CeilingUnits <= 0 {
			return fmt.Errorf("ceiling_units: must be positive for group %q", budget.Group)
		}
		if !relayBudgetGroupLegalForKind(kind, budget.Group) {
			return fmt.Errorf("group %q is not valid for %s plans", budget.Group, kind)
		}
	}
	if kind == SessionKindLLM && (!seen[RelayBudgetGroupLLMInput] || !seen[RelayBudgetGroupLLMOutput]) {
		return fmt.Errorf("llm plans require both llm_input and llm_output groups")
	}
	if kind == SessionKindEvaluation && !seen[RelayBudgetGroupEvaluationInput] {
		return fmt.Errorf("evaluation plans require the evaluation_input group")
	}
	if kind == SessionKindS2S {
		// The protocol decides the metering: Inworld is metered per
		// response.done component, every other protocol by the clock.
		if speechProtocol == SpeechProtocolInworldRealtimeV1 {
			for _, group := range s2sComponentGroups {
				if !seen[group] {
					return fmt.Errorf("%s plans require s2s_llm_input, s2s_llm_output, s2s_tts_characters and s2s_stt_duration", speechProtocol)
				}
			}
			if len(budgets) != len(s2sComponentGroups) {
				return fmt.Errorf("%s plans carry only the s2s component groups", speechProtocol)
			}
			return nil
		}
		for _, group := range s2sComponentGroups {
			if seen[group] {
				return fmt.Errorf("group %q is valid only for %s plans", group, SpeechProtocolInworldRealtimeV1)
			}
		}
		if !seen[RelayBudgetGroupS2SDuration] {
			return fmt.Errorf("s2s plans require the s2s_duration group")
		}
		if seen[RelayBudgetGroupBackendInput] != seen[RelayBudgetGroupBackendOutput] {
			return fmt.Errorf("s2s plans carry backend_input and backend_output together or not at all")
		}
		if seen[RelayBudgetGroupBackendTools] && !seen[RelayBudgetGroupBackendOutput] {
			return fmt.Errorf("backend_tools requires the backend token groups")
		}
	}
	return nil
}

func validateCatalogDigest(digest string) error {
	const prefix = "sha256:"
	if !strings.HasPrefix(digest, prefix) || len(digest) != len(prefix)+64 {
		return fmt.Errorf("must be sha256:<64 hex characters>")
	}
	for _, r := range digest[len(prefix):] {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return fmt.Errorf("must be sha256:<64 hex characters>")
		}
	}
	return nil
}

func validRelayKind(v SessionKind) bool {
	return v == SessionKindSTT || v == SessionKindTTS || v == SessionKindLLM || v == SessionKindS2S || v == SessionKindEvaluation
}

func validRelayBudgetGroup(v RelayBudgetGroup) bool {
	switch v {
	case RelayBudgetGroupSTTDuration, RelayBudgetGroupTTSCharacters, RelayBudgetGroupLLMInput, RelayBudgetGroupLLMOutput,
		RelayBudgetGroupS2SDuration, RelayBudgetGroupBackendInput, RelayBudgetGroupBackendOutput, RelayBudgetGroupBackendTools,
		RelayBudgetGroupEvaluationInput, RelayBudgetGroupS2SLLMInput, RelayBudgetGroupS2SLLMOutput, RelayBudgetGroupS2STTSCharacters,
		RelayBudgetGroupS2SSTTDuration:
		return true
	}
	return false
}

func relayBudgetGroupLegalForKind(kind SessionKind, group RelayBudgetGroup) bool {
	switch kind {
	case SessionKindSTT:
		return group == RelayBudgetGroupSTTDuration
	case SessionKindTTS:
		return group == RelayBudgetGroupTTSCharacters
	case SessionKindLLM:
		return group == RelayBudgetGroupLLMInput || group == RelayBudgetGroupLLMOutput
	case SessionKindS2S:
		return group == RelayBudgetGroupS2SDuration || group == RelayBudgetGroupBackendInput ||
			group == RelayBudgetGroupBackendOutput || group == RelayBudgetGroupBackendTools ||
			group == RelayBudgetGroupS2SLLMInput || group == RelayBudgetGroupS2SLLMOutput ||
			group == RelayBudgetGroupS2STTSCharacters || group == RelayBudgetGroupS2SSTTDuration
	case SessionKindEvaluation:
		return group == RelayBudgetGroupEvaluationInput
	}
	return false
}
