package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/SpekoAI/gateway/controlplane"
	"github.com/SpekoAI/gateway/protocol"
)

const (
	defaultLocalSessionLimit = 24 * time.Hour
	localSignaturePrefix     = "local.v1."
)

var (
	ErrLocalModeRequiresBYOK = errors.New("gateway: local routing requires provider-direct BYOK execution")
	ErrLocalPlanSignature    = errors.New("gateway: invalid local session plan signature")
)

// LocalPlannerConfig describes the credentials and limits available to a
// locally routed gateway. Provider key values are intentionally not accepted;
// only provider names are needed to make a local routing decision.
type LocalPlannerConfig struct {
	Providers          []string
	MaxSessionDuration time.Duration
	// RouteOverrides supplies deployment-specific values that cannot live in
	// the public catalog. Keys are adapter IDs. Operator-selected TTS voices
	// are the common case.
	RouteOverrides map[string]LocalRouteOverride
	Now            func() time.Time
}

// LocalRouteOverride customizes one catalog route in process-local BYOK mode.
// Empty fields retain the catalog value.
type LocalRouteOverride struct {
	Endpoint     string
	DefaultVoice string
}

// LocalPlanner issues and verifies process-local BYOK plans. It is used both by
// a BYOK-only Gateway and by explicit BYOK requests on a mixed managed/BYOK
// Gateway. HMAC signing preserves the same verify-before-key-injection invariant
// used by connected plans without contacting Speko.
type LocalPlanner struct {
	providers          map[string]struct{}
	routeOverrides     map[string]LocalRouteOverride
	maxSessionDuration time.Duration
	now                func() time.Time
	key                [sha256.Size]byte
}

func NewLocalPlanner(config LocalPlannerConfig) (*LocalPlanner, error) {
	if config.MaxSessionDuration == 0 {
		config.MaxSessionDuration = defaultLocalSessionLimit
	}
	if config.MaxSessionDuration < time.Second {
		return nil, errors.New("gateway: local maximum session duration must be at least one second")
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	providers := make(map[string]struct{}, len(config.Providers))
	for _, provider := range config.Providers {
		provider = strings.ToLower(strings.TrimSpace(provider))
		// Catalog-driven, like supportsLocalKind and localRoute. This was the last
		// hardcoded vendor list, and it would have silently rejected every provider
		// added to the catalog until someone remembered to edit it here too.
		if !catalogHasProvider(provider) {
			return nil, fmt.Errorf("gateway: unsupported local provider %q", provider)
		}
		providers[provider] = struct{}{}
	}
	if len(providers) == 0 {
		return nil, errors.New("gateway: at least one local provider is required")
	}
	routeOverrides := make(map[string]LocalRouteOverride, len(config.RouteOverrides))
	for adapter, override := range config.RouteOverrides {
		adapter = strings.TrimSpace(adapter)
		if adapter == withdrawnOpenAITTSAdapter {
			// An override left from an older version must not stop the other routes.
			continue
		}
		if _, ok := catalogEntryForAdapter(adapter); !ok {
			return nil, fmt.Errorf("gateway: local route override names unknown adapter %q", adapter)
		}
		override.Endpoint = strings.TrimSpace(override.Endpoint)
		override.DefaultVoice = strings.TrimSpace(override.DefaultVoice)
		if override.Endpoint == "" && override.DefaultVoice == "" {
			return nil, fmt.Errorf("gateway: local route override for %q is empty", adapter)
		}
		routeOverrides[adapter] = override
	}
	planner := &LocalPlanner{
		providers: providers, routeOverrides: routeOverrides,
		maxSessionDuration: config.MaxSessionDuration, now: config.Now,
	}
	if _, err := rand.Read(planner.key[:]); err != nil {
		return nil, fmt.Errorf("gateway: generate local plan key: %w", err)
	}
	return planner, nil
}

func (p *LocalPlanner) CreateSessionPlan(_ context.Context, request protocol.SessionPlanRequest, _ controlplane.CreateOptions) (protocol.SessionPlan, string, error) {
	if err := request.Validate(); err != nil {
		return protocol.SessionPlan{}, "", fmt.Errorf("gateway: invalid local session request: %w", err)
	}
	if request.Execution.CredentialSource != protocol.CredentialsBYOK || (request.Execution.ProviderRoute != protocol.RouteAuto && request.Execution.ProviderRoute != protocol.RouteProviderDirect) || request.Execution.RelayPolicy != protocol.RelayForbidden {
		return protocol.SessionPlan{}, "", ErrLocalModeRequiresBYOK
	}
	provider, err := p.selectProvider(request.Kind, request.Request.Provider)
	if err != nil {
		return protocol.SessionPlan{}, "", err
	}
	route, err := p.localRoute(request.Kind, provider, request.Request.Model)
	if err != nil {
		return protocol.SessionPlan{}, "", err
	}
	now := p.now().UTC()
	sessionDuration := p.maxSessionDuration
	if requested := time.Duration(request.Request.MaxSessionSeconds) * time.Second; requested > 0 && requested < sessionDuration {
		sessionDuration = requested
	}
	planID, err := localID("plan")
	if err != nil {
		return protocol.SessionPlan{}, "", err
	}
	sessionID := strings.TrimSpace(request.Request.ClientSessionID)
	if sessionID == "" {
		generated, err := localID("session")
		if err != nil {
			return protocol.SessionPlan{}, "", err
		}
		sessionID = generated
	}
	attemptID, err := localID("attempt")
	if err != nil {
		return protocol.SessionPlan{}, "", err
	}
	usage := protocol.UsageReservation{Unit: protocol.UsageUnitDurationSeconds, AuthorizedUnits: int64(sessionDuration / time.Second)}
	if request.Kind == protocol.SessionKindTTS {
		usage = protocol.UsageReservation{Unit: protocol.UsageUnitCharacters, AuthorizedUnits: request.Request.MaxInputCharacters}
	}
	plan := protocol.SessionPlan{
		PlanID: planID, SessionID: sessionID, AttemptID: attemptID,
		Execution: protocol.Execution{Placement: request.Runtime.Placement, ProviderRoute: protocol.RouteProviderDirect, CredentialSource: protocol.CredentialsBYOK},
		ExpiresAt: now.Add(time.Minute),
		Route:     route,
		Reservation: protocol.Reservation{
			ID: "local-" + sessionID, LeaseDurationSeconds: int(sessionDuration / time.Second), LeaseExpiresAt: now.Add(sessionDuration),
			Concurrency: protocol.ConcurrencyReservation{LeaseID: "local-" + sessionID, Slots: 1}, Usage: usage,
		},
		Requirements: protocol.Requirements{Protocol: protocol.VoiceV0, ProtocolRevision: protocol.CurrentRevision, RuntimeVersion: request.Runtime.Version},
	}
	signature, err := p.sign(plan)
	if err != nil {
		return protocol.SessionPlan{}, "", err
	}
	plan.Signature = signature
	return plan, "", nil
}

// CreateSessionPlanBatch is deliberately unsupported. Local planning is already
// free — no network, no signing service, just an HMAC over a struct — so
// prefetching it would add bookkeeping to save nothing.
func (p *LocalPlanner) CreateSessionPlanBatch(context.Context, protocol.SessionPlanRequest, int, controlplane.CreateOptions) ([]protocol.SessionPlan, string, error) {
	return nil, "", errors.New("gateway: local session plans are not prefetched")
}

func (p *LocalPlanner) ExchangeFallbackPlan(context.Context, protocol.SessionPlan, controlplane.FallbackRequest, string) (protocol.SessionPlan, string, error) {
	return protocol.SessionPlan{}, "", errors.New("gateway: local fallback is not configured")
}

func (p *LocalPlanner) Verify(_ context.Context, plan protocol.SessionPlan) error {
	if !strings.HasPrefix(plan.Signature, localSignaturePrefix) || plan.Execution.CredentialSource != protocol.CredentialsBYOK || plan.Execution.ProviderRoute != protocol.RouteProviderDirect || plan.Route.Credential != nil {
		return ErrLocalPlanSignature
	}
	encoded, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(plan.Signature, localSignaturePrefix))
	if err != nil {
		return ErrLocalPlanSignature
	}
	unsigned := plan.Unsigned()
	payload, err := json.Marshal(unsigned)
	if err != nil {
		return ErrLocalPlanSignature
	}
	expected := hmac.New(sha256.New, p.key[:])
	_, _ = expected.Write(payload)
	if !hmac.Equal(encoded, expected.Sum(nil)) {
		return ErrLocalPlanSignature
	}
	return nil
}

func (p *LocalPlanner) sign(plan protocol.SessionPlan) (string, error) {
	payload, err := json.Marshal(plan.Unsigned())
	if err != nil {
		return "", fmt.Errorf("gateway: encode local plan: %w", err)
	}
	signature := hmac.New(sha256.New, p.key[:])
	_, _ = signature.Write(payload)
	return localSignaturePrefix + base64.RawURLEncoding.EncodeToString(signature.Sum(nil)), nil
}

const withdrawnOpenAITTSAdapter = "openai.tts.v1"

var errOpenAITTSWithdrawn = errors.New("gateway: OpenAI shuts down its text-to-speech models on 2027-01-06 and names no replacement; use another tts provider")

func (p *LocalPlanner) selectProvider(kind protocol.SessionKind, requested string) (string, error) {
	requested = strings.ToLower(strings.TrimSpace(requested))
	if requested != "" && requested != "auto" {
		if _, ok := p.providers[requested]; !ok {
			return "", fmt.Errorf("gateway: BYOK credential for provider %q is not configured", requested)
		}
		if supportsLocalKind(requested, kind) {
			return requested, nil
		}
		if requested == "openai" && kind == protocol.SessionKindTTS {
			return "", errOpenAITTSWithdrawn
		}
		return "", fmt.Errorf("gateway: provider %q does not support local %s", requested, kind)
	}
	selected := ""
	for provider := range p.providers {
		if !supportsLocalKind(provider, kind) {
			continue
		}
		if selected != "" {
			return "", errors.New("gateway: request.provider is required when several local providers are configured")
		}
		selected = provider
	}
	if selected == "" {
		return "", fmt.Errorf("gateway: no configured local provider supports %s", kind)
	}
	return selected, nil
}

// supportsLocalKind and localRoute both read the catalog in catalog.go, so a
// provider is routable exactly when it is published. They used to carry their own
// hardcoded provider lists, which is how a published id and an openable route can
// drift apart.
func supportsLocalKind(provider string, kind protocol.SessionKind) bool {
	_, ok := catalogEntryFor(kind, provider, "")
	return ok
}

func (p *LocalPlanner) localRoute(kind protocol.SessionKind, provider, model string) (protocol.PlanRoute, error) {
	entry, ok := catalogEntryFor(kind, provider, model)
	if !ok {
		return protocol.PlanRoute{}, fmt.Errorf("gateway: unsupported local route provider=%q kind=%q", provider, kind)
	}
	override := p.routeOverrides[entry.Adapter]
	endpoint := entry.Endpoint
	if override.Endpoint != "" {
		endpoint = override.Endpoint
	}
	// Refuse before building a route that cannot dial. Returning the reason beats
	// letting the adapter send a literal PROJECT_ID and surfacing a vendor 404.
	if entry.RequiresDeploymentConfig != "" && override.Endpoint == "" {
		return protocol.PlanRoute{}, fmt.Errorf(
			"gateway: %s %s needs deployment configuration: %s",
			entry.Provider, kind, entry.RequiresDeploymentConfig)
	}
	model = strings.TrimSpace(model)
	if model == "" || model == "auto" {
		model = entry.DefaultModel
	}
	if override.Endpoint == "" {
		for _, modelRoute := range entry.ModelRoutes {
			if strings.HasPrefix(model, modelRoute.ModelPrefix) {
				endpoint = modelRoute.Endpoint
				break
			}
		}
	}
	voice := entry.DefaultVoice
	if override.DefaultVoice != "" {
		voice = override.DefaultVoice
	}
	return protocol.PlanRoute{
		Provider: entry.Provider, Model: model, Adapter: entry.Adapter,
		Transport: entry.Transport, Endpoint: endpoint,
		// Only ever a fallback. The caller's own request.voice reaches the adapter
		// directly and takes precedence there, so this fills the blank rather than
		// overriding a choice.
		Voice: voice,
	}, nil
}

func localID(prefix string) (string, error) {
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", fmt.Errorf("gateway: generate local %s id: %w", prefix, err)
	}
	return prefix + "_" + hex.EncodeToString(random[:]), nil
}
