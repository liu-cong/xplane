// Package policy implements xplane's cross-plane optimization policy engine,
// bounded session lifecycle state machine with hysteresis/refcounting/single-flight
// barriers, and generation-guarded fail-open control-plane circuit breaker.
package policy

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/liu-cong/xplane/pkg/protocol"
)

const (
	// DefaultMaxSessions caps tracked in-memory sessions to bound RAM usage.
	DefaultMaxSessions = 10000
	// DefaultIdleRetention defines how long an idle or archived session is
	// retained before background garbage collection removes it.
	DefaultIdleRetention = 1 * time.Hour
)

// OptimizationFlags toggles each of the six xplane optimizations (O1..O6) and
// configures their hysteresis and latency thresholds.
type OptimizationFlags struct {
	// ActorSuspendOnLLMWait (O1) suspends stateful tool-executor actors when
	// 202 X-LLM-Wait-Estimate-Ms >= SuspendThresholdMs or after StopGraceWindow.
	ActorSuspendOnLLMWait bool `json:"actor_suspend_on_llm_wait"`
	// Frame1ToolPrewarm (O2) overlaps actor restore with the LLM decode tail via
	// early Frame-1 tool_call callbacks.
	Frame1ToolPrewarm bool `json:"frame1_tool_prewarm"`
	// StatelessToolRouting (O3) skips actor pre-warm when a Frame-1 tool call
	// indicates a stateless tool (stateful=false).
	StatelessToolRouting bool `json:"stateless_tool_routing"`
	// KVOffloadOnToolWait (O4) offloads KV cache from HBM to DRAM/G3 when
	// 202 X-Tool-Wait-Estimate-Ms >= KVOffloadThresholdMs and prefetches ahead
	// of predicted tool completion with a heavy-tail watchdog.
	KVOffloadOnToolWait bool `json:"kv_offload_on_tool_wait"`
	// SessionIdleSleep (O5) transitions inactive sessions to idle, suspending
	// actors and offloading KV cache to G3.
	SessionIdleSleep bool `json:"session_idle_sleep"`
	// SessionInvokeKVPrewarm (O6) triggers KV prefetch back to HBM when an idle
	// or archived session transitions back to open.
	SessionInvokeKVPrewarm bool `json:"session_invoke_kv_prewarm"`

	// InActorReplay enables Topology 1 mid-LLM suspension and idempotent
	// X-Agent-Call-Id replay for in-actor-agent harnesses. When false (or when
	// X-Agent-Call-Id is absent), in-actor-agent actors are never suspended
	// mid-LLM wait.
	InActorReplay bool `json:"in_actor_replay"`
	// UnconditionalSuspend enables predictor-free Topology 1 operation: actors
	// are suspended on LLM inference even without X-LLM-Wait-Estimate-Ms headers
	// and KV offload is driven purely by observed tool_calls presence.
	UnconditionalSuspend bool `json:"unconditional_suspend,omitempty"`
	// PrewarmMode selects how suspended actors are woken: frame1 (default),
	// open-loop-timer, or demand-wake.
	PrewarmMode protocol.PrewarmMode `json:"prewarm_mode,omitempty"`
	// PrewarmLeadMs sets the lead time before E[T_llm_ms] used by
	// open-loop-timer prewarm mode (defaults to protocol.DefaultPrewarmLeadMs).
	PrewarmLeadMs float64 `json:"prewarm_lead_ms,omitempty"`

	// SuspendThresholdMs overrides protocol.DefaultSuspendThresholdMs when > 0.
	SuspendThresholdMs float64 `json:"suspend_threshold_ms,omitempty"`
	// KVOffloadThresholdMs overrides protocol.DefaultKVOffloadThresholdMs when > 0.
	KVOffloadThresholdMs float64 `json:"kv_offload_threshold_ms,omitempty"`
	// KVG3ToolThresholdMs overrides protocol.DefaultKVG3ToolThresholdMs when > 0.
	KVG3ToolThresholdMs float64 `json:"kv_g3_tool_threshold_ms,omitempty"`
	// KVPrefetchMaxEstMs overrides protocol.DefaultKVPrefetchMaxEstMs when > 0.
	KVPrefetchMaxEstMs float64 `json:"kv_prefetch_max_est_ms,omitempty"`
	// KVPrefetchLeadFraction overrides protocol.DefaultKVPrefetchLeadFraction when > 0.
	KVPrefetchLeadFraction float64 `json:"kv_prefetch_lead_fraction,omitempty"`
	// KVPrefetchWatchdogWaitMs overrides protocol.DefaultKVPrefetchWatchdogWaitMs when > 0.
	KVPrefetchWatchdogWaitMs float64 `json:"kv_prefetch_watchdog_wait_ms,omitempty"`

	// Explicit-zero markers set by Set* helpers / live config patches so callers
	// can explicitly configure 0ms thresholds without falling back to defaults.
	prewarmLeadExplicit        bool
	suspendThresholdExplicit   bool
	kvOffloadThresholdExplicit bool
}

// DefaultOptimizationFlags returns OptimizationFlags with O1 through O6 enabled
// and canonical production thresholds.
func DefaultOptimizationFlags() OptimizationFlags {
	return OptimizationFlags{
		ActorSuspendOnLLMWait:    true,
		Frame1ToolPrewarm:        true,
		StatelessToolRouting:     true,
		KVOffloadOnToolWait:      true,
		SessionIdleSleep:         true,
		SessionInvokeKVPrewarm:   true,
		InActorReplay:            false,
		PrewarmMode:              protocol.PrewarmModeFrame1,
		PrewarmLeadMs:            protocol.DefaultPrewarmLeadMs,
		SuspendThresholdMs:       protocol.DefaultSuspendThresholdMs,
		KVOffloadThresholdMs:     protocol.DefaultKVOffloadThresholdMs,
		KVG3ToolThresholdMs:      protocol.DefaultKVG3ToolThresholdMs,
		KVPrefetchMaxEstMs:       protocol.DefaultKVPrefetchMaxEstMs,
		KVPrefetchLeadFraction:   protocol.DefaultKVPrefetchLeadFraction,
		KVPrefetchWatchdogWaitMs: protocol.DefaultKVPrefetchWatchdogWaitMs,
	}
}

// Validate checks boundary invariants on OptimizationFlags.
func (f OptimizationFlags) Validate() error {
	if f.PrewarmMode != "" && !f.PrewarmMode.Valid() {
		return fmt.Errorf("%w: %q", protocol.ErrInvalidPrewarmMode, f.PrewarmMode)
	}
	for name, v := range map[string]float64{
		"prewarm_lead_ms":              f.PrewarmLeadMs,
		"suspend_threshold_ms":         f.SuspendThresholdMs,
		"kv_offload_threshold_ms":      f.KVOffloadThresholdMs,
		"kv_g3_tool_threshold_ms":      f.KVG3ToolThresholdMs,
		"kv_prefetch_max_est_ms":       f.KVPrefetchMaxEstMs,
		"kv_prefetch_watchdog_wait_ms": f.KVPrefetchWatchdogWaitMs,
	} {
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return fmt.Errorf("%w: %s must be finite and non-negative", protocol.ErrInvalidConfig, name)
		}
	}
	if math.IsNaN(f.KVPrefetchLeadFraction) || math.IsInf(f.KVPrefetchLeadFraction, 0) || f.KVPrefetchLeadFraction < 0 || f.KVPrefetchLeadFraction > 1.0 {
		return fmt.Errorf("%w: kv_prefetch_lead_fraction must be within [0, 1]", protocol.ErrInvalidConfig)
	}
	return nil
}

// EffectivePrewarmMode returns the active actor prewarm strategy.
func (f OptimizationFlags) EffectivePrewarmMode() protocol.PrewarmMode {
	if f.PrewarmMode.Valid() {
		return f.PrewarmMode
	}
	return protocol.PrewarmModeFrame1
}

// SetPrewarmLeadMs explicitly sets PrewarmLeadMs (allowing 0).
func (f *OptimizationFlags) SetPrewarmLeadMs(v float64) {
	f.PrewarmLeadMs = v
	f.prewarmLeadExplicit = true
}

// SetSuspendThresholdMs explicitly sets SuspendThresholdMs (allowing 0).
func (f *OptimizationFlags) SetSuspendThresholdMs(v float64) {
	f.SuspendThresholdMs = v
	f.suspendThresholdExplicit = true
}

// SetKVOffloadThresholdMs explicitly sets KVOffloadThresholdMs (allowing 0).
func (f *OptimizationFlags) SetKVOffloadThresholdMs(v float64) {
	f.KVOffloadThresholdMs = v
	f.kvOffloadThresholdExplicit = true
}

// EffectivePrewarmLeadMs returns the active prewarm lead time in milliseconds.
func (f OptimizationFlags) EffectivePrewarmLeadMs() float64 {
	if f.prewarmLeadExplicit && f.PrewarmLeadMs >= 0 {
		return f.PrewarmLeadMs
	}
	if f.PrewarmLeadMs > 0 {
		return f.PrewarmLeadMs
	}
	return protocol.DefaultPrewarmLeadMs
}

// PrewarmDelayMs returns max(0, estLLMMs - EffectivePrewarmLeadMs()) for
// open-loop-timer prewarm scheduling.
func (f OptimizationFlags) PrewarmDelayMs(estLLMMs float64) float64 {
	delay := estLLMMs - f.EffectivePrewarmLeadMs()
	if delay < 0 || math.IsNaN(delay) {
		return 0
	}
	return delay
}

// EffectiveSuspendThresholdMs returns the active suspend threshold in ms.
func (f OptimizationFlags) EffectiveSuspendThresholdMs() float64 {
	if f.suspendThresholdExplicit && f.SuspendThresholdMs >= 0 {
		return f.SuspendThresholdMs
	}
	if f.SuspendThresholdMs > 0 {
		return f.SuspendThresholdMs
	}
	return protocol.DefaultSuspendThresholdMs
}

// IsPredictorFree reports whether xplane is configured to drive actor suspend
// and tool-call KV offload without a latency predictor proxy (either via
// UnconditionalSuspend or an explicit 0ms threshold).
func (f OptimizationFlags) IsPredictorFree() bool {
	return f.UnconditionalSuspend ||
		f.EffectiveSuspendThresholdMs() == 0 ||
		f.EffectiveKVOffloadThresholdMs() == 0
}

// EffectiveKVOffloadThresholdMs returns the active KV offload threshold in ms.
func (f OptimizationFlags) EffectiveKVOffloadThresholdMs() float64 {
	if f.kvOffloadThresholdExplicit && f.KVOffloadThresholdMs >= 0 {
		return f.KVOffloadThresholdMs
	}
	if f.KVOffloadThresholdMs > 0 {
		return f.KVOffloadThresholdMs
	}
	return protocol.DefaultKVOffloadThresholdMs
}

// EffectiveKVG3ToolThresholdMs returns the tool duration threshold above which
// KV is offloaded directly to G3 instead of DRAM.
func (f OptimizationFlags) EffectiveKVG3ToolThresholdMs() float64 {
	if f.KVG3ToolThresholdMs > 0 {
		return f.KVG3ToolThresholdMs
	}
	return protocol.DefaultKVG3ToolThresholdMs
}

// EffectiveKVPrefetchMaxEstMs returns the maximum estimated tool wait for which
// proactive KV prefetch is scheduled.
func (f OptimizationFlags) EffectiveKVPrefetchMaxEstMs() float64 {
	if f.KVPrefetchMaxEstMs > 0 {
		return f.KVPrefetchMaxEstMs
	}
	return protocol.DefaultKVPrefetchMaxEstMs
}

// EffectiveKVPrefetchLeadFraction returns the fraction of estimated tool wait
// elapsed before KV prefetch begins.
func (f OptimizationFlags) EffectiveKVPrefetchLeadFraction() float64 {
	if f.KVPrefetchLeadFraction > 0 && f.KVPrefetchLeadFraction <= 1.0 {
		return f.KVPrefetchLeadFraction
	}
	return protocol.DefaultKVPrefetchLeadFraction
}

// EffectiveKVPrefetchWatchdogWaitMs returns how long prefetched KV stays in HBM
// before the heavy-tail watchdog demotes it to G3.
func (f OptimizationFlags) EffectiveKVPrefetchWatchdogWaitMs() float64 {
	if f.KVPrefetchWatchdogWaitMs > 0 {
		return f.KVPrefetchWatchdogWaitMs
	}
	return protocol.DefaultKVPrefetchWatchdogWaitMs
}

// CircuitState represents the state of a fail-open control-plane circuit breaker.
type CircuitState string

const (
	CircuitClosed   CircuitState = "closed"
	CircuitOpen     CircuitState = "open"
	CircuitHalfOpen CircuitState = "half-open"
)

// CircuitBreakerConfig configures a fail-open CircuitBreaker.
type CircuitBreakerConfig struct {
	FailureThreshold int
	Cooldown         time.Duration
	Now              func() time.Time
}

// CircuitBreakerSnapshot reports live breaker state for metrics and health endpoints.
type CircuitBreakerSnapshot struct {
	State               CircuitState `json:"state"`
	ConsecutiveFailures int          `json:"consecutive_failures"`
	Generation          uint64       `json:"generation"`
	OpenTransitions     int64        `json:"open_transitions"`
	ShortCircuited      int64        `json:"short_circuited"`
}

// CircuitBreaker protects advisory cross-plane control calls (suspend, prewarm,
// KV offload/prefetch) so a degraded control plane never stalls data-plane
// request forwarding. Every state transition bumps a monotonic generation
// counter so stale in-flight RPC completions never flip breaker state.
type CircuitBreaker struct {
	threshold int
	cooldown  time.Duration
	now       func() time.Time

	mu                  sync.Mutex
	state               CircuitState
	gen                 uint64
	consecutiveFailures int
	openedAt            time.Time
	probeInFlight       bool
	openTransitions     int64
	shortCircuited      int64
}

// NewCircuitBreaker creates a fail-open CircuitBreaker with safe defaults.
func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	threshold := cfg.FailureThreshold
	if threshold <= 0 {
		threshold = 3
	}
	cooldown := cfg.Cooldown
	if cooldown <= 0 {
		cooldown = 15 * time.Second
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &CircuitBreaker{
		threshold: threshold,
		cooldown:  cooldown,
		now:       nowFn,
		state:     CircuitClosed,
		gen:       1,
	}
}

// Allow reports whether an advisory control-plane call should be attempted and
// returns the current breaker generation token to pass to RecordSuccess or
// RecordFailure.
func (cb *CircuitBreaker) Allow() (bool, uint64) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	switch cb.state {
	case CircuitClosed:
		return true, cb.gen
	case CircuitOpen:
		if cb.now().Sub(cb.openedAt) >= cb.cooldown {
			cb.state = CircuitHalfOpen
			cb.gen++
			cb.probeInFlight = true
			return true, cb.gen
		}
		cb.shortCircuited++
		return false, cb.gen
	case CircuitHalfOpen:
		if !cb.probeInFlight {
			cb.probeInFlight = true
			return true, cb.gen
		}
		cb.shortCircuited++
		return false, cb.gen
	default:
		return true, cb.gen
	}
}

// RecordSuccess resets failure state and closes the circuit breaker when gen
// matches the active breaker generation. Stale completions are ignored.
func (cb *CircuitBreaker) RecordSuccess(gen uint64) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if gen != cb.gen {
		return
	}
	if cb.state != CircuitClosed {
		cb.state = CircuitClosed
		cb.gen++
	}
	cb.consecutiveFailures = 0
	cb.probeInFlight = false
}

// RecordFailure records a transport/5xx control-plane error when gen matches
// the active breaker generation. Stale failures are ignored so they never
// extend an open window or prematurely trip a recovered breaker.
func (cb *CircuitBreaker) RecordFailure(gen uint64) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if gen != cb.gen {
		return
	}
	cb.consecutiveFailures++
	cb.probeInFlight = false
	if cb.state == CircuitHalfOpen || cb.consecutiveFailures >= cb.threshold {
		if cb.state != CircuitOpen {
			cb.openTransitions++
		}
		cb.state = CircuitOpen
		cb.gen++
		cb.openedAt = cb.now()
	}
}

// ReleaseProbe clears an in-flight half-open probe flag without counting a
// failure (used when an RPC is aborted by a caller context.Canceled or 4xx).
func (cb *CircuitBreaker) ReleaseProbe(gen uint64) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if gen != cb.gen {
		return
	}
	if cb.state == CircuitHalfOpen {
		cb.probeInFlight = false
	}
}

// State returns the current logical state of the breaker.
func (cb *CircuitBreaker) State() CircuitState {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.state == CircuitOpen && cb.now().Sub(cb.openedAt) >= cb.cooldown {
		return CircuitHalfOpen
	}
	return cb.state
}

// Snapshot returns a point-in-time metrics view of the breaker.
func (cb *CircuitBreaker) Snapshot() CircuitBreakerSnapshot {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	st := cb.state
	if st == CircuitOpen && cb.now().Sub(cb.openedAt) >= cb.cooldown {
		st = CircuitHalfOpen
	}
	return CircuitBreakerSnapshot{
		State:               st,
		ConsecutiveFailures: cb.consecutiveFailures,
		Generation:          cb.gen,
		OpenTransitions:     cb.openTransitions,
		ShortCircuited:      cb.shortCircuited,
	}
}

// EngineConfig configures the cross-plane policy state machine.
type EngineConfig struct {
	Flags           OptimizationFlags
	StopGraceWindow time.Duration
	IdleTimeout     time.Duration
	IdleRetention   time.Duration
	MaxSessions     int
	Now             func() time.Time
}

// SessionSnapshot is a read-only view of a tracked session for admin APIs and tests.
type SessionSnapshot struct {
	SessionID        string                         `json:"session_id"`
	ActorID          string                         `json:"actor_id"`
	ActorRole        protocol.ActorRole             `json:"actor_role"`
	AdminBound       bool                           `json:"admin_bound"`
	State            protocol.SessionLifecycleState `json:"state"`
	ActorState       protocol.ActorState            `json:"actor_state"`
	KVTier           protocol.KVTier                `json:"kv_tier"`
	InFlightLLM      int                            `json:"in_flight_llm"`
	InFlightTools    int                            `json:"in_flight_tools"`
	Epoch            uint64                         `json:"epoch"`
	LastLLMActivity  time.Time                      `json:"last_llm_activity"`
	LastToolActivity time.Time                      `json:"last_tool_activity"`
}

// BeginLLMResult describes state transitions triggered when an LLM request enters.
type BeginLLMResult struct {
	Epoch           uint64
	ActorID         string
	ShouldKVPrewarm bool
	// Untracked is true when MaxSessions was reached and the request failed open
	// without allocating a session record.
	Untracked bool
}

// SuspendOutcome classifies the result of an idle-sweep SuspendActor RPC.
type SuspendOutcome int

const (
	SuspendSucceeded SuspendOutcome = iota
	SuspendActorGone                // HTTP 404 or 410: actor was already reaped
	SuspendTransientError
)

// SuspendDecision instructs the orchestrator whether to suspend an actor.
type SuspendDecision struct {
	ShouldSuspend  bool
	ActorID        string
	ActorRole      protocol.ActorRole
	Done           chan struct{}
	SkippedRole    bool
	SkippedBusy    bool
	PrewarmMode    protocol.PrewarmMode
	PrewarmDelayMs float64
}

// PrewarmDecision instructs the orchestrator whether to pre-warm an actor on Frame-1.
type PrewarmDecision struct {
	ShouldPrewarm    bool
	ActorID          string
	Epoch            uint64
	WaitSuspend      chan struct{}
	WaitPrewarm      chan struct{}
	Done             chan struct{}
	SkippedStateless bool
	SkippedRole      bool
}

// ToolAcquireResult returns barriers and resolved actor identity when a tool
// request begins.
type ToolAcquireResult struct {
	Epoch           uint64
	ActorID         string
	WaitSuspend     chan struct{}
	WaitPrewarm     chan struct{}
	ShouldKVPrewarm bool
	Untracked       bool
}

// KVOffloadDecision instructs the orchestrator how to tier KV cache on tool 202.
type KVOffloadDecision struct {
	ShouldOffload    bool
	TargetTier       protocol.KVTier
	SchedulePrefetch bool
	PrefetchLeadMs   float64
	WatchdogWaitMs   float64
}

// SessionStateTransition describes side effects for an explicit lifecycle update.
type SessionStateTransition struct {
	Epoch              uint64
	ActorID            string
	ActorRole          protocol.ActorRole
	ShouldSuspendActor bool
	SuspendDone        chan struct{}
	ShouldOffloadKV    bool
	OffloadTargetTier  protocol.KVTier
	ShouldPrefetchKV   bool
	WaitSuspend        chan struct{}
	WaitPrewarm        chan struct{}
}

// IdleCandidate identifies an open session eligible for idle sweeping without
// holding barriers upfront.
type IdleCandidate struct {
	SessionID string
	Epoch     uint64
}

// IdleClaim represents an active per-session idle claim acquired immediately
// before executing its SuspendActor / OffloadKV RPCs.
type IdleClaim struct {
	Claimed            bool
	SessionID          string
	ActorID            string
	ActorRole          protocol.ActorRole
	Epoch              uint64
	ShouldSuspendActor bool
	SuspendDone        chan struct{}
	ShouldOffloadKV    bool
}

// DeleteAction returns barriers to drain before removing a deleted session.
type DeleteAction struct {
	SessionID   string
	ActorID     string
	ActorRole   protocol.ActorRole
	WaitSuspend chan struct{}
	WaitPrewarm chan struct{}
}

type sessionRecord struct {
	sessionID           string
	actorID             string
	actorRole           protocol.ActorRole
	adminBound          bool
	roleExplicit        bool
	state               protocol.SessionLifecycleState
	actorState          protocol.ActorState
	kvTier              protocol.KVTier
	inFlightLLM         int
	inFlightTools       int
	epoch               uint64
	lastLLMActivity     time.Time
	lastToolActivity    time.Time
	idleSince           time.Time
	suspendPending      bool
	replaySuspendActive bool
	suspendFailures     int
	nextSuspendRetry    time.Time
	stopGraceTimer      *time.Timer
	suspendDone         chan struct{}
	prewarmDone         chan struct{}
}

// Engine is xplane's pure, concurrency-safe cross-plane policy state machine.
// It owns bounded session bindings, refcounts, epoch guards, stop-grace dwell
// timers, and single-flight suspend/prewarm barriers while delegating network
// I/O to the orchestrator.
type Engine struct {
	flags           OptimizationFlags
	stopGraceWindow time.Duration
	idleTimeout     time.Duration
	idleRetention   time.Duration
	maxSessions     int
	now             func() time.Time

	mu       sync.Mutex
	closed   bool
	timerWG  sync.WaitGroup
	sessions map[string]*sessionRecord
}

// NewEngine initializes a policy Engine with safe bounds for session capacity
// and idle GC retention.
func NewEngine(cfg EngineConfig) *Engine {
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	maxSess := cfg.MaxSessions
	if maxSess <= 0 {
		maxSess = DefaultMaxSessions
	}
	retention := cfg.IdleRetention
	if retention <= 0 {
		retention = DefaultIdleRetention
	}
	return &Engine{
		flags:           cfg.Flags,
		stopGraceWindow: cfg.StopGraceWindow,
		idleTimeout:     cfg.IdleTimeout,
		idleRetention:   retention,
		maxSessions:     maxSess,
		now:             nowFn,
		sessions:        make(map[string]*sessionRecord),
	}
}

// Flags returns a race-free snapshot of the active OptimizationFlags.
func (e *Engine) Flags() OptimizationFlags {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.flags
}

// UpdateFlags atomically mutates and validates OptimizationFlags under e.mu.
// If mutate or Validate returns an error, the active flags remain unchanged.
func (e *Engine) UpdateFlags(mutate func(*OptimizationFlags) error) (OptimizationFlags, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	next := e.flags
	if mutate != nil {
		if err := mutate(&next); err != nil {
			return e.flags, err
		}
	}
	if err := next.Validate(); err != nil {
		return e.flags, err
	}
	e.flags = next
	return next, nil
}

// Close marks the engine closed, cancels all pending stop-grace dwell timers,
// and waits for any in-flight dwell callbacks to finish.
func (e *Engine) Close() {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return
	}
	e.closed = true
	for _, s := range e.sessions {
		s.epoch++
		cancelStopGraceLocked(s)
	}
	e.mu.Unlock()
	e.timerWG.Wait()
}

func cancelStopGraceLocked(s *sessionRecord) {
	if s.stopGraceTimer != nil {
		s.stopGraceTimer.Stop()
		s.stopGraceTimer = nil
	}
}

func (e *Engine) getOrCreateLocked(sessionID string, now time.Time) (*sessionRecord, error) {
	s, ok := e.sessions[sessionID]
	if ok {
		return s, nil
	}
	if len(e.sessions) >= e.maxSessions {
		return nil, fmt.Errorf("%w: limit=%d", protocol.ErrMaxSessionsReached, e.maxSessions)
	}
	s = &sessionRecord{
		sessionID:        sessionID,
		actorRole:        protocol.ActorRoleToolExecutor,
		state:            protocol.SessionStateOpen,
		actorState:       protocol.ActorStateRunning,
		kvTier:           protocol.KVTierHBM,
		lastLLMActivity:  now,
		lastToolActivity: now,
	}
	e.sessions[sessionID] = s
	return s, nil
}

// applyDataPlaneBindingLocked updates actor identity only when the session has
// NOT been authoritatively bound via the admin BindSession API.
func applyDataPlaneBindingLocked(s *sessionRecord, actorID string, role protocol.ActorRole) {
	if s.adminBound {
		return
	}
	if trimmed := strings.TrimSpace(actorID); trimmed != "" {
		s.actorID = trimmed
	}
	if role.Valid() {
		s.actorRole = role
		s.roleExplicit = true
	} else if !s.roleExplicit && s.actorRole == "" {
		s.actorRole = protocol.ActorRoleToolExecutor
	}
}

// BindSession registers an authoritative, immutable-from-data-plane
// session-to-actor binding and role from the admin plane.
func (e *Engine) BindSession(sessionID, actorID string, role protocol.ActorRole) error {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return protocol.ErrEmptySessionID
	}
	actorID = strings.TrimSpace(actorID)
	if actorID == "" {
		return protocol.ErrEmptyActorID
	}
	if !role.Valid() {
		return fmt.Errorf("%w: %q", protocol.ErrInvalidActorRole, role)
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	s, err := e.getOrCreateLocked(sessionID, e.now())
	if err != nil {
		return err
	}
	if s.state.IsTerminal() {
		return fmt.Errorf("%w: session %q is deleted", protocol.ErrIllegalTransition, sessionID)
	}
	s.actorID = actorID
	s.actorRole = role
	s.roleExplicit = true
	s.adminBound = true
	s.epoch++
	return nil
}

// LookupActor returns the bound actor ID for sessionID, or empty if unknown.
func (e *Engine) LookupActor(sessionID string) string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if s, ok := e.sessions[sessionID]; ok {
		return s.actorID
	}
	return ""
}

// IsAdminBound reports whether sessionID has an authoritative admin binding.
func (e *Engine) IsAdminBound(sessionID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if s, ok := e.sessions[sessionID]; ok {
		return s.adminBound
	}
	return false
}

// NeedsKVPrefetch reports whether sessionID's tracked KV residency is outside
// HBM and O4 KV offload is enabled.
func (e *Engine) NeedsKVPrefetch(sessionID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed || !e.flags.KVOffloadOnToolWait {
		return false
	}
	s, ok := e.sessions[sessionID]
	return ok && !s.state.IsTerminal() && s.kvTier != protocol.KVTierHBM
}

// GetSession returns a read-only snapshot of sessionID.
func (e *Engine) GetSession(sessionID string) (SessionSnapshot, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	s, ok := e.sessions[sessionID]
	if !ok {
		return SessionSnapshot{}, false
	}
	return snapshotLocked(s), true
}

// ReplaySuspendedActor identifies a session whose actor was suspended via
// Topology 1 in-actor replay and has not yet returned to RUNNING.
type ReplaySuspendedActor struct {
	SessionID string
	ActorID   string
}

// ReplaySuspendedSessions returns all non-terminal sessions currently marked
// replaySuspendActive so graceful shutdown can best-effort wake them before
// terminating.
func (e *Engine) ReplaySuspendedSessions() []ReplaySuspendedActor {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []ReplaySuspendedActor
	for _, s := range e.sessions {
		if s.replaySuspendActive && !s.state.IsTerminal() && s.actorID != "" {
			out = append(out, ReplaySuspendedActor{
				SessionID: s.sessionID,
				ActorID:   s.actorID,
			})
		}
	}
	return out
}

// SessionCount returns the number of currently tracked sessions.
func (e *Engine) SessionCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return len(e.sessions)
}

// BeginLLMRequest tracks an admitted LLM turn, cancels stop-grace timers,
// increments epoch and inFlightLLM, and checks O6 KV pre-warm eligibility.
// When MaxSessions is reached for a new session, it fails open (Untracked=true)
// instead of rejecting live user traffic.
func (e *Engine) BeginLLMRequest(sessionID, actorID string, role protocol.ActorRole) (BeginLLMResult, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return BeginLLMResult{}, protocol.ErrEmptySessionID
	}
	now := e.now()

	e.mu.Lock()
	defer e.mu.Unlock()
	s, err := e.getOrCreateLocked(sessionID, now)
	if err != nil {
		// Fail open at session capacity: forward traffic untracked, skipping O1-O6.
		return BeginLLMResult{
			ActorID:   strings.TrimSpace(actorID),
			Untracked: true,
		}, nil
	}
	if s.state.IsTerminal() {
		return BeginLLMResult{}, fmt.Errorf("%w: session %q is deleted", protocol.ErrIllegalTransition, sessionID)
	}

	cancelStopGraceLocked(s)
	applyDataPlaneBindingLocked(s, actorID, role)

	shouldPrewarmKV := false
	if (s.state == protocol.SessionStateIdle || s.state == protocol.SessionStateArchive) &&
		e.flags.SessionInvokeKVPrewarm && s.kvTier != protocol.KVTierHBM {
		shouldPrewarmKV = true
	}

	s.state = protocol.SessionStateOpen
	s.idleSince = time.Time{}
	s.suspendPending = false
	s.suspendFailures = 0
	s.nextSuspendRetry = time.Time{}
	s.epoch++
	s.inFlightLLM++
	s.lastLLMActivity = now
	return BeginLLMResult{
		Epoch:           s.epoch,
		ActorID:         s.actorID,
		ShouldKVPrewarm: shouldPrewarmKV,
	}, nil
}

// OnLLMAccepted evaluates O1 actor suspension when the inference plane returns
// HTTP 202 with X-LLM-Wait-Estimate-Ms without an idempotent X-Agent-Call-Id.
func (e *Engine) OnLLMAccepted(sessionID string, admittedEpoch uint64, waitEstMs float64) SuspendDecision {
	return e.OnLLMAcceptedWithCallID(sessionID, admittedEpoch, waitEstMs, false)
}

// OnLLMAcceptedWithCallID evaluates O1 actor suspension when waitEstMs is known.
// For ActorRoleInActorAgent, suspension is allowed ONLY when InActorReplay is
// enabled AND hasCallID is true (so an actor without X-Agent-Call-Id is never
// suspended mid-LLM wait). When admittedEpoch > 0 and the session epoch has
// already advanced (for example because an early Frame-1 tool call or tool
// request arrived first), suspension is skipped so the actor is never stranded.
func (e *Engine) OnLLMAcceptedWithCallID(sessionID string, admittedEpoch uint64, waitEstMs float64, hasCallID bool) SuspendDecision {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed || !e.flags.ActorSuspendOnLLMWait {
		return SuspendDecision{}
	}
	if !e.flags.UnconditionalSuspend && waitEstMs < e.flags.EffectiveSuspendThresholdMs() {
		return SuspendDecision{}
	}
	s, ok := e.sessions[sessionID]
	if !ok || s.state.IsTerminal() || s.actorID == "" {
		return SuspendDecision{}
	}
	if s.actorRole == protocol.ActorRoleInActorAgent {
		if !e.flags.InActorReplay || !hasCallID {
			return SuspendDecision{SkippedRole: true}
		}
	} else if s.actorRole != protocol.ActorRoleToolExecutor {
		return SuspendDecision{SkippedRole: true}
	}
	if (admittedEpoch > 0 && s.epoch != admittedEpoch) ||
		s.inFlightTools > 0 ||
		s.actorState != protocol.ActorStateRunning ||
		s.prewarmDone != nil ||
		s.suspendDone != nil {
		return SuspendDecision{SkippedBusy: true}
	}

	done := make(chan struct{})
	s.suspendDone = done
	s.replaySuspendActive = s.actorRole == protocol.ActorRoleInActorAgent && hasCallID
	mode := e.flags.EffectivePrewarmMode()
	var prewarmDelayMs float64
	if mode == protocol.PrewarmModeOpenLoopTimer {
		prewarmDelayMs = e.flags.PrewarmDelayMs(waitEstMs)
	}
	return SuspendDecision{
		ShouldSuspend:  true,
		ActorID:        s.actorID,
		ActorRole:      s.actorRole,
		Done:           done,
		PrewarmMode:    mode,
		PrewarmDelayMs: prewarmDelayMs,
	}
}

// CompleteSuspend finalizes a single-flight actor suspend barrier. It verifies
// the bound actorID still matches so a stale suspend after an admin rebind
// does not corrupt the new actor's state.
func (e *Engine) CompleteSuspend(sessionID, actorID string, done chan struct{}, succeeded bool) {
	e.mu.Lock()
	if s, ok := e.sessions[sessionID]; ok {
		if succeeded && !s.state.IsTerminal() && s.actorID == actorID {
			s.actorState = protocol.ActorStateSuspended
		} else if !succeeded {
			s.replaySuspendActive = false
		}
		if s.suspendDone == done {
			s.suspendDone = nil
		}
	}
	e.mu.Unlock()
	if done != nil {
		close(done)
	}
}

// OnFrame1ToolCall evaluates O2/O3 pre-warming when the inference plane emits
// an early Frame-1 tool_call notification. It strictly resolves actor identity
// from server-side session state (never trusting a caller-provided actor_id)
// and never auto-creates unknown sessions.
func (e *Engine) OnFrame1ToolCall(sessionID string, stateful bool) PrewarmDecision {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed || !e.flags.Frame1ToolPrewarm {
		return PrewarmDecision{}
	}
	if e.flags.StatelessToolRouting && !stateful {
		return PrewarmDecision{SkippedStateless: true}
	}

	s, ok := e.sessions[sessionID]
	if !ok || s.state.IsTerminal() || s.actorID == "" {
		return PrewarmDecision{}
	}

	cancelStopGraceLocked(s)
	s.epoch++
	s.lastLLMActivity = e.now()

	if s.actorRole == protocol.ActorRoleInActorAgent {
		if !s.replaySuspendActive {
			return PrewarmDecision{Epoch: s.epoch, SkippedRole: true}
		}
	} else if s.actorRole != protocol.ActorRoleToolExecutor {
		return PrewarmDecision{Epoch: s.epoch, SkippedRole: true}
	}
	if s.prewarmDone != nil {
		return PrewarmDecision{Epoch: s.epoch}
	}
	if s.actorState == protocol.ActorStateRunning && s.suspendDone == nil {
		return PrewarmDecision{Epoch: s.epoch}
	}

	done := make(chan struct{})
	waitSuspend := s.suspendDone
	s.prewarmDone = done
	if s.actorState == protocol.ActorStateSuspended {
		s.actorState = protocol.ActorStateResuming
	}
	return PrewarmDecision{
		ShouldPrewarm: true,
		ActorID:       s.actorID,
		Epoch:         s.epoch,
		WaitSuspend:   waitSuspend,
		Done:          done,
	}
}

// ClaimActorPrewarm claims a single-flight prewarm/resume barrier for
// open-loop-timer or demand-wake actor wake strategies. For ActorRoleInActorAgent,
// wake is allowed only when InActorReplay is enabled and hasCallID (or an active
// replay suspension) holds.
func (e *Engine) ClaimActorPrewarm(sessionID string, hasCallID bool) PrewarmDecision {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed {
		return PrewarmDecision{}
	}
	s, ok := e.sessions[sessionID]
	if !ok || s.state.IsTerminal() || s.actorID == "" {
		return PrewarmDecision{}
	}
	if s.actorRole == protocol.ActorRoleInActorAgent {
		// Never gate waking an already replay-suspended actor on the mutable
		// InActorReplay feature flag so disabling InActorReplay live never
		// strands suspended actors.
		if !s.replaySuspendActive && (!e.flags.InActorReplay || !hasCallID) {
			return PrewarmDecision{SkippedRole: true}
		}
	} else if s.actorRole != protocol.ActorRoleToolExecutor {
		return PrewarmDecision{SkippedRole: true}
	}
	if s.prewarmDone != nil {
		return PrewarmDecision{WaitPrewarm: s.prewarmDone}
	}
	if s.actorState == protocol.ActorStateRunning && s.suspendDone == nil {
		return PrewarmDecision{}
	}

	done := make(chan struct{})
	waitSuspend := s.suspendDone
	s.prewarmDone = done
	if s.actorState == protocol.ActorStateSuspended {
		s.actorState = protocol.ActorStateResuming
	}
	return PrewarmDecision{
		ShouldPrewarm: true,
		ActorID:       s.actorID,
		WaitSuspend:   waitSuspend,
		Done:          done,
	}
}

// CompletePrewarm finalizes a single-flight actor pre-warm barrier.
func (e *Engine) CompletePrewarm(sessionID, actorID string, done chan struct{}, succeeded bool) {
	e.mu.Lock()
	if s, ok := e.sessions[sessionID]; ok {
		if s.actorID == actorID {
			if succeeded && !s.state.IsTerminal() {
				s.actorState = protocol.ActorStateRunning
				s.replaySuspendActive = false
			} else if !succeeded && s.actorState == protocol.ActorStateResuming {
				s.actorState = protocol.ActorStateSuspended
			}
		}
		if s.prewarmDone == done {
			s.prewarmDone = nil
		}
	}
	e.mu.Unlock()
	if done != nil {
		close(done)
	}
}

// EndLLMRequest decrements inFlightLLM and, when finishReason is "stop" and no
// work remains in flight, arms the epoch-guarded StopGraceWindow dwell timer.
func (e *Engine) EndLLMRequest(sessionID, finishReason string, onStopGrace func(actorID string, done chan struct{})) {
	now := e.now()
	e.mu.Lock()
	defer e.mu.Unlock()

	s, ok := e.sessions[sessionID]
	if !ok {
		return
	}
	if s.inFlightLLM > 0 {
		s.inFlightLLM--
	}
	s.lastLLMActivity = now

	if e.closed ||
		!e.flags.ActorSuspendOnLLMWait ||
		finishReason != "stop" ||
		e.stopGraceWindow <= 0 ||
		onStopGrace == nil ||
		s.state.IsTerminal() ||
		s.inFlightLLM > 0 ||
		s.inFlightTools > 0 ||
		s.actorRole != protocol.ActorRoleToolExecutor ||
		s.actorID == "" ||
		s.actorState != protocol.ActorStateRunning ||
		s.prewarmDone != nil ||
		s.suspendDone != nil {
		return
	}

	cancelStopGraceLocked(s)
	curEpoch := s.epoch
	actorID := s.actorID
	s.stopGraceTimer = time.AfterFunc(e.stopGraceWindow, func() {
		e.mu.Lock()
		if e.closed ||
			s.epoch != curEpoch ||
			s.actorID != actorID ||
			s.actorRole != protocol.ActorRoleToolExecutor ||
			s.inFlightLLM > 0 ||
			s.inFlightTools > 0 ||
			s.state.IsTerminal() ||
			s.actorState != protocol.ActorStateRunning ||
			s.prewarmDone != nil ||
			s.suspendDone != nil {
			e.mu.Unlock()
			return
		}
		done := make(chan struct{})
		s.suspendDone = done
		s.stopGraceTimer = nil
		e.timerWG.Add(1)
		e.mu.Unlock()

		defer e.timerWG.Done()
		onStopGrace(actorID, done)
	})
}

// BeginToolRequest increments inFlightTools, cancels stop-grace timers, bumps
// epoch, triggers O6 KV prewarm if reopening an idle/archived session, and
// returns active suspend/prewarm barriers to linearize behind. When MaxSessions
// is reached for a new session, it fails open (Untracked=true).
func (e *Engine) BeginToolRequest(sessionID, actorID string, role protocol.ActorRole) (ToolAcquireResult, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return ToolAcquireResult{}, protocol.ErrEmptySessionID
	}
	now := e.now()

	e.mu.Lock()
	defer e.mu.Unlock()
	s, err := e.getOrCreateLocked(sessionID, now)
	if err != nil {
		return ToolAcquireResult{
			ActorID:   strings.TrimSpace(actorID),
			Untracked: true,
		}, nil
	}
	if s.state.IsTerminal() {
		return ToolAcquireResult{}, fmt.Errorf("%w: session %q is deleted", protocol.ErrIllegalTransition, sessionID)
	}

	cancelStopGraceLocked(s)
	applyDataPlaneBindingLocked(s, actorID, role)

	shouldPrewarmKV := false
	if (s.state == protocol.SessionStateIdle || s.state == protocol.SessionStateArchive) &&
		e.flags.SessionInvokeKVPrewarm && s.kvTier != protocol.KVTierHBM {
		shouldPrewarmKV = true
	}

	s.state = protocol.SessionStateOpen
	s.idleSince = time.Time{}
	s.suspendPending = false
	s.suspendFailures = 0
	s.nextSuspendRetry = time.Time{}
	s.epoch++
	s.inFlightTools++
	s.lastToolActivity = now

	return ToolAcquireResult{
		Epoch:           s.epoch,
		ActorID:         s.actorID,
		WaitSuspend:     s.suspendDone,
		WaitPrewarm:     s.prewarmDone,
		ShouldKVPrewarm: shouldPrewarmKV,
	}, nil
}

// OnToolAccepted evaluates O4 KV offload and proactive prefetch parameters when
// the tool plane returns HTTP 202 with X-Tool-Wait-Estimate-Ms.
func (e *Engine) OnToolAccepted(sessionID string, waitEstMs float64) KVOffloadDecision {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed || !e.flags.KVOffloadOnToolWait {
		return KVOffloadDecision{}
	}
	if waitEstMs < e.flags.EffectiveKVOffloadThresholdMs() {
		return KVOffloadDecision{}
	}
	if s, ok := e.sessions[sessionID]; ok && s.state.IsTerminal() {
		return KVOffloadDecision{}
	}

	targetTier := protocol.KVTierDRAM
	if waitEstMs >= e.flags.EffectiveKVG3ToolThresholdMs() {
		targetTier = protocol.KVTierG3
	}

	schedulePrefetch := targetTier == protocol.KVTierDRAM && waitEstMs <= e.flags.EffectiveKVPrefetchMaxEstMs()
	leadMs := waitEstMs*e.flags.EffectiveKVPrefetchLeadFraction() - 150.0
	if leadMs < 0 {
		leadMs = 0
	}

	return KVOffloadDecision{
		ShouldOffload:    true,
		TargetTier:       targetTier,
		SchedulePrefetch: schedulePrefetch,
		PrefetchLeadMs:   leadMs,
		WatchdogWaitMs:   e.flags.EffectiveKVPrefetchWatchdogWaitMs(),
	}
}

// OnResponseToolWait evaluates response-triggered O4 KV offload for Topology 1
// (where tools execute inside the actor without /v1/tools/execute). Unlike
// OnToolAccepted, it guards against late O4 firing after the next LLM turn has
// already started by requiring inFlightLLM == 0 and s.epoch == completedEpoch.
func (e *Engine) OnResponseToolWait(sessionID string, completedEpoch uint64, waitEstMs float64) KVOffloadDecision {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed || !e.flags.KVOffloadOnToolWait {
		return KVOffloadDecision{}
	}
	if waitEstMs < e.flags.EffectiveKVOffloadThresholdMs() {
		return KVOffloadDecision{}
	}
	s, ok := e.sessions[sessionID]
	if !ok || s.state.IsTerminal() || s.inFlightLLM > 0 {
		return KVOffloadDecision{}
	}
	if completedEpoch > 0 && s.epoch != completedEpoch {
		return KVOffloadDecision{}
	}

	targetTier := protocol.KVTierDRAM
	if waitEstMs >= e.flags.EffectiveKVG3ToolThresholdMs() {
		targetTier = protocol.KVTierG3
	}

	schedulePrefetch := targetTier == protocol.KVTierDRAM && waitEstMs <= e.flags.EffectiveKVPrefetchMaxEstMs()
	leadMs := waitEstMs*e.flags.EffectiveKVPrefetchLeadFraction() - 150.0
	if leadMs < 0 {
		leadMs = 0
	}

	return KVOffloadDecision{
		ShouldOffload:    true,
		TargetTier:       targetTier,
		SchedulePrefetch: schedulePrefetch,
		PrefetchLeadMs:   leadMs,
		WatchdogWaitMs:   e.flags.EffectiveKVPrefetchWatchdogWaitMs(),
	}
}

// OnResponseObservedToolCalls evaluates predictor-free O4 KV offload driven
// purely from observed tool_calls presence in the LLM response without any
// latency predictor headers. It enforces the same epoch and inFlightLLM guards
// as OnResponseToolWait and offloads to DRAM without fabricating a synthetic
// prefetch timer (the next LLM turn prefetches KV back to HBM on arrival).
func (e *Engine) OnResponseObservedToolCalls(sessionID string, completedEpoch uint64) KVOffloadDecision {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed || !e.flags.KVOffloadOnToolWait {
		return KVOffloadDecision{}
	}
	s, ok := e.sessions[sessionID]
	if !ok || s.state.IsTerminal() || s.inFlightLLM > 0 {
		return KVOffloadDecision{}
	}
	if completedEpoch > 0 && s.epoch != completedEpoch {
		return KVOffloadDecision{}
	}
	return KVOffloadDecision{
		ShouldOffload:    true,
		TargetTier:       protocol.KVTierDRAM,
		SchedulePrefetch: false,
	}
}

// CanOffloadResponseKV re-checks right before issuing a response-triggered
// OffloadKV RPC that no newer LLM turn has started on sessionID.
func (e *Engine) CanOffloadResponseKV(sessionID string, completedEpoch uint64) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed || !e.flags.KVOffloadOnToolWait {
		return false
	}
	s, ok := e.sessions[sessionID]
	if !ok || s.state.IsTerminal() || s.inFlightLLM > 0 {
		return false
	}
	if completedEpoch > 0 && s.epoch != completedEpoch {
		return false
	}
	return true
}

// EndToolRequest decrements inFlightTools and refreshes tool activity timestamp.
func (e *Engine) EndToolRequest(sessionID string) {
	now := e.now()
	e.mu.Lock()
	defer e.mu.Unlock()
	if s, ok := e.sessions[sessionID]; ok {
		if s.inFlightTools > 0 {
			s.inFlightTools--
		}
		s.lastToolActivity = now
	}
}

// MarkActorRunning updates actor compute state to RUNNING if not terminal.
func (e *Engine) MarkActorRunning(sessionID string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if s, ok := e.sessions[sessionID]; ok && !s.state.IsTerminal() {
		s.actorState = protocol.ActorStateRunning
		s.replaySuspendActive = false
	}
}

// MarkKVTier records the session's current KV tier residency.
func (e *Engine) MarkKVTier(sessionID string, tier protocol.KVTier) {
	if !tier.Valid() {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if s, ok := e.sessions[sessionID]; ok && !s.state.IsTerminal() {
		s.kvTier = tier
	}
}

// ApplySessionState validates and applies an explicit lifecycle transition
// (open, idle, archive) for an existing tracked session and returns cross-plane
// actions to execute. Unknown sessions are not auto-created so unauthenticated
// /state calls cannot exhaust session capacity. Suspending is strictly skipped
// while any LLM turn or tool call is in flight.
func (e *Engine) ApplySessionState(sessionID string, req protocol.SessionStateRequest) (SessionStateTransition, error) {
	sessionID = strings.TrimSpace(sessionID)
	if sessionID == "" {
		return SessionStateTransition{}, protocol.ErrEmptySessionID
	}
	if err := req.Validate(); err != nil {
		return SessionStateTransition{}, err
	}
	now := e.now()

	e.mu.Lock()
	defer e.mu.Unlock()
	s, ok := e.sessions[sessionID]
	if !ok {
		return SessionStateTransition{
			ActorID:   strings.TrimSpace(req.ActorID),
			ActorRole: req.ActorRole,
		}, nil
	}
	if !s.state.CanTransitionTo(req.State) {
		return SessionStateTransition{}, fmt.Errorf("%w: %s -> %s", protocol.ErrIllegalTransition, s.state, req.State)
	}

	prevState := s.state
	cancelStopGraceLocked(s)
	applyDataPlaneBindingLocked(s, req.ActorID, req.ActorRole)
	s.epoch++
	s.state = req.State
	s.lastLLMActivity = now
	if req.State == protocol.SessionStateIdle || req.State == protocol.SessionStateArchive {
		if s.idleSince.IsZero() {
			s.idleSince = now
		}
	} else {
		s.idleSince = time.Time{}
		s.suspendPending = false
		s.suspendFailures = 0
		s.nextSuspendRetry = time.Time{}
	}

	tr := SessionStateTransition{
		Epoch:       s.epoch,
		ActorID:     s.actorID,
		ActorRole:   s.actorRole,
		WaitSuspend: s.suspendDone,
		WaitPrewarm: s.prewarmDone,
	}

	switch req.State {
	case protocol.SessionStateIdle, protocol.SessionStateArchive:
		if e.flags.SessionIdleSleep && s.inFlightLLM == 0 && s.inFlightTools == 0 {
			if s.actorID != "" &&
				s.actorState == protocol.ActorStateRunning &&
				s.suspendDone == nil &&
				s.prewarmDone == nil {
				done := make(chan struct{})
				s.suspendDone = done
				tr.ShouldSuspendActor = true
				tr.SuspendDone = done
			}
			tr.ShouldOffloadKV = true
			tr.OffloadTargetTier = protocol.KVTierG3
		}
	case protocol.SessionStateOpen:
		if e.flags.SessionInvokeKVPrewarm && (prevState == protocol.SessionStateIdle || prevState == protocol.SessionStateArchive) && s.kvTier != protocol.KVTierHBM {
			tr.ShouldPrefetchKV = true
		}
	case protocol.SessionStateDelete:
		s.actorState = protocol.ActorStateDeleted
		s.kvTier = protocol.KVTierEvicted
	}

	return tr, nil
}

// FindIdleCandidates scans for open sessions idle past IdleTimeout as well as
// idle sessions whose prior suspend failed and whose retry backoff has elapsed.
func (e *Engine) FindIdleCandidates(now time.Time) []IdleCandidate {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed || !e.flags.SessionIdleSleep || e.idleTimeout <= 0 {
		return nil
	}

	var candidates []IdleCandidate
	for _, s := range e.sessions {
		if s.inFlightLLM > 0 || s.inFlightTools > 0 || s.suspendDone != nil || s.prewarmDone != nil {
			continue
		}
		if s.state == protocol.SessionStateOpen {
			lastAct := s.lastLLMActivity
			if s.lastToolActivity.After(lastAct) {
				lastAct = s.lastToolActivity
			}
			if now.Sub(lastAct) < e.idleTimeout {
				continue
			}
			candidates = append(candidates, IdleCandidate{
				SessionID: s.sessionID,
				Epoch:     s.epoch,
			})
			continue
		}
		if s.state == protocol.SessionStateIdle && s.suspendPending && !now.Before(s.nextSuspendRetry) {
			candidates = append(candidates, IdleCandidate{
				SessionID: s.sessionID,
				Epoch:     s.epoch,
			})
		}
	}
	return candidates
}

// TryClaimIdleSuspend re-checks session epoch and in-flight counts immediately
// before claiming a single-flight suspend barrier for an idle candidate (or a
// backoff retry on an already-idle session).
func (e *Engine) TryClaimIdleSuspend(sessionID string, expectedEpoch uint64, now time.Time) IdleClaim {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.closed || !e.flags.SessionIdleSleep {
		return IdleClaim{}
	}
	s, ok := e.sessions[sessionID]
	if !ok || s.epoch != expectedEpoch {
		return IdleClaim{}
	}
	if s.inFlightLLM > 0 || s.inFlightTools > 0 || s.suspendDone != nil || s.prewarmDone != nil {
		return IdleClaim{}
	}

	isFirstIdle := s.state == protocol.SessionStateOpen
	isRetry := s.state == protocol.SessionStateIdle && s.suspendPending && !now.Before(s.nextSuspendRetry)
	if !isFirstIdle && !isRetry {
		return IdleClaim{}
	}

	cancelStopGraceLocked(s)
	s.epoch++
	if isFirstIdle {
		s.state = protocol.SessionStateIdle
		s.idleSince = now
	}
	s.suspendPending = false

	claim := IdleClaim{
		Claimed:         true,
		SessionID:       s.sessionID,
		ActorID:         s.actorID,
		ActorRole:       s.actorRole,
		Epoch:           s.epoch,
		ShouldOffloadKV: isFirstIdle || s.kvTier != protocol.KVTierG3,
	}
	if s.actorID != "" && s.actorState == protocol.ActorStateRunning {
		done := make(chan struct{})
		s.suspendDone = done
		claim.ShouldSuspendActor = true
		claim.SuspendDone = done
	}
	return claim
}

// CompleteIdleSuspend finalizes an idle-sweep suspend RPC.
//   - SuspendSucceeded / SuspendActorGone (404/410): marks actor suspended and stops retrying.
//   - SuspendTransientError: keeps session in idle (so GC still collects it after IdleRetention)
//     and schedules exponential backoff retry without reverting to open.
func (e *Engine) CompleteIdleSuspend(sessionID, actorID string, idleEpoch uint64, done chan struct{}, outcome SuspendOutcome) {
	now := e.now()
	e.mu.Lock()
	if s, ok := e.sessions[sessionID]; ok {
		switch outcome {
		case SuspendSucceeded, SuspendActorGone:
			if !s.state.IsTerminal() && s.actorID == actorID {
				s.actorState = protocol.ActorStateSuspended
			}
			s.suspendPending = false
			s.suspendFailures = 0
			s.nextSuspendRetry = time.Time{}
		default:
			if s.epoch == idleEpoch && s.state == protocol.SessionStateIdle {
				s.suspendPending = true
				s.suspendFailures++
				backoff := idleSuspendBackoff(s.suspendFailures)
				s.nextSuspendRetry = now.Add(backoff)
			}
		}
		if s.suspendDone == done {
			s.suspendDone = nil
		}
	}
	e.mu.Unlock()
	if done != nil {
		close(done)
	}
}

func idleSuspendBackoff(failures int) time.Duration {
	if failures <= 1 {
		return 30 * time.Second
	}
	shift := failures - 1
	if shift > 6 {
		shift = 6
	}
	d := 30 * time.Second << shift
	if d > 10*time.Minute {
		return 10 * time.Minute
	}
	return d
}

// GCExpiredSessions removes inactive sessions with zero in-flight work and zero
// active barriers regardless of SessionLifecycleState, suspend outcome, or O5
// flag so the session table never leaks permanently:
//  1. Any SessionStateDelete tombstone whose barriers have finished.
//  2. Non-admin-bound idle/archive sessions past IdleRetention since idleSince
//     (even if suspend failed).
//  3. Non-admin-bound sessions in any state (including open when O5 is disabled)
//     past IdleTimeout + IdleRetention since last LLM or tool activity.
//
// Authoritative admin-bound sessions (BindSession) are preserved across
// inactivity so an in-actor-agent binding is never silently downgraded to
// tool-executor; remove them via explicit admin DeleteSession.
func (e *Engine) GCExpiredSessions(now time.Time) int {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.idleRetention <= 0 {
		return 0
	}
	maxInactive := e.idleTimeout + e.idleRetention
	removed := 0
	for id, s := range e.sessions {
		if s.inFlightLLM > 0 || s.inFlightTools > 0 || s.suspendDone != nil || s.prewarmDone != nil {
			continue
		}
		if s.state == protocol.SessionStateDelete {
			cancelStopGraceLocked(s)
			delete(e.sessions, id)
			removed++
			continue
		}
		if s.adminBound {
			continue
		}
		if s.state == protocol.SessionStateIdle || s.state == protocol.SessionStateArchive {
			refTime := s.idleSince
			if refTime.IsZero() {
				refTime = latestActivity(s)
			}
			if now.Sub(refTime) >= e.idleRetention {
				cancelStopGraceLocked(s)
				delete(e.sessions, id)
				removed++
				continue
			}
		}
		if maxInactive > 0 && now.Sub(latestActivity(s)) >= maxInactive {
			cancelStopGraceLocked(s)
			delete(e.sessions, id)
			removed++
		}
	}
	return removed
}

func latestActivity(s *sessionRecord) time.Time {
	if s.lastToolActivity.After(s.lastLLMActivity) {
		return s.lastToolActivity
	}
	return s.lastLLMActivity
}

// IsStillIdle reports whether sessionID remains at expectedEpoch in idle state.
func (e *Engine) IsStillIdle(sessionID string, expectedEpoch uint64) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	s, ok := e.sessions[sessionID]
	return ok && s.epoch == expectedEpoch && s.state == protocol.SessionStateIdle
}

// DeleteSession transitions sessionID to delete, cancels timers, bumps epoch,
// and returns active barriers to drain before calling FinalizeDeleteSession.
func (e *Engine) DeleteSession(sessionID string) (DeleteAction, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	s, ok := e.sessions[sessionID]
	if !ok {
		return DeleteAction{}, false
	}
	cancelStopGraceLocked(s)
	s.epoch++
	s.state = protocol.SessionStateDelete
	s.actorState = protocol.ActorStateDeleted
	s.kvTier = protocol.KVTierEvicted
	return DeleteAction{
		SessionID:   s.sessionID,
		ActorID:     s.actorID,
		ActorRole:   s.actorRole,
		WaitSuspend: s.suspendDone,
		WaitPrewarm: s.prewarmDone,
	}, true
}

// FinalizeDeleteSession removes a deleted session record from the in-memory
// map after its suspend/prewarm barriers have drained.
func (e *Engine) FinalizeDeleteSession(sessionID string) {
	e.mu.Lock()
	if s, ok := e.sessions[sessionID]; ok && s.state == protocol.SessionStateDelete {
		cancelStopGraceLocked(s)
		delete(e.sessions, sessionID)
	}
	e.mu.Unlock()
}

func snapshotLocked(s *sessionRecord) SessionSnapshot {
	return SessionSnapshot{
		SessionID:        s.sessionID,
		ActorID:          s.actorID,
		ActorRole:        s.actorRole,
		AdminBound:       s.adminBound,
		State:            s.state,
		ActorState:       s.actorState,
		KVTier:           s.kvTier,
		InFlightLLM:      s.inFlightLLM,
		InFlightTools:    s.inFlightTools,
		Epoch:            s.epoch,
		LastLLMActivity:  s.lastLLMActivity,
		LastToolActivity: s.lastToolActivity,
	}
}
