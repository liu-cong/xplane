// Package cpo implements CrossPlaneOrchestrator (xplane), coordinating
// asynchronous LLM inference and asynchronous tool execution with strict
// data-plane vs. admin-plane separation, faithful Sync-to-Async payload and
// buffered SSE bridging, authenticated anti-SSRF callbacks, fail-open circuit
// breakers, bounded sessions/metrics, and graceful shutdown draining.
package cpo

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/liu-cong/xplane/pkg/policy"
	"github.com/liu-cong/xplane/pkg/protocol"
)

const (
	defaultHTTPTimeout         = 30 * time.Second
	defaultControlTimeout      = 2 * time.Second
	defaultSyncTimeout         = 5 * time.Minute
	defaultStopGraceWindow     = 2 * time.Second
	defaultIdleTimeout         = 10 * time.Minute
	defaultIdleRetention       = 1 * time.Hour
	defaultCallbackTTL         = 1 * time.Hour
	defaultReconcileInterval   = 5 * time.Second
	defaultHopRingCapacity     = 1024
	defaultBreakerThreshold    = 3
	defaultBreakerCooldown     = 15 * time.Second
	defaultPeakWindow          = 1 * time.Minute
	defaultMaxRequestBodyBytes = 4 << 20
	completedSyncCacheCap      = 4096
	maxIdleSweepWorkers        = 8
)

// Config configures a CrossPlaneOrchestrator instance.
type Config struct {
	InferGatewayURL   string
	ToolExecutorURL   string
	SelfBaseURL       string
	CallbackSecret    string
	CallbackPolicy    *protocol.CallbackPolicy
	ActorDomain       string
	MaxBodyBytes      int64
	Flags             policy.OptimizationFlags
	Allowlist         *protocol.AtespaceAllowlist
	MaxSessions       int
	StopGraceWindow   time.Duration
	IdleTimeout       time.Duration
	IdleRetention     time.Duration
	CallbackTTL       time.Duration
	ReconcileInterval time.Duration
	ControlTimeout    time.Duration
	SyncTimeout       time.Duration
	HopRingCapacity   int
	BreakerThreshold  int
	BreakerCooldown   time.Duration
	TimeScale         float64
	HTTPClient        *http.Client
	ControlClient     *http.Client
	CallbackClient    *http.Client
	Now               func() time.Time
}

// Metrics reports operational counters, optimization triggers, circuit breaker
// health, and bounded-ring-buffer hop latency percentiles.
type Metrics struct {
	InferRequestsProxied     int64                         `json:"infer_requests_proxied"`
	SyncRequestsBridged      int64                         `json:"sync_requests_bridged"`
	SyncRequestsStreamed     int64                         `json:"sync_requests_streamed"`
	ToolRequestsProxied      int64                         `json:"tool_requests_proxied"`
	SessionStateCallsProxied int64                         `json:"session_state_calls_proxied"`
	ActorSuspendsTriggered   int64                         `json:"actor_suspends_triggered"`
	StopGraceSuspends        int64                         `json:"stop_grace_suspends"`
	ActorPrewarmsTriggered   int64                         `json:"actor_prewarms_triggered"`
	StatelessPrewarmsSkipped int64                         `json:"stateless_prewarms_skipped"`
	RoleSuspendsSkipped      int64                         `json:"role_suspends_skipped"`
	KVOffloadsTriggered      int64                         `json:"kv_offloads_triggered"`
	KVPrefetchesTriggered    int64                         `json:"kv_prefetches_triggered"`
	KVWatchdogReOffloads     int64                         `json:"kv_watchdog_reoffloads"`
	IdleTransitions          int64                         `json:"idle_transitions"`
	SessionsGarbageCollected int64                         `json:"sessions_garbage_collected"`
	SessionsUntrackedCap     int64                         `json:"sessions_untracked_cap"`
	CallbacksEvicted         int64                         `json:"callbacks_evicted"`
	ControlErrorsFailOpen    int64                         `json:"control_errors_fail_open"`
	SessionsTracked          int                           `json:"sessions_tracked"`
	AvgProxyHopMs            float64                       `json:"avg_proxy_hop_ms"`
	P50ProxyHopMs            float64                       `json:"p50_proxy_hop_ms"`
	P95ProxyHopMs            float64                       `json:"p95_proxy_hop_ms"`
	HopSamplesRetained       int                           `json:"hop_samples_retained"`
	HopSamplesTotal          int64                         `json:"hop_samples_total"`
	HopRingCapacity          int                           `json:"hop_ring_capacity"`
	InferBreaker             policy.CircuitBreakerSnapshot `json:"infer_breaker"`
	ToolBreaker              policy.CircuitBreakerSnapshot `json:"tool_breaker"`
}

type syncRoute struct {
	ch        chan protocol.AsyncResult
	token     string
	sessionID string
	createdAt time.Time
}

type inferRoute struct {
	token         string
	origURL       string
	sessionID     string
	turnIndex     int
	frame1RouteID string
	createdAt     time.Time
	refReleased   bool
}

type frame1Route struct {
	token     string
	origURL   string
	sessionID string
	createdAt time.Time
}

type toolRoute struct {
	token       string
	origURL     string
	sessionID   string
	turnIndex   int
	createdAt   time.Time
	refReleased bool
	completed   bool
	kvOffloaded bool
	timerCancel context.CancelFunc
}

type controlStatusError struct {
	statusCode int
	targetURL  string
}

func (e *controlStatusError) Error() string {
	return fmt.Sprintf("control plane %s returned status %d", e.targetURL, e.statusCode)
}

func isActorGoneError(err error) bool {
	var se *controlStatusError
	if errors.As(err, &se) {
		return se.statusCode == http.StatusNotFound || se.statusCode == http.StatusGone
	}
	return false
}

// latencyRing is a fixed-capacity ring buffer preventing unbounded memory
// growth for reverse-proxy hop latency metrics.
type latencyRing struct {
	samples []float64
	next    int
	count   int
	total   int64
}

func newLatencyRing(capacity int) *latencyRing {
	if capacity <= 0 {
		capacity = defaultHopRingCapacity
	}
	return &latencyRing{samples: make([]float64, capacity)}
}

func (r *latencyRing) Add(ms float64) {
	if ms < 0 || math.IsNaN(ms) || math.IsInf(ms, 0) {
		ms = 0
	}
	r.samples[r.next] = ms
	r.next = (r.next + 1) % len(r.samples)
	if r.count < len(r.samples) {
		r.count++
	}
	r.total++
}

func (r *latencyRing) Summary() (avg, p50, p95 float64, retained int, total int64, capacity int) {
	capacity = len(r.samples)
	retained = r.count
	total = r.total
	if r.count == 0 {
		return 0, 0, 0, 0, total, capacity
	}
	buf := make([]float64, r.count)
	copy(buf, r.samples[:r.count])
	var sum float64
	for _, v := range buf {
		sum += v
	}
	sort.Float64s(buf)
	avg = round2(sum / float64(len(buf)))
	p50 = round2(percentileSorted(buf, 0.50))
	p95 = round2(percentileSorted(buf, 0.95))
	return avg, p50, p95, retained, total, capacity
}

type peakTracker struct {
	last    int
	peak    int
	peakAt  time.Time
	window  time.Duration
	sampled bool
}

func (p *peakTracker) observe(depth int, now time.Time) {
	p.last = depth
	p.sampled = true
	if p.peakAt.IsZero() || now.Sub(p.peakAt) >= p.window || depth >= p.peak {
		p.peak = depth
		p.peakAt = now
	}
}

func (p *peakTracker) current(now time.Time) (last, peak int) {
	if !p.sampled {
		return 0, 0
	}
	if !p.peakAt.IsZero() && now.Sub(p.peakAt) >= p.window {
		p.peak = p.last
		p.peakAt = now
	}
	return p.last, p.peak
}

// CrossPlaneOrchestrator is the core xplane service exposing separated data
// and admin HTTP handlers.
type CrossPlaneOrchestrator struct {
	inferURL          string
	toolURL           string
	callbackSecret    string
	callbackPolicy    *protocol.CallbackPolicy
	actorDomain       string
	maxBodyBytes      int64
	allowlist         *protocol.AtespaceAllowlist
	engine            *policy.Engine
	inferBreaker      *policy.CircuitBreaker
	toolBreaker       *policy.CircuitBreaker
	callbackTTL       time.Duration
	reconcileInterval time.Duration
	controlTimeout    time.Duration
	syncTimeout       time.Duration
	timeScale         float64
	httpClient        *http.Client
	controlClient     *http.Client
	callbackClient    *http.Client
	now               func() time.Time
	startedAt         time.Time

	ctx      context.Context
	cancel   context.CancelFunc
	bgWG     sync.WaitGroup
	draining atomic.Bool
	closed   atomic.Bool

	selfURLMu sync.RWMutex
	selfURL   string

	routeMu          sync.Mutex
	inferRoutes      map[string]*inferRoute
	frame1Routes     map[string]*frame1Route
	toolRoutes       map[string]*toolRoute
	standaloneTimers map[string]context.CancelFunc
	hopRing          *latencyRing

	syncMu            sync.Mutex
	syncWaiters       map[string]*syncRoute
	syncDrained       chan struct{}
	completedSyncSet  map[string]struct{}
	completedSyncRing []string
	completedSyncPos  int

	sigMu     sync.Mutex
	inferPeak peakTracker
	toolPeak  peakTracker

	inferProxied             atomic.Int64
	syncBridged              atomic.Int64
	syncStreamed             atomic.Int64
	toolProxied              atomic.Int64
	sessionStateProxied      atomic.Int64
	actorSuspendsTriggered   atomic.Int64
	stopGraceSuspends        atomic.Int64
	actorPrewarmsTriggered   atomic.Int64
	statelessPrewarmsSkipped atomic.Int64
	roleSuspendsSkipped      atomic.Int64
	kvOffloadsTriggered      atomic.Int64
	kvPrefetchesTriggered    atomic.Int64
	kvWatchdogReOffloads     atomic.Int64
	idleTransitions          atomic.Int64
	sessionsGC               atomic.Int64
	sessionsUntrackedCap     atomic.Int64
	callbacksEvicted         atomic.Int64
	controlErrorsFailOpen    atomic.Int64

	dataHandler  http.Handler
	adminHandler http.Handler
}

// New validates cfg, initializes CrossPlaneOrchestrator, and starts the
// background idle/TTL/GC reconciler. Call BeginDrain + WaitSyncWaiters + Close
// for graceful shutdown.
func New(cfg Config) (*CrossPlaneOrchestrator, error) {
	inferURL := strings.TrimRight(strings.TrimSpace(cfg.InferGatewayURL), "/")
	toolURL := strings.TrimRight(strings.TrimSpace(cfg.ToolExecutorURL), "/")
	if err := protocol.ValidateHTTPURL(inferURL); err != nil {
		return nil, fmt.Errorf("%w: infer_gateway_url: %v", protocol.ErrInvalidConfig, err)
	}
	if err := protocol.ValidateHTTPURL(toolURL); err != nil {
		return nil, fmt.Errorf("%w: tool_executor_url: %v", protocol.ErrInvalidConfig, err)
	}
	if cfg.TimeScale < 0 {
		return nil, fmt.Errorf("%w: time_scale must be non-negative", protocol.ErrInvalidConfig)
	}
	if cfg.TimeScale == 0 {
		cfg.TimeScale = 1.0
	}
	if cfg.StopGraceWindow < 0 {
		return nil, fmt.Errorf("%w: stop_grace_window must be non-negative", protocol.ErrInvalidConfig)
	}
	if cfg.StopGraceWindow == 0 {
		cfg.StopGraceWindow = defaultStopGraceWindow
	}
	if cfg.IdleTimeout < 0 {
		return nil, fmt.Errorf("%w: idle_timeout must be non-negative", protocol.ErrInvalidConfig)
	}
	if cfg.IdleTimeout == 0 {
		cfg.IdleTimeout = defaultIdleTimeout
	}
	if cfg.IdleRetention < 0 {
		return nil, fmt.Errorf("%w: idle_retention must be non-negative", protocol.ErrInvalidConfig)
	}
	if cfg.IdleRetention == 0 {
		cfg.IdleRetention = defaultIdleRetention
	}
	if cfg.CallbackTTL < 0 {
		return nil, fmt.Errorf("%w: callback_ttl must be non-negative", protocol.ErrInvalidConfig)
	}
	if cfg.CallbackTTL == 0 {
		cfg.CallbackTTL = defaultCallbackTTL
	}
	if cfg.ReconcileInterval < 0 {
		return nil, fmt.Errorf("%w: reconcile_interval must be non-negative", protocol.ErrInvalidConfig)
	}
	if cfg.ReconcileInterval == 0 {
		cfg.ReconcileInterval = defaultReconcileInterval
	}
	if cfg.ControlTimeout <= 0 {
		cfg.ControlTimeout = defaultControlTimeout
	}
	if cfg.SyncTimeout <= 0 {
		cfg.SyncTimeout = defaultSyncTimeout
	}
	if cfg.HopRingCapacity <= 0 {
		cfg.HopRingCapacity = defaultHopRingCapacity
	}
	if cfg.BreakerThreshold <= 0 {
		cfg.BreakerThreshold = defaultBreakerThreshold
	}
	if cfg.BreakerCooldown <= 0 {
		cfg.BreakerCooldown = defaultBreakerCooldown
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	cbPolicy := cfg.CallbackPolicy
	if cbPolicy == nil {
		var err error
		cbPolicy, err = protocol.NewCallbackPolicy(nil, false)
		if err != nil {
			return nil, err
		}
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{
			Timeout: defaultHTTPTimeout,
			Transport: &http.Transport{
				MaxIdleConns:        128,
				MaxIdleConnsPerHost: 128,
				IdleConnTimeout:     90 * time.Second,
			},
		}
	}
	controlClient := cfg.ControlClient
	if controlClient == nil {
		controlClient = &http.Client{
			Timeout: cfg.ControlTimeout,
			Transport: &http.Transport{
				MaxIdleConns:        64,
				MaxIdleConnsPerHost: 64,
				IdleConnTimeout:     60 * time.Second,
			},
		}
	}
	callbackClient := cfg.CallbackClient
	if callbackClient == nil {
		callbackClient = cbPolicy.NewHTTPClient(10 * time.Second)
	}

	eng := policy.NewEngine(policy.EngineConfig{
		Flags:           cfg.Flags,
		StopGraceWindow: cfg.StopGraceWindow,
		IdleTimeout:     cfg.IdleTimeout,
		IdleRetention:   cfg.IdleRetention,
		MaxSessions:     cfg.MaxSessions,
		Now:             nowFn,
	})
	inferBreaker := policy.NewCircuitBreaker(policy.CircuitBreakerConfig{
		FailureThreshold: cfg.BreakerThreshold,
		Cooldown:         cfg.BreakerCooldown,
		Now:              nowFn,
	})
	toolBreaker := policy.NewCircuitBreaker(policy.CircuitBreakerConfig{
		FailureThreshold: cfg.BreakerThreshold,
		Cooldown:         cfg.BreakerCooldown,
		Now:              nowFn,
	})

	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaultMaxRequestBodyBytes
	}

	ctx, cancel := context.WithCancel(context.Background())
	o := &CrossPlaneOrchestrator{
		inferURL:          inferURL,
		toolURL:           toolURL,
		selfURL:           strings.TrimRight(strings.TrimSpace(cfg.SelfBaseURL), "/"),
		callbackSecret:    strings.TrimSpace(cfg.CallbackSecret),
		callbackPolicy:    cbPolicy,
		actorDomain:       strings.TrimPrefix(strings.ToLower(strings.TrimSpace(cfg.ActorDomain)), "."),
		maxBodyBytes:      cfg.MaxBodyBytes,
		allowlist:         cfg.Allowlist,
		engine:            eng,
		inferBreaker:      inferBreaker,
		toolBreaker:       toolBreaker,
		callbackTTL:       cfg.CallbackTTL,
		reconcileInterval: cfg.ReconcileInterval,
		controlTimeout:    cfg.ControlTimeout,
		syncTimeout:       cfg.SyncTimeout,
		timeScale:         cfg.TimeScale,
		httpClient:        httpClient,
		controlClient:     controlClient,
		callbackClient:    callbackClient,
		now:               nowFn,
		startedAt:         nowFn(),
		ctx:               ctx,
		cancel:            cancel,
		inferRoutes:       make(map[string]*inferRoute),
		frame1Routes:      make(map[string]*frame1Route),
		toolRoutes:        make(map[string]*toolRoute),
		standaloneTimers:  make(map[string]context.CancelFunc),
		hopRing:           newLatencyRing(cfg.HopRingCapacity),
		syncWaiters:       make(map[string]*syncRoute),
		completedSyncSet:  make(map[string]struct{}, completedSyncCacheCap),
		completedSyncRing: make([]string, completedSyncCacheCap),
		inferPeak:         peakTracker{window: defaultPeakWindow},
		toolPeak:          peakTracker{window: defaultPeakWindow},
	}

	o.dataHandler = http.HandlerFunc(o.serveData)
	o.adminHandler = http.HandlerFunc(o.serveAdmin)

	o.bgWG.Add(1)
	go o.runReconciler()

	return o, nil
}

// SetSelfBaseURL sets the externally reachable callback base URL for this
// orchestrator (for example after binding an ephemeral listener in tests).
func (o *CrossPlaneOrchestrator) SetSelfBaseURL(baseURL string) {
	o.selfURLMu.Lock()
	o.selfURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	o.selfURLMu.Unlock()
}

func (o *CrossPlaneOrchestrator) getSelfBaseURL() string {
	o.selfURLMu.RLock()
	defer o.selfURLMu.RUnlock()
	return o.selfURL
}

// DataHandler returns the pure data-plane HTTP handler served on --addr.
func (o *CrossPlaneOrchestrator) DataHandler() http.Handler {
	return o.dataHandler
}

// AdminHandler returns the isolated admin and observability HTTP handler served
// on --admin-addr.
func (o *CrossPlaneOrchestrator) AdminHandler() http.Handler {
	return o.adminHandler
}

// BeginDrain transitions xplane into draining mode: /readyz immediately returns
// 503 and new client intake routes return 503, while callback endpoints stay
// open so in-flight bridged requests can complete gracefully.
func (o *CrossPlaneOrchestrator) BeginDrain() {
	o.draining.Store(true)
}

// WaitSyncWaiters blocks until all in-flight synchronous bridged requests have
// finished or ctx expires.
func (o *CrossPlaneOrchestrator) WaitSyncWaiters(ctx context.Context) error {
	for {
		o.syncMu.Lock()
		if len(o.syncWaiters) == 0 {
			o.syncMu.Unlock()
			return nil
		}
		if o.syncDrained == nil {
			o.syncDrained = make(chan struct{})
		}
		ch := o.syncDrained
		o.syncMu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Close cancels background reconcilers and timers, closes the policy engine,
// and waits for all background goroutines to drain.
func (o *CrossPlaneOrchestrator) Close() {
	o.draining.Store(true)
	if !o.closed.CompareAndSwap(false, true) {
		return
	}
	o.cancel()
	o.engine.Close()

	o.routeMu.Lock()
	for _, rt := range o.toolRoutes {
		if rt.timerCancel != nil {
			rt.timerCancel()
			rt.timerCancel = nil
		}
	}
	for id, fn := range o.standaloneTimers {
		fn()
		delete(o.standaloneTimers, id)
	}
	o.routeMu.Unlock()

	o.bgWG.Wait()
}

// Metrics returns a point-in-time snapshot of orchestrator metrics.
func (o *CrossPlaneOrchestrator) Metrics() Metrics {
	o.routeMu.Lock()
	avg, p50, p95, retained, total, capRing := o.hopRing.Summary()
	o.routeMu.Unlock()

	return Metrics{
		InferRequestsProxied:     o.inferProxied.Load(),
		SyncRequestsBridged:      o.syncBridged.Load(),
		SyncRequestsStreamed:     o.syncStreamed.Load(),
		ToolRequestsProxied:      o.toolProxied.Load(),
		SessionStateCallsProxied: o.sessionStateProxied.Load(),
		ActorSuspendsTriggered:   o.actorSuspendsTriggered.Load(),
		StopGraceSuspends:        o.stopGraceSuspends.Load(),
		ActorPrewarmsTriggered:   o.actorPrewarmsTriggered.Load(),
		StatelessPrewarmsSkipped: o.statelessPrewarmsSkipped.Load(),
		RoleSuspendsSkipped:      o.roleSuspendsSkipped.Load(),
		KVOffloadsTriggered:      o.kvOffloadsTriggered.Load(),
		KVPrefetchesTriggered:    o.kvPrefetchesTriggered.Load(),
		KVWatchdogReOffloads:     o.kvWatchdogReOffloads.Load(),
		IdleTransitions:          o.idleTransitions.Load(),
		SessionsGarbageCollected: o.sessionsGC.Load(),
		SessionsUntrackedCap:     o.sessionsUntrackedCap.Load(),
		CallbacksEvicted:         o.callbacksEvicted.Load(),
		ControlErrorsFailOpen:    o.controlErrorsFailOpen.Load(),
		SessionsTracked:          o.engine.SessionCount(),
		AvgProxyHopMs:            avg,
		P50ProxyHopMs:            p50,
		P95ProxyHopMs:            p95,
		HopSamplesRetained:       retained,
		HopSamplesTotal:          total,
		HopRingCapacity:          capRing,
		InferBreaker:             o.inferBreaker.Snapshot(),
		ToolBreaker:              o.toolBreaker.Snapshot(),
	}
}

// PendingCallbackCounts returns current sizes of the infer, Frame-1, and tool
// callback tracking maps.
func (o *CrossPlaneOrchestrator) PendingCallbackCounts() (inferCount, frame1Count, toolCount int) {
	o.routeMu.Lock()
	defer o.routeMu.Unlock()
	return len(o.inferRoutes), len(o.frame1Routes), len(o.toolRoutes)
}

// ReconcileNow runs one immediate cycle of stale callback TTL eviction,
// concurrent idle session sweeping, and idle/archived session GC.
func (o *CrossPlaneOrchestrator) ReconcileNow(ctx context.Context) {
	now := o.now()
	o.evictStaleCallbacks(now)
	o.sweepIdleSessions(ctx, now)
	if removed := o.engine.GCExpiredSessions(now); removed > 0 {
		o.sessionsGC.Add(int64(removed))
	}
}

func (o *CrossPlaneOrchestrator) runReconciler() {
	defer o.bgWG.Done()
	ticker := time.NewTicker(o.reconcileInterval)
	defer ticker.Stop()

	for {
		select {
		case <-o.ctx.Done():
			return
		case <-ticker.C:
			o.ReconcileNow(o.ctx)
		}
	}
}

func (o *CrossPlaneOrchestrator) evictStaleCallbacks(now time.Time) {
	var expiredToolSessions []string
	var expiredInferSessions []string

	o.routeMu.Lock()
	for id, rt := range o.frame1Routes {
		if now.Sub(rt.createdAt) >= o.callbackTTL {
			delete(o.frame1Routes, id)
			o.callbacksEvicted.Add(1)
		}
	}
	for id, rt := range o.inferRoutes {
		if now.Sub(rt.createdAt) >= o.callbackTTL {
			delete(o.inferRoutes, id)
			if rt.frame1RouteID != "" {
				delete(o.frame1Routes, rt.frame1RouteID)
			}
			if !rt.refReleased && rt.sessionID != "" {
				rt.refReleased = true
				expiredInferSessions = append(expiredInferSessions, rt.sessionID)
			}
			o.callbacksEvicted.Add(1)
		}
	}
	for id, rt := range o.toolRoutes {
		if now.Sub(rt.createdAt) >= o.callbackTTL {
			rt.completed = true
			if rt.timerCancel != nil {
				rt.timerCancel()
				rt.timerCancel = nil
			}
			delete(o.toolRoutes, id)
			if !rt.refReleased && rt.sessionID != "" {
				rt.refReleased = true
				expiredToolSessions = append(expiredToolSessions, rt.sessionID)
			}
			o.callbacksEvicted.Add(1)
		}
	}
	o.routeMu.Unlock()

	for _, sid := range expiredInferSessions {
		o.engine.EndLLMRequest(sid, "", nil)
	}
	for _, sid := range expiredToolSessions {
		o.engine.EndToolRequest(sid)
	}
}

func (o *CrossPlaneOrchestrator) sweepIdleSessions(ctx context.Context, now time.Time) {
	candidates := o.engine.FindIdleCandidates(now)
	if len(candidates) == 0 {
		return
	}

	workers := maxIdleSweepWorkers
	if len(candidates) < workers {
		workers = len(candidates)
	}

	candCh := make(chan policy.IdleCandidate, len(candidates))
	for _, c := range candidates {
		candCh <- c
	}
	close(candCh)

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for cand := range candCh {
				if ctx.Err() != nil {
					return
				}
				claim := o.engine.TryClaimIdleSuspend(cand.SessionID, cand.Epoch, now)
				if !claim.Claimed {
					continue
				}
				o.idleTransitions.Add(1)

				if claim.ShouldSuspendActor {
					payload, _ := json.Marshal(protocol.ActorActionRequest{
						SessionID: claim.SessionID,
						Reason:    "idle_reconciler",
					})
					target := o.toolURL + "/v1/actors/" + url.PathEscape(claim.ActorID) + "/suspend"
					err := o.postControlJSON(ctx, o.toolBreaker, target, payload)
					outcome := policy.SuspendTransientError
					if err == nil {
						outcome = policy.SuspendSucceeded
					} else if isActorGoneError(err) {
						outcome = policy.SuspendActorGone
					}
					o.engine.CompleteIdleSuspend(claim.SessionID, claim.ActorID, claim.Epoch, claim.SuspendDone, outcome)
					if outcome == policy.SuspendSucceeded {
						o.actorSuspendsTriggered.Add(1)
					}
				}

				if claim.ShouldOffloadKV && o.engine.IsStillIdle(claim.SessionID, claim.Epoch) {
					hint := protocol.KVHint{
						SessionID:  claim.SessionID,
						Action:     protocol.KVHintMove,
						TargetTier: protocol.KVTierG3,
						Reason:     "idle_reconciler",
						Timestamp:  o.now(),
					}
					if err := o.postKVHint(ctx, claim.SessionID, "offload", hint); err == nil {
						o.kvOffloadsTriggered.Add(1)
						o.engine.MarkKVTier(claim.SessionID, protocol.KVTierG3)
					}
				}
			}
		}()
	}
	wg.Wait()
}

// serveData dispatches data-plane traffic served on --addr.
// Unvalidated /v1/actors/* and /v1/kv/* passthrough routes are intentionally
// absent to enforce zero-trust boundary isolation.
func (o *CrossPlaneOrchestrator) serveData(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimSuffix(r.URL.Path, "/")
	switch {
	case path == "/v1/inference/background" && r.Method == http.MethodPost:
		o.handleInferProxy(w, r)
	case path == "/v1/chat/completions" && r.Method == http.MethodPost:
		o.handleSyncInfer(w, r, "chat.completion")
	case path == "/v1/responses" && r.Method == http.MethodPost:
		o.handleSyncInfer(w, r, "response")
	case strings.HasPrefix(path, "/internal/sync-complete/") && r.Method == http.MethodPost:
		reqID := strings.TrimPrefix(path, "/internal/sync-complete/")
		o.handleSyncComplete(w, r, reqID)
	case path == "/v1/callbacks/pubsub-push" && r.Method == http.MethodPost:
		o.handlePubSubPush(w, r)
	case path == "/v1/tools/execute" && r.Method == http.MethodPost:
		o.handleToolProxy(w, r)
	case path == "/v1/callbacks/infer" && r.Method == http.MethodPost:
		o.handleInferCallback(w, r)
	case path == "/v1/callbacks/frame1" && r.Method == http.MethodPost:
		o.handleFrame1Callback(w, r)
	case path == "/v1/callbacks/tool" && r.Method == http.MethodPost:
		o.handleToolCallback(w, r)
	case strings.HasPrefix(path, "/v1/sessions/") && strings.HasSuffix(path, "/state") && r.Method == http.MethodPost:
		sid := strings.TrimSpace(strings.TrimSuffix(strings.TrimPrefix(path, "/v1/sessions/"), "/state"))
		if sid == "" || strings.Contains(sid, "/") {
			writeJSONError(w, http.StatusBadRequest, protocol.ErrEmptySessionID.Error())
			return
		}
		o.handleSessionStateProxy(w, r, sid)
	default:
		http.NotFound(w, r)
	}
}

// serveAdmin dispatches isolated admin and observability traffic served on --admin-addr.
func (o *CrossPlaneOrchestrator) serveAdmin(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimSuffix(r.URL.Path, "/")
	switch {
	case path == "/healthz" && r.Method == http.MethodGet:
		o.handleHealthz(w)
	case path == "/readyz" && r.Method == http.MethodGet:
		o.handleReadyz(w)
	case path == "/v1alpha/metrics" && r.Method == http.MethodGet:
		writeJSON(w, http.StatusOK, o.Metrics())
	case path == "/v1alpha/signals" && r.Method == http.MethodGet:
		o.handleMergedSignals(w, r)
	case strings.HasPrefix(path, "/v1alpha/sessions/"):
		o.handleAdminSession(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (o *CrossPlaneOrchestrator) handleHealthz(w http.ResponseWriter) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":            true,
		"draining":      o.draining.Load(),
		"uptime_s":      round2(o.now().Sub(o.startedAt).Seconds()),
		"infer_breaker": o.inferBreaker.State(),
		"tool_breaker":  o.toolBreaker.State(),
	})
}

func (o *CrossPlaneOrchestrator) handleReadyz(w http.ResponseWriter) {
	if o.draining.Load() || o.closed.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"ready":    false,
			"draining": o.draining.Load(),
		})
		return
	}
	inferState := o.inferBreaker.State()
	toolState := o.toolBreaker.State()
	degraded := inferState == policy.CircuitOpen || toolState == policy.CircuitOpen
	writeJSON(w, http.StatusOK, map[string]any{
		"ready":         true,
		"degraded":      degraded,
		"infer_breaker": inferState,
		"tool_breaker":  toolState,
	})
}

func (o *CrossPlaneOrchestrator) validateActorBoundary(r *http.Request, sessionID, bodyActorID string) (string, int, error) {
	hdrVals := r.Header.Values(protocol.HeaderTargetActor)
	if len(hdrVals) > 0 {
		target, err := protocol.ResolveTargetActor(r)
		if err != nil {
			return "", http.StatusBadRequest, err
		}
		if err := o.allowlist.CheckTarget(target); err != nil {
			return "", http.StatusForbidden, err
		}
		return target.Ref.String(), 0, nil
	}

	actorID := strings.TrimSpace(bodyActorID)
	if actorID == "" {
		// Host subdomain fallback (<actor>.<atespace>.<actorDomain>) is strictly
		// gated behind --actor-domain and skipped for admin-bound sessions so
		// xplane's own external hostname (e.g. xplane.example.com) is never
		// mistaken for an actor target.
		if o.actorDomain != "" && !o.engine.IsAdminBound(sessionID) {
			hostOnly := strings.ToLower(strings.TrimSpace(r.Host))
			if idx := strings.LastIndex(hostOnly, ":"); idx != -1 && !strings.Contains(hostOnly, "]") {
				hostOnly = hostOnly[:idx]
			}
			hostOnly = strings.TrimSuffix(hostOnly, ".")
			if strings.HasSuffix(hostOnly, "."+o.actorDomain) {
				if hostTarget, err := protocol.ParseHostTargetActor(r.Host); err == nil {
					if err := o.allowlist.CheckTarget(hostTarget); err != nil {
						return "", http.StatusForbidden, err
					}
					return hostTarget.Ref.String(), 0, nil
				}
			}
		}
		return "", 0, nil
	}
	if strings.Contains(actorID, "/") {
		ref, err := protocol.ParseTargetActor(actorID)
		if err != nil {
			return "", http.StatusBadRequest, err
		}
		if err := o.allowlist.CheckTarget(protocol.TargetActor{Ref: ref}); err != nil {
			return "", http.StatusForbidden, err
		}
		return ref.String(), 0, nil
	}
	if o.allowlist != nil {
		return "", http.StatusBadRequest, fmt.Errorf("%w: actor_id %q must be <atespace>/<actor> when atespace allowlist is enabled", protocol.ErrInvalidTargetActor, actorID)
	}
	return actorID, 0, nil
}

func extractHeaderRole(r *http.Request, fallback protocol.ActorRole) (protocol.ActorRole, error) {
	if raw := strings.TrimSpace(r.Header.Get(protocol.HeaderActorRole)); raw != "" {
		role := protocol.ActorRole(raw)
		if !role.Valid() {
			return "", fmt.Errorf("%w: %q", protocol.ErrInvalidActorRole, raw)
		}
		return role, nil
	}
	if fallback != "" && !fallback.Valid() {
		return "", fmt.Errorf("%w: %q", protocol.ErrInvalidActorRole, fallback)
	}
	return fallback, nil
}

func extractHeaderSessionID(r *http.Request) string {
	if sid := strings.TrimSpace(r.Header.Get(protocol.HeaderSessionID)); sid != "" {
		return sid
	}
	return strings.TrimSpace(r.Header.Get(protocol.HeaderLegacySessionID))
}

func (o *CrossPlaneOrchestrator) validateClientCallbackURL(raw string) error {
	_, err := o.callbackPolicy.ValidateURL(raw)
	return err
}

func (o *CrossPlaneOrchestrator) handleInferProxy(w http.ResponseWriter, r *http.Request) {
	if o.draining.Load() {
		writeJSONError(w, http.StatusServiceUnavailable, protocol.ErrDraining.Error())
		return
	}
	hopStart := time.Now()
	rawBody, statusErr, err := o.readBoundedBody(w, r)
	if err != nil {
		writeJSONError(w, statusErr, err.Error())
		return
	}

	var req protocol.AsyncInferRequest
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("%s: %v", protocol.ErrInvalidPayload, err))
		return
	}
	if req.SessionID == "" {
		req.SessionID = extractHeaderSessionID(r)
	}
	if err := req.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := o.validateClientCallbackURL(req.CallbackURL); err != nil {
		writeJSONError(w, callbackErrorStatus(err), err.Error())
		return
	}
	if strings.TrimSpace(req.Frame1CallbackURL) != "" {
		if err := o.validateClientCallbackURL(req.Frame1CallbackURL); err != nil {
			writeJSONError(w, callbackErrorStatus(err), err.Error())
			return
		}
	}

	actorID, errStatus, err := o.validateActorBoundary(r, req.SessionID, req.ActorID)
	if err != nil {
		writeJSONError(w, errStatus, err.Error())
		return
	}
	role, err := extractHeaderRole(r, req.ActorRole)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	beginRes, err := o.engine.BeginLLMRequest(req.SessionID, actorID, role)
	if err != nil {
		writeJSONError(w, policyErrorStatus(err), err.Error())
		return
	}
	resolvedActor := beginRes.ActorID

	o.inferProxied.Add(1)
	if beginRes.Untracked {
		o.sessionsUntrackedCap.Add(1)
	} else if beginRes.ShouldKVPrewarm {
		o.triggerKVPrefetchAsync(req.SessionID, req.TurnIndex, "session_open_kv_prewarm")
	}

	// Preserve all unknown JSON fields from the client payload while rewriting
	// only callback URLs and canonical session/actor fields.
	updates := map[string]any{
		"session_id": req.SessionID,
	}
	if resolvedActor != "" {
		updates["actor_id"] = resolvedActor
	}

	var inferRouteID string
	var frame1RouteID string
	selfBase := o.getSelfBaseURL()
	if !beginRes.Untracked && selfBase != "" {
		inferRouteID = newRandomHex(16)
		inferToken := newRandomHex(16)

		var f1Token string
		if o.engine.Flags().Frame1ToolPrewarm {
			frame1RouteID = newRandomHex(16)
			f1Token = newRandomHex(16)
			updates["frame1_callback_url"] = selfBase + "/v1/callbacks/frame1?route_id=" + frame1RouteID + "&token=" + f1Token
		}

		o.routeMu.Lock()
		o.inferRoutes[inferRouteID] = &inferRoute{
			token:         inferToken,
			origURL:       req.CallbackURL,
			sessionID:     req.SessionID,
			turnIndex:     req.TurnIndex,
			frame1RouteID: frame1RouteID,
			createdAt:     o.now(),
		}
		if frame1RouteID != "" {
			o.frame1Routes[frame1RouteID] = &frame1Route{
				token:     f1Token,
				origURL:   strings.TrimSpace(req.Frame1CallbackURL),
				sessionID: req.SessionID,
				createdAt: o.now(),
			}
		}
		o.routeMu.Unlock()
		updates["callback_url"] = selfBase + "/v1/callbacks/infer?route_id=" + inferRouteID + "&token=" + inferToken
	}

	fwdBody, err := rewriteJSONObject(rawBody, updates)
	if err != nil {
		o.cleanupInferRoutes(inferRouteID, frame1RouteID)
		if !beginRes.Untracked {
			o.engine.EndLLMRequest(req.SessionID, "", nil)
		}
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}

	upstreamStart := time.Now()
	status, hdrs, respBody, err := o.postUpstream(r.Context(), o.inferURL+"/v1/inference/background", fwdBody, r.Header, req.SessionID, resolvedActor)
	upstreamDur := time.Since(upstreamStart)
	if err != nil {
		o.cleanupInferRoutes(inferRouteID, frame1RouteID)
		if !beginRes.Untracked {
			o.engine.EndLLMRequest(req.SessionID, "", nil)
		}
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return
	}

	if status == http.StatusAccepted {
		o.observeInferHeaders(hdrs)
		if !beginRes.Untracked {
			if estMs, ok := protocol.ParseNonNegativeFloat(hdrs.Get(protocol.HeaderLLMWaitEstimateMs)); ok {
				o.maybeSuspendOnLLMWait(req.SessionID, beginRes.Epoch, estMs, req.TurnIndex)
			}
			// If selfBase is empty we cannot wrap CallbackURL, so release inFlightLLM
			// immediately rather than leaking the refcount.
			if inferRouteID == "" {
				o.engine.EndLLMRequest(req.SessionID, "", nil)
			}
		}
	} else {
		o.cleanupInferRoutes(inferRouteID, frame1RouteID)
		if !beginRes.Untracked {
			o.engine.EndLLMRequest(req.SessionID, "", nil)
		}
	}

	copySafeResponseHeaders(w.Header(), hdrs)
	w.WriteHeader(status)
	_, _ = w.Write(respBody)

	o.recordHopSample(proxyOnlyDurationMs(time.Since(hopStart), upstreamDur))
}

func (o *CrossPlaneOrchestrator) handleSyncInfer(w http.ResponseWriter, r *http.Request, responseObject string) {
	if o.draining.Load() {
		writeJSONError(w, http.StatusServiceUnavailable, protocol.ErrDraining.Error())
		return
	}
	hopStart := time.Now()
	rawBody, statusErr, err := o.readBoundedBody(w, r)
	if err != nil {
		writeJSONError(w, statusErr, err.Error())
		return
	}

	var syncReq protocol.SyncInferRequest
	if err := json.Unmarshal(rawBody, &syncReq); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("%s: %v", protocol.ErrInvalidPayload, err))
		return
	}

	selfBase := o.getSelfBaseURL()
	if err := protocol.ValidateHTTPURL(selfBase); err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("%s: self_base_url required for sync-to-async bridge", protocol.ErrInvalidConfig))
		return
	}

	sessionID := resolveSyncSessionID(syncReq, extractHeaderSessionID(r))
	bodyActorID := strings.TrimSpace(syncReq.ActorID)
	if bodyActorID == "" && syncReq.Metadata != nil {
		bodyActorID = strings.TrimSpace(syncReq.Metadata["actor_id"])
	}
	actorID, errStatus, err := o.validateActorBoundary(r, sessionID, bodyActorID)
	if err != nil {
		writeJSONError(w, errStatus, err.Error())
		return
	}
	role, err := extractHeaderRole(r, syncReq.ActorRole)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Always generate a cryptographically random server-side request ID and
	// callback token so callers cannot forge or hijack another caller's waiter.
	serverReqID := "xp-" + newRandomHex(16)
	syncToken := newRandomHex(16)

	var frame1RouteID, frame1CB string
	asyncReq, err := buildAsyncFromSync(syncReq, rawBody, r.URL.Path, extractHeaderSessionID(r), actorID, role, serverReqID, syncToken, selfBase)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	beginRes, err := o.engine.BeginLLMRequest(asyncReq.SessionID, asyncReq.ActorID, role)
	if err != nil {
		writeJSONError(w, policyErrorStatus(err), err.Error())
		return
	}
	asyncReq.ActorID = beginRes.ActorID

	if !beginRes.Untracked && o.engine.Flags().Frame1ToolPrewarm {
		frame1RouteID = newRandomHex(16)
		frame1Token := newRandomHex(16)
		o.routeMu.Lock()
		o.frame1Routes[frame1RouteID] = &frame1Route{
			token:     frame1Token,
			sessionID: asyncReq.SessionID,
			createdAt: o.now(),
		}
		o.routeMu.Unlock()
		frame1CB = selfBase + "/v1/callbacks/frame1?route_id=" + frame1RouteID + "&token=" + frame1Token
		asyncReq.Frame1CallbackURL = frame1CB
	}
	defer func() {
		if frame1RouteID != "" {
			o.routeMu.Lock()
			delete(o.frame1Routes, frame1RouteID)
			o.routeMu.Unlock()
		}
	}()

	finishReason := ""
	if !beginRes.Untracked {
		defer func() {
			o.engine.EndLLMRequest(asyncReq.SessionID, finishReason, func(aID string, done chan struct{}) {
				o.executeStopGraceSuspend(asyncReq.SessionID, aID, done, asyncReq.TurnIndex)
			})
		}()
	}

	o.syncBridged.Add(1)
	if syncReq.Stream {
		o.syncStreamed.Add(1)
	}
	if beginRes.Untracked {
		o.sessionsUntrackedCap.Add(1)
	} else if beginRes.ShouldKVPrewarm {
		o.triggerKVPrefetchAsync(asyncReq.SessionID, asyncReq.TurnIndex, "sync_open_kv_prewarm")
	}

	waitCh := o.registerSyncWaiter(serverReqID, syncToken, asyncReq.SessionID)
	defer o.unregisterSyncWaiter(serverReqID)

	fwdBody, err := json.Marshal(asyncReq)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}

	upstreamStart := time.Now()
	status, hdrs, respBody, err := o.postUpstream(r.Context(), o.inferURL+"/v1/inference/background", fwdBody, r.Header, asyncReq.SessionID, asyncReq.ActorID)
	upstreamDur := time.Since(upstreamStart)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return
	}
	if status != http.StatusAccepted {
		copySafeResponseHeaders(w.Header(), hdrs)
		w.WriteHeader(status)
		_, _ = w.Write(respBody)
		return
	}

	o.observeInferHeaders(hdrs)
	waitEstHeader := hdrs.Get(protocol.HeaderLLMWaitEstimateMs)
	if !beginRes.Untracked {
		if estMs, ok := protocol.ParseNonNegativeFloat(waitEstHeader); ok {
			o.maybeSuspendOnLLMWait(asyncReq.SessionID, beginRes.Epoch, estMs, asyncReq.TurnIndex)
		}
	}

	o.recordHopSample(proxyOnlyDurationMs(time.Since(hopStart), upstreamDur))

	// Wait bounded by syncTimeout, client cancellation, or orchestrator shutdown.
	syncTimer := time.NewTimer(o.syncTimeout)
	defer syncTimer.Stop()

	var res protocol.AsyncResult
	select {
	case res = <-waitCh:
	case <-syncTimer.C:
		writeJSONError(w, http.StatusGatewayTimeout, protocol.ErrSyncTimeout.Error())
		return
	case <-r.Context().Done():
		writeJSONError(w, http.StatusGatewayTimeout, r.Context().Err().Error())
		return
	case <-o.ctx.Done():
		writeJSONError(w, http.StatusServiceUnavailable, protocol.ErrServiceClosed.Error())
		return
	}

	finishReason = inferFinishReason(res)
	if !beginRes.Untracked && res.KVTierAfter.Valid() {
		o.engine.MarkKVTier(asyncReq.SessionID, res.KVTierAfter)
	}

	w.Header().Set(protocol.HeaderSessionID, asyncReq.SessionID)
	if waitEstHeader != "" {
		w.Header().Set(protocol.HeaderLLMWaitEstimateMs, waitEstHeader)
	}
	if qHdr := hdrs.Get(protocol.HeaderLLMQueueDepth); qHdr != "" {
		w.Header().Set(protocol.HeaderLLMQueueDepth, qHdr)
	}

	httpStatus := mapAsyncStatusCode(res)
	if httpStatus >= 400 {
		w.Header().Set(protocol.HeaderBridgeMode, "sync-to-async")
		if len(res.RawBody) > 0 {
			ct := res.ContentType
			if ct == "" {
				ct = "application/json"
			}
			w.Header().Set("Content-Type", ct)
			w.WriteHeader(httpStatus)
			_, _ = w.Write(res.RawBody)
			return
		}
		errMsg := res.ErrorMessage
		if errMsg == "" {
			errMsg = http.StatusText(httpStatus)
		}
		writeJSON(w, httpStatus, map[string]any{
			"error": map[string]any{
				"message": errMsg,
				"code":    res.ErrorCode,
				"type":    "upstream_async_error",
			},
		})
		return
	}

	// Copy any non-hop-by-hop headers carried by the async result.
	copySafeStringHeaders(w.Header(), res.Headers)

	if syncReq.Stream {
		w.Header().Set(protocol.HeaderBridgeMode, "sync-to-async-buffered-sse")
		if isAlreadySSE(res.ContentType, res.RawBody) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(res.RawBody)
			return
		}
		writeBufferedSSE(w, responseObject, res.RawBody)
		return
	}

	w.Header().Set(protocol.HeaderBridgeMode, "sync-to-async")
	ct := res.ContentType
	if ct == "" {
		ct = "application/json"
	}
	w.Header().Set("Content-Type", ct)
	w.WriteHeader(httpStatus)
	_, _ = w.Write(res.RawBody)
}

func (o *CrossPlaneOrchestrator) handleSyncComplete(w http.ResponseWriter, r *http.Request, pathReqID string) {
	targetID := strings.TrimSpace(pathReqID)
	if targetID == "" {
		writeJSONError(w, http.StatusBadRequest, protocol.ErrEmptyRequestID.Error())
		return
	}
	token := r.URL.Query().Get("token")
	if status, err := o.checkSyncWaiterAuth(targetID, token); err != nil {
		writeJSONError(w, status, err.Error())
		return
	}

	raw, statusErr, err := o.readBoundedBody(w, r)
	if err != nil {
		writeJSONError(w, statusErr, err.Error())
		return
	}

	res, err := decodeAsyncResultPayload(raw)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if res.RequestID != "" && res.RequestID != targetID {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("%s: path request_id %q does not match payload %q", protocol.ErrInvalidPayload, targetID, res.RequestID))
		return
	}
	res.RequestID = targetID

	delivered, authErr := o.deliverSyncWaiter(targetID, token, true, res)
	if authErr != nil {
		writeJSONError(w, http.StatusUnauthorized, authErr.Error())
		return
	}
	if !delivered {
		writeJSONError(w, http.StatusNotFound, protocol.ErrRequestNotFound.Error())
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (o *CrossPlaneOrchestrator) checkSyncWaiterAuth(reqID, token string) (int, error) {
	o.syncMu.Lock()
	rt, ok := o.syncWaiters[reqID]
	if !ok {
		o.syncMu.Unlock()
		return http.StatusNotFound, protocol.ErrRequestNotFound
	}
	expected := rt.token
	o.syncMu.Unlock()
	if !constantTimeEqual(token, expected) {
		return http.StatusUnauthorized, protocol.ErrUnauthorizedCallback
	}
	return 0, nil
}

// handlePubSubPush accepts GCP Pub/Sub Push envelopes on a fixed URL path
// (POST /v1/callbacks/pubsub-push), authenticated with --callback-secret
// (via Authorization: Bearer <secret> or ?token=<secret> when GCP OIDC tokens
// occupy Authorization). Recently completed or timed-out request IDs are acked
// with 200 OK so Pub/Sub does not redeliver them until topic retention expires.
func (o *CrossPlaneOrchestrator) handlePubSubPush(w http.ResponseWriter, r *http.Request) {
	if o.callbackSecret == "" {
		writeJSONError(w, http.StatusForbidden, "pubsub-push disabled: --callback-secret is not configured")
		return
	}
	provided := ""
	if qTok := r.URL.Query().Get("token"); qTok != "" {
		provided = qTok
	} else if auth := strings.TrimSpace(r.Header.Get("Authorization")); strings.HasPrefix(strings.ToLower(auth), "bearer ") {
		provided = strings.TrimSpace(auth[7:])
	}
	if !constantTimeEqual(provided, o.callbackSecret) {
		writeJSONError(w, http.StatusUnauthorized, protocol.ErrUnauthorizedCallback.Error())
		return
	}

	raw, statusErr, err := o.readBoundedBody(w, r)
	if err != nil {
		writeJSONError(w, statusErr, err.Error())
		return
	}
	res, err := decodeAsyncResultPayload(raw)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(res.RequestID) == "" {
		writeJSONError(w, http.StatusBadRequest, protocol.ErrEmptyRequestID.Error())
		return
	}

	delivered, _ := o.deliverSyncWaiter(res.RequestID, "", false, res)
	if !delivered {
		if o.isRecentlyCompletedSync(res.RequestID) {
			w.WriteHeader(http.StatusOK)
			return
		}
		writeJSONError(w, http.StatusNotFound, protocol.ErrRequestNotFound.Error())
		return
	}
	w.WriteHeader(http.StatusOK)
}

// decodeAsyncResultPayload decodes either a GCP Pub/Sub Push envelope wrapping
// an llm-d-async api@v1.1.0 ResultMessage, a bare ResultMessage JSON object, or
// a direct JSON response payload.
func decodeAsyncResultPayload(raw []byte) (protocol.AsyncResult, error) {
	var env protocol.PubSubPushEnvelope
	if err := json.Unmarshal(raw, &env); err == nil && strings.TrimSpace(env.Message.Data) != "" {
		rawWire, err := base64.StdEncoding.DecodeString(env.Message.Data)
		if err != nil {
			return protocol.AsyncResult{}, fmt.Errorf("%w: invalid base64 push data", protocol.ErrInvalidPayload)
		}
		var wire protocol.ResultMessage
		if err := json.Unmarshal(rawWire, &wire); err != nil {
			return protocol.AsyncResult{}, fmt.Errorf("%w: invalid ResultMessage wire JSON", protocol.ErrInvalidPayload)
		}
		return resultFromWireMessage(wire)
	}

	// Bare llm-d-async ResultMessage JSON (no Pub/Sub outer wrapper).
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(raw, &probe); err != nil {
		return protocol.AsyncResult{}, fmt.Errorf("%w: %v", protocol.ErrInvalidPayload, err)
	}
	if _, hasPayload := probe["payload"]; hasPayload || probe["error_code"] != nil || probe["status_code"] != nil {
		var wire protocol.ResultMessage
		if err := json.Unmarshal(raw, &wire); err != nil {
			return protocol.AsyncResult{}, fmt.Errorf("%w: %v", protocol.ErrInvalidPayload, err)
		}
		if wire.ID == "" {
			// Support legacy request_id alias if caller used it.
			var alt struct {
				RequestID string `json:"request_id"`
			}
			_ = json.Unmarshal(raw, &alt)
			wire.ID = alt.RequestID
		}
		return resultFromWireMessage(wire)
	}

	return protocol.AsyncResult{}, fmt.Errorf("%w: unrecognized completion payload", protocol.ErrInvalidPayload)
}

func resultFromWireMessage(wire protocol.ResultMessage) (protocol.AsyncResult, error) {
	body, err := wire.DecodePayload()
	if err != nil {
		return protocol.AsyncResult{}, err
	}
	var kvTier protocol.KVTier
	for k, v := range wire.Headers {
		if strings.EqualFold(k, "X-KV-Tier-After") {
			t := protocol.KVTier(strings.ToUpper(strings.TrimSpace(v)))
			if t.Valid() {
				kvTier = t
			}
			break
		}
	}
	return protocol.AsyncResult{
		RequestID:    strings.TrimSpace(wire.ID),
		StatusCode:   wire.StatusCode,
		ContentType:  wire.ContentType,
		Headers:      wire.Headers,
		RawBody:      body,
		KVTierAfter:  kvTier,
		ErrorCode:    wire.ErrorCode,
		ErrorMessage: wire.ErrorMessage,
	}, nil
}

func mapAsyncStatusCode(res protocol.AsyncResult) int {
	if res.StatusCode == 0 {
		if strings.EqualFold(res.ErrorCode, "DEADLINE_EXCEEDED") {
			return http.StatusGatewayTimeout
		}
		if res.ErrorCode != "" || res.ErrorMessage != "" || len(res.RawBody) == 0 {
			return http.StatusBadGateway
		}
		return http.StatusOK
	}
	if res.StatusCode < 200 || res.StatusCode > 599 {
		return http.StatusBadGateway
	}
	return res.StatusCode
}

func isAlreadySSE(contentType string, rawBody []byte) bool {
	if strings.HasPrefix(strings.ToLower(strings.TrimSpace(contentType)), "text/event-stream") {
		return true
	}
	trimmed := bytes.TrimSpace(rawBody)
	return bytes.HasPrefix(trimmed, []byte("data:")) || bytes.HasPrefix(trimmed, []byte("event:"))
}

func inferFinishReason(res protocol.AsyncResult) string {
	if res.FinishReason != "" {
		return res.FinishReason
	}
	if len(res.RawBody) == 0 {
		return ""
	}
	var chat struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Object string `json:"object"`
		Output []struct {
			Type string `json:"type"`
		} `json:"output"`
	}
	if json.Unmarshal(res.RawBody, &chat) != nil {
		return ""
	}
	if len(chat.Choices) > 0 && chat.Choices[0].FinishReason != "" {
		return chat.Choices[0].FinishReason
	}
	if chat.Object == "response" {
		for _, item := range chat.Output {
			if item.Type == "function_call" {
				return "tool_calls"
			}
		}
		if len(chat.Output) > 0 {
			return "stop"
		}
	}
	return ""
}

func writeBufferedSSE(w http.ResponseWriter, responseObject string, rawBody []byte) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)

	flusher, _ := w.(http.Flusher)

	if responseObject == "response" {
		writeResponsesBufferedSSE(w, rawBody)
		if flusher != nil {
			flusher.Flush()
		}
		return
	}

	// OpenAI chat.completion -> chat.completion.chunk SSE framing.
	var comp struct {
		ID      string `json:"id"`
		Created int64  `json:"created"`
		Model   string `json:"model"`
		Choices []struct {
			Index   int `json:"index"`
			Message struct {
				Role      string          `json:"role"`
				Content   any             `json:"content"`
				ToolCalls json.RawMessage `json:"tool_calls,omitempty"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage json.RawMessage `json:"usage,omitempty"`
	}
	if err := json.Unmarshal(rawBody, &comp); err != nil || len(comp.Choices) == 0 {
		_, _ = fmt.Fprintf(w, "data: %s\n\ndata: [DONE]\n\n", bytes.TrimSpace(rawBody))
		if flusher != nil {
			flusher.Flush()
		}
		return
	}

	deltaChoices := make([]map[string]any, 0, len(comp.Choices))
	finishChoices := make([]map[string]any, 0, len(comp.Choices))
	for _, ch := range comp.Choices {
		delta := map[string]any{"role": ch.Message.Role}
		if ch.Message.Content != nil {
			delta["content"] = ch.Message.Content
		}
		if len(ch.Message.ToolCalls) > 0 && string(ch.Message.ToolCalls) != "null" {
			delta["tool_calls"] = indexToolCallDeltas(ch.Message.ToolCalls)
		}
		deltaChoices = append(deltaChoices, map[string]any{
			"index":         ch.Index,
			"delta":         delta,
			"finish_reason": nil,
		})
		finishChoices = append(finishChoices, map[string]any{
			"index":         ch.Index,
			"delta":         map[string]any{},
			"finish_reason": ch.FinishReason,
		})
	}

	chunk1, _ := json.Marshal(map[string]any{
		"id":      comp.ID,
		"object":  "chat.completion.chunk",
		"created": comp.Created,
		"model":   comp.Model,
		"choices": deltaChoices,
	})
	chunk2Map := map[string]any{
		"id":      comp.ID,
		"object":  "chat.completion.chunk",
		"created": comp.Created,
		"model":   comp.Model,
		"choices": finishChoices,
	}
	if len(comp.Usage) > 0 && string(comp.Usage) != "null" {
		chunk2Map["usage"] = comp.Usage
	}
	chunk2, _ := json.Marshal(chunk2Map)

	_, _ = fmt.Fprintf(w, "data: %s\n\ndata: %s\n\ndata: [DONE]\n\n", chunk1, chunk2)
	if flusher != nil {
		flusher.Flush()
	}
}

// indexToolCallDeltas ensures every tool call entry in a chat.completion.chunk
// carries an explicit "index" field as required by OpenAI's streaming schema.
func indexToolCallDeltas(raw json.RawMessage) any {
	var calls []map[string]any
	if err := json.Unmarshal(raw, &calls); err != nil {
		return raw
	}
	for i := range calls {
		if _, hasIdx := calls[i]["index"]; !hasIdx {
			calls[i]["index"] = i
		}
	}
	return calls
}

// writeResponsesBufferedSSE emits the OpenAI Responses API SSE lifecycle:
// response.created -> per-item response.output_item.added, text/argument deltas,
// response.output_item.done -> response.completed.
func writeResponsesBufferedSSE(w io.Writer, rawBody []byte) {
	var respObj struct {
		ID     string            `json:"id"`
		Object string            `json:"object"`
		Model  string            `json:"model"`
		Output []json.RawMessage `json:"output"`
	}
	if json.Unmarshal(rawBody, &respObj) == nil {
		createdEv, _ := json.Marshal(map[string]any{
			"type": "response.created",
			"response": map[string]any{
				"id":     respObj.ID,
				"object": "response",
				"status": "in_progress",
				"model":  respObj.Model,
				"output": []any{},
			},
		})
		_, _ = fmt.Fprintf(w, "event: response.created\ndata: %s\n\n", createdEv)

		for idx, rawItem := range respObj.Output {
			addedEv, _ := json.Marshal(map[string]any{
				"type":         "response.output_item.added",
				"output_index": idx,
				"item":         rawItem,
			})
			_, _ = fmt.Fprintf(w, "event: response.output_item.added\ndata: %s\n\n", addedEv)

			var item struct {
				ID        string `json:"id"`
				Type      string `json:"type"`
				Arguments string `json:"arguments"`
				Content   []struct {
					Type string `json:"type"`
					Text string `json:"text"`
				} `json:"content"`
			}
			if json.Unmarshal(rawItem, &item) == nil {
				switch item.Type {
				case "message":
					for cIdx, c := range item.Content {
						if c.Text != "" {
							delta, _ := json.Marshal(map[string]any{
								"type":          "response.output_text.delta",
								"item_id":       item.ID,
								"output_index":  idx,
								"content_index": cIdx,
								"delta":         c.Text,
							})
							_, _ = fmt.Fprintf(w, "event: response.output_text.delta\ndata: %s\n\n", delta)
						}
					}
				case "function_call":
					if item.Arguments != "" {
						argDelta, _ := json.Marshal(map[string]any{
							"type":         "response.function_call_arguments.delta",
							"item_id":      item.ID,
							"output_index": idx,
							"delta":        item.Arguments,
						})
						_, _ = fmt.Fprintf(w, "event: response.function_call_arguments.delta\ndata: %s\n\n", argDelta)
						argDone, _ := json.Marshal(map[string]any{
							"type":         "response.function_call_arguments.done",
							"item_id":      item.ID,
							"output_index": idx,
							"arguments":    item.Arguments,
						})
						_, _ = fmt.Fprintf(w, "event: response.function_call_arguments.done\ndata: %s\n\n", argDone)
					}
				}
			}

			doneEv, _ := json.Marshal(map[string]any{
				"type":         "response.output_item.done",
				"output_index": idx,
				"item":         rawItem,
			})
			_, _ = fmt.Fprintf(w, "event: response.output_item.done\ndata: %s\n\n", doneEv)
		}
	}

	comp, _ := json.Marshal(map[string]any{
		"type":     "response.completed",
		"response": json.RawMessage(rawBody),
	})
	_, _ = fmt.Fprintf(w, "event: response.completed\ndata: %s\n\n", comp)
}

func (o *CrossPlaneOrchestrator) handleToolProxy(w http.ResponseWriter, r *http.Request) {
	if o.draining.Load() {
		writeJSONError(w, http.StatusServiceUnavailable, protocol.ErrDraining.Error())
		return
	}
	hopStart := time.Now()
	rawBody, statusErr, err := o.readBoundedBody(w, r)
	if err != nil {
		writeJSONError(w, statusErr, err.Error())
		return
	}

	var req protocol.ToolExecRequest
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("%s: %v", protocol.ErrInvalidPayload, err))
		return
	}
	if req.SessionID == "" {
		req.SessionID = extractHeaderSessionID(r)
	}
	if err := req.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := o.validateClientCallbackURL(req.CallbackURL); err != nil {
		writeJSONError(w, callbackErrorStatus(err), err.Error())
		return
	}

	actorID, errStatus, err := o.validateActorBoundary(r, req.SessionID, req.ActorID)
	if err != nil {
		writeJSONError(w, errStatus, err.Error())
		return
	}
	role, err := extractHeaderRole(r, req.ActorRole)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	acq, err := o.engine.BeginToolRequest(req.SessionID, actorID, role)
	if err != nil {
		writeJSONError(w, policyErrorStatus(err), err.Error())
		return
	}
	resolvedActor := acq.ActorID

	if acq.Untracked {
		o.sessionsUntrackedCap.Add(1)
	} else if acq.ShouldKVPrewarm {
		o.triggerKVPrefetchAsync(req.SessionID, req.TurnIndex, "tool_reopen_kv_prewarm")
	}

	// Linearize behind any in-flight suspend or Frame-1 pre-warm barrier.
	wakeStart := time.Now()
	if acq.WaitSuspend != nil {
		select {
		case <-acq.WaitSuspend:
		case <-r.Context().Done():
			o.engine.EndToolRequest(req.SessionID)
			writeJSONError(w, http.StatusRequestTimeout, "tool request canceled waiting for suspend")
			return
		}
	}
	if acq.WaitPrewarm != nil {
		select {
		case <-acq.WaitPrewarm:
		case <-r.Context().Done():
			o.engine.EndToolRequest(req.SessionID)
			writeJSONError(w, http.StatusRequestTimeout, "tool request canceled waiting for prewarm")
			return
		}
	}
	wakeWaitMs := float64(time.Since(wakeStart)) / float64(time.Millisecond)

	o.toolProxied.Add(1)

	updates := map[string]any{
		"session_id": req.SessionID,
	}
	if resolvedActor != "" {
		updates["actor_id"] = resolvedActor
	}

	var routeID string
	if !acq.Untracked {
		if selfBase := o.getSelfBaseURL(); selfBase != "" {
			routeID = newRandomHex(16)
			tok := newRandomHex(16)
			o.routeMu.Lock()
			o.toolRoutes[routeID] = &toolRoute{
				token:     tok,
				origURL:   req.CallbackURL,
				sessionID: req.SessionID,
				turnIndex: req.TurnIndex,
				createdAt: o.now(),
			}
			o.routeMu.Unlock()
			updates["callback_url"] = selfBase + "/v1/callbacks/tool?route_id=" + routeID + "&token=" + tok
		}
	}

	fwdBody, err := rewriteJSONObject(rawBody, updates)
	if err != nil {
		if !acq.Untracked {
			o.abortToolRoute(routeID, req.SessionID)
		}
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}

	upstreamStart := time.Now()
	status, hdrs, respBody, err := o.postUpstream(r.Context(), o.toolURL+"/v1/tools/execute", fwdBody, r.Header, req.SessionID, resolvedActor)
	upstreamDur := time.Since(upstreamStart)
	if err != nil {
		if !acq.Untracked {
			o.abortToolRoute(routeID, req.SessionID)
		}
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return
	}

	if status == http.StatusAccepted {
		o.observeToolHeaders(hdrs)
		if !acq.Untracked {
			o.engine.MarkActorRunning(req.SessionID)
			if estMs, ok := protocol.ParseNonNegativeFloat(hdrs.Get(protocol.HeaderToolWaitEstimateMs)); ok {
				dec := o.engine.OnToolAccepted(req.SessionID, estMs)
				if dec.ShouldOffload {
					o.triggerKVOffloadAndPrefetch(req.SessionID, routeID, dec, req.TurnIndex)
				}
			}
			if routeID == "" {
				o.engine.EndToolRequest(req.SessionID)
			}
		}
	} else if !acq.Untracked {
		o.abortToolRoute(routeID, req.SessionID)
	}

	copySafeResponseHeaders(w.Header(), hdrs)
	w.Header().Set(protocol.HeaderOrchestratorWakeWaitMs, fmt.Sprintf("%.3f", wakeWaitMs))
	w.WriteHeader(status)
	_, _ = w.Write(respBody)

	o.recordHopSample(proxyOnlyDurationMs(time.Since(hopStart), upstreamDur))
}

func (o *CrossPlaneOrchestrator) handleInferCallback(w http.ResponseWriter, r *http.Request) {
	routeID := strings.TrimSpace(r.URL.Query().Get("route_id"))
	token := r.URL.Query().Get("token")
	if routeID == "" {
		writeJSONError(w, http.StatusNotFound, protocol.ErrRequestNotFound.Error())
		return
	}
	raw, statusErr, err := o.readBoundedBody(w, r)
	if err != nil {
		writeJSONError(w, statusErr, err.Error())
		return
	}

	o.routeMu.Lock()
	rt, ok := o.inferRoutes[routeID]
	if !ok {
		o.routeMu.Unlock()
		writeJSONError(w, http.StatusNotFound, protocol.ErrRequestNotFound.Error())
		return
	}
	if !constantTimeEqual(token, rt.token) {
		o.routeMu.Unlock()
		writeJSONError(w, http.StatusUnauthorized, protocol.ErrUnauthorizedCallback.Error())
		return
	}
	// Inference is complete, so delete any sibling Frame-1 route immediately.
	if rt.frame1RouteID != "" {
		delete(o.frame1Routes, rt.frame1RouteID)
		rt.frame1RouteID = ""
	}
	origURL := rt.origURL
	sessionID := rt.sessionID
	turnIndex := rt.turnIndex
	releaseRef := !rt.refReleased
	rt.refReleased = true
	o.routeMu.Unlock()

	if releaseRef && sessionID != "" {
		finishReason := ""
		if parsed, err := decodeAsyncResultPayload(raw); err == nil {
			finishReason = inferFinishReason(parsed)
			if parsed.KVTierAfter.Valid() {
				o.engine.MarkKVTier(sessionID, parsed.KVTierAfter)
			}
		}
		o.engine.EndLLMRequest(sessionID, finishReason, func(aID string, done chan struct{}) {
			o.executeStopGraceSuspend(sessionID, aID, done, turnIndex)
		})
	}

	if origURL != "" {
		if err := postCallbackOnce(r.Context(), o.callbackClient, origURL, raw); err != nil {
			writeJSONError(w, http.StatusBadGateway, err.Error())
			return
		}
	}

	// Delete route ONLY after successful 2xx downstream delivery.
	o.routeMu.Lock()
	if cur, exists := o.inferRoutes[routeID]; exists && cur == rt {
		delete(o.inferRoutes, routeID)
	}
	o.routeMu.Unlock()

	w.WriteHeader(http.StatusOK)
}

func (o *CrossPlaneOrchestrator) handleFrame1Callback(w http.ResponseWriter, r *http.Request) {
	routeID := strings.TrimSpace(r.URL.Query().Get("route_id"))
	token := r.URL.Query().Get("token")
	if routeID == "" {
		writeJSONError(w, http.StatusNotFound, protocol.ErrRequestNotFound.Error())
		return
	}
	raw, statusErr, err := o.readBoundedBody(w, r)
	if err != nil {
		writeJSONError(w, statusErr, err.Error())
		return
	}

	var notif protocol.Frame1Notification
	if err := json.Unmarshal(raw, &notif); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("%s: %v", protocol.ErrInvalidPayload, err))
		return
	}

	o.routeMu.Lock()
	rt, ok := o.frame1Routes[routeID]
	if !ok {
		o.routeMu.Unlock()
		writeJSONError(w, http.StatusNotFound, protocol.ErrRequestNotFound.Error())
		return
	}
	if !constantTimeEqual(token, rt.token) {
		o.routeMu.Unlock()
		writeJSONError(w, http.StatusUnauthorized, protocol.ErrUnauthorizedCallback.Error())
		return
	}
	sessionID := rt.sessionID
	origURL := rt.origURL
	delete(o.frame1Routes, routeID)
	o.routeMu.Unlock()

	// Always resolve session and actor from server-side state; ignore body actor_id.
	dec := o.engine.OnFrame1ToolCall(sessionID, notif.Stateful)
	if dec.SkippedStateless {
		o.statelessPrewarmsSkipped.Add(1)
	} else if dec.ShouldPrewarm {
		o.bgWG.Add(1)
		go func() {
			defer o.bgWG.Done()
			o.executePrewarm(o.ctx, sessionID, dec.ActorID, notif.ToolName, notif.TurnIndex, dec.WaitSuspend, dec.Done)
		}()
	}

	if origURL != "" {
		o.bgWG.Add(1)
		go func() {
			defer o.bgWG.Done()
			_ = postCallbackOnce(o.ctx, o.callbackClient, origURL, raw)
		}()
	}

	w.WriteHeader(http.StatusOK)
}

func (o *CrossPlaneOrchestrator) handleToolCallback(w http.ResponseWriter, r *http.Request) {
	routeID := strings.TrimSpace(r.URL.Query().Get("route_id"))
	token := r.URL.Query().Get("token")
	if routeID == "" {
		writeJSONError(w, http.StatusNotFound, protocol.ErrRequestNotFound.Error())
		return
	}
	raw, statusErr, err := o.readBoundedBody(w, r)
	if err != nil {
		writeJSONError(w, statusErr, err.Error())
		return
	}

	o.routeMu.Lock()
	rt, ok := o.toolRoutes[routeID]
	if !ok {
		o.routeMu.Unlock()
		writeJSONError(w, http.StatusNotFound, protocol.ErrRequestNotFound.Error())
		return
	}
	if !constantTimeEqual(token, rt.token) {
		o.routeMu.Unlock()
		writeJSONError(w, http.StatusUnauthorized, protocol.ErrUnauthorizedCallback.Error())
		return
	}
	// Mark completed before unlocking so any concurrent O4 202 handler sees
	// completion immediately and never arms an orphaned KV offload timer.
	rt.completed = true
	if rt.timerCancel != nil {
		rt.timerCancel()
		rt.timerCancel = nil
	}
	origURL := rt.origURL
	sessionID := rt.sessionID
	turnIndex := rt.turnIndex
	wasOffloaded := rt.kvOffloaded
	releaseRef := !rt.refReleased
	rt.refReleased = true
	o.routeMu.Unlock()

	if releaseRef && sessionID != "" {
		o.engine.EndToolRequest(sessionID)
		// Early tool completion: if O4 offloaded KV and the proactive prefetch
		// timer had not fired yet, prefetch back to HBM immediately so the next
		// LLM turn does not pay a DRAM/G3 reload stall.
		if wasOffloaded && o.engine.NeedsKVPrefetch(sessionID) {
			o.triggerKVPrefetchAsync(sessionID, turnIndex, "tool_early_complete_prefetch")
		}
	}

	// Deliver downstream FIRST; keep the route intact on failure so retries
	// deliver the result without double-decrementing inFlightTools.
	if origURL != "" {
		if err := postCallbackOnce(r.Context(), o.callbackClient, origURL, raw); err != nil {
			writeJSONError(w, http.StatusBadGateway, err.Error())
			return
		}
	}

	o.routeMu.Lock()
	if cur, exists := o.toolRoutes[routeID]; exists && cur == rt {
		delete(o.toolRoutes, routeID)
	}
	o.routeMu.Unlock()

	w.WriteHeader(http.StatusOK)
}

func (o *CrossPlaneOrchestrator) handleSessionStateProxy(w http.ResponseWriter, r *http.Request, sessionID string) {
	if o.draining.Load() {
		writeJSONError(w, http.StatusServiceUnavailable, protocol.ErrDraining.Error())
		return
	}
	hopStart := time.Now()
	rawBody, statusErr, err := o.readBoundedBody(w, r)
	if err != nil {
		writeJSONError(w, statusErr, err.Error())
		return
	}

	var req protocol.SessionStateRequest
	if err := json.Unmarshal(rawBody, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("%s: %v", protocol.ErrInvalidPayload, err))
		return
	}
	if err := req.Validate(); err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	// Deletion is restricted strictly to the isolated admin listener
	// (DELETE /v1alpha/sessions/{id}) so data-plane callers cannot delete
	// sessions or bypass barrier drains.
	if req.State == protocol.SessionStateDelete {
		writeJSONError(w, http.StatusForbidden, "session deletion is restricted to admin DELETE /v1alpha/sessions/{id}")
		return
	}

	actorID, errStatus, err := o.validateActorBoundary(r, sessionID, req.ActorID)
	if err != nil {
		writeJSONError(w, errStatus, err.Error())
		return
	}
	if actorID != "" {
		req.ActorID = actorID
	}

	tr, err := o.engine.ApplySessionState(sessionID, req)
	if err != nil {
		writeJSONError(w, policyErrorStatus(err), err.Error())
		return
	}
	if tr.ActorID != "" {
		req.ActorID = tr.ActorID
	}

	o.sessionStateProxied.Add(1)

	if tr.ShouldSuspendActor {
		payload, _ := json.Marshal(protocol.ActorActionRequest{
			SessionID: sessionID,
			Reason:    "session_state_" + string(req.State),
			TurnIndex: req.TurnIndex,
		})
		target := o.toolURL + "/v1/actors/" + url.PathEscape(tr.ActorID) + "/suspend"
		err := o.postControlJSON(r.Context(), o.toolBreaker, target, payload)
		o.engine.CompleteSuspend(sessionID, tr.ActorID, tr.SuspendDone, err == nil)
		if err == nil {
			o.actorSuspendsTriggered.Add(1)
		}
	}
	if tr.ShouldOffloadKV {
		hint := protocol.KVHint{
			SessionID:  sessionID,
			Action:     protocol.KVHintMove,
			TargetTier: tr.OffloadTargetTier,
			Reason:     "session_state_" + string(req.State),
			TurnIndex:  req.TurnIndex,
			Timestamp:  o.now(),
		}
		if err := o.postKVHint(r.Context(), sessionID, "offload", hint); err == nil {
			o.kvOffloadsTriggered.Add(1)
			o.engine.MarkKVTier(sessionID, tr.OffloadTargetTier)
		}
	}
	if tr.ShouldPrefetchKV {
		o.triggerKVPrefetchAsync(sessionID, req.TurnIndex, "session_state_open")
	}

	fwdBody, err := json.Marshal(req)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	path := "/v1/sessions/" + url.PathEscape(sessionID) + "/state"

	upstreamStart := time.Now()
	var (
		wg          sync.WaitGroup
		inferStatus int
		toolStatus  int
		inferErr    error
		toolErr     error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		inferStatus, _, _, inferErr = o.postUpstream(r.Context(), o.inferURL+path, fwdBody, r.Header, sessionID, req.ActorID)
	}()
	go func() {
		defer wg.Done()
		toolStatus, _, _, toolErr = o.postUpstream(r.Context(), o.toolURL+path, fwdBody, r.Header, sessionID, req.ActorID)
	}()
	wg.Wait()
	upstreamDur := time.Since(upstreamStart)

	if inferErr != nil || toolErr != nil {
		writeJSONError(w, http.StatusBadGateway, fmt.Sprintf("fanout error: infer=%v tool=%v", inferErr, toolErr))
		return
	}
	if inferStatus >= 400 || toolStatus >= 400 {
		code := inferStatus
		if toolStatus > code {
			code = toolStatus
		}
		writeJSONError(w, code, fmt.Sprintf("upstream rejected session state: infer=%d tool=%d", inferStatus, toolStatus))
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"session_id":   sessionID,
		"state":        req.State,
		"infer_status": inferStatus,
		"tool_status":  toolStatus,
	})
	o.recordHopSample(proxyOnlyDurationMs(time.Since(hopStart), upstreamDur))
}

func (o *CrossPlaneOrchestrator) handleAdminSession(w http.ResponseWriter, r *http.Request) {
	trimmed := strings.TrimPrefix(r.URL.Path, "/v1alpha/sessions/")
	parts := strings.Split(strings.Trim(trimmed, "/"), "/")
	if len(parts) == 0 || strings.TrimSpace(parts[0]) == "" {
		writeJSONError(w, http.StatusBadRequest, protocol.ErrEmptySessionID.Error())
		return
	}
	sessionID := strings.TrimSpace(parts[0])

	if len(parts) == 2 && parts[1] == "bind" {
		if r.Method != http.MethodPost {
			writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		rawBody, statusErr, err := o.readBoundedBody(w, r)
		if err != nil {
			writeJSONError(w, statusErr, err.Error())
			return
		}
		var req protocol.BindSessionRequest
		if err := json.Unmarshal(rawBody, &req); err != nil {
			writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("%s: %v", protocol.ErrInvalidPayload, err))
			return
		}
		if err := req.Validate(); err != nil {
			writeJSONError(w, http.StatusBadRequest, err.Error())
			return
		}
		ref, _ := protocol.ParseTargetActor(req.ActorID)
		if err := o.allowlist.CheckTarget(protocol.TargetActor{Ref: ref}); err != nil {
			writeJSONError(w, http.StatusForbidden, err.Error())
			return
		}
		if err := o.engine.BindSession(sessionID, ref.String(), req.ActorRole); err != nil {
			writeJSONError(w, policyErrorStatus(err), err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"session_id": sessionID,
			"actor_id":   ref.String(),
			"actor_role": req.ActorRole,
		})
		return
	}

	if len(parts) == 1 && r.Method == http.MethodGet {
		snap, ok := o.engine.GetSession(sessionID)
		if !ok {
			writeJSONError(w, http.StatusNotFound, protocol.ErrSessionNotFound.Error())
			return
		}
		writeJSON(w, http.StatusOK, snap)
		return
	}

	if len(parts) == 1 && r.Method == http.MethodDelete {
		act, ok := o.engine.DeleteSession(sessionID)
		if !ok {
			writeJSONError(w, http.StatusNotFound, protocol.ErrSessionNotFound.Error())
			return
		}
		if act.WaitSuspend != nil {
			select {
			case <-act.WaitSuspend:
			case <-r.Context().Done():
				writeJSONError(w, http.StatusRequestTimeout, "delete canceled waiting for suspend")
				return
			}
		}
		if act.WaitPrewarm != nil {
			select {
			case <-act.WaitPrewarm:
			case <-r.Context().Done():
				writeJSONError(w, http.StatusRequestTimeout, "delete canceled waiting for prewarm")
				return
			}
		}

		delBody, _ := json.Marshal(protocol.SessionStateRequest{
			State:     protocol.SessionStateDelete,
			ActorID:   act.ActorID,
			ActorRole: act.ActorRole,
			Source:    "xplane-admin-delete",
		})
		path := "/v1/sessions/" + url.PathEscape(sessionID) + "/state"
		_ = o.postControlJSON(r.Context(), o.inferBreaker, o.inferURL+path, delBody)
		_ = o.postControlJSON(r.Context(), o.toolBreaker, o.toolURL+path, delBody)

		o.engine.FinalizeDeleteSession(sessionID)

		writeJSON(w, http.StatusOK, map[string]any{
			"session_id": sessionID,
			"state":      protocol.SessionStateDelete,
		})
		return
	}

	writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
}

func (o *CrossPlaneOrchestrator) handleMergedSignals(w http.ResponseWriter, r *http.Request) {
	var (
		inferSig protocol.AutoscalerSignals
		toolSig  protocol.AutoscalerSignals
		inferErr error
		toolErr  error
		wg       sync.WaitGroup
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		inferErr = o.getJSON(r.Context(), o.inferURL+"/v1/signals", &inferSig)
	}()
	go func() {
		defer wg.Done()
		toolErr = o.getJSON(r.Context(), o.toolURL+"/v1/signals", &toolSig)
	}()
	wg.Wait()

	now := o.now()
	o.sigMu.Lock()
	obsInfer, obsPeakInfer := o.inferPeak.current(now)
	obsTool, obsPeakTool := o.toolPeak.current(now)
	o.sigMu.Unlock()

	merged := protocol.AutoscalerSignals{
		InferQueueDepth:         inferSig.InferQueueDepth,
		ToolQueueDepth:          toolSig.ToolQueueDepth,
		PeakInferQueueDepth:     maxInt(inferSig.PeakInferQueueDepth, obsPeakInfer),
		PeakToolQueueDepth:      maxInt(toolSig.PeakToolQueueDepth, obsPeakTool),
		RecommendedGPUReplicas:  inferSig.RecommendedGPUReplicas,
		RecommendedActorWorkers: toolSig.RecommendedActorWorkers,
		InferDegraded:           inferErr != nil,
		ToolDegraded:            toolErr != nil,
	}
	if inferErr != nil {
		merged.InferQueueDepth = obsInfer
		merged.RecommendedGPUReplicas = 0
	} else if merged.RecommendedGPUReplicas < 1 {
		merged.RecommendedGPUReplicas = 1
	}
	if toolErr != nil {
		merged.ToolQueueDepth = obsTool
		merged.RecommendedActorWorkers = 0
	} else if merged.RecommendedActorWorkers < 1 {
		merged.RecommendedActorWorkers = 1
	}
	writeJSON(w, http.StatusOK, merged)
}

func (o *CrossPlaneOrchestrator) maybeSuspendOnLLMWait(sessionID string, admittedEpoch uint64, waitEstMs float64, turnIdx int) {
	dec := o.engine.OnLLMAccepted(sessionID, admittedEpoch, waitEstMs)
	if dec.SkippedRole {
		o.roleSuspendsSkipped.Add(1)
		return
	}
	if !dec.ShouldSuspend {
		return
	}
	o.bgWG.Add(1)
	go func() {
		defer o.bgWG.Done()
		payload, _ := json.Marshal(protocol.ActorActionRequest{
			SessionID: sessionID,
			Reason:    "xplane_llm_wait_202",
			TurnIndex: turnIdx,
		})
		target := o.toolURL + "/v1/actors/" + url.PathEscape(dec.ActorID) + "/suspend"
		err := o.postControlJSON(o.ctx, o.toolBreaker, target, payload)
		o.engine.CompleteSuspend(sessionID, dec.ActorID, dec.Done, err == nil)
		if err == nil {
			o.actorSuspendsTriggered.Add(1)
		}
	}()
}

func (o *CrossPlaneOrchestrator) executeStopGraceSuspend(sessionID, actorID string, done chan struct{}, turnIdx int) {
	payload, _ := json.Marshal(protocol.ActorActionRequest{
		SessionID: sessionID,
		Reason:    "xplane_stop_grace",
		TurnIndex: turnIdx,
	})
	target := o.toolURL + "/v1/actors/" + url.PathEscape(actorID) + "/suspend"
	err := o.postControlJSON(o.ctx, o.toolBreaker, target, payload)
	o.engine.CompleteSuspend(sessionID, actorID, done, err == nil)
	if err == nil {
		o.actorSuspendsTriggered.Add(1)
		o.stopGraceSuspends.Add(1)
	}
}

func (o *CrossPlaneOrchestrator) executePrewarm(
	ctx context.Context,
	sessionID, actorID, toolName string,
	turnIdx int,
	waitSuspend chan struct{},
	done chan struct{},
) {
	if waitSuspend != nil {
		select {
		case <-waitSuspend:
		case <-ctx.Done():
			o.engine.CompletePrewarm(sessionID, actorID, done, false)
			return
		}
	}
	payload, _ := json.Marshal(protocol.ActorActionRequest{
		SessionID: sessionID,
		ToolName:  toolName,
		Reason:    "xplane_frame1_prewarm",
		TurnIndex: turnIdx,
	})
	target := o.toolURL + "/v1/actors/" + url.PathEscape(actorID) + "/prewarm"
	err := o.postControlJSON(ctx, o.toolBreaker, target, payload)
	o.engine.CompletePrewarm(sessionID, actorID, done, err == nil)
	if err == nil {
		o.actorPrewarmsTriggered.Add(1)
	}
}

func (o *CrossPlaneOrchestrator) postKVHint(ctx context.Context, sessionID, actionPath string, hint protocol.KVHint) error {
	payload, err := json.Marshal(hint)
	if err != nil {
		return err
	}
	target := o.inferURL + "/v1/kv/" + url.PathEscape(sessionID) + "/" + actionPath
	return o.postControlJSON(ctx, o.inferBreaker, target, payload)
}

func (o *CrossPlaneOrchestrator) triggerKVPrefetchAsync(sessionID string, turnIdx int, reason string) {
	o.bgWG.Add(1)
	go func() {
		defer o.bgWG.Done()
		hint := protocol.KVHint{
			SessionID:  sessionID,
			Action:     protocol.KVHintPrefetch,
			TargetTier: protocol.KVTierHBM,
			Reason:     reason,
			TurnIndex:  turnIdx,
			Timestamp:  o.now(),
		}
		if err := o.postKVHint(o.ctx, sessionID, "prefetch", hint); err == nil {
			o.kvPrefetchesTriggered.Add(1)
			o.engine.MarkKVTier(sessionID, protocol.KVTierHBM)
		}
	}()
}

func (o *CrossPlaneOrchestrator) triggerKVOffloadAndPrefetch(sessionID, routeID string, dec policy.KVOffloadDecision, turnIdx int) {
	timerCtx, cancelFn := context.WithCancel(o.ctx)
	var standaloneID string

	o.routeMu.Lock()
	if routeID != "" {
		rt, ok := o.toolRoutes[routeID]
		if !ok || rt.completed {
			// Fast callback already beat the 202 response: skip O4 completely.
			o.routeMu.Unlock()
			cancelFn()
			return
		}
		if rt.timerCancel != nil {
			rt.timerCancel()
		}
		rt.timerCancel = cancelFn
	} else {
		standaloneID = newRandomHex(8)
		o.standaloneTimers[standaloneID] = cancelFn
	}
	o.routeMu.Unlock()

	o.bgWG.Add(1)
	go func() {
		defer o.bgWG.Done()
		defer cancelFn()
		defer func() {
			o.routeMu.Lock()
			if routeID != "" {
				if rt, ok := o.toolRoutes[routeID]; ok && rt.timerCancel != nil {
					rt.timerCancel = nil
				}
			} else if standaloneID != "" {
				delete(o.standaloneTimers, standaloneID)
			}
			o.routeMu.Unlock()
		}()

		offloadHint := protocol.KVHint{
			SessionID:  sessionID,
			Action:     protocol.KVHintMove,
			SourceTier: protocol.KVTierHBM,
			TargetTier: dec.TargetTier,
			Reason:     "xplane_tool_wait_202",
			TurnIndex:  turnIdx,
			Timestamp:  o.now(),
		}
		if err := o.postKVHint(timerCtx, sessionID, "offload", offloadHint); err != nil {
			return
		}
		o.kvOffloadsTriggered.Add(1)
		o.engine.MarkKVTier(sessionID, dec.TargetTier)
		if routeID != "" {
			o.routeMu.Lock()
			if rt, ok := o.toolRoutes[routeID]; ok {
				rt.kvOffloaded = true
			}
			o.routeMu.Unlock()
		}

		if !dec.SchedulePrefetch {
			return
		}
		if dec.PrefetchLeadMs > 0 {
			if err := sleepScaledMs(timerCtx, dec.PrefetchLeadMs, o.timeScale); err != nil {
				return
			}
		}
		if timerCtx.Err() != nil {
			return
		}

		prefetchHint := protocol.KVHint{
			SessionID:  sessionID,
			Action:     protocol.KVHintPrefetch,
			SourceTier: dec.TargetTier,
			TargetTier: protocol.KVTierHBM,
			Reason:     "xplane_proactive_prefetch",
			TurnIndex:  turnIdx,
			Timestamp:  o.now(),
		}
		if err := o.postKVHint(timerCtx, sessionID, "prefetch", prefetchHint); err != nil {
			return
		}
		o.kvPrefetchesTriggered.Add(1)
		o.engine.MarkKVTier(sessionID, protocol.KVTierHBM)

		if err := sleepScaledMs(timerCtx, dec.WatchdogWaitMs, o.timeScale); err != nil {
			return
		}
		if timerCtx.Err() != nil {
			return
		}

		watchdogHint := protocol.KVHint{
			SessionID:  sessionID,
			Action:     protocol.KVHintMove,
			SourceTier: protocol.KVTierHBM,
			TargetTier: protocol.KVTierG3,
			Reason:     "xplane_heavy_tail_watchdog",
			TurnIndex:  turnIdx,
			Timestamp:  o.now(),
		}
		if err := o.postKVHint(timerCtx, sessionID, "offload", watchdogHint); err == nil {
			o.kvWatchdogReOffloads.Add(1)
			o.engine.MarkKVTier(sessionID, protocol.KVTierG3)
		}
	}()
}

// postControlJSON executes an advisory cross-plane control RPC guarded by cb.
// Only transport/timeout errors and HTTP 5xx responses count as breaker
// failures; HTTP 4xx responses and caller context.Canceled never trip the
// shared breaker.
func (o *CrossPlaneOrchestrator) postControlJSON(ctx context.Context, cb *policy.CircuitBreaker, targetURL string, body []byte) error {
	allowed, gen := cb.Allow()
	if !allowed {
		o.controlErrorsFailOpen.Add(1)
		return protocol.ErrCircuitOpen
	}
	reqCtx, cancel := context.WithTimeout(ctx, o.controlTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		cb.ReleaseProbe(gen)
		o.controlErrorsFailOpen.Add(1)
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := o.controlClient.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			// Caller canceled: do not penalize the shared breaker.
			cb.ReleaseProbe(gen)
			return err
		}
		cb.RecordFailure(gen)
		o.controlErrorsFailOpen.Add(1)
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		cb.RecordSuccess(gen)
		return nil
	}
	if resp.StatusCode >= 500 {
		cb.RecordFailure(gen)
		o.controlErrorsFailOpen.Add(1)
		return &controlStatusError{statusCode: resp.StatusCode, targetURL: targetURL}
	}
	// 4xx is a client/tenant error, not a control-plane outage.
	cb.ReleaseProbe(gen)
	return &controlStatusError{statusCode: resp.StatusCode, targetURL: targetURL}
}

func (o *CrossPlaneOrchestrator) postUpstream(
	ctx context.Context,
	targetURL string,
	body []byte,
	inHeaders http.Header,
	sessionID, actorID string,
) (int, http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return 0, nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	forwardClientHeaders(req.Header, inHeaders, sessionID, actorID)
	resp, err := o.httpClient.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, o.maxBodyBytes+1))
	if err != nil {
		return resp.StatusCode, resp.Header, nil, err
	}
	if int64(len(respBody)) > o.maxBodyBytes {
		return http.StatusBadGateway, nil, nil, protocol.ErrBodyTooLarge
	}
	return resp.StatusCode, resp.Header, respBody, nil
}

func (o *CrossPlaneOrchestrator) getJSON(ctx context.Context, targetURL string, dst any) error {
	reqCtx, cancel := context.WithTimeout(ctx, o.controlTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
	if err != nil {
		return err
	}
	resp, err := o.controlClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("GET %s returned status %d", targetURL, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(dst)
}

func (o *CrossPlaneOrchestrator) observeInferHeaders(hdrs http.Header) {
	if raw := strings.TrimSpace(hdrs.Get(protocol.HeaderLLMQueueDepth)); raw != "" {
		if d, err := strconv.Atoi(raw); err == nil && d >= 0 {
			o.sigMu.Lock()
			o.inferPeak.observe(d, o.now())
			o.sigMu.Unlock()
		}
	}
}

func (o *CrossPlaneOrchestrator) observeToolHeaders(hdrs http.Header) {
	if raw := strings.TrimSpace(hdrs.Get(protocol.HeaderToolQueueDepth)); raw != "" {
		if d, err := strconv.Atoi(raw); err == nil && d >= 0 {
			o.sigMu.Lock()
			o.toolPeak.observe(d, o.now())
			o.sigMu.Unlock()
		}
	}
}

func (o *CrossPlaneOrchestrator) registerSyncWaiter(reqID, token, sessionID string) chan protocol.AsyncResult {
	ch := make(chan protocol.AsyncResult, 1)
	o.syncMu.Lock()
	o.syncWaiters[reqID] = &syncRoute{
		ch:        ch,
		token:     token,
		sessionID: sessionID,
		createdAt: o.now(),
	}
	o.syncMu.Unlock()
	return ch
}

func (o *CrossPlaneOrchestrator) recordCompletedSyncLocked(reqID string) {
	if _, exists := o.completedSyncSet[reqID]; exists {
		return
	}
	if old := o.completedSyncRing[o.completedSyncPos]; old != "" {
		delete(o.completedSyncSet, old)
	}
	o.completedSyncRing[o.completedSyncPos] = reqID
	o.completedSyncPos = (o.completedSyncPos + 1) % len(o.completedSyncRing)
	o.completedSyncSet[reqID] = struct{}{}
}

func (o *CrossPlaneOrchestrator) isRecentlyCompletedSync(reqID string) bool {
	o.syncMu.Lock()
	defer o.syncMu.Unlock()
	_, ok := o.completedSyncSet[reqID]
	return ok
}

func (o *CrossPlaneOrchestrator) unregisterSyncWaiter(reqID string) {
	o.syncMu.Lock()
	if _, existed := o.syncWaiters[reqID]; existed {
		delete(o.syncWaiters, reqID)
		o.recordCompletedSyncLocked(reqID)
	}
	if len(o.syncWaiters) == 0 && o.syncDrained != nil {
		close(o.syncDrained)
		o.syncDrained = nil
	}
	o.syncMu.Unlock()
}

func (o *CrossPlaneOrchestrator) deliverSyncWaiter(reqID, token string, checkToken bool, res protocol.AsyncResult) (bool, error) {
	o.syncMu.Lock()
	rt, ok := o.syncWaiters[reqID]
	if !ok {
		o.syncMu.Unlock()
		return false, nil
	}
	if checkToken && !constantTimeEqual(token, rt.token) {
		o.syncMu.Unlock()
		return false, protocol.ErrUnauthorizedCallback
	}
	delete(o.syncWaiters, reqID)
	o.recordCompletedSyncLocked(reqID)
	if len(o.syncWaiters) == 0 && o.syncDrained != nil {
		close(o.syncDrained)
		o.syncDrained = nil
	}
	o.syncMu.Unlock()

	select {
	case rt.ch <- res:
	default:
	}
	return true, nil
}

func (o *CrossPlaneOrchestrator) cleanupInferRoutes(inferRouteID, frame1RouteID string) {
	o.routeMu.Lock()
	if inferRouteID != "" {
		delete(o.inferRoutes, inferRouteID)
	}
	if frame1RouteID != "" {
		delete(o.frame1Routes, frame1RouteID)
	}
	o.routeMu.Unlock()
}

func (o *CrossPlaneOrchestrator) abortToolRoute(routeID, sessionID string) {
	release := true
	if routeID != "" {
		o.routeMu.Lock()
		if rt, ok := o.toolRoutes[routeID]; ok {
			rt.completed = true
			if rt.timerCancel != nil {
				rt.timerCancel()
				rt.timerCancel = nil
			}
			release = !rt.refReleased
			rt.refReleased = true
			delete(o.toolRoutes, routeID)
		} else {
			release = false
		}
		o.routeMu.Unlock()
	}
	if release && sessionID != "" {
		o.engine.EndToolRequest(sessionID)
	}
}

func (o *CrossPlaneOrchestrator) recordHopSample(ms float64) {
	o.routeMu.Lock()
	o.hopRing.Add(ms)
	o.routeMu.Unlock()
}

func resolveSyncSessionID(syncReq protocol.SyncInferRequest, headerSessionID string) string {
	sessionID := strings.TrimSpace(syncReq.SessionID)
	if sessionID == "" {
		sessionID = strings.TrimSpace(headerSessionID)
	}
	if sessionID == "" && syncReq.Metadata != nil {
		sessionID = strings.TrimSpace(syncReq.Metadata["session_id"])
	}
	return sessionID
}

func buildAsyncFromSync(
	syncReq protocol.SyncInferRequest,
	rawBody []byte,
	endpoint, headerSessionID, validatedActorID string,
	role protocol.ActorRole,
	serverReqID, syncToken, selfBase string,
) (protocol.AsyncInferRequest, error) {
	if syncReq.TurnIndex < 0 || syncReq.MaxTokens < 0 || syncReq.MaxOutputTokens < 0 ||
		syncReq.InputTokensTotal < 0 || syncReq.PrefixTokens < 0 || syncReq.NewlyAppendTokens < 0 || syncReq.EstOutputTokens < 0 {
		return protocol.AsyncInferRequest{}, fmt.Errorf("%w: token counts and turn_index must be non-negative", protocol.ErrInvalidPayload)
	}

	sessionID := resolveSyncSessionID(syncReq, headerSessionID)
	if sessionID == "" {
		return protocol.AsyncInferRequest{}, protocol.ErrEmptySessionID
	}

	inputTokens := syncReq.InputTokensTotal
	if inputTokens == 0 {
		inputTokens = estimateSyncInputTokens(syncReq)
	}
	newlyAppended := syncReq.NewlyAppendTokens
	if newlyAppended == 0 && syncReq.PrefixTokens < inputTokens {
		newlyAppended = inputTokens - syncReq.PrefixTokens
	}
	estOutput := syncReq.EstOutputTokens
	if estOutput == 0 {
		switch {
		case syncReq.MaxOutputTokens > 0:
			estOutput = syncReq.MaxOutputTokens
		case syncReq.MaxTokens > 0:
			estOutput = syncReq.MaxTokens
		default:
			estOutput = 256
		}
	}

	hasTools := syncReq.HasTools || len(syncReq.Tools) > 0 || strings.TrimSpace(syncReq.PrimaryToolName) != ""
	payloadCopy := append(json.RawMessage(nil), rawBody...)
	if syncReq.Stream {
		// Force non-streaming upstream so async workers return a single JSON
		// completion body that xplane wraps cleanly into buffered OpenAI SSE.
		if forced, err := forceNonStreamingPayload(rawBody); err == nil {
			payloadCopy = forced
		}
	}

	asyncReq := protocol.AsyncInferRequest{
		RequestID:         serverReqID,
		SessionID:         sessionID,
		ActorID:           validatedActorID,
		ActorRole:         role,
		TurnIndex:         syncReq.TurnIndex,
		Endpoint:          endpoint,
		Model:             strings.TrimSpace(syncReq.Model),
		PrefixHash:        strings.TrimSpace(syncReq.PrefixHash),
		InputTokensTotal:  inputTokens,
		PrefixTokens:      syncReq.PrefixTokens,
		NewlyAppendTokens: newlyAppended,
		EstOutputTokens:   estOutput,
		PrimaryToolName:   strings.TrimSpace(syncReq.PrimaryToolName),
		HasTools:          hasTools,
		CallbackURL:       selfBase + "/internal/sync-complete/" + serverReqID + "?token=" + syncToken,
		Metadata:          syncReq.Metadata,
		Payload:           payloadCopy,
	}
	if err := asyncReq.Validate(); err != nil {
		return protocol.AsyncInferRequest{}, err
	}
	return asyncReq, nil
}

func forceNonStreamingPayload(raw []byte) (json.RawMessage, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	obj["stream"] = json.RawMessage("false")
	delete(obj, "stream_options")
	return json.Marshal(obj)
}

func estimateSyncInputTokens(req protocol.SyncInferRequest) int {
	chars := 0
	for _, m := range req.Messages {
		chars += len(m.Role)
		if raw, err := json.Marshal(m.Content); err == nil {
			chars += len(raw)
		}
	}
	if req.Input != nil {
		if raw, err := json.Marshal(req.Input); err == nil {
			chars += len(raw)
		}
	}
	est := chars / 4
	if est < 128 {
		return 128
	}
	return est
}

func rewriteJSONObject(raw []byte, updates map[string]any) ([]byte, error) {
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil, err
	}
	if obj == nil {
		obj = make(map[string]json.RawMessage)
	}
	for k, v := range updates {
		enc, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		obj[k] = enc
	}
	return json.Marshal(obj)
}

func (o *CrossPlaneOrchestrator) readBoundedBody(w http.ResponseWriter, r *http.Request) ([]byte, int, error) {
	limited := http.MaxBytesReader(w, r.Body, o.maxBodyBytes)
	raw, err := io.ReadAll(limited)
	_ = r.Body.Close()
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return nil, http.StatusRequestEntityTooLarge, protocol.ErrBodyTooLarge
		}
		return nil, http.StatusBadRequest, fmt.Errorf("%w: %v", protocol.ErrInvalidPayload, err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, http.StatusBadRequest, fmt.Errorf("%w: empty body", protocol.ErrInvalidPayload)
	}
	return raw, 0, nil
}

func postCallbackOnce(ctx context.Context, client *http.Client, targetURL string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	return fmt.Errorf("callback %s returned status %d", targetURL, resp.StatusCode)
}

func forwardClientHeaders(dst, src http.Header, sessionID, actorID string) {
	for _, h := range []string{"Authorization", "Traceparent", "Tracestate", "X-Request-Id", protocol.HeaderActorRole} {
		if v := src.Get(h); v != "" {
			dst.Set(h, v)
		}
	}
	if sessionID != "" {
		dst.Set(protocol.HeaderSessionID, sessionID)
	}
	if actorID != "" {
		dst.Set(protocol.HeaderTargetActor, actorID)
	}
}

func isHopByHopHeader(k string) bool {
	switch strings.ToLower(strings.TrimSpace(k)) {
	case "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
		"proxy-connection", "te", "trailer", "transfer-encoding", "upgrade", "content-length":
		return true
	default:
		return false
	}
}

func copySafeResponseHeaders(dst, src http.Header) {
	connTokens := make(map[string]struct{})
	for _, connVal := range src.Values("Connection") {
		for _, tok := range strings.Split(connVal, ",") {
			if t := strings.ToLower(strings.TrimSpace(tok)); t != "" {
				connTokens[t] = struct{}{}
			}
		}
	}
	for k, vals := range src {
		lk := strings.ToLower(k)
		if isHopByHopHeader(lk) {
			continue
		}
		if _, listed := connTokens[lk]; listed {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func copySafeStringHeaders(dst http.Header, src map[string]string) {
	for k, v := range src {
		if isHopByHopHeader(k) {
			continue
		}
		dst.Set(k, v)
	}
}

func newRandomHex(numBytes int) string {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		panic("xplane: crypto/rand failed: " + err.Error())
	}
	return hex.EncodeToString(buf)
}

func constantTimeEqual(a, b string) bool {
	if len(a) == 0 || len(b) == 0 {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func policyErrorStatus(err error) int {
	switch {
	case errors.Is(err, protocol.ErrMaxSessionsReached):
		return http.StatusTooManyRequests
	case errors.Is(err, protocol.ErrIllegalTransition):
		return http.StatusConflict
	default:
		return http.StatusBadRequest
	}
}

func callbackErrorStatus(err error) int {
	if errors.Is(err, protocol.ErrCallbackDenied) {
		return http.StatusForbidden
	}
	return http.StatusBadRequest
}

func sleepScaledMs(ctx context.Context, virtualMs, scale float64) error {
	if virtualMs <= 0 {
		return nil
	}
	if scale <= 0 {
		scale = 1.0
	}
	d := time.Duration(virtualMs / scale * float64(time.Millisecond))
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func proxyOnlyDurationMs(total, upstream time.Duration) float64 {
	d := total - upstream
	if d < 0 {
		return 0
	}
	return float64(d) / float64(time.Millisecond)
}

func percentileSorted(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
