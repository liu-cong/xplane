// Package protocol defines canonical HTTP headers, domain types, lifecycle
// enums, KV hints, wire payloads, anti-smuggling actor target parsers, and
// callback SSRF policies for xplane.
package protocol

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Canonical HTTP headers exchanged across the inference plane, tool plane, and
// xplane orchestrator.
const (
	HeaderSessionID              = "X-Agent-Session-Id"
	HeaderLegacySessionID        = "X-Session-Id"
	HeaderActorRole              = "X-Actor-Role"
	HeaderTargetActor            = "Ate-Target-Actor"
	HeaderLLMWaitEstimateMs      = "X-LLM-Wait-Estimate-Ms"
	HeaderLLMQueueDepth          = "X-LLM-Queue-Depth"
	HeaderToolWaitEstimateMs     = "X-Tool-Wait-Estimate-Ms"
	HeaderToolQueueDepth         = "X-Tool-Queue-Depth"
	HeaderToolStateful           = "X-Tool-Stateful"
	HeaderToolRouteTarget        = "X-Tool-Route-Target"
	HeaderOrchestratorWakeWaitMs = "X-Orchestrator-Wake-Wait-Ms"
	HeaderBridgeMode             = "X-XPlane-Bridge-Mode"
	HeaderAgentCallID            = "X-Agent-Call-Id"
	HeaderActorName              = "X-Actor-Name"
	HeaderCPOSuspended           = "X-CPO-Suspended"
	HeaderCPOReplayHit           = "X-CPO-Replay-Hit"
	HeaderCPOSuspendRecommended  = "X-CPO-Suspend-Recommended"
	HeaderKVOffloadRecommended   = "X-KV-Offload-Recommended"
	HeaderKVPrewarmDelayMs       = "X-KV-Prewarm-Delay-Ms"
	HeaderToolPredictedName      = "X-Tool-Predicted-Name"
)

// Canonical route targets advertised in HeaderToolRouteTarget.
const (
	RouteTargetSubstrateActor   = "substrate-actor"
	RouteTargetStatelessPodPool = "stateless-pod-pool"
)

// Default thresholds calibrated for 32B-class inference and Agent Substrate
// checkpoint/restore timings.
const (
	DefaultSuspendThresholdMs       = 500.0
	DefaultKVOffloadThresholdMs     = 1500.0
	DefaultKVG3ToolThresholdMs      = 30000.0
	DefaultKVPrefetchMaxEstMs       = 12000.0
	DefaultKVPrefetchLeadFraction   = 0.85
	DefaultKVPrefetchWatchdogWaitMs = 1500.0
	DefaultPrewarmLeadMs            = 400.0
)

// Sentinel errors returned at system boundaries.
var (
	ErrInvalidConfig        = errors.New("protocol: invalid configuration")
	ErrEmptySessionID       = errors.New("protocol: session_id must not be empty")
	ErrEmptyRequestID       = errors.New("protocol: request_id must not be empty")
	ErrEmptyActorID         = errors.New("protocol: actor_id must not be empty")
	ErrEmptyToolName        = errors.New("protocol: tool_name must not be empty")
	ErrEmptyCallbackURL     = errors.New("protocol: callback_url must not be empty")
	ErrInvalidCallbackURL   = errors.New("protocol: callback_url must be a valid http or https URL")
	ErrCallbackDenied       = errors.New("protocol: callback target is denied by SSRF/allowlist policy")
	ErrUnauthorizedCallback = errors.New("protocol: invalid or missing callback authentication token")
	ErrRequestNotFound      = errors.New("protocol: callback route or request not found")
	ErrInvalidSessionState  = errors.New("protocol: invalid session lifecycle state")
	ErrIllegalTransition    = errors.New("protocol: illegal session lifecycle transition")
	ErrInvalidKVTier        = errors.New("protocol: invalid KV tier")
	ErrInvalidKVHintAction  = errors.New("protocol: invalid KV hint action")
	ErrInvalidActorRole     = errors.New("protocol: invalid actor role")
	ErrInvalidPrewarmMode   = errors.New("protocol: invalid prewarm mode")
	ErrInvalidPayload       = errors.New("protocol: invalid request payload")
	ErrBodyTooLarge         = errors.New("protocol: request body exceeds maximum size")
	ErrServiceClosed        = errors.New("protocol: service is closed")
	ErrDraining             = errors.New("protocol: service is draining for shutdown")
	ErrSessionNotFound      = errors.New("protocol: session not found")
	ErrMaxSessionsReached   = errors.New("protocol: maximum tracked session capacity reached")
	ErrInvalidTargetActor   = errors.New("protocol: invalid target actor")
	ErrDuplicateTargetActor = errors.New("protocol: duplicate Ate-Target-Actor headers are not allowed")
	ErrAtespaceDenied       = errors.New("protocol: atespace is not allowlisted")
	ErrCircuitOpen          = errors.New("protocol: control-plane circuit breaker is open")
	ErrSyncTimeout          = errors.New("protocol: timed out waiting for async inference completion")
)

// ActorRole classifies how a sandbox actor participates in the agent loop.
// tool-executor actors run discrete tools and may be suspended during long LLM
// waits; in-actor-agent actors host the harness loop itself and must never be
// suspended mid-LLM wait.
type ActorRole string

const (
	ActorRoleToolExecutor ActorRole = "tool-executor"
	ActorRoleInActorAgent ActorRole = "in-actor-agent"
)

// Valid reports whether r is a recognized ActorRole.
func (r ActorRole) Valid() bool {
	switch r {
	case ActorRoleToolExecutor, ActorRoleInActorAgent:
		return true
	default:
		return false
	}
}

// PrewarmMode selects when a suspended actor is woken after O1 suspension.
type PrewarmMode string

const (
	// PrewarmModeFrame1 wakes actors on early Frame-1 tool_call callbacks (O2, default for Topology 2).
	PrewarmModeFrame1 PrewarmMode = "frame1"
	// PrewarmModeOpenLoopTimer schedules actor wake at max(0, E[T_llm_ms] - PrewarmLeadMs).
	PrewarmModeOpenLoopTimer PrewarmMode = "open-loop-timer"
	// PrewarmModeDemandWake wakes the actor as soon as detached upstream inference completes.
	PrewarmModeDemandWake PrewarmMode = "demand-wake"
)

// Valid reports whether m is a recognized PrewarmMode.
func (m PrewarmMode) Valid() bool {
	switch m {
	case PrewarmModeFrame1, PrewarmModeOpenLoopTimer, PrewarmModeDemandWake:
		return true
	default:
		return false
	}
}

// ActorState models the live compute residency state of a stateful sandbox actor.
type ActorState string

const (
	ActorStateRunning   ActorState = "RUNNING"
	ActorStateResuming  ActorState = "RESUMING"
	ActorStateSuspended ActorState = "SUSPENDED"
	ActorStateDeleted   ActorState = "DELETED"
)

// Valid reports whether a is a recognized ActorState.
func (a ActorState) Valid() bool {
	switch a {
	case ActorStateRunning, ActorStateResuming, ActorStateSuspended, ActorStateDeleted:
		return true
	default:
		return false
	}
}

// SessionLifecycleState represents the explicit lifecycle state of an agent
// session across both inference and tool execution planes.
type SessionLifecycleState string

const (
	SessionStateOpen    SessionLifecycleState = "open"
	SessionStateIdle    SessionLifecycleState = "idle"
	SessionStateArchive SessionLifecycleState = "archive"
	SessionStateDelete  SessionLifecycleState = "delete"
)

// Valid reports whether s is a recognized SessionLifecycleState.
func (s SessionLifecycleState) Valid() bool {
	switch s {
	case SessionStateOpen, SessionStateIdle, SessionStateArchive, SessionStateDelete:
		return true
	default:
		return false
	}
}

// IsTerminal reports whether s is the absorbing delete state.
func (s SessionLifecycleState) IsTerminal() bool {
	return s == SessionStateDelete
}

// CanTransitionTo enforces the session lifecycle state transition table.
// SessionStateDelete is absorbing; active and sleeping states may transition to
// any valid target state.
func (s SessionLifecycleState) CanTransitionTo(next SessionLifecycleState) bool {
	if !next.Valid() {
		return false
	}
	if s == "" {
		return true
	}
	if s == SessionStateDelete {
		return next == SessionStateDelete
	}
	return s.Valid()
}

// KVTier represents the storage tier where a session's KV cache blocks reside.
type KVTier string

const (
	KVTierHBM     KVTier = "HBM"
	KVTierDRAM    KVTier = "DRAM"
	KVTierG3      KVTier = "G3"
	KVTierEvicted KVTier = "EVICTED"
)

// Valid reports whether t is a recognized KVTier.
func (t KVTier) Valid() bool {
	switch t {
	case KVTierHBM, KVTierDRAM, KVTierG3, KVTierEvicted:
		return true
	default:
		return false
	}
}

// KVHintAction names an advisory KV cache tiering directive dispatched to the
// inference plane.
type KVHintAction string

const (
	KVHintRetain   KVHintAction = "kv.retain"
	KVHintMove     KVHintAction = "kv.move"
	KVHintPrefetch KVHintAction = "kv.prefetch"
	KVHintRelease  KVHintAction = "kv.release"
)

// Valid reports whether a is a recognized KVHintAction.
func (a KVHintAction) Valid() bool {
	switch a {
	case KVHintRetain, KVHintMove, KVHintPrefetch, KVHintRelease:
		return true
	default:
		return false
	}
}

// KVHint is the wire payload dispatched by xplane on POST /v1/kv/{id}/offload
// and POST /v1/kv/{id}/prefetch.
type KVHint struct {
	SessionID   string       `json:"session_id"`
	Action      KVHintAction `json:"action"`
	SourceTier  KVTier       `json:"source_tier,omitempty"`
	TargetTier  KVTier       `json:"target_tier,omitempty"`
	BlockHashes []uint64     `json:"block_hashes,omitempty"`
	Reason      string       `json:"reason,omitempty"`
	TurnIndex   int          `json:"turn_index,omitempty"`
	Timestamp   time.Time    `json:"timestamp"`
}

// Validate checks KVHint boundary invariants.
func (h KVHint) Validate() error {
	if strings.TrimSpace(h.SessionID) == "" {
		return ErrEmptySessionID
	}
	if !h.Action.Valid() {
		return fmt.Errorf("%w: %q", ErrInvalidKVHintAction, h.Action)
	}
	if h.SourceTier != "" && !h.SourceTier.Valid() {
		return fmt.Errorf("%w: source_tier %q", ErrInvalidKVTier, h.SourceTier)
	}
	if h.TargetTier != "" && !h.TargetTier.Valid() {
		return fmt.Errorf("%w: target_tier %q", ErrInvalidKVTier, h.TargetTier)
	}
	return nil
}

// AsyncInferRequest is submitted to the async inference gateway via
// POST /v1/inference/background.
type AsyncInferRequest struct {
	RequestID         string            `json:"request_id"`
	SessionID         string            `json:"session_id"`
	ActorID           string            `json:"actor_id,omitempty"`
	ActorRole         ActorRole         `json:"actor_role,omitempty"`
	TurnIndex         int               `json:"turn_index"`
	Endpoint          string            `json:"endpoint,omitempty"`
	Model             string            `json:"model,omitempty"`
	PrefixHash        string            `json:"prefix_hash,omitempty"`
	InputTokensTotal  int               `json:"input_tokens_total,omitempty"`
	PrefixTokens      int               `json:"prefix_tokens,omitempty"`
	NewlyAppendTokens int               `json:"newly_append_tokens,omitempty"`
	EstOutputTokens   int               `json:"est_output_tokens,omitempty"`
	PrimaryToolName   string            `json:"primary_tool_name,omitempty"`
	HasTools          bool              `json:"has_tools,omitempty"`
	CallbackURL       string            `json:"callback_url"`
	Frame1CallbackURL string            `json:"frame1_callback_url,omitempty"`
	Metadata          map[string]string `json:"metadata,omitempty"`
	Payload           json.RawMessage   `json:"payload,omitempty"`
}

// Validate checks required fields, numeric bounds, and URL invariants on
// AsyncInferRequest.
func (r AsyncInferRequest) Validate() error {
	if strings.TrimSpace(r.RequestID) == "" {
		return ErrEmptyRequestID
	}
	if strings.TrimSpace(r.SessionID) == "" {
		return ErrEmptySessionID
	}
	if r.ActorRole != "" && !r.ActorRole.Valid() {
		return fmt.Errorf("%w: %q", ErrInvalidActorRole, r.ActorRole)
	}
	if err := ValidateHTTPURL(r.CallbackURL); err != nil {
		return err
	}
	if strings.TrimSpace(r.Frame1CallbackURL) != "" {
		if err := ValidateHTTPURL(r.Frame1CallbackURL); err != nil {
			return fmt.Errorf("frame1_%w", err)
		}
	}
	if r.TurnIndex < 0 || r.InputTokensTotal < 0 || r.PrefixTokens < 0 || r.NewlyAppendTokens < 0 || r.EstOutputTokens < 0 {
		return fmt.Errorf("%w: turn_index and token counts must be non-negative", ErrInvalidPayload)
	}
	return nil
}

// SyncChatMessage represents one message in an OpenAI /v1/chat/completions
// request body.
type SyncChatMessage struct {
	Role    string `json:"role"`
	Content any    `json:"content"`
}

// SyncInferRequest extracts routing and estimation metadata from standard
// synchronous OpenAI /v1/chat/completions or /v1/responses payloads while the
// full raw JSON body is forwarded verbatim in AsyncInferRequest.Payload.
type SyncInferRequest struct {
	RequestID         string            `json:"request_id,omitempty"`
	SessionID         string            `json:"session_id,omitempty"`
	ActorID           string            `json:"actor_id,omitempty"`
	ActorRole         ActorRole         `json:"actor_role,omitempty"`
	TurnIndex         int               `json:"turn_index,omitempty"`
	Model             string            `json:"model,omitempty"`
	Stream            bool              `json:"stream,omitempty"`
	Messages          []SyncChatMessage `json:"messages,omitempty"`
	Input             any               `json:"input,omitempty"`
	MaxTokens         int               `json:"max_tokens,omitempty"`
	MaxOutputTokens   int               `json:"max_output_tokens,omitempty"`
	PrefixHash        string            `json:"prefix_hash,omitempty"`
	InputTokensTotal  int               `json:"input_tokens_total,omitempty"`
	PrefixTokens      int               `json:"prefix_tokens,omitempty"`
	NewlyAppendTokens int               `json:"newly_append_tokens,omitempty"`
	EstOutputTokens   int               `json:"est_output_tokens,omitempty"`
	PrimaryToolName   string            `json:"primary_tool_name,omitempty"`
	HasTools          bool              `json:"has_tools,omitempty"`
	Tools             []any             `json:"tools,omitempty"`
	Metadata          map[string]string `json:"metadata,omitempty"`
}

// PubSubPushMessage is the inner message object of a GCP Pub/Sub HTTP Push
// request emitted by llm-d-async.
type PubSubPushMessage struct {
	Data        string            `json:"data"`
	MessageID   string            `json:"messageId"`
	Attributes  map[string]string `json:"attributes,omitempty"`
	PublishTime string            `json:"publishTime"`
}

// PubSubPushEnvelope is the HTTP POST JSON envelope delivered by GCP Pub/Sub
// Push subscriptions.
type PubSubPushEnvelope struct {
	Message      PubSubPushMessage `json:"message"`
	Subscription string            `json:"subscription"`
}

// ResultMessage matches the llm-d/llm-d-async api@v1.1.0 result wire schema
// published to the results queue. Payload carries the raw upstream HTTP
// response body (for example an OpenAI chat.completion or response JSON).
type ResultMessage struct {
	ID              string            `json:"id"`
	StatusCode      int               `json:"status_code"`
	Payload         string            `json:"payload,omitempty"`
	PayloadEncoding string            `json:"payload_encoding,omitempty"`
	ContentType     string            `json:"content_type,omitempty"`
	Headers         map[string]string `json:"headers,omitempty"`
	ErrorCode       string            `json:"error_code,omitempty"`
	ErrorMessage    string            `json:"error_message,omitempty"`
}

// DecodePayload returns the decoded upstream response body bytes, honoring
// PayloadEncoding. An empty Payload returns nil, nil (valid for transport or
// deadline errors such as DEADLINE_EXCEEDED).
func (r ResultMessage) DecodePayload() ([]byte, error) {
	if r.Payload == "" {
		return nil, nil
	}
	switch strings.ToLower(strings.TrimSpace(r.PayloadEncoding)) {
	case "", "utf-8", "utf8", "json", "raw":
		return []byte(r.Payload), nil
	case "base64":
		decoded, err := base64.StdEncoding.DecodeString(r.Payload)
		if err != nil {
			return nil, fmt.Errorf("%w: decode base64 payload: %v", ErrInvalidPayload, err)
		}
		return decoded, nil
	default:
		return nil, fmt.Errorf("%w: unsupported payload_encoding %q", ErrInvalidPayload, r.PayloadEncoding)
	}
}

// AsyncResult holds the normalized completion result relayed to a bridged
// synchronous client (or parsed from a direct async completion callback).
type AsyncResult struct {
	RequestID    string            `json:"request_id,omitempty"`
	SessionID    string            `json:"session_id,omitempty"`
	StatusCode   int               `json:"status_code"`
	ContentType  string            `json:"content_type,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
	RawBody      []byte            `json:"-"`
	FinishReason string            `json:"finish_reason,omitempty"`
	KVTierAfter  KVTier            `json:"kv_tier_after,omitempty"`
	ErrorCode    string            `json:"error_code,omitempty"`
	ErrorMessage string            `json:"error_message,omitempty"`
}

// Frame1Notification is POSTed early during LLM decode when the model emits
// its first tool_call frame so xplane can overlap actor wake with decode tail.
// Note: actor identity is always resolved from xplane's server-side session
// binding; any client-supplied actor_id is ignored for security.
type Frame1Notification struct {
	RequestID string `json:"request_id,omitempty"`
	SessionID string `json:"session_id"`
	TurnIndex int    `json:"turn_index"`
	ToolName  string `json:"tool_name"`
	Stateful  bool   `json:"stateful"`
}

// Validate checks Frame1Notification boundary invariants.
func (n Frame1Notification) Validate() error {
	if strings.TrimSpace(n.SessionID) == "" {
		return ErrEmptySessionID
	}
	if n.TurnIndex < 0 {
		return fmt.Errorf("%w: turn_index must be non-negative", ErrInvalidPayload)
	}
	return nil
}

// ToolExecRequest is submitted to the async tool executor via
// POST /v1/tools/execute.
type ToolExecRequest struct {
	RequestID   string            `json:"request_id"`
	SessionID   string            `json:"session_id"`
	ActorID     string            `json:"actor_id,omitempty"`
	ActorRole   ActorRole         `json:"actor_role,omitempty"`
	TurnIndex   int               `json:"turn_index"`
	ToolName    string            `json:"tool_name"`
	ArgsJSON    string            `json:"args_json,omitempty"`
	CallbackURL string            `json:"callback_url"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// Validate checks ToolExecRequest boundary invariants.
func (r ToolExecRequest) Validate() error {
	if strings.TrimSpace(r.RequestID) == "" {
		return ErrEmptyRequestID
	}
	if strings.TrimSpace(r.SessionID) == "" {
		return ErrEmptySessionID
	}
	if strings.TrimSpace(r.ToolName) == "" {
		return ErrEmptyToolName
	}
	if r.ActorRole != "" && !r.ActorRole.Valid() {
		return fmt.Errorf("%w: %q", ErrInvalidActorRole, r.ActorRole)
	}
	if err := ValidateHTTPURL(r.CallbackURL); err != nil {
		return err
	}
	if r.TurnIndex < 0 {
		return fmt.Errorf("%w: turn_index must be non-negative", ErrInvalidPayload)
	}
	return nil
}

// ToolExecResult is POSTed asynchronously to ToolExecRequest.CallbackURL when
// tool execution finishes.
type ToolExecResult struct {
	RequestID       string  `json:"request_id"`
	SessionID       string  `json:"session_id"`
	ActorID         string  `json:"actor_id,omitempty"`
	TurnIndex       int     `json:"turn_index"`
	ToolName        string  `json:"tool_name"`
	RouteTarget     string  `json:"route_target,omitempty"`
	Stateful        bool    `json:"stateful"`
	NodeAffinityHit bool    `json:"node_affinity_hit,omitempty"`
	ExecDurationMs  float64 `json:"exec_duration_ms,omitempty"`
	WakeWaitMs      float64 `json:"wake_wait_ms,omitempty"`
	WasPrewarmed    bool    `json:"was_prewarmed,omitempty"`
	Output          string  `json:"output,omitempty"`
	ErrorMessage    string  `json:"error_message,omitempty"`
}

// SessionStateRequest updates a session's lifecycle state across both planes.
type SessionStateRequest struct {
	State     SessionLifecycleState `json:"state"`
	ActorID   string                `json:"actor_id,omitempty"`
	ActorRole ActorRole             `json:"actor_role,omitempty"`
	TurnIndex int                   `json:"turn_index,omitempty"`
	Reason    string                `json:"reason,omitempty"`
	Source    string                `json:"source,omitempty"`
}

// Validate checks SessionStateRequest boundary invariants.
func (r SessionStateRequest) Validate() error {
	if !r.State.Valid() {
		return fmt.Errorf("%w: %q", ErrInvalidSessionState, r.State)
	}
	if r.ActorRole != "" && !r.ActorRole.Valid() {
		return fmt.Errorf("%w: %q", ErrInvalidActorRole, r.ActorRole)
	}
	if r.TurnIndex < 0 {
		return fmt.Errorf("%w: turn_index must be non-negative", ErrInvalidPayload)
	}
	return nil
}

// ActorActionRequest triggers explicit suspend or prewarm calls on the tool
// plane.
type ActorActionRequest struct {
	SessionID string `json:"session_id,omitempty"`
	Reason    string `json:"reason,omitempty"`
	ToolName  string `json:"tool_name,omitempty"`
	TurnIndex int    `json:"turn_index,omitempty"`
}

// BindSessionRequest explicitly registers a session-to-actor binding on the
// admin plane.
type BindSessionRequest struct {
	ActorID   string    `json:"actor_id"`
	ActorRole ActorRole `json:"actor_role"`
}

// Validate verifies BindSessionRequest fields.
func (r BindSessionRequest) Validate() error {
	if _, err := ParseTargetActor(r.ActorID); err != nil {
		return err
	}
	if !r.ActorRole.Valid() {
		return fmt.Errorf("%w: %q", ErrInvalidActorRole, r.ActorRole)
	}
	return nil
}

// AutoscalerSignals summarizes live and rolling-peak queue pressure across both
// async planes together with recommended replica counts for KEDA/HPA consumers.
type AutoscalerSignals struct {
	InferQueueDepth         int  `json:"infer_queue_depth"`
	ToolQueueDepth          int  `json:"tool_queue_depth"`
	PeakInferQueueDepth     int  `json:"peak_infer_queue_depth"`
	PeakToolQueueDepth      int  `json:"peak_tool_queue_depth"`
	RecommendedGPUReplicas  int  `json:"recommended_gpu_replicas"`
	RecommendedActorWorkers int  `json:"recommended_actor_workers"`
	InferDegraded           bool `json:"infer_degraded,omitempty"`
	ToolDegraded            bool `json:"tool_degraded,omitempty"`
}

// ValidateHTTPURL checks that raw is a non-empty http or https URL with a host
// and no embedded userinfo credentials.
func ValidateHTTPURL(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ErrEmptyCallbackURL
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil {
		return fmt.Errorf("%w: %q", ErrInvalidCallbackURL, raw)
	}
	return nil
}

// ParseNonNegativeFloat parses a strict finite, non-negative float64 header value.
func ParseNonNegativeFloat(raw string) (float64, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return 0, false
	}
	return v, true
}
