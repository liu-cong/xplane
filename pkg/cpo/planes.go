package cpo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/liu-cong/xplane/pkg/policy"
	"github.com/liu-cong/xplane/pkg/protocol"
)

// InferMode selects how xplane invokes upstream LLM inference.
type InferMode string

const (
	// InferModeAsyncGateway is Topology 2: submits to an async inference gateway
	// via POST /v1/inference/background with 202 + completion callbacks.
	InferModeAsyncGateway InferMode = "async-gateway"
	// InferModeDirectSync is Topology 1: forwards /v1/chat/completions and
	// /v1/responses directly to vLLM / llm-d-router.
	InferModeDirectSync InferMode = "direct-sync"
)

// Valid reports whether m is a recognized InferMode.
func (m InferMode) Valid() bool {
	switch m {
	case InferModeAsyncGateway, InferModeDirectSync:
		return true
	default:
		return false
	}
}

// ActorBackend selects the Plane A actor lifecycle driver.
type ActorBackend string

const (
	// ActorBackendToolExecutor is Topology 2: calls /v1/actors/{id}/{suspend,prewarm}
	// and /v1/tools/execute on an async tool_executor plane.
	ActorBackendToolExecutor ActorBackend = "tool-executor"
	// ActorBackendKubectlATE is Topology 1: invokes shell-free `kubectl ate`
	// suspend/resume commands (or optional HTTP wake template).
	ActorBackendKubectlATE ActorBackend = "kubectl-ate"
	// ActorBackendATEAPIHTTP is Topology 1: drives an ateapi HTTP bridge.
	ActorBackendATEAPIHTTP ActorBackend = "ateapi-http"
	// ActorBackendATEAPIGRPC is Topology 1: calls substrate.ateapi.v1.Control
	// directly over gRPC with CA/mTLS and projected SA JWT bearer tokens.
	ActorBackendATEAPIGRPC ActorBackend = "ateapi-grpc"
)

// Valid reports whether b is a recognized ActorBackend.
func (b ActorBackend) Valid() bool {
	switch b {
	case ActorBackendToolExecutor, ActorBackendKubectlATE, ActorBackendATEAPIHTTP, ActorBackendATEAPIGRPC:
		return true
	default:
		return false
	}
}

// KVBackend selects the Plane B KV cache tiering driver.
type KVBackend string

const (
	// KVBackendKVAPI is Topology 2: calls POST /v1/kv/{id}/{offload,prefetch}.
	KVBackendKVAPI KVBackend = "kv-api"
	// KVBackendSessionControl is Topology 1: calls llm-d-router SessionControlAPI
	// (/v1alpha/sessions/{id}/{archive,prefetch}).
	KVBackendSessionControl KVBackend = "session-control"
)

// Valid reports whether b is a recognized KVBackend.
func (b KVBackend) Valid() bool {
	switch b {
	case KVBackendKVAPI, KVBackendSessionControl:
		return true
	default:
		return false
	}
}

// Sentinel errors returned by pluggable plane adapters.
var (
	ErrUnsupportedOperation = errors.New("cpo: operation not supported by configured backend")
	ErrActorGone            = errors.New("cpo: actor not found or already reaped")
	ErrResourceExhausted    = errors.New("cpo: actor backend resource exhausted")
)

// UpstreamResponse carries a bounded HTTP response from a backend plane.
type UpstreamResponse struct {
	StatusCode int
	Headers    http.Header
	Body       []byte
}

// PreRequestInput carries request metadata passed to optional router-plugin
// PreRequest latency prediction hooks in Topology 1 direct-sync mode.
type PreRequestInput struct {
	SessionID       string
	Model           string
	InputTokens     int
	PrefixTokens    int
	AppendTokens    int
	EstOutputTokens int
	QueueDepth      int
	RawBody         []byte
}

// LLMPrediction mirrors cross-plane-always-on-poc/router-plugin LLMPrediction.
type LLMPrediction struct {
	EstimatedMs float64 `json:"estimated_ms"`
	BucketKey   string  `json:"bucket_key,omitempty"`
}

// PreRequestHints holds advisory LLM wait-time predictions emitted before
// direct-sync upstream dispatch.
type PreRequestHints struct {
	Prediction         LLMPrediction     `json:"prediction"`
	QueueDepth         int               `json:"queue_depth"`
	SuspendRecommended bool              `json:"suspend_recommended"`
	Headers            map[string]string `json:"headers"`
}

// ToolPrediction mirrors cross-plane-always-on-poc/router-plugin ToolPrediction.
type ToolPrediction struct {
	EstimatedMs  float64 `json:"estimated_ms"`
	DominantTool string  `json:"dominant_tool,omitempty"`
}

// ResponseCompleteHints holds advisory post-LLM tool-wait and KV-offload hints
// emitted after direct-sync upstream completion.
type ResponseCompleteHints struct {
	ToolNames            []string          `json:"tool_names"`
	Prediction           ToolPrediction    `json:"prediction"`
	KVOffloadRecommended bool              `json:"kv_offload_recommended"`
	KVPrewarmDelayMs     float64           `json:"kv_prewarm_delay_ms"`
	Headers              map[string]string `json:"headers"`
}

// Frame1ToolCallInfo carries metadata extracted from the first tool call frame
// observed on a streaming SSE inference response.
type Frame1ToolCallInfo struct {
	ToolName string
	Stateful bool
}

// StreamingInferencePlane is an optional extension of InferencePlane that tees
// upstream SSE streams while firing an immediate Frame-1 callback on the first
// detected tool call delta.
type StreamingInferencePlane interface {
	InvokeSyncStream(
		ctx context.Context,
		reqURI string,
		body []byte,
		inHeaders http.Header,
		extraHeaders map[string]string,
		sessionID, actorID string,
		onFrame1 func(Frame1ToolCallInfo),
	) (UpstreamResponse, error)
}

// InferencePlane abstracts LLM inference dispatch across Topology 2
// (HTTPAsyncInferencePlane) and Topology 1 (DirectSyncInferencePlane).
type InferencePlane interface {
	IsDirectSync() bool
	SubmitAsync(ctx context.Context, body []byte, inHeaders http.Header, sessionID, actorID string) (UpstreamResponse, error)
	PreRequest(ctx context.Context, input PreRequestInput) (PreRequestHints, error)
	InvokeSync(ctx context.Context, reqURI string, body []byte, inHeaders http.Header, extraHeaders map[string]string, sessionID, actorID string) (UpstreamResponse, error)
	ResponseComplete(ctx context.Context, input PreRequestInput, respBody []byte) (ResponseCompleteHints, error)
	NotifySessionState(ctx context.Context, sessionID string, body []byte, inHeaders http.Header, actorID string) (int, error)
	DeleteSession(ctx context.Context, sessionID string, body []byte) error
	Signals(ctx context.Context) (protocol.AutoscalerSignals, error)
}

// ActorPlane abstracts Plane A actor lifecycle control across Topology 2
// (HTTPToolExecutorActorPlane) and Topology 1 (KubectlATEActorPlane /
// ATEAPIHTTPActorPlane).
type ActorPlane interface {
	SuspendActor(ctx context.Context, actorID string, req protocol.ActorActionRequest) error
	ResumeActor(ctx context.Context, actorID string, req protocol.ActorActionRequest) error
	SubmitTool(ctx context.Context, body []byte, inHeaders http.Header, sessionID, actorID string) (UpstreamResponse, error)
	NotifySessionState(ctx context.Context, sessionID string, body []byte, inHeaders http.Header, actorID string) (int, error)
	DeleteSession(ctx context.Context, sessionID string, body []byte) error
	Signals(ctx context.Context) (protocol.AutoscalerSignals, error)
}

// KVPlane abstracts Plane B KV cache tiering actions across Topology 2
// (HTTPKVPlane) and Topology 1 (SessionControlKVPlane).
type KVPlane interface {
	OffloadKV(ctx context.Context, sessionID string, hint protocol.KVHint) error
	PrefetchKV(ctx context.Context, sessionID string, hint protocol.KVHint) error
}

// controlHTTPHelper encapsulates breaker-guarded advisory HTTP control calls.
type controlHTTPHelper struct {
	client     *http.Client
	timeout    time.Duration
	onFailOpen func()
}

func (h controlHTTPHelper) postJSON(
	ctx context.Context,
	cb *policy.CircuitBreaker,
	targetURL string,
	body []byte,
	extraHeaders map[string]string,
) error {
	var gen uint64
	if cb != nil {
		var allowed bool
		allowed, gen = cb.Allow()
		if !allowed {
			if h.onFailOpen != nil {
				h.onFailOpen()
			}
			return protocol.ErrCircuitOpen
		}
	}
	reqCtx := ctx
	var cancel context.CancelFunc
	if h.timeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, h.timeout)
		defer cancel()
	}

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		if cb != nil {
			cb.ReleaseProbe(gen)
		}
		if h.onFailOpen != nil {
			h.onFailOpen()
		}
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			if cb != nil {
				cb.ReleaseProbe(gen)
			}
			return err
		}
		if cb != nil {
			cb.RecordFailure(gen)
		}
		if h.onFailOpen != nil {
			h.onFailOpen()
		}
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if cb != nil {
			cb.RecordSuccess(gen)
		}
		return nil
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		if cb != nil {
			cb.ReleaseProbe(gen)
		}
		return fmt.Errorf("%w: %w", ErrResourceExhausted, &controlStatusError{statusCode: resp.StatusCode, targetURL: targetURL})
	}
	if resp.StatusCode >= 500 {
		if cb != nil {
			cb.RecordFailure(gen)
		}
		if h.onFailOpen != nil {
			h.onFailOpen()
		}
		return &controlStatusError{statusCode: resp.StatusCode, targetURL: targetURL}
	}
	if cb != nil {
		cb.ReleaseProbe(gen)
	}
	return &controlStatusError{statusCode: resp.StatusCode, targetURL: targetURL}
}

func (h controlHTTPHelper) getStatus(
	ctx context.Context,
	cb *policy.CircuitBreaker,
	targetURL string,
	extraHeaders map[string]string,
) error {
	var gen uint64
	if cb != nil {
		var allowed bool
		allowed, gen = cb.Allow()
		if !allowed {
			if h.onFailOpen != nil {
				h.onFailOpen()
			}
			return protocol.ErrCircuitOpen
		}
	}
	reqCtx := ctx
	var cancel context.CancelFunc
	if h.timeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, h.timeout)
		defer cancel()
	}

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
	if err != nil {
		if cb != nil {
			cb.ReleaseProbe(gen)
		}
		if h.onFailOpen != nil {
			h.onFailOpen()
		}
		return err
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	resp, err := h.client.Do(req)
	if err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			if cb != nil {
				cb.ReleaseProbe(gen)
			}
			return err
		}
		if cb != nil {
			cb.RecordFailure(gen)
		}
		if h.onFailOpen != nil {
			h.onFailOpen()
		}
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		if cb != nil {
			cb.RecordSuccess(gen)
		}
		return nil
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		if cb != nil {
			cb.ReleaseProbe(gen)
		}
		return fmt.Errorf("%w: %w", ErrResourceExhausted, &controlStatusError{statusCode: resp.StatusCode, targetURL: targetURL})
	}
	if resp.StatusCode >= 500 {
		if cb != nil {
			cb.RecordFailure(gen)
		}
		if h.onFailOpen != nil {
			h.onFailOpen()
		}
		return &controlStatusError{statusCode: resp.StatusCode, targetURL: targetURL}
	}
	if cb != nil {
		cb.ReleaseProbe(gen)
	}
	return &controlStatusError{statusCode: resp.StatusCode, targetURL: targetURL}
}

func (h controlHTTPHelper) getJSON(ctx context.Context, targetURL string, dst any) error {
	reqCtx := ctx
	var cancel context.CancelFunc
	if h.timeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, h.timeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
	if err != nil {
		return err
	}
	resp, err := h.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("GET %s returned status %d", targetURL, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(dst)
}

func doBoundedPost(
	ctx context.Context,
	client *http.Client,
	maxBodyBytes int64,
	targetURL string,
	body []byte,
	inHeaders http.Header,
	extraHeaders map[string]string,
	sessionID, actorID string,
) (UpstreamResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return UpstreamResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	forwardClientHeaders(req.Header, inHeaders, sessionID, actorID)
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return UpstreamResponse{}, err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	if err != nil {
		return UpstreamResponse{StatusCode: resp.StatusCode, Headers: resp.Header.Clone()}, err
	}
	if int64(len(respBody)) > maxBodyBytes {
		return UpstreamResponse{StatusCode: http.StatusBadGateway}, protocol.ErrBodyTooLarge
	}
	return UpstreamResponse{
		StatusCode: resp.StatusCode,
		Headers:    resp.Header.Clone(),
		Body:       respBody,
	}, nil
}

// HTTPAsyncInferencePlane is the default Topology 2 InferencePlane targeting
// an async inference gateway (POST /v1/inference/background, /v1/sessions/{id}/state, /v1/signals).
type HTTPAsyncInferencePlane struct {
	baseURL      string
	httpClient   *http.Client
	maxBodyBytes int64
	breaker      *policy.CircuitBreaker
	ctrl         controlHTTPHelper
}

// NewHTTPAsyncInferencePlane validates baseURL and constructs the Topology 2 InferencePlane.
func NewHTTPAsyncInferencePlane(
	baseURL string,
	httpClient *http.Client,
	maxBodyBytes int64,
	breaker *policy.CircuitBreaker,
	ctrl controlHTTPHelper,
) (*HTTPAsyncInferencePlane, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if err := protocol.ValidateHTTPURL(trimmed); err != nil {
		return nil, fmt.Errorf("%w: infer_gateway_url: %v", protocol.ErrInvalidConfig, err)
	}
	if maxBodyBytes <= 0 {
		maxBodyBytes = defaultMaxRequestBodyBytes
	}
	return &HTTPAsyncInferencePlane{
		baseURL:      trimmed,
		httpClient:   httpClient,
		maxBodyBytes: maxBodyBytes,
		breaker:      breaker,
		ctrl:         ctrl,
	}, nil
}

func (p *HTTPAsyncInferencePlane) IsDirectSync() bool { return false }

func (p *HTTPAsyncInferencePlane) SubmitAsync(
	ctx context.Context,
	body []byte,
	inHeaders http.Header,
	sessionID, actorID string,
) (UpstreamResponse, error) {
	return doBoundedPost(ctx, p.httpClient, p.maxBodyBytes, p.baseURL+"/v1/inference/background", body, inHeaders, nil, sessionID, actorID)
}

func (p *HTTPAsyncInferencePlane) PreRequest(context.Context, PreRequestInput) (PreRequestHints, error) {
	return PreRequestHints{}, nil
}

func (p *HTTPAsyncInferencePlane) InvokeSync(context.Context, string, []byte, http.Header, map[string]string, string, string) (UpstreamResponse, error) {
	return UpstreamResponse{}, fmt.Errorf("%w: InvokeSync requires direct-sync infer mode", ErrUnsupportedOperation)
}

func (p *HTTPAsyncInferencePlane) ResponseComplete(context.Context, PreRequestInput, []byte) (ResponseCompleteHints, error) {
	return ResponseCompleteHints{}, nil
}

func (p *HTTPAsyncInferencePlane) NotifySessionState(
	ctx context.Context,
	sessionID string,
	body []byte,
	inHeaders http.Header,
	actorID string,
) (int, error) {
	path := "/v1/sessions/" + url.PathEscape(sessionID) + "/state"
	resp, err := doBoundedPost(ctx, p.httpClient, p.maxBodyBytes, p.baseURL+path, body, inHeaders, nil, sessionID, actorID)
	return resp.StatusCode, err
}

func (p *HTTPAsyncInferencePlane) DeleteSession(ctx context.Context, sessionID string, body []byte) error {
	target := p.baseURL + "/v1/sessions/" + url.PathEscape(sessionID) + "/state"
	return p.ctrl.postJSON(ctx, p.breaker, target, body, nil)
}

func (p *HTTPAsyncInferencePlane) Signals(ctx context.Context) (protocol.AutoscalerSignals, error) {
	var sig protocol.AutoscalerSignals
	err := p.ctrl.getJSON(ctx, p.baseURL+"/v1/signals", &sig)
	return sig, err
}

// HTTPToolExecutorActorPlane is the default Topology 2 ActorPlane targeting
// an async tool_executor service (/v1/actors/{id}/{suspend,prewarm}, /v1/tools/execute).
type HTTPToolExecutorActorPlane struct {
	baseURL        string
	httpClient     *http.Client
	maxBodyBytes   int64
	suspendBreaker *policy.CircuitBreaker
	resumeBreaker  *policy.CircuitBreaker
	ctrl           controlHTTPHelper
}

// NewHTTPToolExecutorActorPlane validates baseURL and constructs the Topology 2 ActorPlane.
func NewHTTPToolExecutorActorPlane(
	baseURL string,
	httpClient *http.Client,
	maxBodyBytes int64,
	suspendBreaker *policy.CircuitBreaker,
	resumeBreaker *policy.CircuitBreaker,
	ctrl controlHTTPHelper,
) (*HTTPToolExecutorActorPlane, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if err := protocol.ValidateHTTPURL(trimmed); err != nil {
		return nil, fmt.Errorf("%w: tool_executor_url: %v", protocol.ErrInvalidConfig, err)
	}
	if maxBodyBytes <= 0 {
		maxBodyBytes = defaultMaxRequestBodyBytes
	}
	return &HTTPToolExecutorActorPlane{
		baseURL:        trimmed,
		httpClient:     httpClient,
		maxBodyBytes:   maxBodyBytes,
		suspendBreaker: suspendBreaker,
		resumeBreaker:  resumeBreaker,
		ctrl:           ctrl,
	}, nil
}

func (p *HTTPToolExecutorActorPlane) SuspendActor(ctx context.Context, actorID string, req protocol.ActorActionRequest) error {
	payload, err := json.Marshal(req)
	if err != nil {
		return err
	}
	target := p.baseURL + "/v1/actors/" + url.PathEscape(actorID) + "/suspend"
	return p.ctrl.postJSON(ctx, p.suspendBreaker, target, payload, nil)
}

func (p *HTTPToolExecutorActorPlane) ResumeActor(ctx context.Context, actorID string, req protocol.ActorActionRequest) error {
	payload, err := json.Marshal(req)
	if err != nil {
		return err
	}
	target := p.baseURL + "/v1/actors/" + url.PathEscape(actorID) + "/prewarm"
	return p.ctrl.postJSON(ctx, p.resumeBreaker, target, payload, nil)
}

func (p *HTTPToolExecutorActorPlane) SubmitTool(
	ctx context.Context,
	body []byte,
	inHeaders http.Header,
	sessionID, actorID string,
) (UpstreamResponse, error) {
	return doBoundedPost(ctx, p.httpClient, p.maxBodyBytes, p.baseURL+"/v1/tools/execute", body, inHeaders, nil, sessionID, actorID)
}

func (p *HTTPToolExecutorActorPlane) NotifySessionState(
	ctx context.Context,
	sessionID string,
	body []byte,
	inHeaders http.Header,
	actorID string,
) (int, error) {
	path := "/v1/sessions/" + url.PathEscape(sessionID) + "/state"
	resp, err := doBoundedPost(ctx, p.httpClient, p.maxBodyBytes, p.baseURL+path, body, inHeaders, nil, sessionID, actorID)
	return resp.StatusCode, err
}

func (p *HTTPToolExecutorActorPlane) DeleteSession(ctx context.Context, sessionID string, body []byte) error {
	target := p.baseURL + "/v1/sessions/" + url.PathEscape(sessionID) + "/state"
	return p.ctrl.postJSON(ctx, p.suspendBreaker, target, body, nil)
}

func (p *HTTPToolExecutorActorPlane) Signals(ctx context.Context) (protocol.AutoscalerSignals, error) {
	var sig protocol.AutoscalerSignals
	err := p.ctrl.getJSON(ctx, p.baseURL+"/v1/signals", &sig)
	return sig, err
}

// HTTPKVPlane is the default Topology 2 KVPlane dispatching KVHint payloads to
// POST /v1/kv/{session_id}/{offload,prefetch}.
type HTTPKVPlane struct {
	baseURL string
	breaker *policy.CircuitBreaker
	ctrl    controlHTTPHelper
}

// NewHTTPKVPlane validates baseURL and constructs the Topology 2 KVPlane.
func NewHTTPKVPlane(baseURL string, breaker *policy.CircuitBreaker, ctrl controlHTTPHelper) (*HTTPKVPlane, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if err := protocol.ValidateHTTPURL(trimmed); err != nil {
		return nil, fmt.Errorf("%w: kv_api_url: %v", protocol.ErrInvalidConfig, err)
	}
	return &HTTPKVPlane{
		baseURL: trimmed,
		breaker: breaker,
		ctrl:    ctrl,
	}, nil
}

func (p *HTTPKVPlane) OffloadKV(ctx context.Context, sessionID string, hint protocol.KVHint) error {
	payload, err := json.Marshal(hint)
	if err != nil {
		return err
	}
	target := p.baseURL + "/v1/kv/" + url.PathEscape(sessionID) + "/offload"
	return p.ctrl.postJSON(ctx, p.breaker, target, payload, nil)
}

func (p *HTTPKVPlane) PrefetchKV(ctx context.Context, sessionID string, hint protocol.KVHint) error {
	payload, err := json.Marshal(hint)
	if err != nil {
		return err
	}
	target := p.baseURL + "/v1/kv/" + url.PathEscape(sessionID) + "/prefetch"
	return p.ctrl.postJSON(ctx, p.breaker, target, payload, nil)
}
