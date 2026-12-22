package cpo

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/liu-cong/xplane/pkg/policy"
	"github.com/liu-cong/xplane/pkg/protocol"
)

const defaultATETokenFile = "/var/run/ate/token"

var validATEActorNameRE = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)

// DirectSyncInferenceConfig configures DirectSyncInferencePlane (Topology 1).
type DirectSyncInferenceConfig struct {
	UpstreamURL     string
	RouterPluginURL string
	HTTPClient      *http.Client
	ControlClient   *http.Client
	MaxBodyBytes    int64
	Breaker         *policy.CircuitBreaker
	ControlHelper   controlHTTPHelper
}

// DirectSyncInferencePlane forwards POST /v1/chat/completions and /v1/responses
// directly to vLLM / llm-d-router, optionally invoking router-plugin
// PreRequest (/v1/predict/llm) and ResponseComplete (/v1/predict/tool) hooks
// aligned with cross-plane-always-on-poc/cpo.
type DirectSyncInferencePlane struct {
	upstreamURL     string
	routerPluginURL string
	httpClient      *http.Client
	controlClient   *http.Client
	maxBodyBytes    int64
	breaker         *policy.CircuitBreaker
	ctrl            controlHTTPHelper
	inFlight        atomic.Int64
}

// NewDirectSyncInferencePlane validates cfg and creates a DirectSyncInferencePlane.
func NewDirectSyncInferencePlane(cfg DirectSyncInferenceConfig) (*DirectSyncInferencePlane, error) {
	upstream := strings.TrimRight(strings.TrimSpace(cfg.UpstreamURL), "/")
	if err := protocol.ValidateHTTPURL(upstream); err != nil {
		return nil, fmt.Errorf("%w: infer_url: %v", protocol.ErrInvalidConfig, err)
	}
	pluginURL := strings.TrimRight(strings.TrimSpace(cfg.RouterPluginURL), "/")
	if pluginURL != "" {
		if err := protocol.ValidateHTTPURL(pluginURL); err != nil {
			return nil, fmt.Errorf("%w: router_plugin_url: %v", protocol.ErrInvalidConfig, err)
		}
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 180 * time.Second}
	}
	controlClient := cfg.ControlClient
	if controlClient == nil {
		controlClient = &http.Client{Timeout: 10 * time.Second}
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultMaxRequestBodyBytes
	}
	return &DirectSyncInferencePlane{
		upstreamURL:     upstream,
		routerPluginURL: pluginURL,
		httpClient:      httpClient,
		controlClient:   controlClient,
		maxBodyBytes:    maxBody,
		breaker:         cfg.Breaker,
		ctrl:            cfg.ControlHelper,
	}, nil
}

func (p *DirectSyncInferencePlane) IsDirectSync() bool { return true }

func (p *DirectSyncInferencePlane) SubmitAsync(context.Context, []byte, http.Header, string, string) (UpstreamResponse, error) {
	return UpstreamResponse{}, fmt.Errorf("%w: /v1/inference/background is disabled in direct-sync infer mode", ErrUnsupportedOperation)
}

// PreRequest calls POST <router-plugin-url>/v1/predict/llm when configured.
func (p *DirectSyncInferencePlane) PreRequest(ctx context.Context, input PreRequestInput) (PreRequestHints, error) {
	if p.routerPluginURL == "" {
		return PreRequestHints{}, nil
	}
	payload := map[string]any{
		"session_id":        input.SessionID,
		"model":             input.Model,
		"input_tokens":      input.InputTokens,
		"prefix_tokens":     input.PrefixTokens,
		"append_tokens":     input.AppendTokens,
		"est_output_tokens": input.EstOutputTokens,
	}
	if input.QueueDepth > 0 {
		payload["queue_depth"] = input.QueueDepth
	}
	if len(input.RawBody) > 0 && json.Valid(input.RawBody) {
		payload["raw_request"] = json.RawMessage(input.RawBody)
	}
	rawReq, err := json.Marshal(payload)
	if err != nil {
		return PreRequestHints{}, err
	}

	reqCtx := ctx
	var cancel context.CancelFunc
	if p.ctrl.timeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, p.ctrl.timeout)
		defer cancel()
	}
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, p.routerPluginURL+"/v1/predict/llm", bytes.NewReader(rawReq))
	if err != nil {
		return PreRequestHints{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := p.controlClient.Do(httpReq)
	if err != nil {
		return PreRequestHints{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return PreRequestHints{}, err
	}
	if resp.StatusCode >= 400 {
		return PreRequestHints{}, fmt.Errorf("router-plugin /v1/predict/llm HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out PreRequestHints
	if err := json.Unmarshal(raw, &out); err != nil {
		return PreRequestHints{}, fmt.Errorf("router-plugin /v1/predict/llm decode: %w", err)
	}
	return out, nil
}

func (p *DirectSyncInferencePlane) buildSyncRequest(
	ctx context.Context,
	reqURI string,
	body []byte,
	inHeaders http.Header,
	extraHeaders map[string]string,
	sessionID, actorID string,
) (*http.Request, error) {
	targetURL := p.upstreamURL + reqURI
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for k, vals := range inHeaders {
		if strings.EqualFold(k, "Host") ||
			strings.EqualFold(k, "Content-Length") ||
			strings.EqualFold(k, "Accept-Encoding") ||
			isHopByHopHeader(k) {
			continue
		}
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	if sessionID != "" {
		req.Header.Set(protocol.HeaderSessionID, sessionID)
		if req.Header.Get(protocol.HeaderLegacySessionID) == "" {
			req.Header.Set(protocol.HeaderLegacySessionID, sessionID)
		}
	}
	if actorID != "" {
		req.Header.Set(protocol.HeaderTargetActor, actorID)
	}
	for k, v := range extraHeaders {
		req.Header.Set(k, v)
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	return req, nil
}

// InvokeSync forwards POST /v1/chat/completions or /v1/responses directly to
// the configured upstream vLLM / llm-d-router URL.
func (p *DirectSyncInferencePlane) InvokeSync(
	ctx context.Context,
	reqURI string,
	body []byte,
	inHeaders http.Header,
	extraHeaders map[string]string,
	sessionID, actorID string,
) (UpstreamResponse, error) {
	p.inFlight.Add(1)
	defer p.inFlight.Add(-1)

	req, err := p.buildSyncRequest(ctx, reqURI, body, inHeaders, extraHeaders, sessionID, actorID)
	if err != nil {
		return UpstreamResponse{}, err
	}

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return UpstreamResponse{}, err
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(io.LimitReader(resp.Body, p.maxBodyBytes+1))
	if err != nil {
		return UpstreamResponse{StatusCode: resp.StatusCode, Headers: resp.Header.Clone()}, err
	}
	if int64(len(respBody)) > p.maxBodyBytes {
		return UpstreamResponse{StatusCode: http.StatusBadGateway}, protocol.ErrBodyTooLarge
	}
	return UpstreamResponse{
		StatusCode: resp.StatusCode,
		Headers:    resp.Header.Clone(),
		Body:       respBody,
	}, nil
}

// InvokeSyncStream forwards POST /v1/chat/completions or /v1/responses to the
// upstream LLM server, teeing SSE responses verbatim into an in-memory buffer
// (bounded by maxBodyBytes) while scanning each SSE frame incrementally for
// the first tool_calls delta or Responses API function_call item. Non-SSE
// responses fall back cleanly to bounded reads.
func (p *DirectSyncInferencePlane) InvokeSyncStream(
	ctx context.Context,
	reqURI string,
	body []byte,
	inHeaders http.Header,
	extraHeaders map[string]string,
	sessionID, actorID string,
	onFrame1 func(Frame1ToolCallInfo),
) (UpstreamResponse, error) {
	p.inFlight.Add(1)
	defer p.inFlight.Add(-1)

	req, err := p.buildSyncRequest(ctx, reqURI, body, inHeaders, extraHeaders, sessionID, actorID)
	if err != nil {
		return UpstreamResponse{}, err
	}

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return UpstreamResponse{}, err
	}
	defer resp.Body.Close()

	ct := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type")))
	if resp.StatusCode >= 400 || !strings.HasPrefix(ct, "text/event-stream") {
		respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, p.maxBodyBytes+1))
		if readErr != nil {
			return UpstreamResponse{StatusCode: resp.StatusCode, Headers: resp.Header.Clone()}, readErr
		}
		if int64(len(respBody)) > p.maxBodyBytes {
			return UpstreamResponse{StatusCode: http.StatusBadGateway}, protocol.ErrBodyTooLarge
		}
		return UpstreamResponse{
			StatusCode: resp.StatusCode,
			Headers:    resp.Header.Clone(),
			Body:       respBody,
		}, nil
	}

	var buf bytes.Buffer
	limited := io.LimitReader(resp.Body, p.maxBodyBytes+1)
	tee := io.TeeReader(limited, &buf)
	br := bufio.NewReaderSize(tee, 4096)

	frame1Fired := false
	var acc sseEventAccumulator
	for {
		line, readErr := br.ReadString('\n')
		if int64(buf.Len()) > p.maxBodyBytes {
			return UpstreamResponse{StatusCode: http.StatusBadGateway}, protocol.ErrBodyTooLarge
		}
		if len(line) > 0 && !frame1Fired && onFrame1 != nil {
			if ev, data, ok := acc.feedLine(line); ok {
				if info, detected := detectSSEFrame1ToolCall(ev, data); detected {
					frame1Fired = true
					onFrame1(info)
				}
			}
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				if !frame1Fired && onFrame1 != nil {
					if ev, data, ok := acc.flush(); ok {
						if info, detected := detectSSEFrame1ToolCall(ev, data); detected {
							frame1Fired = true
							onFrame1(info)
						}
					}
				}
				break
			}
			return UpstreamResponse{StatusCode: resp.StatusCode, Headers: resp.Header.Clone()}, readErr
		}
	}

	return UpstreamResponse{
		StatusCode: resp.StatusCode,
		Headers:    resp.Header.Clone(),
		Body:       buf.Bytes(),
	}, nil
}

// sseEventAccumulator buffers multi-line SSE `data:` fields and dispatches a
// complete event payload on blank-line boundaries or EOF per the SSE spec.
type sseEventAccumulator struct {
	eventType string
	dataLines []string
}

func (a *sseEventAccumulator) feedLine(rawLine string) (eventType string, data []byte, ready bool) {
	line := strings.TrimRight(rawLine, "\r\n")
	switch {
	case line == "":
		return a.flush()
	case strings.HasPrefix(line, ":"):
		return "", nil, false
	case strings.HasPrefix(line, "event:"):
		a.eventType = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		return "", nil, false
	case strings.HasPrefix(line, "data:"):
		val := strings.TrimPrefix(line, "data:")
		val = strings.TrimPrefix(val, " ")
		a.dataLines = append(a.dataLines, val)
		return "", nil, false
	default:
		return "", nil, false
	}
}

func (a *sseEventAccumulator) flush() (eventType string, data []byte, ready bool) {
	ev := a.eventType
	a.eventType = ""
	if len(a.dataLines) == 0 {
		return "", nil, false
	}
	joined := strings.TrimSpace(strings.Join(a.dataLines, "\n"))
	a.dataLines = a.dataLines[:0]
	if joined == "" || joined == "[DONE]" {
		return "", nil, false
	}
	return ev, []byte(joined), true
}

func forEachSSEEvent(raw []byte, fn func(eventType string, data []byte) bool) {
	var acc sseEventAccumulator
	for _, rawLine := range bytes.Split(raw, []byte("\n")) {
		if ev, data, ok := acc.feedLine(string(rawLine)); ok {
			if !fn(ev, data) {
				return
			}
		}
	}
	if ev, data, ok := acc.flush(); ok {
		fn(ev, data)
	}
}

// reconstructJSONFromSSE converts an OpenAI Chat Completions or Responses API
// SSE payload into a compact OpenAI-compatible JSON completion object suitable
// for router-plugin /v1/predict/tool inspection.
func reconstructJSONFromSSE(raw []byte) ([]byte, bool) {
	type chatToolCallAcc struct {
		id   string
		typ  string
		name strings.Builder
		args strings.Builder
	}
	type respItemAcc struct {
		id     string
		callID string
		name   string
		args   strings.Builder
	}

	var (
		completedResponse []byte
		respItems         = make(map[string]*respItemAcc)
		respOrder         []string

		sawChatChunk bool
		chatID       string
		chatModel    string
		chatRole     string
		chatContent  strings.Builder
		finishReason string
		toolCalls    = make(map[int]*chatToolCallAcc)
	)

	forEachSSEEvent(raw, func(eventType string, data []byte) bool {
		var frame struct {
			ID          string          `json:"id"`
			Model       string          `json:"model"`
			Type        string          `json:"type"`
			OutputIndex int             `json:"output_index"`
			ItemID      string          `json:"item_id"`
			Delta       json.RawMessage `json:"delta"`
			Response    json.RawMessage `json:"response"`
			Item        struct {
				ID        string `json:"id"`
				Type      string `json:"type"`
				Name      string `json:"name"`
				CallID    string `json:"call_id"`
				Arguments string `json:"arguments"`
			} `json:"item"`
			Choices []struct {
				FinishReason string `json:"finish_reason"`
				Delta        struct {
					Role      string `json:"role"`
					Content   string `json:"content"`
					ToolCalls []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Type     string `json:"type"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
		}
		if err := json.Unmarshal(data, &frame); err != nil {
			return true
		}

		if (frame.Type == "response.completed" || eventType == "response.completed") &&
			len(bytes.TrimSpace(frame.Response)) > 0 && json.Valid(frame.Response) {
			completedResponse = append([]byte(nil), bytes.TrimSpace(frame.Response)...)
			return true
		}

		if (frame.Type == "response.output_item.added" || eventType == "response.output_item.added" ||
			frame.Type == "response.output_item.done" || eventType == "response.output_item.done") &&
			frame.Item.Type == "function_call" {
			key := frame.Item.ID
			if key == "" {
				key = fmt.Sprintf("idx-%d", frame.OutputIndex)
			}
			item, ok := respItems[key]
			if !ok {
				item = &respItemAcc{id: frame.Item.ID}
				respItems[key] = item
				respOrder = append(respOrder, key)
			}
			if frame.Item.ID != "" {
				item.id = frame.Item.ID
			}
			if frame.Item.CallID != "" {
				item.callID = frame.Item.CallID
			}
			if frame.Item.Name != "" {
				item.name = frame.Item.Name
			}
			if frame.Item.Arguments != "" {
				item.args.Reset()
				item.args.WriteString(frame.Item.Arguments)
			}
			return true
		}

		if frame.Type == "response.function_call_arguments.delta" || eventType == "response.function_call_arguments.delta" {
			var deltaStr string
			if json.Unmarshal(frame.Delta, &deltaStr) == nil && deltaStr != "" {
				if item, ok := respItems[frame.ItemID]; ok {
					item.args.WriteString(deltaStr)
				} else if len(respOrder) > 0 {
					respItems[respOrder[len(respOrder)-1]].args.WriteString(deltaStr)
				}
			}
			return true
		}

		if len(frame.Choices) > 0 {
			sawChatChunk = true
			if chatID == "" && frame.ID != "" {
				chatID = frame.ID
			}
			if chatModel == "" && frame.Model != "" {
				chatModel = frame.Model
			}
			ch := frame.Choices[0]
			if ch.Delta.Role != "" {
				chatRole = ch.Delta.Role
			}
			if ch.Delta.Content != "" {
				chatContent.WriteString(ch.Delta.Content)
			}
			if ch.FinishReason != "" {
				finishReason = ch.FinishReason
			}
			for _, tc := range ch.Delta.ToolCalls {
				idx := tc.Index
				if idx < 0 {
					idx = 0
				}
				acc, ok := toolCalls[idx]
				if !ok {
					acc = &chatToolCallAcc{}
					toolCalls[idx] = acc
				}
				if tc.ID != "" {
					acc.id = tc.ID
				}
				if tc.Type != "" {
					acc.typ = tc.Type
				}
				if tc.Function.Name != "" {
					acc.name.WriteString(tc.Function.Name)
				}
				if tc.Function.Arguments != "" {
					acc.args.WriteString(tc.Function.Arguments)
				}
			}
		}
		return true
	})

	if len(completedResponse) > 0 {
		return completedResponse, true
	}

	if len(respOrder) > 0 {
		type outItem struct {
			ID        string `json:"id,omitempty"`
			Type      string `json:"type"`
			Name      string `json:"name,omitempty"`
			CallID    string `json:"call_id,omitempty"`
			Arguments string `json:"arguments,omitempty"`
		}
		items := make([]outItem, 0, len(respOrder))
		for _, k := range respOrder {
			it := respItems[k]
			items = append(items, outItem{
				ID:        it.id,
				Type:      "function_call",
				Name:      it.name,
				CallID:    it.callID,
				Arguments: it.args.String(),
			})
		}
		out, err := json.Marshal(struct {
			Object string    `json:"object"`
			Output []outItem `json:"output"`
		}{
			Object: "response",
			Output: items,
		})
		if err != nil {
			return nil, false
		}
		return out, true
	}

	if !sawChatChunk {
		return nil, false
	}

	type chatFunc struct {
		Name      string `json:"name,omitempty"`
		Arguments string `json:"arguments,omitempty"`
	}
	type chatToolCall struct {
		ID       string   `json:"id,omitempty"`
		Type     string   `json:"type,omitempty"`
		Function chatFunc `json:"function"`
	}
	type chatMessage struct {
		Role      string         `json:"role"`
		Content   string         `json:"content,omitempty"`
		ToolCalls []chatToolCall `json:"tool_calls,omitempty"`
	}
	type chatChoice struct {
		Index        int         `json:"index"`
		Message      chatMessage `json:"message"`
		FinishReason string      `json:"finish_reason,omitempty"`
	}

	var calls []chatToolCall
	if len(toolCalls) > 0 {
		indices := make([]int, 0, len(toolCalls))
		for idx := range toolCalls {
			indices = append(indices, idx)
		}
		sort.Ints(indices)
		calls = make([]chatToolCall, 0, len(indices))
		for _, idx := range indices {
			acc := toolCalls[idx]
			typ := acc.typ
			if typ == "" {
				typ = "function"
			}
			calls = append(calls, chatToolCall{
				ID:   acc.id,
				Type: typ,
				Function: chatFunc{
					Name:      acc.name.String(),
					Arguments: acc.args.String(),
				},
			})
		}
	}
	if chatRole == "" {
		chatRole = "assistant"
	}
	if finishReason == "" && len(calls) > 0 {
		finishReason = "tool_calls"
	}
	out, err := json.Marshal(struct {
		ID      string       `json:"id,omitempty"`
		Object  string       `json:"object"`
		Model   string       `json:"model,omitempty"`
		Choices []chatChoice `json:"choices"`
	}{
		ID:     chatID,
		Object: "chat.completion",
		Model:  chatModel,
		Choices: []chatChoice{
			{
				Index: 0,
				Message: chatMessage{
					Role:      chatRole,
					Content:   chatContent.String(),
					ToolCalls: calls,
				},
				FinishReason: finishReason,
			},
		},
	})
	if err != nil {
		return nil, false
	}
	return out, true
}

// detectSSEFrame1ToolCall inspects a single SSE JSON data payload for the first
// tool call signal in either OpenAI Chat Completions (choices[].delta.tool_calls)
// or OpenAI Responses API (response.output_item.added with item.type=function_call).
func detectSSEFrame1ToolCall(eventType string, data []byte) (Frame1ToolCallInfo, bool) {
	var frame struct {
		Type string `json:"type"`
		Item struct {
			Type string `json:"type"`
			Name string `json:"name"`
		} `json:"item"`
		Choices []struct {
			Delta struct {
				ToolCalls []struct {
					Function struct {
						Name string `json:"name"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(data, &frame); err != nil {
		return Frame1ToolCallInfo{}, false
	}

	for _, ch := range frame.Choices {
		if len(ch.Delta.ToolCalls) > 0 {
			toolName := ""
			for _, tc := range ch.Delta.ToolCalls {
				if name := strings.TrimSpace(tc.Function.Name); name != "" {
					toolName = name
					break
				}
			}
			return Frame1ToolCallInfo{ToolName: toolName, Stateful: true}, true
		}
	}

	if (frame.Type == "response.output_item.added" || eventType == "response.output_item.added") &&
		frame.Item.Type == "function_call" {
		return Frame1ToolCallInfo{
			ToolName: strings.TrimSpace(frame.Item.Name),
			Stateful: true,
		}, true
	}

	return Frame1ToolCallInfo{}, false
}

// ResponseComplete calls POST <router-plugin-url>/v1/predict/tool when configured.
func (p *DirectSyncInferencePlane) ResponseComplete(ctx context.Context, _ PreRequestInput, respBody []byte) (ResponseCompleteHints, error) {
	if p.routerPluginURL == "" || len(bytes.TrimSpace(respBody)) == 0 {
		return ResponseCompleteHints{}, nil
	}
	payloadBody := respBody
	if !json.Valid(payloadBody) {
		if !isAlreadySSE("", payloadBody) {
			return ResponseCompleteHints{}, nil
		}
		reconstructed, ok := reconstructJSONFromSSE(payloadBody)
		if !ok || !json.Valid(reconstructed) {
			return ResponseCompleteHints{}, nil
		}
		payloadBody = reconstructed
	}
	rawReq, err := json.Marshal(map[string]any{
		"response_body": json.RawMessage(payloadBody),
	})
	if err != nil {
		return ResponseCompleteHints{}, err
	}
	reqCtx := ctx
	var cancel context.CancelFunc
	if p.ctrl.timeout > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, p.ctrl.timeout)
		defer cancel()
	}
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, p.routerPluginURL+"/v1/predict/tool", bytes.NewReader(rawReq))
	if err != nil {
		return ResponseCompleteHints{}, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	resp, err := p.controlClient.Do(httpReq)
	if err != nil {
		return ResponseCompleteHints{}, err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return ResponseCompleteHints{}, err
	}
	if resp.StatusCode >= 400 {
		return ResponseCompleteHints{}, fmt.Errorf("router-plugin /v1/predict/tool HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out ResponseCompleteHints
	if err := json.Unmarshal(raw, &out); err != nil {
		return ResponseCompleteHints{}, fmt.Errorf("router-plugin /v1/predict/tool decode: %w", err)
	}
	return out, nil
}

func (p *DirectSyncInferencePlane) NotifySessionState(context.Context, string, []byte, http.Header, string) (int, error) {
	return http.StatusOK, nil
}

func (p *DirectSyncInferencePlane) DeleteSession(context.Context, string, []byte) error {
	return nil
}

func (p *DirectSyncInferencePlane) Signals(context.Context) (protocol.AutoscalerSignals, error) {
	depth := int(p.inFlight.Load())
	return protocol.AutoscalerSignals{
		InferQueueDepth:        depth,
		PeakInferQueueDepth:    depth,
		RecommendedGPUReplicas: 1,
	}, nil
}

// CommandRunner executes a shell-free subprocess and returns combined output.
type CommandRunner func(ctx context.Context, name string, args ...string) ([]byte, error)

func defaultCommandRunner(ctx context.Context, name string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, name, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return out, fmt.Errorf("%s %s failed: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return out, nil
}

// KubectlATEConfig configures KubectlATEActorPlane.
type KubectlATEConfig struct {
	Atespace        string
	KubectlPath     string
	Endpoint        string
	TokenFile       string
	WakeURLTemplate string
	HTTPClient      *http.Client
	RunCmd          CommandRunner
	Breaker         *policy.CircuitBreaker
	SuspendBreaker  *policy.CircuitBreaker
	ResumeBreaker   *policy.CircuitBreaker
	OnFailOpen      func()
	Timeout         time.Duration
}

// KubectlATEActorPlane drives Agent Substrate actors via shell-free
// `kubectl ate` CLI invocations (or an optional HTTP wake URL template on
// ResumeActor), aligned with cross-plane-always-on-poc/cpo/controllers.go.
type KubectlATEActorPlane struct {
	atespace        string
	kubectlPath     string
	endpoint        string
	tokenFile       string
	wakeURLTemplate string
	httpClient      *http.Client
	runCmd          CommandRunner
	suspendBreaker  *policy.CircuitBreaker
	resumeBreaker   *policy.CircuitBreaker
	onFailOpen      func()
	timeout         time.Duration
}

// NewKubectlATEActorPlane validates cfg and creates a KubectlATEActorPlane.
func NewKubectlATEActorPlane(cfg KubectlATEConfig) (*KubectlATEActorPlane, error) {
	atespace := strings.TrimSpace(cfg.Atespace)
	if atespace == "" {
		atespace = "default"
	}
	if !validATEActorNameRE.MatchString(atespace) {
		return nil, fmt.Errorf("%w: invalid atespace %q", protocol.ErrInvalidConfig, cfg.Atespace)
	}
	kubectlPath := strings.TrimSpace(cfg.KubectlPath)
	if kubectlPath == "" {
		kubectlPath = "kubectl"
	}
	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" {
		endpoint = strings.TrimSpace(os.Getenv("ATE_API_ENDPOINT"))
	}
	if strings.ContainsAny(endpoint, " \t\r\n") {
		return nil, fmt.Errorf("%w: invalid ATE endpoint %q", protocol.ErrInvalidConfig, endpoint)
	}
	tokenFile := strings.TrimSpace(cfg.TokenFile)
	if tokenFile == "" {
		tokenFile = strings.TrimSpace(os.Getenv("ATE_TOKEN_FILE"))
	}
	if tokenFile == "" {
		if info, err := os.Stat(defaultATETokenFile); err == nil && !info.IsDir() {
			tokenFile = defaultATETokenFile
		}
	}
	if strings.ContainsAny(tokenFile, "\r\n") {
		return nil, fmt.Errorf("%w: invalid ATE token file %q", protocol.ErrInvalidConfig, tokenFile)
	}
	wakeTpl := strings.TrimSpace(cfg.WakeURLTemplate)
	if wakeTpl != "" {
		probeURL := formatWakeURL(wakeTpl, atespace, "probe-actor")
		if err := protocol.ValidateHTTPURL(probeURL); err != nil {
			return nil, fmt.Errorf("%w: invalid wake_url_template %q: %v", protocol.ErrInvalidConfig, cfg.WakeURLTemplate, err)
		}
	}
	runner := cfg.RunCmd
	if runner == nil {
		runner = defaultCommandRunner
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	suspendBreaker := cfg.SuspendBreaker
	if suspendBreaker == nil {
		suspendBreaker = cfg.Breaker
	}
	resumeBreaker := cfg.ResumeBreaker
	if resumeBreaker == nil {
		resumeBreaker = cfg.Breaker
	}
	return &KubectlATEActorPlane{
		atespace:        atespace,
		kubectlPath:     kubectlPath,
		endpoint:        endpoint,
		tokenFile:       tokenFile,
		wakeURLTemplate: wakeTpl,
		httpClient:      client,
		runCmd:          runner,
		suspendBreaker:  suspendBreaker,
		resumeBreaker:   resumeBreaker,
		onFailOpen:      cfg.OnFailOpen,
		timeout:         cfg.Timeout,
	}, nil
}

func splitATEActorRef(actorID, defaultAtespace string) (atespace, actor string, err error) {
	trimmed := strings.TrimSpace(actorID)
	if trimmed == "" {
		return "", "", protocol.ErrEmptyActorID
	}
	if as, name, ok := strings.Cut(trimmed, "/"); ok {
		if strings.Contains(name, "/") {
			return "", "", fmt.Errorf("%w: %q", protocol.ErrInvalidTargetActor, actorID)
		}
		if !validATEActorNameRE.MatchString(as) || !validATEActorNameRE.MatchString(name) {
			return "", "", fmt.Errorf("%w: %q", protocol.ErrInvalidTargetActor, actorID)
		}
		return as, name, nil
	}
	if !validATEActorNameRE.MatchString(trimmed) {
		return "", "", fmt.Errorf("%w: %q", protocol.ErrInvalidTargetActor, actorID)
	}
	return defaultAtespace, trimmed, nil
}

func (p *KubectlATEActorPlane) ateArgs(subargs ...string) []string {
	args := make([]string, 0, 1+4+len(subargs))
	args = append(args, "ate")
	if p.endpoint != "" {
		args = append(args, "--endpoint", p.endpoint)
	}
	if p.tokenFile != "" {
		args = append(args, "--token-file", p.tokenFile)
	}
	args = append(args, subargs...)
	return args
}

func (p *KubectlATEActorPlane) runGuarded(ctx context.Context, cb *policy.CircuitBreaker, exemptResourceExhausted bool, fn func(context.Context) error) error {
	var gen uint64
	if cb != nil {
		var allowed bool
		allowed, gen = cb.Allow()
		if !allowed {
			if p.onFailOpen != nil {
				p.onFailOpen()
			}
			return protocol.ErrCircuitOpen
		}
	}
	runCtx := ctx
	var cancel context.CancelFunc
	if p.timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, p.timeout)
		defer cancel()
	}
	err := fn(runCtx)
	if err == nil {
		if cb != nil {
			cb.RecordSuccess(gen)
		}
		return nil
	}
	if errors.Is(err, context.Canceled) && ctx.Err() != nil {
		if cb != nil {
			cb.ReleaseProbe(gen)
		}
		return err
	}
	if errors.Is(err, ErrActorGone) || (exemptResourceExhausted && isResourceExhaustedError(err)) {
		if cb != nil {
			cb.ReleaseProbe(gen)
		}
		return err
	}
	if cb != nil {
		cb.RecordFailure(gen)
	}
	if p.onFailOpen != nil {
		p.onFailOpen()
	}
	return err
}

func formatWakeURL(tpl, atespace, actorName string) string {
	switch strings.Count(tpl, "%s") {
	case 2:
		return fmt.Sprintf(tpl, url.PathEscape(atespace), url.PathEscape(actorName))
	case 1:
		return fmt.Sprintf(tpl, url.PathEscape(actorName))
	default:
		return tpl
	}
}

func isKubectlActorNotFound(out []byte, err error) bool {
	if err == nil || errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
		return false
	}
	return strings.Contains(strings.ToLower(string(out)), "not found")
}

func isKubectlResourceExhausted(out []byte, err error) bool {
	if err == nil || errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
		return false
	}
	combined := strings.ToLower(string(out) + " " + err.Error())
	return strings.Contains(combined, "resourceexhausted") ||
		strings.Contains(combined, "resource_exhausted") ||
		strings.Contains(combined, "resource exhausted") ||
		strings.Contains(combined, "too many requests")
}

// SuspendActor invokes `kubectl ate [--endpoint ...] [--token-file ...] suspend actor -a <atespace> <actorName>`.
func (p *KubectlATEActorPlane) SuspendActor(ctx context.Context, actorID string, _ protocol.ActorActionRequest) error {
	as, name, err := splitATEActorRef(actorID, p.atespace)
	if err != nil {
		return err
	}
	return p.runGuarded(ctx, p.suspendBreaker, false, func(runCtx context.Context) error {
		out, err := p.runCmd(runCtx, p.kubectlPath, p.ateArgs("suspend", "actor", "-a", as, name)...)
		if err != nil {
			if isKubectlActorNotFound(out, err) {
				return fmt.Errorf("%w: %w", ErrActorGone, err)
			}
			return err
		}
		return nil
	})
}

// ResumeActor wakes actorID either via WakeURLTemplate HTTP GET or via
// `kubectl ate [--endpoint ...] [--token-file ...] resume actor -a <atespace> <actorName>`.
func (p *KubectlATEActorPlane) ResumeActor(ctx context.Context, actorID string, _ protocol.ActorActionRequest) error {
	as, name, err := splitATEActorRef(actorID, p.atespace)
	if err != nil {
		return err
	}
	return p.runGuarded(ctx, p.resumeBreaker, true, func(runCtx context.Context) error {
		if p.wakeURLTemplate != "" {
			wakeURL := formatWakeURL(p.wakeURLTemplate, as, name)
			req, err := http.NewRequestWithContext(runCtx, http.MethodGet, wakeURL, nil)
			if err != nil {
				return err
			}
			req.Header.Set("x-atespace", as)
			resp, err := p.httpClient.Do(req)
			if err != nil {
				return err
			}
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusGone {
				return fmt.Errorf("%w: wake actor %q returned HTTP %d", ErrActorGone, name, resp.StatusCode)
			}
			if resp.StatusCode == http.StatusTooManyRequests {
				return fmt.Errorf("%w: %w", ErrResourceExhausted, &controlStatusError{statusCode: resp.StatusCode, targetURL: wakeURL})
			}
			if resp.StatusCode >= 400 {
				return &controlStatusError{statusCode: resp.StatusCode, targetURL: wakeURL}
			}
			return nil
		}
		out, err := p.runCmd(runCtx, p.kubectlPath, p.ateArgs("resume", "actor", "-a", as, name)...)
		if err != nil {
			if isKubectlActorNotFound(out, err) {
				return fmt.Errorf("%w: %w", ErrActorGone, err)
			}
			if isKubectlResourceExhausted(out, err) {
				return fmt.Errorf("%w: %w", ErrResourceExhausted, err)
			}
			return err
		}
		return nil
	})
}

// GetActorState queries `kubectl ate get actor <actor> -a <atespace> -o json`.
func (p *KubectlATEActorPlane) GetActorState(ctx context.Context, actorID string) (protocol.ActorState, error) {
	as, name, err := splitATEActorRef(actorID, p.atespace)
	if err != nil {
		return "", err
	}
	out, err := p.runCmd(ctx, p.kubectlPath, p.ateArgs("get", "actor", name, "-a", as, "-o", "json")...)
	if err != nil {
		return "", err
	}
	return parseKubectlATEActorState(out), nil
}

func parseKubectlATEActorState(raw []byte) protocol.ActorState {
	var parsed struct {
		State  string `json:"state"`
		Status struct {
			State string `json:"state"`
			Phase string `json:"phase"`
		} `json:"status"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return ""
	}
	state := strings.ToUpper(strings.TrimSpace(parsed.State))
	if state == "" {
		state = strings.ToUpper(strings.TrimSpace(parsed.Status.State))
	}
	if state == "" {
		state = strings.ToUpper(strings.TrimSpace(parsed.Status.Phase))
	}
	switch {
	case strings.Contains(state, "SUSPEND"):
		return protocol.ActorStateSuspended
	case strings.Contains(state, "RESUM"):
		return protocol.ActorStateResuming
	case strings.Contains(state, "RUNNING") || strings.Contains(state, "ACTIVE") || strings.Contains(state, "READY"):
		return protocol.ActorStateRunning
	case strings.Contains(state, "DELET"):
		return protocol.ActorStateDeleted
	default:
		return ""
	}
}

func (p *KubectlATEActorPlane) SubmitTool(context.Context, []byte, http.Header, string, string) (UpstreamResponse, error) {
	return UpstreamResponse{}, fmt.Errorf("%w: /v1/tools/execute requires actor-backend=tool-executor", ErrUnsupportedOperation)
}

func (p *KubectlATEActorPlane) NotifySessionState(ctx context.Context, sessionID string, body []byte, _ http.Header, actorID string) (int, error) {
	if actorID == "" {
		return http.StatusOK, nil
	}
	var req protocol.SessionStateRequest
	if json.Unmarshal(body, &req) == nil && req.State == protocol.SessionStateOpen {
		if err := p.ResumeActor(ctx, actorID, protocol.ActorActionRequest{
			SessionID: sessionID,
			Reason:    "session_state_open",
			TurnIndex: req.TurnIndex,
		}); err != nil {
			return http.StatusBadGateway, err
		}
	}
	return http.StatusOK, nil
}

func (p *KubectlATEActorPlane) DeleteSession(context.Context, string, []byte) error {
	return nil
}

func (p *KubectlATEActorPlane) Signals(context.Context) (protocol.AutoscalerSignals, error) {
	return protocol.AutoscalerSignals{RecommendedActorWorkers: 1}, nil
}

// ATEAPIHTTPConfig configures ATEAPIHTTPActorPlane (`--actor-backend=ateapi-http`).
type ATEAPIHTTPConfig struct {
	BaseURL         string
	Atespace        string
	TokenFile       string
	WakeURLTemplate string
	HTTPClient      *http.Client
	Breaker         *policy.CircuitBreaker
	SuspendBreaker  *policy.CircuitBreaker
	ResumeBreaker   *policy.CircuitBreaker
	ControlHelper   controlHTTPHelper
}

// ATEAPIHTTPActorPlane drives an ateapi HTTP bridge for Topology 1 actor
// suspend/resume without spawning kubectl subprocesses.
type ATEAPIHTTPActorPlane struct {
	baseURL         string
	atespace        string
	tokenFile       string
	wakeURLTemplate string
	httpClient      *http.Client
	suspendBreaker  *policy.CircuitBreaker
	resumeBreaker   *policy.CircuitBreaker
	ctrl            controlHTTPHelper
}

// NewATEAPIHTTPActorPlane validates cfg and creates an ATEAPIHTTPActorPlane.
func NewATEAPIHTTPActorPlane(cfg ATEAPIHTTPConfig) (*ATEAPIHTTPActorPlane, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if err := protocol.ValidateHTTPURL(baseURL); err != nil {
		return nil, fmt.Errorf("%w: ateapi base URL: %v", protocol.ErrInvalidConfig, err)
	}
	atespace := strings.TrimSpace(cfg.Atespace)
	if atespace == "" {
		atespace = "default"
	}
	if !validATEActorNameRE.MatchString(atespace) {
		return nil, fmt.Errorf("%w: invalid atespace %q", protocol.ErrInvalidConfig, cfg.Atespace)
	}
	wakeTpl := strings.TrimSpace(cfg.WakeURLTemplate)
	if wakeTpl != "" {
		probeURL := formatWakeURL(wakeTpl, atespace, "probe-actor")
		if err := protocol.ValidateHTTPURL(probeURL); err != nil {
			return nil, fmt.Errorf("%w: invalid wake_url_template %q: %v", protocol.ErrInvalidConfig, cfg.WakeURLTemplate, err)
		}
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}
	ctrl := cfg.ControlHelper
	if ctrl.client == nil {
		ctrl.client = client
	}
	tokenFile := strings.TrimSpace(cfg.TokenFile)
	if tokenFile == "" {
		tokenFile = strings.TrimSpace(os.Getenv("ATE_TOKEN_FILE"))
	}
	suspendBreaker := cfg.SuspendBreaker
	if suspendBreaker == nil {
		suspendBreaker = cfg.Breaker
	}
	resumeBreaker := cfg.ResumeBreaker
	if resumeBreaker == nil {
		resumeBreaker = cfg.Breaker
	}
	return &ATEAPIHTTPActorPlane{
		baseURL:         baseURL,
		atespace:        atespace,
		tokenFile:       tokenFile,
		wakeURLTemplate: wakeTpl,
		httpClient:      client,
		suspendBreaker:  suspendBreaker,
		resumeBreaker:   resumeBreaker,
		ctrl:            ctrl,
	}, nil
}

func (p *ATEAPIHTTPActorPlane) authHeaders(atespace string) (map[string]string, error) {
	hdrs := map[string]string{"x-atespace": atespace}
	if p.tokenFile == "" {
		return hdrs, nil
	}
	raw, err := os.ReadFile(p.tokenFile)
	if err != nil {
		return nil, fmt.Errorf("read ATE token file %q: %w", p.tokenFile, err)
	}
	tok := strings.TrimSpace(string(raw))
	if tok == "" {
		return nil, fmt.Errorf("ATE token file %q is empty", p.tokenFile)
	}
	hdrs["Authorization"] = "Bearer " + tok
	return hdrs, nil
}

func (p *ATEAPIHTTPActorPlane) SuspendActor(ctx context.Context, actorID string, req protocol.ActorActionRequest) error {
	as, name, err := splitATEActorRef(actorID, p.atespace)
	if err != nil {
		return err
	}
	hdrs, err := p.authHeaders(as)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return err
	}
	target := fmt.Sprintf("%s/v1/atespaces/%s/actors/%s/suspend", p.baseURL, url.PathEscape(as), url.PathEscape(name))
	return p.ctrl.postJSON(ctx, p.suspendBreaker, target, payload, hdrs)
}

func (p *ATEAPIHTTPActorPlane) ResumeActor(ctx context.Context, actorID string, req protocol.ActorActionRequest) error {
	as, name, err := splitATEActorRef(actorID, p.atespace)
	if err != nil {
		return err
	}
	if p.wakeURLTemplate != "" {
		// Never forward the ATE API bearer token to a separate wake-URL host.
		wakeURL := formatWakeURL(p.wakeURLTemplate, as, name)
		return p.ctrl.getStatus(ctx, p.resumeBreaker, wakeURL, map[string]string{"x-atespace": as})
	}
	hdrs, err := p.authHeaders(as)
	if err != nil {
		return err
	}
	payload, err := json.Marshal(req)
	if err != nil {
		return err
	}
	target := fmt.Sprintf("%s/v1/atespaces/%s/actors/%s/resume", p.baseURL, url.PathEscape(as), url.PathEscape(name))
	return p.ctrl.postJSON(ctx, p.resumeBreaker, target, payload, hdrs)
}

func (p *ATEAPIHTTPActorPlane) SubmitTool(context.Context, []byte, http.Header, string, string) (UpstreamResponse, error) {
	return UpstreamResponse{}, fmt.Errorf("%w: /v1/tools/execute requires actor-backend=tool-executor", ErrUnsupportedOperation)
}

func (p *ATEAPIHTTPActorPlane) NotifySessionState(ctx context.Context, sessionID string, body []byte, _ http.Header, actorID string) (int, error) {
	if actorID == "" {
		return http.StatusOK, nil
	}
	var req protocol.SessionStateRequest
	if json.Unmarshal(body, &req) == nil && req.State == protocol.SessionStateOpen {
		if err := p.ResumeActor(ctx, actorID, protocol.ActorActionRequest{
			SessionID: sessionID,
			Reason:    "session_state_open",
			TurnIndex: req.TurnIndex,
		}); err != nil {
			return http.StatusBadGateway, err
		}
	}
	return http.StatusOK, nil
}

func (p *ATEAPIHTTPActorPlane) DeleteSession(context.Context, string, []byte) error {
	return nil
}

func (p *ATEAPIHTTPActorPlane) Signals(context.Context) (protocol.AutoscalerSignals, error) {
	return protocol.AutoscalerSignals{RecommendedActorWorkers: 1}, nil
}

// SessionControlKVPlane drives llm-d-router SessionControlAPI endpoints
// (`/v1alpha/sessions/{id}/{archive,prefetch}` and `GET /v1alpha/sessions`),
// aligned 100% with cross-plane-always-on-poc/cpo/controllers.go.
type SessionControlKVPlane struct {
	baseURL    string
	atespace   string
	httpClient *http.Client
	breaker    *policy.CircuitBreaker
	ctrl       controlHTTPHelper
}

// NewSessionControlKVPlane validates baseURL and creates a SessionControlKVPlane.
func NewSessionControlKVPlane(
	baseURL, atespace string,
	httpClient *http.Client,
	breaker *policy.CircuitBreaker,
	ctrl controlHTTPHelper,
) (*SessionControlKVPlane, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if err := protocol.ValidateHTTPURL(trimmed); err != nil {
		return nil, fmt.Errorf("%w: session_control_url: %v", protocol.ErrInvalidConfig, err)
	}
	ns := strings.TrimSpace(atespace)
	if ns == "" {
		ns = "default"
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 10 * time.Second}
	}
	if ctrl.client == nil {
		ctrl.client = httpClient
	}
	return &SessionControlKVPlane{
		baseURL:    trimmed,
		atespace:   ns,
		httpClient: httpClient,
		breaker:    breaker,
		ctrl:       ctrl,
	}, nil
}

// OffloadKV calls POST /v1alpha/sessions/{id}/archive on llm-d-router.
func (p *SessionControlKVPlane) OffloadKV(ctx context.Context, sessionID string, hint protocol.KVHint) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return protocol.ErrEmptySessionID
	}
	targetTier := hint.TargetTier
	if targetTier == "" {
		targetTier = protocol.KVTierDRAM
	}
	if !targetTier.Valid() {
		return fmt.Errorf("%w: %q", protocol.ErrInvalidKVTier, targetTier)
	}
	payload, _ := json.Marshal(map[string]string{
		"atespace":    p.atespace,
		"target_tier": string(targetTier),
	})
	endpoint := fmt.Sprintf("%s/v1alpha/sessions/%s/archive", p.baseURL, url.PathEscape(sid))
	return p.ctrl.postJSON(ctx, p.breaker, endpoint, payload, map[string]string{"x-atespace": p.atespace})
}

// PrefetchKV calls POST /v1alpha/sessions/{id}/prefetch on llm-d-router.
func (p *SessionControlKVPlane) PrefetchKV(ctx context.Context, sessionID string, _ protocol.KVHint) error {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return protocol.ErrEmptySessionID
	}
	payload, _ := json.Marshal(map[string]string{
		"atespace":   p.atespace,
		"sourceTier": "L2_DRAM",
	})
	endpoint := fmt.Sprintf("%s/v1alpha/sessions/%s/prefetch", p.baseURL, url.PathEscape(sid))
	return p.ctrl.postJSON(ctx, p.breaker, endpoint, payload, map[string]string{"x-atespace": p.atespace})
}

// GetKVState queries GET /v1alpha/sessions on llm-d-router and extracts the
// session's current KV residency tier.
func (p *SessionControlKVPlane) GetKVState(ctx context.Context, sessionID string) (protocol.KVTier, error) {
	sid := strings.TrimSpace(sessionID)
	if sid == "" {
		return "", protocol.ErrEmptySessionID
	}
	endpoint := fmt.Sprintf("%s/v1alpha/sessions?atespace=%s", p.baseURL, url.QueryEscape(p.atespace))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("x-atespace", p.atespace)
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", err
	}
	if resp.StatusCode >= 400 {
		return "", fmt.Errorf("sessioncontrol GET %s returned HTTP %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var parsed struct {
		Sessions []struct {
			SessionID string `json:"session_id"`
			ID        string `json:"id"`
			Tier      string `json:"kv_tier"`
			State     string `json:"state"`
		} `json:"sessions"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return "", fmt.Errorf("sessioncontrol decode: %w", err)
	}
	for _, s := range parsed.Sessions {
		if s.SessionID == sid || s.ID == sid {
			t := protocol.KVTier(strings.ToUpper(strings.TrimSpace(s.Tier)))
			if t.Valid() {
				return t, nil
			}
			if strings.EqualFold(s.State, "archived") {
				return protocol.KVTierG3, nil
			}
			return protocol.KVTierHBM, nil
		}
	}
	return protocol.KVTierEvicted, nil
}
