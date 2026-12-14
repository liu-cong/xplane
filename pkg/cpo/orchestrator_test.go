package cpo

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liu-cong/xplane/pkg/policy"
	"github.com/liu-cong/xplane/pkg/protocol"
)

type fakePlaneRecorder struct {
	mu               sync.Mutex
	suspends         []string
	prewarms         []string
	kvOffloads       []protocol.KVHint
	kvPrefetches     []protocol.KVHint
	inferHeaders     []http.Header
	inferRawBodies   [][]byte
	toolRawBodies    [][]byte
	inferQueue       int
	toolQueue        int
	controlStatus    atomic.Int32
	controlDelayMs   atomic.Int64
	controlCalls     atomic.Int64
	inferWaitEstMs   string
	toolWaitEstMs    string
	onInferBefore202 func(req protocol.AsyncInferRequest)
	onInferSubmit    func(req protocol.AsyncInferRequest)
	onToolSubmit     func(req protocol.ToolExecRequest)
}

func newFakePlanes(t *testing.T, rec *fakePlaneRecorder) (inferSrv, toolSrv *httptest.Server) {
	t.Helper()

	inferSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/inference/background" && r.Method == http.MethodPost:
			raw, _ := io.ReadAll(r.Body)
			rec.mu.Lock()
			rec.inferHeaders = append(rec.inferHeaders, r.Header.Clone())
			rec.inferRawBodies = append(rec.inferRawBodies, raw)
			rec.mu.Unlock()

			var req protocol.AsyncInferRequest
			if err := json.Unmarshal(raw, &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if rec.onInferBefore202 != nil {
				rec.onInferBefore202(req)
			}
			waitHdr := rec.inferWaitEstMs
			if waitHdr == "" {
				waitHdr = "1200"
			}
			w.Header().Set(protocol.HeaderLLMWaitEstimateMs, waitHdr)
			w.Header().Set(protocol.HeaderLLMQueueDepth, "4")
			w.Header().Set("Keep-Alive", "timeout=5")
			w.Header().Set("Connection", "Keep-Alive, X-Custom-Hop")
			w.Header().Set("X-Custom-Hop", "strip-me")
			w.Header().Set("X-Upstream-Safe", "keep-me")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"accepted": true, "request_id": req.RequestID})
			if rec.onInferSubmit != nil {
				go rec.onInferSubmit(req)
			}

		case strings.HasPrefix(r.URL.Path, "/v1/kv/") && strings.HasSuffix(r.URL.Path, "/offload"):
			rec.controlCalls.Add(1)
			if d := rec.controlDelayMs.Load(); d > 0 {
				time.Sleep(time.Duration(d) * time.Millisecond)
			}
			if st := rec.controlStatus.Load(); st != 0 {
				http.Error(w, "infer control error", int(st))
				return
			}
			var hint protocol.KVHint
			_ = json.NewDecoder(r.Body).Decode(&hint)
			rec.mu.Lock()
			rec.kvOffloads = append(rec.kvOffloads, hint)
			rec.mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case strings.HasPrefix(r.URL.Path, "/v1/kv/") && strings.HasSuffix(r.URL.Path, "/prefetch"):
			rec.controlCalls.Add(1)
			if st := rec.controlStatus.Load(); st != 0 {
				http.Error(w, "infer control error", int(st))
				return
			}
			var hint protocol.KVHint
			_ = json.NewDecoder(r.Body).Decode(&hint)
			rec.mu.Lock()
			rec.kvPrefetches = append(rec.kvPrefetches, hint)
			rec.mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case strings.HasPrefix(r.URL.Path, "/v1/sessions/") && strings.HasSuffix(r.URL.Path, "/state"):
			w.WriteHeader(http.StatusOK)

		case r.URL.Path == "/v1/signals":
			rec.mu.Lock()
			q := rec.inferQueue
			rec.mu.Unlock()
			_ = json.NewEncoder(w).Encode(protocol.AutoscalerSignals{
				InferQueueDepth:        q,
				PeakInferQueueDepth:    q + 2,
				RecommendedGPUReplicas: 3,
			})

		default:
			http.NotFound(w, r)
		}
	}))

	toolSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1/tools/execute" && r.Method == http.MethodPost:
			raw, _ := io.ReadAll(r.Body)
			rec.mu.Lock()
			rec.toolRawBodies = append(rec.toolRawBodies, raw)
			rec.mu.Unlock()

			var req protocol.ToolExecRequest
			if err := json.Unmarshal(raw, &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if rec.onToolSubmit != nil {
				rec.onToolSubmit(req)
			}
			waitHdr := rec.toolWaitEstMs
			if waitHdr == "" {
				waitHdr = "2500"
			}
			w.Header().Set(protocol.HeaderToolWaitEstimateMs, waitHdr)
			w.Header().Set(protocol.HeaderToolQueueDepth, "3")
			w.Header().Set(protocol.HeaderToolStateful, "true")
			w.Header().Set(protocol.HeaderToolRouteTarget, protocol.RouteTargetSubstrateActor)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(map[string]any{"accepted": true, "request_id": req.RequestID})

		case strings.HasPrefix(r.URL.Path, "/v1/actors/") && strings.HasSuffix(r.URL.Path, "/suspend"):
			rec.controlCalls.Add(1)
			if d := rec.controlDelayMs.Load(); d > 0 {
				time.Sleep(time.Duration(d) * time.Millisecond)
			}
			if st := rec.controlStatus.Load(); st != 0 {
				http.Error(w, "tool control error", int(st))
				return
			}
			rec.mu.Lock()
			rec.suspends = append(rec.suspends, r.URL.Path)
			rec.mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case strings.HasPrefix(r.URL.Path, "/v1/actors/") && strings.HasSuffix(r.URL.Path, "/prewarm"):
			rec.controlCalls.Add(1)
			if st := rec.controlStatus.Load(); st != 0 {
				http.Error(w, "tool control error", int(st))
				return
			}
			rec.mu.Lock()
			rec.prewarms = append(rec.prewarms, r.URL.Path)
			rec.mu.Unlock()
			w.WriteHeader(http.StatusOK)

		case strings.HasPrefix(r.URL.Path, "/v1/sessions/") && strings.HasSuffix(r.URL.Path, "/state"):
			w.WriteHeader(http.StatusOK)

		case r.URL.Path == "/v1/signals":
			rec.mu.Lock()
			q := rec.toolQueue
			rec.mu.Unlock()
			_ = json.NewEncoder(w).Encode(protocol.AutoscalerSignals{
				ToolQueueDepth:          q,
				PeakToolQueueDepth:      q + 1,
				RecommendedActorWorkers: 5,
			})

		default:
			http.NotFound(w, r)
		}
	}))

	t.Cleanup(func() {
		inferSrv.Close()
		toolSrv.Close()
	})
	return inferSrv, toolSrv
}

func makeLLMDAsyncPubSubPush(t *testing.T, wire protocol.ResultMessage) []byte {
	t.Helper()
	wireBytes, err := json.Marshal(wire)
	if err != nil {
		t.Fatalf("marshal ResultMessage: %v", err)
	}
	env := protocol.PubSubPushEnvelope{
		Message: protocol.PubSubPushMessage{
			Data:      base64.StdEncoding.EncodeToString(wireBytes),
			MessageID: "msg-" + wire.ID,
		},
		Subscription: "projects/test/subscriptions/xplane",
	}
	out, err := json.Marshal(env)
	if err != nil {
		t.Fatalf("marshal PubSubPushEnvelope: %v", err)
	}
	return out
}

func hostOf(t *testing.T, rawURL string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse url %q: %v", rawURL, err)
	}
	return u.Host
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// Covers B1, B2, I5, I7, I10: faithful raw payload forwarding, real llm-d-async
// ResultMessage relay (no placeholders!), DEADLINE_EXCEEDED -> 504, invalid
// status_code -> 502 (no panic), stream:true buffered SSE framing, and auth/trace
// header forwarding.
func TestSyncBridge_FaithfulRelay_SSE_Errors_AndHeaders(t *testing.T) {
	t.Parallel()

	rec := &fakePlaneRecorder{inferWaitEstMs: "900"}
	var mode atomic.Int32 // 0=chat, 1=deadline, 2=bad-status, 3=response

	rec.onInferSubmit = func(req protocol.AsyncInferRequest) {
		var wire protocol.ResultMessage
		switch mode.Load() {
		case 0:
			// Wait deterministically for O1 suspend to be issued before firing Frame-1
			// so this test always exercises the suspend -> Frame-1 prewarm path.
			if req.Frame1CallbackURL != "" && req.HasTools {
				deadline := time.Now().Add(time.Second)
				for time.Now().Before(deadline) {
					rec.mu.Lock()
					n := len(rec.suspends)
					rec.mu.Unlock()
					if n >= 1 {
						break
					}
					time.Sleep(2 * time.Millisecond)
				}
				f1, _ := json.Marshal(protocol.Frame1Notification{
					RequestID: req.RequestID,
					SessionID: req.SessionID,
					TurnIndex: req.TurnIndex,
					ToolName:  "bash",
					Stateful:  true,
				})
				if r, err := http.Post(req.Frame1CallbackURL, "application/json", bytes.NewReader(f1)); err == nil {
					_ = r.Body.Close()
				}
			}
			wire = protocol.ResultMessage{
				ID:              req.RequestID,
				StatusCode:      http.StatusOK,
				ContentType:     "application/json",
				PayloadEncoding: "utf-8",
				Payload:         `{"id":"chatcmpl-real-42","object":"chat.completion","created":1734134400,"model":"qwen3-32b","choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_99","type":"function","function":{"name":"bash","arguments":"{\"cmd\":\"go test ./...\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":42,"completion_tokens":18,"total_tokens":60}}`,
			}
		case 1:
			wire = protocol.ResultMessage{
				ID:           req.RequestID,
				StatusCode:   0,
				ErrorCode:    "DEADLINE_EXCEEDED",
				ErrorMessage: "request deadline exceeded in queue",
			}
		case 2:
			wire = protocol.ResultMessage{
				ID:         req.RequestID,
				StatusCode: 9999,
				Payload:    `{"bad":true}`,
			}
		case 3:
			wire = protocol.ResultMessage{
				ID:              req.RequestID,
				StatusCode:      http.StatusOK,
				ContentType:     "application/json",
				PayloadEncoding: "utf-8",
				Payload:         `{"id":"resp_77","object":"response","status":"completed","model":"gpt-5-codex","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"exact model answer"}]}]}`,
			}
		}
		push := makeLLMDAsyncPubSubPush(t, wire)
		if r, err := http.Post(req.CallbackURL, "application/json", bytes.NewReader(push)); err == nil {
			_ = r.Body.Close()
		}
	}

	inferSrv, toolSrv := newFakePlanes(t, rec)
	orch, err := New(Config{
		InferGatewayURL: inferSrv.URL,
		ToolExecutorURL: toolSrv.URL,
		Flags:           policy.DefaultOptimizationFlags(),
		StopGraceWindow: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	dataSrv := httptest.NewServer(orch.DataHandler())
	defer dataSrv.Close()
	orch.SetSelfBaseURL(dataSrv.URL)

	// 1. Faithful chat.completion relay (messages, tools, temperature, Authorization, traceparent).
	clientBody := `{"model":"qwen3-32b","temperature":0.2,"session_id":"sess-b1","actor_id":"default/sandbox-1","tools":[{"type":"function","function":{"name":"bash"}}],"messages":[{"role":"user","content":"run unit tests"}]}`
	req1, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(clientBody))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("Authorization", "Bearer sk-real-token")
	req1.Header.Set("Traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatalf("POST /v1/chat/completions: %v", err)
	}
	body1, _ := io.ReadAll(resp1.Body)
	_ = resp1.Body.Close()

	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", resp1.StatusCode, body1)
	}
	// Exact model tool arguments & usage relayed verbatim (ZERO placeholder strings).
	if !strings.Contains(string(body1), `go test ./...`) || !strings.Contains(string(body1), `"total_tokens":60`) {
		t.Fatalf("bridged response did not relay real model payload: %s", body1)
	}
	if strings.Contains(string(body1), "completed via xplane") {
		t.Fatalf("placeholder text leaked into response: %s", body1)
	}

	// Verify upstream received verbatim client payload + Authorization + Traceparent.
	rec.mu.Lock()
	var forwarded protocol.AsyncInferRequest
	_ = json.Unmarshal(rec.inferRawBodies[0], &forwarded)
	gotAuth := rec.inferHeaders[0].Get("Authorization")
	gotTrace := rec.inferHeaders[0].Get("Traceparent")
	rec.mu.Unlock()
	if !strings.Contains(string(forwarded.Payload), `"run unit tests"`) || !strings.Contains(string(forwarded.Payload), `"temperature":0.2`) {
		t.Fatalf("upstream Payload dropped conversation/params: %s", forwarded.Payload)
	}
	if gotAuth != "Bearer sk-real-token" || !strings.HasPrefix(gotTrace, "00-4bf92f35") {
		t.Fatalf("upstream headers dropped auth/trace: auth=%q trace=%q", gotAuth, gotTrace)
	}

	waitUntil(t, time.Second, func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return len(rec.suspends) >= 1 && len(rec.prewarms) >= 1
	}, "O1 suspend + O2 Frame-1 prewarm")

	// 2. stream:true on /v1/chat/completions -> buffered OpenAI SSE chunks + [DONE].
	streamBody := `{"model":"qwen3-32b","stream":true,"session_id":"sess-stream","messages":[{"role":"user","content":"stream me"}]}`
	respStream, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(streamBody))
	if err != nil {
		t.Fatalf("stream chat failed: %v", err)
	}
	sseBytes, _ := io.ReadAll(respStream.Body)
	_ = respStream.Body.Close()
	if respStream.StatusCode != http.StatusOK || !strings.HasPrefix(respStream.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("stream response status=%d ct=%q body=%s", respStream.StatusCode, respStream.Header.Get("Content-Type"), sseBytes)
	}
	if !strings.Contains(string(sseBytes), `"chat.completion.chunk"`) || !strings.Contains(string(sseBytes), `go test ./...`) || !strings.Contains(string(sseBytes), "data: [DONE]") {
		t.Fatalf("invalid SSE payload: %s", sseBytes)
	}

	// 3. stream:true on /v1/responses -> response.output_text.delta + response.completed.
	mode.Store(3)
	respSSE, err := http.Post(dataSrv.URL+"/v1/responses", "application/json", strings.NewReader(`{"model":"gpt-5-codex","stream":true,"session_id":"sess-r-sse","input":"hi"}`))
	if err != nil {
		t.Fatalf("stream responses failed: %v", err)
	}
	rSSEBytes, _ := io.ReadAll(respSSE.Body)
	_ = respSSE.Body.Close()
	if !strings.Contains(string(rSSEBytes), "event: response.completed") || !strings.Contains(string(rSSEBytes), "exact model answer") {
		t.Fatalf("invalid Responses SSE payload: %s", rSSEBytes)
	}

	// 4. DEADLINE_EXCEEDED with empty payload and status_code=0 -> 504 Gateway Timeout (never 200, never hang).
	mode.Store(1)
	respDL, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"session_id":"sess-dl","messages":[{"role":"user","content":"slow"}]}`))
	if err != nil {
		t.Fatalf("deadline request failed: %v", err)
	}
	_ = respDL.Body.Close()
	if respDL.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("DEADLINE_EXCEEDED status = %d, want 504", respDL.StatusCode)
	}

	// 5. Out-of-range status_code=9999 -> 502 Bad Gateway (never panic).
	mode.Store(2)
	respBad, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"session_id":"sess-bad-st","messages":[{"role":"user","content":"bad"}]}`))
	if err != nil {
		t.Fatalf("bad status request failed: %v", err)
	}
	_ = respBad.Body.Close()
	if respBad.StatusCode != http.StatusBadGateway {
		t.Fatalf("invalid status_code 9999 mapped to %d, want 502", respBad.StatusCode)
	}
}

// Covers B3, B4, B5, I8: callback token auth, anti-SSRF blocking admin port,
// passthrough removal, fixed authenticated /v1/callbacks/pubsub-push, and 404 on unknown IDs.
func TestSecurityBoundaries_CallbackAuth_AntiSSRF_PubSubPush_AndNoPassthrough(t *testing.T) {
	t.Parallel()

	rec := &fakePlaneRecorder{inferWaitEstMs: "100", toolWaitEstMs: "100"}
	var lastInferReq atomic.Pointer[protocol.AsyncInferRequest]
	rec.onInferSubmit = func(req protocol.AsyncInferRequest) {
		rCopy := req
		lastInferReq.Store(&rCopy)
	}

	inferSrv, toolSrv := newFakePlanes(t, rec)

	// Allowlist ONLY a dedicated mock client callback server, NOT the admin port.
	clientCB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer clientCB.Close()

	cbPol, err := protocol.NewCallbackPolicy([]string{hostOf(t, clientCB.URL)}, false)
	if err != nil {
		t.Fatalf("NewCallbackPolicy: %v", err)
	}

	orch, err := New(Config{
		InferGatewayURL: inferSrv.URL,
		ToolExecutorURL: toolSrv.URL,
		CallbackSecret:  "super-secret-pubsub-key",
		CallbackPolicy:  cbPol,
		Flags:           policy.DefaultOptimizationFlags(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	dataSrv := httptest.NewServer(orch.DataHandler())
	defer dataSrv.Close()
	adminSrv := httptest.NewServer(orch.AdminHandler())
	defer adminSrv.Close()
	orch.SetSelfBaseURL(dataSrv.URL)

	// 1. SSRF attempt via tool callback_url targeting adminSrv -> 403 Forbidden.
	ssrfBody := fmt.Sprintf(`{"request_id":"t-ssrf","session_id":"s-ssrf","tool_name":"ls","callback_url":"%s/v1alpha/sessions/victim/bind"}`, adminSrv.URL)
	rSSRF, err := http.Post(dataSrv.URL+"/v1/tools/execute", "application/json", strings.NewReader(ssrfBody))
	if err != nil {
		t.Fatalf("SSRF request error: %v", err)
	}
	_ = rSSRF.Body.Close()
	if rSSRF.StatusCode != http.StatusForbidden {
		t.Fatalf("SSRF callback_url status = %d, want 403", rSSRF.StatusCode)
	}

	// 2. Removed passthrough routes (/v1/actors/* and /v1/kv/*) return 404 on data port.
	for _, path := range []string{"/v1/actors/other/box/suspend", "/v1/kv/sess-1/offload"} {
		rp, err := http.Post(dataSrv.URL+path, "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatalf("passthrough probe %s: %v", path, err)
		}
		_ = rp.Body.Close()
		if rp.StatusCode != http.StatusNotFound {
			t.Fatalf("data port %s status = %d, want 404", path, rp.StatusCode)
		}
	}

	// 3. Data-plane state=delete is rejected with 403 Forbidden.
	rDel, err := http.Post(dataSrv.URL+"/v1/sessions/s1/state", "application/json", strings.NewReader(`{"state":"delete"}`))
	if err != nil {
		t.Fatalf("data delete probe: %v", err)
	}
	_ = rDel.Body.Close()
	if rDel.StatusCode != http.StatusForbidden {
		t.Fatalf("data port state=delete status = %d, want 403", rDel.StatusCode)
	}

	// 4. Unknown callback IDs return 404 (not 200).
	for _, path := range []string{
		"/internal/sync-complete/unknown-id?token=bad",
		"/v1/callbacks/tool?route_id=unknown&token=bad",
		"/v1/callbacks/frame1?route_id=unknown&token=bad",
		"/v1/callbacks/infer?route_id=unknown&token=bad",
	} {
		ru, err := http.Post(dataSrv.URL+path, "application/json", strings.NewReader(`{"id":"unknown","status_code":200}`))
		if err != nil {
			t.Fatalf("unknown callback %s: %v", path, err)
		}
		_ = ru.Body.Close()
		if ru.StatusCode != http.StatusNotFound {
			t.Fatalf("unknown callback %s status = %d, want 404", path, ru.StatusCode)
		}
	}

	// 5. Forged completion without valid token gets 401; valid fixed /v1/callbacks/pubsub-push succeeds!
	syncDone := make(chan int, 1)
	go func() {
		r, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"session_id":"s-push","model":"m","messages":[{"role":"user","content":"hello"}]}`))
		if err != nil {
			syncDone <- 0
			return
		}
		_ = r.Body.Close()
		syncDone <- r.StatusCode
	}()

	waitUntil(t, time.Second, func() bool { return lastInferReq.Load() != nil }, "sync request admitted")
	admitted := lastInferReq.Load()

	// Try forging completion with wrong token -> 401 Unauthorized.
	forgedPush := makeLLMDAsyncPubSubPush(t, protocol.ResultMessage{
		ID:         admitted.RequestID,
		StatusCode: 200,
		Payload:    `{"forged":true}`,
	})
	badTokURL := dataSrv.URL + "/internal/sync-complete/" + admitted.RequestID + "?token=wrong"
	rForge, err := http.Post(badTokURL, "application/json", bytes.NewReader(forgedPush))
	if err != nil {
		t.Fatalf("forged request error: %v", err)
	}
	_ = rForge.Body.Close()
	if rForge.StatusCode != http.StatusUnauthorized {
		t.Fatalf("forged completion status = %d, want 401", rForge.StatusCode)
	}

	// Try /v1/callbacks/pubsub-push with bad secret -> 401 Unauthorized.
	badPushReq, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/callbacks/pubsub-push", bytes.NewReader(forgedPush))
	badPushReq.Header.Set("Authorization", "Bearer wrong-secret")
	rBadPush, _ := http.DefaultClient.Do(badPushReq)
	_ = rBadPush.Body.Close()
	if rBadPush.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad pubsub-push secret status = %d, want 401", rBadPush.StatusCode)
	}

	// Deliver via authenticated fixed /v1/callbacks/pubsub-push -> 200 OK and sync client gets 200!
	goodPushReq, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/callbacks/pubsub-push", bytes.NewReader(forgedPush))
	goodPushReq.Header.Set("Authorization", "Bearer super-secret-pubsub-key")
	rGoodPush, err := http.DefaultClient.Do(goodPushReq)
	if err != nil {
		t.Fatalf("good pubsub-push error: %v", err)
	}
	_ = rGoodPush.Body.Close()
	if rGoodPush.StatusCode != http.StatusOK {
		t.Fatalf("good pubsub-push status = %d, want 200", rGoodPush.StatusCode)
	}
	if code := <-syncDone; code != http.StatusOK {
		t.Fatalf("bridged sync status = %d, want 200", code)
	}
}

// Covers B6 + I1: failed downstream tool delivery preserves route for retry without
// double-decrementing inFlightTools; fast callback beating 202 suppresses O4 offload.
func TestToolCallback_RetryPreservesRouteAndFastCallbackPreventsO4Orphan(t *testing.T) {
	t.Parallel()

	var failFirst atomic.Bool
	failFirst.Store(true)
	var clientHits atomic.Int32
	clientCB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := clientHits.Add(1)
		if n == 1 && failFirst.Load() {
			http.Error(w, "temporary client error", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer clientCB.Close()

	var wrappedCBURL atomic.Pointer[string]
	var fireBefore202 atomic.Bool
	rec := &fakePlaneRecorder{toolWaitEstMs: "3000"}
	rec.onToolSubmit = func(req protocol.ToolExecRequest) {
		u := req.CallbackURL
		wrappedCBURL.Store(&u)
		if fireBefore202.Load() {
			// Deliver tool callback BEFORE returning 202 to test I1 timer race!
			resBody, _ := json.Marshal(protocol.ToolExecResult{RequestID: req.RequestID, SessionID: req.SessionID, ToolName: req.ToolName})
			if resp, err := http.Post(req.CallbackURL, "application/json", bytes.NewReader(resBody)); err == nil {
				_ = resp.Body.Close()
			}
		}
	}

	inferSrv, toolSrv := newFakePlanes(t, rec)
	cbPol, _ := protocol.NewCallbackPolicy([]string{hostOf(t, clientCB.URL)}, false)
	orch, err := New(Config{
		InferGatewayURL: inferSrv.URL,
		ToolExecutorURL: toolSrv.URL,
		CallbackPolicy:  cbPol,
		Flags:           policy.DefaultOptimizationFlags(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	dataSrv := httptest.NewServer(orch.DataHandler())
	defer dataSrv.Close()
	orch.SetSelfBaseURL(dataSrv.URL)

	// Submit Tool A and Tool B concurrently on same session s-b6.
	toolBody := func(id string) string {
		return fmt.Sprintf(`{"request_id":%q,"session_id":"s-b6","actor_id":"default/box-1","tool_name":"cargo_test","callback_url":"%s/done"}`, id, clientCB.URL)
	}
	rA, err := http.Post(dataSrv.URL+"/v1/tools/execute", "application/json", strings.NewReader(toolBody("tool-A")))
	if err != nil || rA.StatusCode != http.StatusAccepted {
		t.Fatalf("tool A failed: %v %v", err, rA)
	}
	_ = rA.Body.Close()
	urlA := *wrappedCBURL.Load()

	rB, err := http.Post(dataSrv.URL+"/v1/tools/execute", "application/json", strings.NewReader(toolBody("tool-B")))
	if err != nil || rB.StatusCode != http.StatusAccepted {
		t.Fatalf("tool B failed: %v %v", err, rB)
	}
	_ = rB.Body.Close()

	// Both tools are in flight: inFlightTools == 2.
	if snap, _ := orch.engine.GetSession("s-b6"); snap.InFlightTools != 2 {
		t.Fatalf("InFlightTools = %d, want 2", snap.InFlightTools)
	}

	// First delivery for Tool A fails downstream (502) -> route MUST remain, inFlightTools == 1.
	cbPayload := `{"request_id":"tool-A","session_id":"s-b6","tool_name":"cargo_test"}`
	d1, err := http.Post(urlA, "application/json", strings.NewReader(cbPayload))
	if err != nil || d1.StatusCode != http.StatusBadGateway {
		t.Fatalf("first delivery status = %v (err=%v), want 502", d1, err)
	}
	_ = d1.Body.Close()
	if snap, _ := orch.engine.GetSession("s-b6"); snap.InFlightTools != 1 {
		t.Fatalf("after first delivery, InFlightTools = %d, want 1", snap.InFlightTools)
	}

	// Retry delivery for Tool A succeeds (200) -> route deleted, inFlightTools MUST STILL BE 1 (Tool B active!).
	failFirst.Store(false)
	d2, err := http.Post(urlA, "application/json", strings.NewReader(cbPayload))
	if err != nil || d2.StatusCode != http.StatusOK {
		t.Fatalf("retry delivery status = %v (err=%v), want 200", d2, err)
	}
	_ = d2.Body.Close()
	if snap, _ := orch.engine.GetSession("s-b6"); snap.InFlightTools != 1 {
		t.Fatalf("retry double-decremented InFlightTools: got %d, want 1", snap.InFlightTools)
	}

	// Now test I1: fast callback completes BEFORE 202 returns -> zero O4 KV offloads for s-fast.
	rec.mu.Lock()
	offloadsBefore := len(rec.kvOffloads)
	rec.mu.Unlock()

	fireBefore202.Store(true)
	rFast, err := http.Post(dataSrv.URL+"/v1/tools/execute", "application/json", strings.NewReader(fmt.Sprintf(`{"request_id":"tool-fast","session_id":"s-fast","actor_id":"default/box-fast","tool_name":"ls","callback_url":"%s/done"}`, clientCB.URL)))
	if err != nil || rFast.StatusCode != http.StatusAccepted {
		t.Fatalf("fast tool failed: %v %v", err, rFast)
	}
	_ = rFast.Body.Close()
	time.Sleep(40 * time.Millisecond)

	rec.mu.Lock()
	offloadsAfter := len(rec.kvOffloads)
	rec.mu.Unlock()
	if offloadsAfter != offloadsBefore {
		t.Fatalf("I1 race: O4 offloaded KV after tool already finished (before=%d after=%d)", offloadsBefore, offloadsAfter)
	}
}

// Covers I3 + I5 + I6 + I7: 4xx does not trip circuit breaker while 5xx does;
// >4 MiB returns 413; async-native holds inFlightLLM until callback; unknown
// JSON fields preserved; hop-by-hop headers stripped.
func TestBreaker4xxVs5xx_Body413_AsyncInFlightAndHeaderHygiene(t *testing.T) {
	t.Parallel()

	clientCB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer clientCB.Close()

	inferCBCh := make(chan string, 16)
	rec := &fakePlaneRecorder{inferWaitEstMs: "2000"}
	rec.onInferBefore202 = func(req protocol.AsyncInferRequest) {
		inferCBCh <- req.CallbackURL
	}
	inferSrv, toolSrv := newFakePlanes(t, rec)
	cbPol, _ := protocol.NewCallbackPolicy([]string{hostOf(t, clientCB.URL)}, false)

	orch, err := New(Config{
		InferGatewayURL:  inferSrv.URL,
		ToolExecutorURL:  toolSrv.URL,
		CallbackPolicy:   cbPol,
		Flags:            policy.DefaultOptimizationFlags(),
		BreakerThreshold: 2,
		BreakerCooldown:  time.Minute,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	dataSrv := httptest.NewServer(orch.DataHandler())
	defer dataSrv.Close()
	orch.SetSelfBaseURL(dataSrv.URL)

	// 1. >4 MiB body must return 413 Request Entity Too Large (not silently truncate).
	huge := bytes.Repeat([]byte("a"), defaultMaxRequestBodyBytes+1024)
	r413, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json", bytes.NewReader(huge))
	if err != nil {
		t.Fatalf("413 probe error: %v", err)
	}
	_ = r413.Body.Close()
	if r413.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status = %d, want 413", r413.StatusCode)
	}

	// 2. Control-plane 404 MUST NOT open the circuit breaker.
	rec.controlStatus.Store(http.StatusNotFound)
	for i := 0; i < 3; i++ {
		body := fmt.Sprintf(`{"request_id":"r404-%d","session_id":"s404-%d","actor_id":"default/b-%d","extra_custom_field":"keep-me","callback_url":"%s/done"}`, i, i, i, clientCB.URL)
		resp, err := http.Post(dataSrv.URL+"/v1/inference/background", "application/json", strings.NewReader(body))
		if err != nil || resp.StatusCode != http.StatusAccepted {
			t.Fatalf("infer 404 test %d failed: %v %v", i, err, resp)
		}
		// Verify RFC 7230 hop-by-hop headers stripped while safe header kept!
		if resp.Header.Get("Keep-Alive") != "" || resp.Header.Get("X-Custom-Hop") != "" {
			t.Fatalf("hop-by-hop header leaked: Keep-Alive=%q X-Custom-Hop=%q", resp.Header.Get("Keep-Alive"), resp.Header.Get("X-Custom-Hop"))
		}
		if resp.Header.Get("X-Upstream-Safe") != "keep-me" {
			t.Fatalf("safe upstream header dropped: %v", resp.Header)
		}
		_ = resp.Body.Close()
	}
	waitUntil(t, time.Second, func() bool { return rec.controlCalls.Load() >= 3 }, "3 control 404 calls")
	if m := orch.Metrics(); m.ToolBreaker.State != policy.CircuitClosed {
		t.Fatalf("404 responses tripped circuit breaker: %+v", m.ToolBreaker)
	}

	// Verify unknown JSON field "extra_custom_field" was preserved upstream (I7)!
	rec.mu.Lock()
	forwarded0 := string(rec.inferRawBodies[0])
	rec.mu.Unlock()
	if !strings.Contains(forwarded0, `"extra_custom_field":"keep-me"`) {
		t.Fatalf("unknown JSON field dropped on /v1/inference/background: %s", forwarded0)
	}

	// Verify I6: async-native request holds inFlightLLM == 1 until /v1/callbacks/infer completes!
	// Drain the first two callback URLs so we complete s404-2 deterministically.
	<-inferCBCh
	<-inferCBCh
	cbURL2 := <-inferCBCh
	if snap, _ := orch.engine.GetSession("s404-2"); snap.InFlightLLM != 1 {
		t.Fatalf("async-native InFlightLLM before callback = %d, want 1", snap.InFlightLLM)
	}
	cbDone, err := http.Post(cbURL2, "application/json", strings.NewReader(`{"id":"r404-2","status_code":200,"payload":"{\"choices\":[{\"finish_reason\":\"stop\"}]}"}`))
	if err != nil || cbDone.StatusCode != http.StatusOK {
		t.Fatalf("infer callback failed: %v %v", err, cbDone)
	}
	_ = cbDone.Body.Close()
	if snap, _ := orch.engine.GetSession("s404-2"); snap.InFlightLLM != 0 {
		t.Fatalf("async-native InFlightLLM after callback = %d, want 0", snap.InFlightLLM)
	}

	// 3. Control-plane 500 DOES open the circuit breaker after threshold=2, while data plane stays 202.
	rec.controlCalls.Store(0)
	rec.controlStatus.Store(http.StatusInternalServerError)
	for i := 0; i < 4; i++ {
		body := fmt.Sprintf(`{"request_id":"r500-%d","session_id":"s500-%d","actor_id":"default/c-%d","callback_url":"%s/done"}`, i, i, i, clientCB.URL)
		resp, err := http.Post(dataSrv.URL+"/v1/inference/background", "application/json", strings.NewReader(body))
		if err != nil || resp.StatusCode != http.StatusAccepted {
			t.Fatalf("infer 500 fail-open %d failed: %v %v", i, err, resp)
		}
		_ = resp.Body.Close()
		if i < 2 {
			target := int64(i + 1)
			waitUntil(t, time.Second, func() bool { return rec.controlCalls.Load() >= target }, "500 failure recorded")
		}
	}
	waitUntil(t, time.Second, func() bool {
		m := orch.Metrics()
		return m.ToolBreaker.State == policy.CircuitOpen && m.ToolBreaker.ShortCircuited >= 1
	}, "tool breaker opened on 500s")
}

// Covers I2: concurrent idle sweep across slow sessions does not serialize barriers.
func TestIdleSweep_BoundedConcurrencyNoSerialStall(t *testing.T) {
	t.Parallel()

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	rec := &fakePlaneRecorder{}
	rec.controlDelayMs.Store(60) // 60ms per suspend RPC
	inferSrv, toolSrv := newFakePlanes(t, rec)

	orch, err := New(Config{
		InferGatewayURL:   inferSrv.URL,
		ToolExecutorURL:   toolSrv.URL,
		Flags:             policy.DefaultOptimizationFlags(),
		IdleTimeout:       5 * time.Minute,
		ReconcileInterval: time.Hour,
		Now:               nowFn,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	// Seed 12 idle sessions.
	for i := 0; i < 12; i++ {
		sid := fmt.Sprintf("idle-%d", i)
		_, _ = orch.engine.BeginLLMRequest(sid, fmt.Sprintf("default/box-%d", i), protocol.ActorRoleToolExecutor)
		orch.engine.EndLLMRequest(sid, "", nil)
	}

	clockMu.Lock()
	now = now.Add(6 * time.Minute)
	clockMu.Unlock()

	start := time.Now()
	orch.ReconcileNow(context.Background())
	elapsed := time.Since(start)

	// Serial 12 * (60ms suspend + 60ms offload) would take ~1440ms.
	// With 8 concurrent workers it finishes in ~2 batches (~250-400ms).
	if elapsed > 900*time.Millisecond {
		t.Fatalf("idle sweep took %v, expected bounded-concurrency execution (<900ms)", elapsed)
	}
	if m := orch.Metrics(); m.IdleTransitions != 12 {
		t.Fatalf("IdleTransitions = %d, want 12", m.IdleTransitions)
	}
}

// Covers B2 + I1 + Admin plane separation + bounded ring buffer + gated --actor-domain Host fallback.
func TestAdminPlane_FailOpenCap_BoundedRing_AndGatedHostFallback(t *testing.T) {
	t.Parallel()

	rec := &fakePlaneRecorder{inferWaitEstMs: "100", inferQueue: 7, toolQueue: 4}
	inferSrv, toolSrv := newFakePlanes(t, rec)
	clientCB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer clientCB.Close()
	cbPol, _ := protocol.NewCallbackPolicy([]string{hostOf(t, clientCB.URL)}, false)
	allowlist, _ := protocol.NewAtespaceAllowlist("team-a")

	orch, err := New(Config{
		InferGatewayURL: inferSrv.URL,
		ToolExecutorURL: toolSrv.URL,
		CallbackPolicy:  cbPol,
		ActorDomain:     "actors.substrate.local",
		Allowlist:       allowlist,
		Flags:           policy.DefaultOptimizationFlags(),
		MaxSessions:     2,
		HopRingCapacity: 6,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	dataSrv := httptest.NewServer(orch.DataHandler())
	defer dataSrv.Close()
	adminSrv := httptest.NewServer(orch.AdminHandler())
	defer adminSrv.Close()

	// I1: Unrelated external Host (xplane.example.com) must NOT bind example/xplane or 403!
	reqExt, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/tools/execute", strings.NewReader(fmt.Sprintf(`{"request_id":"h0","session_id":"s-ext","tool_name":"ls","callback_url":"%s/cb"}`, clientCB.URL)))
	reqExt.Host = "xplane.example.com"
	respExt, err := http.DefaultClient.Do(reqExt)
	if err != nil || respExt.StatusCode != http.StatusAccepted {
		t.Fatalf("external host request failed: %v %v", err, respExt)
	}
	_ = respExt.Body.Close()
	if snap, ok := orch.engine.GetSession("s-ext"); !ok || snap.ActorID != "" {
		t.Fatalf("xplane.example.com erroneously bound actor: %+v", snap)
	}

	// Host matching --actor-domain resolves team-a/box-1 cleanly.
	reqHost, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/tools/execute", strings.NewReader(fmt.Sprintf(`{"request_id":"h1","session_id":"s-host","tool_name":"ls","callback_url":"%s/cb"}`, clientCB.URL)))
	reqHost.Host = "box-1.team-a.actors.substrate.local"
	respHost, err := http.DefaultClient.Do(reqHost)
	if err != nil || respHost.StatusCode != http.StatusAccepted {
		t.Fatalf("Host subdomain fallback failed: %v %v", err, respHost)
	}
	_ = respHost.Body.Close()
	if snap, ok := orch.engine.GetSession("s-host"); !ok || snap.ActorID != "team-a/box-1" {
		t.Fatalf("Host fallback actor = %+v (ok=%v), want team-a/box-1", snap, ok)
	}

	// B2: Unauthenticated /v1/sessions/{id}/state for unknown sessions must NOT allocate records.
	stResp, err := http.Post(dataSrv.URL+"/v1/sessions/spam-sess/state", "application/json", strings.NewReader(`{"state":"idle"}`))
	if err != nil || stResp.StatusCode != http.StatusOK {
		t.Fatalf("unknown state call failed: %v %v", err, stResp)
	}
	_ = stResp.Body.Close()
	if orch.engine.SessionCount() != 2 {
		t.Fatalf("unknown /state created session record: count=%d, want 2", orch.engine.SessionCount())
	}

	// B2: At MaxSessions=2, live traffic for a 3rd session FAILS OPEN (202 Accepted, untracked) instead of 429!
	for i := 0; i < 8; i++ {
		body := fmt.Sprintf(`{"request_id":"r-%d","session_id":"s-third","actor_id":"team-a/box-3","callback_url":"%s/cb"}`, i, clientCB.URL)
		r, err := http.Post(dataSrv.URL+"/v1/inference/background", "application/json", strings.NewReader(body))
		if err != nil || r.StatusCode != http.StatusAccepted {
			t.Fatalf("at-cap live req %d status = %v (err=%v), want 202 fail-open", i, r, err)
		}
		_ = r.Body.Close()
	}

	// Verify bounded ring buffer and untracked cap counter on /v1alpha/metrics.
	mResp, _ := http.Get(adminSrv.URL + "/v1alpha/metrics")
	var m Metrics
	_ = json.NewDecoder(mResp.Body).Decode(&m)
	_ = mResp.Body.Close()
	if m.HopRingCapacity != 6 || m.HopSamplesRetained != 6 || m.HopSamplesTotal != 11 {
		t.Fatalf("ring buffer bounds violated: cap=%d retained=%d total=%d", m.HopRingCapacity, m.HopSamplesRetained, m.HopSamplesTotal)
	}
	if m.SessionsUntrackedCap != 8 || m.SessionsTracked != 2 {
		t.Fatalf("fail-open cap metrics mismatch: untracked=%d tracked=%d", m.SessionsUntrackedCap, m.SessionsTracked)
	}

	// DELETE /v1alpha/sessions/s-host actually removes the session and frees capacity!
	delReq, _ := http.NewRequest(http.MethodDelete, adminSrv.URL+"/v1alpha/sessions/s-host", nil)
	delResp, err := http.DefaultClient.Do(delReq)
	if err != nil || delResp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE session failed: %v %v", err, delResp)
	}
	_ = delResp.Body.Close()
	gAfter, _ := http.Get(adminSrv.URL + "/v1alpha/sessions/s-host")
	_ = gAfter.Body.Close()
	if gAfter.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after DELETE status = %d, want 404", gAfter.StatusCode)
	}
}

// Covers Round 2 findings I2, I3, I4, I5, I6, N1, N3:
//   - stream:true forces stream:false upstream, indexes parallel chat tool calls,
//     relays upstream SSE without double-wrapping, and emits full Responses SSE item events.
//   - Async-native infer completion deletes sibling Frame-1 route immediately (0 leak).
//   - Early tool completion after O4 KV offload triggers immediate PrefetchKV.
//   - Duplicate Pub/Sub push for completed sync waiter returns 200 OK; 1xx maps to 502.
func TestR2Regressions_SSE_Frame1Cleanup_EarlyToolPrefetch_AndPubSubAck(t *testing.T) {
	t.Parallel()

	clientCB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer clientCB.Close()

	var mode atomic.Int32 // 0=parallel-chat-tools, 1=upstream-already-sse, 2=responses-fn-call, 3=status-102, 4=async-native
	var lastInferReq atomic.Pointer[protocol.AsyncInferRequest]
	var lastToolCB atomic.Pointer[string]

	rec := &fakePlaneRecorder{inferWaitEstMs: "100", toolWaitEstMs: "8000"}
	rec.onInferSubmit = func(req protocol.AsyncInferRequest) {
		rCopy := req
		lastInferReq.Store(&rCopy)
		if mode.Load() == 4 {
			return
		}
		var wire protocol.ResultMessage
		switch mode.Load() {
		case 0:
			wire = protocol.ResultMessage{
				ID:          req.RequestID,
				StatusCode:  http.StatusOK,
				ContentType: "application/json",
				Payload:     `{"id":"chatcmpl-p","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function","function":{"name":"read","arguments":"{\"p\":\"a\"}"}},{"id":"c2","type":"function","function":{"name":"read","arguments":"{\"p\":\"b\"}"}}]},"finish_reason":"tool_calls"}]}`,
			}
		case 1:
			wire = protocol.ResultMessage{
				ID:          req.RequestID,
				StatusCode:  http.StatusOK,
				ContentType: "text/event-stream",
				Payload:     "data: {\"id\":\"already-sse\"}\n\ndata: [DONE]\n\n",
			}
		case 2:
			wire = protocol.ResultMessage{
				ID:          req.RequestID,
				StatusCode:  http.StatusOK,
				ContentType: "application/json",
				Payload:     `{"id":"resp-fc","object":"response","status":"completed","model":"m","output":[{"type":"function_call","id":"fc_1","call_id":"call_1","name":"bash","arguments":"{\"cmd\":\"ls\"}"}]}`,
			}
		case 3:
			wire = protocol.ResultMessage{
				ID:         req.RequestID,
				StatusCode: 102,
				Payload:    `{"processing":true}`,
			}
		}
		push := makeLLMDAsyncPubSubPush(t, wire)
		if resp, err := http.Post(req.CallbackURL, "application/json", bytes.NewReader(push)); err == nil {
			_ = resp.Body.Close()
		}
	}
	rec.onToolSubmit = func(req protocol.ToolExecRequest) {
		u := req.CallbackURL
		lastToolCB.Store(&u)
	}

	inferSrv, toolSrv := newFakePlanes(t, rec)
	cbPol, _ := protocol.NewCallbackPolicy([]string{hostOf(t, clientCB.URL)}, false)
	orch, err := New(Config{
		InferGatewayURL: inferSrv.URL,
		ToolExecutorURL: toolSrv.URL,
		CallbackSecret:  "r2-secret",
		CallbackPolicy:  cbPol,
		Flags:           policy.DefaultOptimizationFlags(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	dataSrv := httptest.NewServer(orch.DataHandler())
	defer dataSrv.Close()
	orch.SetSelfBaseURL(dataSrv.URL)

	// I2 + I3: stream:true forces stream:false upstream AND adds "index":0 and "index":1 to parallel tool calls.
	r0, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"m","stream":true,"stream_options":{"include_usage":true},"session_id":"s-sse","messages":[{"role":"user","content":"go"}]}`))
	if err != nil {
		t.Fatalf("chat stream failed: %v", err)
	}
	b0, _ := io.ReadAll(r0.Body)
	_ = r0.Body.Close()
	if r0.StatusCode != http.StatusOK {
		t.Fatalf("chat stream status = %d, want 200", r0.StatusCode)
	}
	admitted0 := lastInferReq.Load()
	if !strings.Contains(string(admitted0.Payload), `"stream":false`) || strings.Contains(string(admitted0.Payload), `"stream_options"`) {
		t.Fatalf("I2: upstream payload did not force stream:false / drop stream_options: %s", admitted0.Payload)
	}
	if !strings.Contains(string(b0), `"index":0`) || !strings.Contains(string(b0), `"index":1`) {
		t.Fatalf("I3: parallel tool calls missing index fields in SSE: %s", b0)
	}

	// N1: Duplicate Pub/Sub push for already-completed admitted0.RequestID returns 200 OK (ack),
	// whereas a never-seen ID returns 404.
	dupPush := makeLLMDAsyncPubSubPush(t, protocol.ResultMessage{ID: admitted0.RequestID, StatusCode: 200, Payload: `{}`})
	rDup, err := http.Post(dataSrv.URL+"/v1/callbacks/pubsub-push?token=r2-secret", "application/json", bytes.NewReader(dupPush))
	if err != nil || rDup.StatusCode != http.StatusOK {
		t.Fatalf("N1: duplicate pubsub push for completed waiter = %v (err=%v), want 200", rDup, err)
	}
	_ = rDup.Body.Close()

	// I2 defense-in-depth: if upstream returns text/event-stream anyway, relay without double-wrapping!
	mode.Store(1)
	r1, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"m","stream":true,"session_id":"s-sse2","messages":[{"role":"user","content":"go"}]}`))
	if err != nil {
		t.Fatalf("already-sse failed: %v", err)
	}
	b1, _ := io.ReadAll(r1.Body)
	_ = r1.Body.Close()
	if strings.Contains(string(b1), "data: data:") {
		t.Fatalf("I2: upstream SSE was double-wrapped: %s", b1)
	}
	if !strings.Contains(string(b1), `"already-sse"`) {
		t.Fatalf("I2: upstream SSE body not relayed: %s", b1)
	}

	// I4: Responses API function_call SSE emits created + output_item.added + arguments.{delta,done} + output_item.done + completed.
	mode.Store(2)
	r2, err := http.Post(dataSrv.URL+"/v1/responses", "application/json", strings.NewReader(`{"model":"m","stream":true,"session_id":"s-r2","input":"ls"}`))
	if err != nil {
		t.Fatalf("responses stream failed: %v", err)
	}
	b2, _ := io.ReadAll(r2.Body)
	_ = r2.Body.Close()
	for _, wantEv := range []string{
		"event: response.created",
		"event: response.output_item.added",
		"event: response.function_call_arguments.delta",
		"event: response.function_call_arguments.done",
		"event: response.output_item.done",
		"event: response.completed",
	} {
		if !strings.Contains(string(b2), wantEv) {
			t.Fatalf("I4: Responses SSE missing %q in:\n%s", wantEv, b2)
		}
	}

	// N3: 1xx status code (102) maps to 502 Bad Gateway.
	mode.Store(3)
	r3, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"m","session_id":"s-102","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("102 test failed: %v", err)
	}
	_ = r3.Body.Close()
	if r3.StatusCode != http.StatusBadGateway {
		t.Fatalf("N3: status 102 mapped to %d, want 502", r3.StatusCode)
	}

	// I5: Async-native turns delete sibling Frame-1 route immediately on completion (0 leaked routes).
	mode.Store(4)
	for i := 0; i < 5; i++ {
		lastInferReq.Store(nil)
		body := fmt.Sprintf(`{"request_id":"an-%d","session_id":"s-an","callback_url":"%s/done"}`, i, clientCB.URL)
		ri, err := http.Post(dataSrv.URL+"/v1/inference/background", "application/json", strings.NewReader(body))
		if err != nil || ri.StatusCode != http.StatusAccepted {
			t.Fatalf("async turn %d failed: %v %v", i, err, ri)
		}
		_ = ri.Body.Close()
		waitUntil(t, time.Second, func() bool { return lastInferReq.Load() != nil }, "async turn admitted")
		cb, err := http.Post(lastInferReq.Load().CallbackURL, "application/json", strings.NewReader(`{"id":"an","status_code":200,"payload":"{}"}`))
		if err != nil || cb.StatusCode != http.StatusOK {
			t.Fatalf("async infer callback %d failed: %v %v", i, err, cb)
		}
		_ = cb.Body.Close()
	}
	if infC, f1C, _ := orch.PendingCallbackCounts(); infC != 0 || f1C != 0 {
		t.Fatalf("I5: Frame-1 routes leaked after infer completions: infer=%d frame1=%d", infC, f1C)
	}

	// I6: Early tool completion after O4 KV offload immediately prefetches KV back to HBM.
	rt, err := http.Post(dataSrv.URL+"/v1/tools/execute", "application/json", strings.NewReader(fmt.Sprintf(`{"request_id":"t-early","session_id":"s-early","actor_id":"default/b1","tool_name":"cargo_test","callback_url":"%s/tool"}`, clientCB.URL)))
	if err != nil || rt.StatusCode != http.StatusAccepted {
		t.Fatalf("early tool submit failed: %v %v", err, rt)
	}
	_ = rt.Body.Close()
	waitUntil(t, time.Second, func() bool {
		snap, ok := orch.engine.GetSession("s-early")
		return ok && snap.KVTier == protocol.KVTierDRAM
	}, "O4 KV offload to DRAM")

	// Complete tool early (far before the 8s estimate).
	cbTool, err := http.Post(*lastToolCB.Load(), "application/json", strings.NewReader(`{"request_id":"t-early","session_id":"s-early","tool_name":"cargo_test"}`))
	if err != nil || cbTool.StatusCode != http.StatusOK {
		t.Fatalf("early tool callback failed: %v %v", err, cbTool)
	}
	_ = cbTool.Body.Close()

	waitUntil(t, time.Second, func() bool {
		snap, ok := orch.engine.GetSession("s-early")
		return ok && snap.KVTier == protocol.KVTierHBM && orch.Metrics().KVPrefetchesTriggered >= 1
	}, "I6 immediate KV prefetch back to HBM on early tool completion")
}

// Covers Round 3 N1: if Frame-1 arrives synchronously BEFORE the 202 response
// returns to xplane, O1 detects the epoch advance and skips SuspendActor so the
// actor is never stranded in SUSPENDED with zero prewarms.
func TestFrame1Before202_SkipsSuspendAndKeepsActorRunning(t *testing.T) {
	t.Parallel()

	rec := &fakePlaneRecorder{inferWaitEstMs: "2000"}
	rec.onInferBefore202 = func(req protocol.AsyncInferRequest) {
		if req.Frame1CallbackURL != "" {
			f1, _ := json.Marshal(protocol.Frame1Notification{
				RequestID: req.RequestID,
				SessionID: req.SessionID,
				TurnIndex: req.TurnIndex,
				ToolName:  "bash",
				Stateful:  true,
			})
			if r, err := http.Post(req.Frame1CallbackURL, "application/json", bytes.NewReader(f1)); err == nil {
				_ = r.Body.Close()
			}
		}
	}
	rec.onInferSubmit = func(req protocol.AsyncInferRequest) {
		push := makeLLMDAsyncPubSubPush(t, protocol.ResultMessage{
			ID:          req.RequestID,
			StatusCode:  http.StatusOK,
			ContentType: "application/json",
			Payload:     `{"id":"chatcmpl-f1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function","function":{"name":"bash","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`,
		})
		if r, err := http.Post(req.CallbackURL, "application/json", bytes.NewReader(push)); err == nil {
			_ = r.Body.Close()
		}
	}

	inferSrv, toolSrv := newFakePlanes(t, rec)
	orch, err := New(Config{
		InferGatewayURL: inferSrv.URL,
		ToolExecutorURL: toolSrv.URL,
		Flags:           policy.DefaultOptimizationFlags(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	dataSrv := httptest.NewServer(orch.DataHandler())
	defer dataSrv.Close()
	orch.SetSelfBaseURL(dataSrv.URL)

	resp, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json", strings.NewReader(`{"model":"m","session_id":"s-f1-race","actor_id":"default/box-f1","has_tools":true,"messages":[{"role":"user","content":"go"}]}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("sync chat failed: err=%v resp=%v", err, resp)
	}
	_ = resp.Body.Close()

	time.Sleep(40 * time.Millisecond)
	rec.mu.Lock()
	suspCount := len(rec.suspends)
	rec.mu.Unlock()
	if suspCount != 0 {
		t.Fatalf("N1: Frame-1 arrived before 202, expected 0 suspends, got %d", suspCount)
	}
	if snap, ok := orch.engine.GetSession("s-f1-race"); !ok || snap.ActorState != protocol.ActorStateRunning {
		t.Fatalf("N1: actor stranded after Frame-1-before-202: ok=%v snap=%+v", ok, snap)
	}
}
