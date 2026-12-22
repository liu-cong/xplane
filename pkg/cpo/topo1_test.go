package cpo

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liu-cong/xplane/pkg/policy"
	"github.com/liu-cong/xplane/pkg/protocol"
)

// recordingActorPlane is a deterministic, race-free ActorPlane for Topology 1 tests.
type recordingActorPlane struct {
	mu           sync.Mutex
	suspends     []string
	resumes      []string
	reasons      []string
	resumeCh     chan string
	suspendErr   error
	resumeFailN  int
	resumeErrors int
}

func newRecordingActorPlane() *recordingActorPlane {
	return &recordingActorPlane{
		resumeCh: make(chan string, 32),
	}
}

func (p *recordingActorPlane) SuspendActor(_ context.Context, actorID string, req protocol.ActorActionRequest) error {
	p.mu.Lock()
	err := p.suspendErr
	if err == nil {
		p.suspends = append(p.suspends, actorID)
		p.reasons = append(p.reasons, "suspend:"+req.Reason)
	}
	p.mu.Unlock()
	return err
}

func (p *recordingActorPlane) ResumeActor(_ context.Context, actorID string, req protocol.ActorActionRequest) error {
	p.mu.Lock()
	if p.resumeErrors < p.resumeFailN {
		p.resumeErrors++
		p.mu.Unlock()
		return errors.New("transient resume error")
	}
	p.resumes = append(p.resumes, actorID)
	p.reasons = append(p.reasons, "resume:"+req.Reason)
	p.mu.Unlock()
	select {
	case p.resumeCh <- req.Reason:
	default:
	}
	return nil
}

func newFixedPredictorServer(t *testing.T, estLLMMs float64) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/predict/llm":
			writeJSON(w, http.StatusOK, PreRequestHints{
				Prediction:         LLMPrediction{EstimatedMs: estLLMMs, BucketKey: "fixed"},
				QueueDepth:         1,
				SuspendRecommended: true,
				Headers: map[string]string{
					protocol.HeaderLLMWaitEstimateMs: fmt.Sprintf("%.0f", estLLMMs),
				},
			})
		case "/v1/predict/tool":
			writeJSON(w, http.StatusOK, ResponseCompleteHints{})
		default:
			http.NotFound(w, r)
		}
	}))
}

func (p *recordingActorPlane) SubmitTool(context.Context, []byte, http.Header, string, string) (UpstreamResponse, error) {
	return UpstreamResponse{}, ErrUnsupportedOperation
}

func (p *recordingActorPlane) NotifySessionState(context.Context, string, []byte, http.Header, string) (int, error) {
	return http.StatusOK, nil
}

func (p *recordingActorPlane) DeleteSession(context.Context, string, []byte) error {
	return nil
}

func (p *recordingActorPlane) Signals(context.Context) (protocol.AutoscalerSignals, error) {
	return protocol.AutoscalerSignals{RecommendedActorWorkers: 1}, nil
}

func (p *recordingActorPlane) counts() (suspends, resumes int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.suspends), len(p.resumes)
}

func TestTopo1_InActorAgent_WithAndWithoutCallID_DetachAndReplay_ZeroDupLLM(t *testing.T) {
	t.Parallel()

	var llmCalls atomic.Int32
	gate := make(chan struct{})
	var failNext atomic.Bool

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		if failNext.Load() {
			// Simulate upstream transport failure by hijacking or 500? Wait: return 502 via error or hijack.
			http.Error(w, "backend unavailable", http.StatusBadGateway)
			return
		}
		llmCalls.Add(1)
		if r.Header.Get(protocol.HeaderAgentCallID) != "" {
			<-gate
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"chatcmpl-topo1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"replayed cleanly"},"finish_reason":"stop"}]}`))
	}))
	defer upstream.Close()

	routerPlugin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/predict/llm":
			writeJSON(w, http.StatusOK, PreRequestHints{
				Prediction:         LLMPrediction{EstimatedMs: 1800, BucketKey: "long-decode"},
				QueueDepth:         3,
				SuspendRecommended: true,
				Headers: map[string]string{
					protocol.HeaderLLMWaitEstimateMs:     "1800",
					protocol.HeaderLLMQueueDepth:         "3",
					protocol.HeaderCPOSuspendRecommended: "true",
				},
			})
		case "/v1/predict/tool":
			writeJSON(w, http.StatusOK, ResponseCompleteHints{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer routerPlugin.Close()

	actorRec := newRecordingActorPlane()
	flags := policy.DefaultOptimizationFlags()
	flags.InActorReplay = false
	flags.PrewarmMode = protocol.PrewarmModeDemandWake
	flags.SuspendThresholdMs = 500

	orch, err := New(Config{
		InferGatewayURL:   upstream.URL,
		InferMode:         InferModeDirectSync,
		RouterPluginURL:   routerPlugin.URL,
		ActorPlane:        actorRec,
		KVBackend:         KVBackendSessionControl,
		SessionControlURL: upstream.URL,
		Flags:             flags,
		SyncTimeout:       10 * time.Second,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	dataSrv := httptest.NewServer(orch.DataHandler())
	defer dataSrv.Close()
	adminSrv := httptest.NewServer(orch.AdminHandler())
	defer adminSrv.Close()

	// Authoritatively bind session as in-actor-agent.
	bindResp, err := http.Post(adminSrv.URL+"/v1alpha/sessions/s-topo1/bind", "application/json",
		strings.NewReader(`{"actor_id":"default/agent-1","actor_role":"in-actor-agent"}`))
	if err != nil || bindResp.StatusCode != http.StatusOK {
		t.Fatalf("bind session: resp=%v err=%v", bindResp, err)
	}
	_ = bindResp.Body.Close()

	// 1. InActorReplay=false WITH X-Agent-Call-Id: MUST NOT suspend in-actor-agent.
	close(gate)
	req1, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"session_id":"s-topo1","model":"qwen3","messages":[{"role":"user","content":"hi"}]}`))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set(protocol.HeaderAgentCallID, "s-topo1:1:1")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil || resp1.StatusCode != http.StatusOK {
		t.Fatalf("req1 (InActorReplay=false) = %v, %v; want 200", resp1, err)
	}
	_ = resp1.Body.Close()
	if s, _ := actorRec.counts(); s != 0 {
		t.Fatalf("expected 0 suspends when InActorReplay=false, got %d", s)
	}

	// Enable InActorReplay live via POST /v1alpha/config.
	cfgResp, err := http.Post(adminSrv.URL+"/v1alpha/config", "application/json",
		strings.NewReader(`{"in_actor_replay":true,"prewarm_mode":"demand-wake"}`))
	if err != nil || cfgResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1alpha/config: resp=%v err=%v", cfgResp, err)
	}
	_ = cfgResp.Body.Close()

	// 2. InActorReplay=true WITHOUT X-Agent-Call-Id: MUST NEVER suspend in-actor-agent!
	reqNoID, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"session_id":"s-topo1","model":"qwen3","messages":[{"role":"user","content":"no call id"}]}`))
	reqNoID.Header.Set("Content-Type", "application/json")
	respNoID, err := http.DefaultClient.Do(reqNoID)
	if err != nil || respNoID.StatusCode != http.StatusOK {
		t.Fatalf("reqNoID = %v, %v; want 200", respNoID, err)
	}
	_ = respNoID.Body.Close()
	if s, _ := actorRec.counts(); s != 0 {
		t.Fatalf("expected 0 suspends without X-Agent-Call-Id, got %d", s)
	}

	// 3. InActorReplay=true WITH X-Agent-Call-Id: detaches upstream, suspends actor, returns 503 + X-CPO-Suspended + Retry-After!
	gate = make(chan struct{})
	beforeCalls := llmCalls.Load()

	reqDetach, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"session_id":"s-topo1","model":"qwen3","messages":[{"role":"user","content":"long turn"}]}`))
	reqDetach.Header.Set("Content-Type", "application/json")
	reqDetach.Header.Set(protocol.HeaderAgentCallID, "s-topo1:2:1")
	respDetach, err := http.DefaultClient.Do(reqDetach)
	if err != nil {
		t.Fatalf("reqDetach: %v", err)
	}
	_ = respDetach.Body.Close()
	if respDetach.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("detach status = %d, want 503", respDetach.StatusCode)
	}
	if respDetach.Header.Get(protocol.HeaderCPOSuspended) != "true" {
		t.Fatalf("X-CPO-Suspended = %q, want true", respDetach.Header.Get(protocol.HeaderCPOSuspended))
	}
	if respDetach.Header.Get("Retry-After") == "" {
		t.Fatal("expected non-empty Retry-After header on 503 suspend response")
	}
	if s, _ := actorRec.counts(); s != 1 {
		t.Fatalf("expected 1 actor suspend, got %d", s)
	}

	// Start a concurrent retry while upstream is STILL pending -> blocks on doneCh until gate closes!
	retryDone := make(chan *http.Response, 1)
	go func() {
		reqRetry, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-topo1","model":"qwen3","messages":[{"role":"user","content":"long turn"}]}`))
		reqRetry.Header.Set("Content-Type", "application/json")
		reqRetry.Header.Set(protocol.HeaderAgentCallID, "s-topo1:2:1")
		r, _ := http.DefaultClient.Do(reqRetry)
		retryDone <- r
	}()

	time.Sleep(40 * time.Millisecond)
	close(gate)

	respRetry := <-retryDone
	if respRetry == nil {
		t.Fatal("in-flight retry returned nil response")
	}
	retryBody, _ := io.ReadAll(respRetry.Body)
	_ = respRetry.Body.Close()
	if respRetry.StatusCode != http.StatusOK {
		t.Fatalf("in-flight retry status = %d, want 200 (body=%s)", respRetry.StatusCode, retryBody)
	}
	if respRetry.Header.Get(protocol.HeaderCPOReplayHit) != "true" {
		t.Fatalf("in-flight retry X-CPO-Replay-Hit = %q, want true", respRetry.Header.Get(protocol.HeaderCPOReplayHit))
	}
	if !strings.Contains(string(retryBody), "replayed cleanly") {
		t.Fatalf("unexpected retry body: %s", retryBody)
	}

	// Second retry after completion immediately hits cache with ZERO duplicate LLM calls!
	reqHit, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"session_id":"s-topo1","model":"qwen3","messages":[{"role":"user","content":"long turn"}]}`))
	reqHit.Header.Set("Content-Type", "application/json")
	reqHit.Header.Set(protocol.HeaderAgentCallID, "s-topo1:2:1")
	respHit, err := http.DefaultClient.Do(reqHit)
	if err != nil {
		t.Fatalf("reqHit: %v", err)
	}
	_ = respHit.Body.Close()
	if respHit.StatusCode != http.StatusOK || respHit.Header.Get(protocol.HeaderCPOReplayHit) != "true" {
		t.Fatalf("post-completion replay hit = status %d header %q", respHit.StatusCode, respHit.Header.Get(protocol.HeaderCPOReplayHit))
	}
	if got := llmCalls.Load() - beforeCalls; got != 1 {
		t.Fatalf("upstream LLM calls for X-Agent-Call-Id = %d, want 1 (zero duplicates)", got)
	}

	// Verify demand-wake resumed the actor when upstream completed.
	select {
	case reason := <-actorRec.resumeCh:
		if reason != "demand_wake_on_complete" {
			t.Fatalf("resume reason = %q, want demand_wake_on_complete", reason)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for demand_wake_on_complete ResumeActor")
	}

	// Verify metrics recorded replay_hits == 2 and role_suspends_skipped == 2.
	m := orch.Metrics()
	if m.ReplayHits != 2 {
		t.Fatalf("ReplayHits = %d, want 2", m.ReplayHits)
	}
	if m.RoleSuspendsSkipped < 2 {
		t.Fatalf("RoleSuspendsSkipped = %d, want >= 2", m.RoleSuspendsSkipped)
	}

	// 4. Failed detached upstream (502) releases the slot without negative-caching:
	// once upstream recovers, retrying the same X-Agent-Call-Id succeeds with 200 OK.
	failNext.Store(true)
	reqFail, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"session_id":"s-topo1","model":"qwen3","messages":[{"role":"user","content":"fail turn"}]}`))
	reqFail.Header.Set("Content-Type", "application/json")
	reqFail.Header.Set(protocol.HeaderAgentCallID, "s-topo1:3:1")
	respFail, err := http.DefaultClient.Do(reqFail)
	if err != nil {
		t.Fatalf("reqFail: %v", err)
	}
	_ = respFail.Body.Close()
	if respFail.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("reqFail initial status = %d, want 503", respFail.StatusCode)
	}
	// Wait for detached 502 to finish and wake actor, then recover upstream.
	select {
	case <-actorRec.resumeCh:
	case <-time.After(time.Second):
		t.Fatal("expected actor resume after detached 502")
	}
	failNext.Store(false)
	reqRecover, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"session_id":"s-topo1","model":"qwen3","messages":[{"role":"user","content":"fail turn"}]}`))
	reqRecover.Header.Set("Content-Type", "application/json")
	reqRecover.Header.Set(protocol.HeaderAgentCallID, "s-topo1:3:1")
	respRecover, err := http.DefaultClient.Do(reqRecover)
	if err != nil {
		t.Fatalf("reqRecover: %v", err)
	}
	_ = respRecover.Body.Close()
	// Slot was released (not negative-cached), so retry re-executes cleanly (detaches 503, then 200 on replay)!
	if respRecover.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("recover retry status = %d, want 503 fresh detach (not cached 502)", respRecover.StatusCode)
	}
	reqRecoverHit, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"session_id":"s-topo1","model":"qwen3","messages":[{"role":"user","content":"fail turn"}]}`))
	reqRecoverHit.Header.Set("Content-Type", "application/json")
	reqRecoverHit.Header.Set(protocol.HeaderAgentCallID, "s-topo1:3:1")
	respRecoverHit, err := http.DefaultClient.Do(reqRecoverHit)
	if err != nil {
		t.Fatalf("reqRecoverHit: %v", err)
	}
	_ = respRecoverHit.Body.Close()
	if respRecoverHit.StatusCode != http.StatusOK || respRecoverHit.Header.Get(protocol.HeaderCPOReplayHit) != "true" {
		t.Fatalf("recover replay hit = status %d header %q, want 200 + replay hit", respRecoverHit.StatusCode, respRecoverHit.Header.Get(protocol.HeaderCPOReplayHit))
	}

	// 5. Detached upstream timeout releases slot AND wakes concurrent in-flight waiter with 504 cleanly.
	slowUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(500 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
		}
	}))
	defer slowUpstream.Close()

	timeoutPred := newFixedPredictorServer(t, 1200)
	defer timeoutPred.Close()

	flagsTimeout := policy.DefaultOptimizationFlags()
	flagsTimeout.InActorReplay = true
	flagsTimeout.PrewarmMode = protocol.PrewarmModeDemandWake
	flagsTimeout.SuspendThresholdMs = 500
	orchTimeout, err := New(Config{
		InferGatewayURL:   slowUpstream.URL,
		InferMode:         InferModeDirectSync,
		RouterPluginURL:   timeoutPred.URL,
		ActorPlane:        newRecordingActorPlane(),
		KVBackend:         KVBackendSessionControl,
		SessionControlURL: slowUpstream.URL,
		Flags:             flagsTimeout,
		SyncTimeout:       80 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New timeout orch: %v", err)
	}
	defer orchTimeout.Close()
	timeoutSrv := httptest.NewServer(orchTimeout.DataHandler())
	defer timeoutSrv.Close()

	reqTO, _ := http.NewRequest(http.MethodPost, timeoutSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"session_id":"s-to","model":"qwen3","messages":[{"role":"user","content":"timeout"}]}`))
	reqTO.Header.Set("Content-Type", "application/json")
	reqTO.Header.Set(protocol.HeaderActorName, "agent-to")
	reqTO.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleInActorAgent))
	reqTO.Header.Set(protocol.HeaderAgentCallID, "s-to:1:1")
	respTO, err := http.DefaultClient.Do(reqTO)
	if err != nil || respTO.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("reqTO initial = %v, %v; want 503", respTO, err)
	}
	_ = respTO.Body.Close()

	reqTORetry, _ := http.NewRequest(http.MethodPost, timeoutSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"session_id":"s-to","model":"qwen3","messages":[{"role":"user","content":"timeout"}]}`))
	reqTORetry.Header.Set("Content-Type", "application/json")
	reqTORetry.Header.Set(protocol.HeaderActorName, "agent-to")
	reqTORetry.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleInActorAgent))
	reqTORetry.Header.Set(protocol.HeaderAgentCallID, "s-to:1:1")
	respTORetry, err := http.DefaultClient.Do(reqTORetry)
	if err != nil {
		t.Fatalf("reqTORetry: %v", err)
	}
	_ = respTORetry.Body.Close()
	if respTORetry.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("in-flight waiter on detached timeout = status %d, want 504", respTORetry.StatusCode)
	}
	if orchTimeout.Metrics().ReplayEntries != 0 {
		t.Fatalf("expected 0 replay entries after timeout release, got %d", orchTimeout.Metrics().ReplayEntries)
	}
}

func TestTopo1_PrewarmModes_OpenLoopTimer_And_DemandWake(t *testing.T) {
	t.Parallel()

	t.Run("open-loop-timer wakes before upstream finishes", func(t *testing.T) {
		t.Parallel()
		release := make(chan struct{})
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			<-release
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"ok","choices":[{"index":0,"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}]}`))
		}))
		defer upstream.Close()

		predSrv := newFixedPredictorServer(t, 1000)
		defer predSrv.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeOpenLoopTimer
		flags.PrewarmLeadMs = 400
		flags.SuspendThresholdMs = 500

		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			RouterPluginURL:   predSrv.URL,
			ActorPlane:        actorRec,
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             flags,
			TimeScale:         10.0, // (1000 - 400) / 10 = 60ms real timer
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer func() {
			close(release)
			orch.Close()
		}()

		srv := httptest.NewServer(orch.DataHandler())
		defer srv.Close()

		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-ol","model":"m","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderActorName, "agent-ol")
		req.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleInActorAgent))
		req.Header.Set(protocol.HeaderAgentCallID, "s-ol:1:1")

		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 suspend, got resp=%v err=%v", resp, err)
		}
		_ = resp.Body.Close()

		// Open-loop timer MUST wake actor BEFORE release closes!
		select {
		case reason := <-actorRec.resumeCh:
			if reason != "open_loop_timer" {
				t.Fatalf("resume reason = %q, want open_loop_timer", reason)
			}
		case <-time.After(time.Second):
			t.Fatal("open-loop-timer did not wake actor before upstream completion")
		}
	})

	t.Run("demand-wake waits until upstream completes", func(t *testing.T) {
		t.Parallel()
		release := make(chan struct{})
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			<-release
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"ok","choices":[{"index":0,"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}]}`))
		}))
		defer upstream.Close()

		predSrv := newFixedPredictorServer(t, 1000)
		defer predSrv.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeDemandWake
		flags.SuspendThresholdMs = 500

		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			RouterPluginURL:   predSrv.URL,
			ActorPlane:        actorRec,
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()

		srv := httptest.NewServer(orch.DataHandler())
		defer srv.Close()

		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-dw","model":"m","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderActorName, "agent-dw")
		req.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleInActorAgent))
		req.Header.Set(protocol.HeaderAgentCallID, "s-dw:1:1")

		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("expected 503 suspend, got resp=%v err=%v", resp, err)
		}
		_ = resp.Body.Close()

		// Must NOT wake prematurely while upstream is still blocked.
		select {
		case reason := <-actorRec.resumeCh:
			t.Fatalf("demand-wake woke prematurely with reason %q before upstream finished", reason)
		case <-time.After(80 * time.Millisecond):
		}

		// Releasing upstream wakes actor immediately with demand_wake_on_complete.
		close(release)
		select {
		case reason := <-actorRec.resumeCh:
			if reason != "demand_wake_on_complete" {
				t.Fatalf("resume reason = %q, want demand_wake_on_complete", reason)
			}
		case <-time.After(time.Second):
			t.Fatal("demand-wake did not wake actor after upstream completion")
		}
	})
}

func TestTopo1_DirectSync_ResponseTriggeredPlaneB_SessionControlKV(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var kvCalls []string
	kvDone := make(chan string, 16)

	scSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("x-atespace") != "agent-space" {
			http.Error(w, "missing x-atespace", http.StatusBadRequest)
			return
		}
		entry := r.Method + " " + r.URL.Path + " " + strings.TrimSpace(string(body))
		mu.Lock()
		kvCalls = append(kvCalls, entry)
		mu.Unlock()
		kvDone <- entry
		w.WriteHeader(http.StatusOK)
	}))
	defer scSrv.Close()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(protocol.HeaderToolWaitEstimateMs, "2200")
		w.Header().Set(protocol.HeaderKVOffloadRecommended, "true")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"chatcmpl-tool","choices":[{"index":0,"message":{"role":"assistant","tool_calls":[{"id":"c1","type":"function","function":{"name":"Bash","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`))
	}))
	defer upstream.Close()

	flags := policy.DefaultOptimizationFlags()
	flags.KVOffloadOnToolWait = true
	flags.KVOffloadThresholdMs = 1500
	flags.KVPrefetchWatchdogWaitMs = 500

	orch, err := New(Config{
		InferGatewayURL:   upstream.URL,
		InferMode:         InferModeDirectSync,
		ActorPlane:        newRecordingActorPlane(),
		KVBackend:         KVBackendSessionControl,
		SessionControlURL: scSrv.URL,
		Atespace:          "agent-space",
		Flags:             flags,
		TimeScale:         50.0, // Fast scaled lead-time + watchdog timers
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	srv := httptest.NewServer(orch.DataHandler())
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/v1/chat/completions", "application/json",
		strings.NewReader(`{"session_id":"s-planeb","model":"qwen3","messages":[{"role":"user","content":"run pytest"}]}`))
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("direct-sync response = %v, %v; want 200", resp, err)
	}
	_ = resp.Body.Close()

	// Expect 3 SessionControlAPI calls:
	// 1. archive (DRAM)
	// 2. prefetch (L2_DRAM -> HBM)
	// 3. heavy-tail watchdog archive (G3)
	got := make([]string, 0, 3)
	for i := 0; i < 3; i++ {
		select {
		case call := <-kvDone:
			got = append(got, call)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for O4 SessionControl call %d/3; received: %v", i+1, got)
		}
	}

	if !strings.Contains(got[0], "/v1alpha/sessions/s-planeb/archive") || !strings.Contains(got[0], `"target_tier":"DRAM"`) {
		t.Fatalf("call 0 = %q, want archive DRAM", got[0])
	}
	if !strings.Contains(got[1], "/v1alpha/sessions/s-planeb/prefetch") || !strings.Contains(got[1], `"sourceTier":"L2_DRAM"`) {
		t.Fatalf("call 1 = %q, want prefetch L2_DRAM", got[1])
	}
	if !strings.Contains(got[2], "/v1alpha/sessions/s-planeb/archive") || !strings.Contains(got[2], `"target_tier":"G3"`) {
		t.Fatalf("call 2 = %q, want watchdog archive G3", got[2])
	}

	deadline := time.Now().Add(time.Second)
	for {
		m := orch.Metrics()
		if m.ResponsePlaneBTriggers == 1 && m.KVOffloadsTriggered == 1 && m.KVPrefetchesTriggered == 1 && m.KVWatchdogReOffloads == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("unexpected Plane B metrics: %+v", m)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestTopo1_Adapters_KubectlATE_ATEAPIHTTP_And_SessionControlKV(t *testing.T) {
	t.Parallel()

	// 1. KubectlATEActorPlane CLI invocations + WakeURLTemplate + GetActorState.
	var cmds [][]string
	runner := func(_ context.Context, name string, args ...string) ([]byte, error) {
		full := append([]string{name}, args...)
		cmds = append(cmds, full)
		if len(args) > 0 && args[len(args)-1] == "json" {
			return []byte(`{"status":{"state":"SUSPENDED"}}`), nil
		}
		if len(args) > 0 && args[len(args)-1] == "gone-actor" {
			return []byte("Error from server (NotFound): actors \"gone-actor\" not found"), errors.New("exit status 1")
		}
		return []byte("ok"), nil
	}

	wakeHit := atomic.Int32{}
	wakeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/actors/agent-42/ready" {
			wakeHit.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		http.NotFound(w, r)
	}))
	defer wakeSrv.Close()

	kPlane, err := NewKubectlATEActorPlane(KubectlATEConfig{
		Atespace:        "prod-space",
		KubectlPath:     "/usr/bin/kubectl",
		Endpoint:        "https://ate.internal:443",
		TokenFile:       "/var/run/ate/token",
		WakeURLTemplate: wakeSrv.URL + "/actors/%s/ready",
		RunCmd:          runner,
	})
	if err != nil {
		t.Fatalf("NewKubectlATEActorPlane: %v", err)
	}

	if err := kPlane.SuspendActor(context.Background(), "custom-ns/agent-42", protocol.ActorActionRequest{}); err != nil {
		t.Fatalf("SuspendActor: %v", err)
	}
	wantSuspend := "/usr/bin/kubectl ate --endpoint https://ate.internal:443 --token-file /var/run/ate/token suspend actor -a custom-ns agent-42"
	if got := strings.Join(cmds[0], " "); got != wantSuspend {
		t.Fatalf("suspend cmd = %q, want %q", got, wantSuspend)
	}

	if err := kPlane.ResumeActor(context.Background(), "custom-ns/agent-42", protocol.ActorActionRequest{}); err != nil {
		t.Fatalf("ResumeActor via wake template: %v", err)
	}
	if wakeHit.Load() != 1 {
		t.Fatalf("wake template hits = %d, want 1", wakeHit.Load())
	}

	st, err := kPlane.GetActorState(context.Background(), "agent-42")
	if err != nil || st != protocol.ActorStateSuspended {
		t.Fatalf("GetActorState = (%q, %v), want SUSPENDED", st, err)
	}

	if err := kPlane.SuspendActor(context.Background(), "gone-actor", protocol.ActorActionRequest{}); !errors.Is(err, ErrActorGone) {
		t.Fatalf("NotFound error = %v, want ErrActorGone", err)
	}

	// 2. ATEAPIHTTPActorPlane with Bearer token file.
	tokPath := filepath.Join(t.TempDir(), "ate-token")
	if err := os.WriteFile(tokPath, []byte("secret-ate-tok\n"), 0o600); err != nil {
		t.Fatalf("write token file: %v", err)
	}
	var atePaths []string
	var ateAuth string
	ateSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atePaths = append(atePaths, r.Method+" "+r.URL.Path)
		ateAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer ateSrv.Close()

	httpActor, err := NewATEAPIHTTPActorPlane(ATEAPIHTTPConfig{
		BaseURL:   ateSrv.URL,
		Atespace:  "dev-space",
		TokenFile: tokPath,
	})
	if err != nil {
		t.Fatalf("NewATEAPIHTTPActorPlane: %v", err)
	}
	if err := httpActor.SuspendActor(context.Background(), "actor-1", protocol.ActorActionRequest{SessionID: "s1"}); err != nil {
		t.Fatalf("ATEAPIHTTP SuspendActor: %v", err)
	}
	if err := httpActor.ResumeActor(context.Background(), "actor-1", protocol.ActorActionRequest{SessionID: "s1"}); err != nil {
		t.Fatalf("ATEAPIHTTP ResumeActor: %v", err)
	}
	if ateAuth != "Bearer secret-ate-tok" {
		t.Fatalf("Authorization = %q, want Bearer secret-ate-tok", ateAuth)
	}
	if len(atePaths) != 2 || atePaths[0] != "POST /v1/atespaces/dev-space/actors/actor-1/suspend" || atePaths[1] != "POST /v1/atespaces/dev-space/actors/actor-1/resume" {
		t.Fatalf("unexpected ateapi paths: %v", atePaths)
	}

	// 3. SessionControlKVPlane GetKVState.
	scSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1alpha/sessions" {
			writeJSON(w, http.StatusOK, map[string]any{
				"sessions": []map[string]any{
					{"session_id": "s-dram", "kv_tier": "DRAM"},
					{"session_id": "s-arch", "state": "archived"},
				},
			})
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer scSrv.Close()

	kvPlane, err := NewSessionControlKVPlane(scSrv.URL, "space-a", nil, nil, controlHTTPHelper{})
	if err != nil {
		t.Fatalf("NewSessionControlKVPlane: %v", err)
	}
	if tier, err := kvPlane.GetKVState(context.Background(), "s-dram"); err != nil || tier != protocol.KVTierDRAM {
		t.Fatalf("GetKVState(s-dram) = (%q, %v), want DRAM", tier, err)
	}
	if tier, err := kvPlane.GetKVState(context.Background(), "s-arch"); err != nil || tier != protocol.KVTierG3 {
		t.Fatalf("GetKVState(s-arch) = (%q, %v), want G3", tier, err)
	}
	if tier, err := kvPlane.GetKVState(context.Background(), "s-missing"); err != nil || tier != protocol.KVTierEvicted {
		t.Fatalf("GetKVState(s-missing) = (%q, %v), want EVICTED", tier, err)
	}
}

func TestAdmin_LiveConfigUpdates_And_SSEDecisionFeed_NonBlockingSlowSubscriber(t *testing.T) {
	t.Parallel()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()

	orch, err := New(Config{
		InferGatewayURL:   upstream.URL,
		InferMode:         InferModeDirectSync,
		ActorPlane:        newRecordingActorPlane(),
		KVBackend:         KVBackendSessionControl,
		SessionControlURL: upstream.URL,
		Flags:             policy.DefaultOptimizationFlags(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	adminSrv := httptest.NewServer(orch.AdminHandler())
	defer adminSrv.Close()

	// 1. GET /v1alpha/config reflects defaults.
	rGet, err := http.Get(adminSrv.URL + "/v1alpha/config")
	if err != nil || rGet.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1alpha/config: resp=%v err=%v", rGet, err)
	}
	var cfgView RuntimeConfigView
	if err := json.NewDecoder(rGet.Body).Decode(&cfgView); err != nil {
		t.Fatalf("decode GET /v1alpha/config: %v", err)
	}
	_ = rGet.Body.Close()
	if !cfgView.ActorSuspendOnLLMWait || cfgView.InActorReplay || cfgView.PrewarmMode != protocol.PrewarmModeFrame1 {
		t.Fatalf("unexpected default config view: %+v", cfgView)
	}

	// 2. POST /v1alpha/config updates O1-O6, InActorReplay, PrewarmMode, thresholds atomically.
	patchBody := `{
		"actor_suspend_on_llm_wait": false,
		"kv_offload_on_tool_wait": false,
		"in_actor_replay": true,
		"prewarm_mode": "open-loop-timer",
		"prewarm_lead_ms": 250,
		"suspend_threshold_ms": 900,
		"kv_offload_threshold_ms": 2000
	}`
	rPost, err := http.Post(adminSrv.URL+"/v1alpha/config", "application/json", strings.NewReader(patchBody))
	if err != nil || rPost.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1alpha/config: resp=%v err=%v", rPost, err)
	}
	var updated RuntimeConfigView
	_ = json.NewDecoder(rPost.Body).Decode(&updated)
	_ = rPost.Body.Close()
	if updated.ActorSuspendOnLLMWait || updated.KVOffloadOnToolWait || !updated.InActorReplay ||
		updated.PrewarmMode != protocol.PrewarmModeOpenLoopTimer || updated.PrewarmLeadMs != 250 ||
		updated.SuspendThresholdMs != 900 || updated.KVOffloadThresholdMs != 2000 {
		t.Fatalf("unexpected updated config: %+v", updated)
	}

	// 3. Invalid config patch returns 400 without mutating active config.
	rBad, err := http.Post(adminSrv.URL+"/v1alpha/config", "application/json", strings.NewReader(`{"prewarm_mode":"invalid-mode"}`))
	if err != nil || rBad.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid POST /v1alpha/config = %v, %v; want 400", rBad, err)
	}
	_ = rBad.Body.Close()

	// 4. Open a slow/stalled SSE subscriber (never reads) AND an active SSE subscriber.
	slowCtx, slowCancel := context.WithCancel(context.Background())
	defer slowCancel()
	slowReq, _ := http.NewRequestWithContext(slowCtx, http.MethodGet, adminSrv.URL+"/v1alpha/events", nil)
	slowResp, err := http.DefaultClient.Do(slowReq)
	if err != nil || slowResp.StatusCode != http.StatusOK {
		t.Fatalf("slow SSE subscribe = %v, %v", slowResp, err)
	}
	defer slowResp.Body.Close()

	liveCtx, liveCancel := context.WithCancel(context.Background())
	defer liveCancel()
	liveReq, _ := http.NewRequestWithContext(liveCtx, http.MethodGet, adminSrv.URL+"/v1alpha/events", nil)
	liveResp, err := http.DefaultClient.Do(liveReq)
	if err != nil || liveResp.StatusCode != http.StatusOK {
		t.Fatalf("live SSE subscribe = %v, %v", liveResp, err)
	}
	defer liveResp.Body.Close()
	if !strings.Contains(liveResp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("SSE Content-Type = %q, want text/event-stream", liveResp.Header.Get("Content-Type"))
	}

	// First event replayed from ring buffer MUST be our earlier config_updated!
	scanner := bufio.NewScanner(liveResp.Body)
	readSSEData := func() (DecisionEvent, error) {
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "data: ") {
				var ev DecisionEvent
				if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
					return DecisionEvent{}, err
				}
				return ev, nil
			}
		}
		return DecisionEvent{}, fmt.Errorf("SSE stream ended: %v", scanner.Err())
	}

	histEv, err := readSSEData()
	if err != nil || histEv.Type != "config_updated" {
		t.Fatalf("expected ring-buffer history config_updated event, got %+v err=%v", histEv, err)
	}

	// Emit 150 events (> subscriber buffer 64) concurrently with config reads;
	// stalled slow subscriber MUST NOT block emitEvent!
	emitDone := make(chan struct{})
	go func() {
		defer close(emitDone)
		for i := 0; i < 150; i++ {
			orch.emitEvent(DecisionEvent{
				Type:    "suspend",
				Plane:   "plane_a",
				Summary: fmt.Sprintf("burst-%d", i),
			})
			_ = orch.RuntimeConfig()
		}
	}()

	select {
	case <-emitDone:
	case <-time.After(time.Second):
		t.Fatal("emitEvent stalled due to slow SSE subscriber")
	}

	// Trigger one more live config update (using gateway-ui plane_a_enabled alias) and read from live SSE stream.
	rAlias, err := http.Post(adminSrv.URL+"/v1alpha/config", "application/json", bytes.NewReader([]byte(`{"plane_a_enabled":true}`)))
	if err != nil || rAlias.StatusCode != http.StatusOK {
		t.Fatalf("alias POST /v1alpha/config = %v, %v", rAlias, err)
	}
	_ = rAlias.Body.Close()

	seenAliasUpdate := false
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		ev, err := readSSEData()
		if err != nil {
			t.Fatalf("readSSEData: %v", err)
		}
		if ev.Type == "config_updated" && strings.Contains(ev.Summary, "o1=true") {
			seenAliasUpdate = true
			break
		}
	}
	if !seenAliasUpdate {
		t.Fatal("did not observe live config_updated event on SSE stream")
	}
}

func TestRegressions_B1_B2_B3_I4_I5_I6_I7_I9_I10_Nits(t *testing.T) {
	t.Parallel()

	t.Run("B1_ScopedReplayKeyIsolation", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int32
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			raw, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"id":"call-%d","session":%q,"echo":%q}`, n, r.Header.Get(protocol.HeaderSessionID), string(raw))
		}))
		defer upstream.Close()

		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			ActorPlane:        newRecordingActorPlane(),
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()
		srv := httptest.NewServer(orch.DataHandler())
		defer srv.Close()

		doReq := func(session, callID, body string) (int, string, string) {
			req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			if session != "" {
				req.Header.Set(protocol.HeaderSessionID, session)
			}
			req.Header.Set(protocol.HeaderAgentCallID, callID)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("doReq: %v", err)
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			return resp.StatusCode, resp.Header.Get(protocol.HeaderCPOReplayHit), string(b)
		}

		// Session A caches body1 under shared-1.
		code, hit, bodyA := doReq("sess-A", "shared-1", `{"model":"m","messages":[{"role":"user","content":"secret-A"}]}`)
		if code != 200 || hit != "false" {
			t.Fatalf("sess-A first = (%d, %q)", code, hit)
		}
		// Session B with same call ID MUST NOT receive Session A's response!
		codeB, hitB, bodyB := doReq("sess-B", "shared-1", `{"model":"m","messages":[{"role":"user","content":"secret-A"}]}`)
		if codeB != 200 || hitB != "false" || strings.Contains(bodyB, `"sess-A"`) {
			t.Fatalf("B1 leak across sessions: code=%d hit=%q body=%s", codeB, hitB, bodyB)
		}
		// Session A with mutated body MUST NOT receive stale cached bodyA!
		codeM, hitM, bodyM := doReq("sess-A", "shared-1", `{"model":"m","messages":[{"role":"user","content":"different-body"}]}`)
		if codeM != 200 || hitM != "false" || bodyM == bodyA {
			t.Fatalf("B1 stale body hit: code=%d hit=%q body=%s", codeM, hitM, bodyM)
		}
		// Empty session MUST fail 400 BEFORE touching replay cache!
		codeEmpty, _, _ := doReq("", "shared-1", `{"model":"m","messages":[]}`)
		if codeEmpty != http.StatusBadRequest {
			t.Fatalf("empty session status = %d, want 400", codeEmpty)
		}
		if calls.Load() != 3 {
			t.Fatalf("upstream calls = %d, want 3", calls.Load())
		}
	})

	t.Run("B2_NoNegativeCachingOn400_Disconnect_429_502", func(t *testing.T) {
		t.Parallel()
		var mode atomic.Int32 // 0=block-for-disconnect, 1=429, 2=502, 3=200
		entered := make(chan struct{}, 1)
		testDone := make(chan struct{})
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch mode.Load() {
			case 0:
				entered <- struct{}{}
				select {
				case <-r.Context().Done():
				case <-testDone:
				}
			case 1:
				http.Error(w, "rate limit", http.StatusTooManyRequests)
			case 2:
				http.Error(w, "bad gateway", http.StatusBadGateway)
			default:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"id":"recovered","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
			}
		}))
		defer upstream.Close()
		defer close(testDone)

		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			ActorPlane:        newRecordingActorPlane(),
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()
		srv := httptest.NewServer(orch.DataHandler())
		defer srv.Close()

		const payload = `{"session_id":"s-b2","model":"m","messages":[{"role":"user","content":"retry me"}]}`
		// 1. Client disconnect mid-flight releases slot (no negative cache).
		dcCtx, dcCancel := context.WithCancel(context.Background())
		reqDC, _ := http.NewRequestWithContext(dcCtx, http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(payload))
		reqDC.Header.Set("Content-Type", "application/json")
		reqDC.Header.Set(protocol.HeaderAgentCallID, "b2:1:1")
		dcDone := make(chan struct{})
		go func() {
			defer close(dcDone)
			resp, err := http.DefaultClient.Do(reqDC)
			if err == nil {
				_ = resp.Body.Close()
			}
		}()
		<-entered
		dcCancel()
		<-dcDone

		// 2. Upstream 429 releases slot (no negative cache).
		mode.Store(1)
		req429, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(payload))
		req429.Header.Set("Content-Type", "application/json")
		req429.Header.Set(protocol.HeaderAgentCallID, "b2:1:1")
		r429, err := http.DefaultClient.Do(req429)
		if err != nil || r429.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("429 attempt = %v, %v; want 429", r429, err)
		}
		_ = r429.Body.Close()

		// 3. Upstream 502 releases slot (no negative cache).
		mode.Store(2)
		req502, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(payload))
		req502.Header.Set("Content-Type", "application/json")
		req502.Header.Set(protocol.HeaderAgentCallID, "b2:1:1")
		r502, err := http.DefaultClient.Do(req502)
		if err != nil || r502.StatusCode != http.StatusBadGateway {
			t.Fatalf("502 attempt = %v, %v; want 502", r502, err)
		}
		_ = r502.Body.Close()

		// 4. Upstream recovers -> retry succeeds with 200 OK!
		mode.Store(3)
		reqOK, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions", strings.NewReader(payload))
		reqOK.Header.Set("Content-Type", "application/json")
		reqOK.Header.Set(protocol.HeaderAgentCallID, "b2:1:1")
		rOK, err := http.DefaultClient.Do(reqOK)
		if err != nil || rOK.StatusCode != http.StatusOK {
			t.Fatalf("recovery attempt = %v, %v; want 200", rOK, err)
		}
		_ = rOK.Body.Close()
	})

	t.Run("B3_MidRequestFlipInActorReplayNeverSuspendsWithoutOwnership", func(t *testing.T) {
		t.Parallel()
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"ok","choices":[{"index":0,"message":{"role":"assistant","content":"live"},"finish_reason":"stop"}]}`))
		}))
		defer upstream.Close()

		var adminURL atomic.Value
		pred := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/v1/predict/llm" {
				// Flip in_actor_replay false -> true mid-request BEFORE O1 gate runs!
				if u, ok := adminURL.Load().(string); ok && u != "" {
					resp, err := http.Post(u+"/v1alpha/config", "application/json", strings.NewReader(`{"in_actor_replay":true}`))
					if err == nil {
						_ = resp.Body.Close()
					}
				}
				writeJSON(w, http.StatusOK, PreRequestHints{
					Prediction: LLMPrediction{EstimatedMs: 2500},
				})
				return
			}
			writeJSON(w, http.StatusOK, ResponseCompleteHints{})
		}))
		defer pred.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = false
		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			RouterPluginURL:   pred.URL,
			ActorPlane:        actorRec,
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()
		dataSrv := httptest.NewServer(orch.DataHandler())
		defer dataSrv.Close()
		adminSrv := httptest.NewServer(orch.AdminHandler())
		defer adminSrv.Close()
		adminURL.Store(adminSrv.URL)

		req, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-b3","model":"m","messages":[{"role":"user","content":"flip"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderActorName, "agent-b3")
		req.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleInActorAgent))
		req.Header.Set(protocol.HeaderAgentCallID, "b3:1:1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("mid-request flip resp = %v, %v; want 200", resp, err)
		}
		_ = resp.Body.Close()
		if suspends, _ := actorRec.counts(); suspends != 0 {
			t.Fatalf("B3: suspended in-actor-agent %d times without replay ownership", suspends)
		}
	})

	t.Run("I4_UntrustedClientWaitHeaderIgnored", func(t *testing.T) {
		t.Parallel()
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"ok","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
		}))
		defer upstream.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			ActorPlane:        actorRec,
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()
		srv := httptest.NewServer(orch.DataHandler())
		defer srv.Close()

		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-i4","model":"m","messages":[{"role":"user","content":"spoof"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderActorName, "victim-actor")
		req.Header.Set(protocol.HeaderLLMWaitEstimateMs, "99999")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("I4 resp = %v, %v; want 200", resp, err)
		}
		_ = resp.Body.Close()
		if suspends, _ := actorRec.counts(); suspends != 0 {
			t.Fatalf("I4: untrusted client X-LLM-Wait-Estimate-Ms triggered %d suspends", suspends)
		}
	})

	t.Run("I5_SuspendFailureWaitsInline_ResumeRetries_AndDrainWaitsDetached", func(t *testing.T) {
		t.Parallel()

		// 5a: SuspendActor failure must NOT emit 503 X-CPO-Suspended: true; client waits inline for 200 OK.
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(25 * time.Millisecond)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"inline-ok","choices":[{"index":0,"message":{"role":"assistant","content":"inline fallback"},"finish_reason":"stop"}]}`))
		}))
		defer upstream.Close()
		pred := newFixedPredictorServer(t, 1500)
		defer pred.Close()

		actorFailSuspend := newRecordingActorPlane()
		actorFailSuspend.suspendErr = errors.New("ate suspend unavailable")
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeDemandWake
		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			RouterPluginURL:   pred.URL,
			ActorPlane:        actorFailSuspend,
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()
		srv := httptest.NewServer(orch.DataHandler())
		defer srv.Close()

		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-i5a","model":"m","messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderActorName, "agent-i5a")
		req.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleInActorAgent))
		req.Header.Set(protocol.HeaderAgentCallID, "i5a:1:1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("i5a request: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.Header.Get(protocol.HeaderCPOSuspended) == "true" {
			t.Fatalf("I5a: expected inline 200 on SuspendActor error, got status=%d suspended=%q body=%s",
				resp.StatusCode, resp.Header.Get(protocol.HeaderCPOSuspended), body)
		}

		// 5b: Transient ResumeActor failure is retried automatically AND WaitSyncWaiters drains detached call!
		release := make(chan struct{})
		slowUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			<-release
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"drained","choices":[{"index":0,"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}]}`))
		}))
		defer slowUp.Close()

		actorFlakyResume := newRecordingActorPlane()
		actorFlakyResume.resumeFailN = 1
		orch2, err := New(Config{
			InferGatewayURL:   slowUp.URL,
			InferMode:         InferModeDirectSync,
			RouterPluginURL:   pred.URL,
			ActorPlane:        actorFlakyResume,
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: slowUp.URL,
			Flags:             flags,
			TimeScale:         10.0,
		})
		if err != nil {
			t.Fatalf("New orch2: %v", err)
		}
		defer orch2.Close()
		srv2 := httptest.NewServer(orch2.DataHandler())
		defer srv2.Close()

		req2, _ := http.NewRequest(http.MethodPost, srv2.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-i5b","model":"m","messages":[{"role":"user","content":"drain"}]}`))
		req2.Header.Set("Content-Type", "application/json")
		req2.Header.Set(protocol.HeaderActorName, "agent-i5b")
		req2.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleInActorAgent))
		req2.Header.Set(protocol.HeaderAgentCallID, "i5b:1:1")
		r2, err := http.DefaultClient.Do(req2)
		if err != nil || r2.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("i5b detach = %v, %v; want 503", r2, err)
		}
		_ = r2.Body.Close()

		// WaitSyncWaiters MUST block until the detached replay goroutine finishes and resumes the actor.
		drainDone := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			drainDone <- orch2.WaitSyncWaiters(ctx)
		}()
		select {
		case err := <-drainDone:
			t.Fatalf("WaitSyncWaiters returned prematurely while detached call was still running: %v", err)
		case <-time.After(40 * time.Millisecond):
		}

		close(release)
		if err := <-drainDone; err != nil {
			t.Fatalf("WaitSyncWaiters failed: %v", err)
		}
		if _, resumes := actorFlakyResume.counts(); resumes != 1 {
			t.Fatalf("expected 1 successful retry resume after transient failure, got %d", resumes)
		}
	})

	t.Run("I6_LateResponsePlaneBBlockedWhenNextTurnInFlight", func(t *testing.T) {
		t.Parallel()
		kvCalls := atomic.Int32{}
		scSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			kvCalls.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer scSrv.Close()

		orch, err := New(Config{
			InferGatewayURL:   scSrv.URL,
			InferMode:         InferModeDirectSync,
			ActorPlane:        newRecordingActorPlane(),
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: scSrv.URL,
			Flags:             policy.DefaultOptimizationFlags(),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()

		turn1, err := orch.engine.BeginLLMRequest("s-i6", "default/a1", protocol.ActorRoleInActorAgent)
		if err != nil {
			t.Fatalf("BeginLLMRequest turn1: %v", err)
		}
		orch.engine.EndLLMRequest("s-i6", "tool_calls", nil)

		// Turn 2 starts BEFORE Turn 1's late O4 check runs!
		if _, err := orch.engine.BeginLLMRequest("s-i6", "default/a1", protocol.ActorRoleInActorAgent); err != nil {
			t.Fatalf("BeginLLMRequest turn2: %v", err)
		}
		hdr := http.Header{
			protocol.HeaderToolWaitEstimateMs:   []string{"3000"},
			protocol.HeaderKVOffloadRecommended: []string{"true"},
		}
		orch.maybeTriggerResponsePlaneB("s-i6", turn1.Epoch, 1, hdr, ResponseCompleteHints{}, nil)
		time.Sleep(40 * time.Millisecond)
		if kvCalls.Load() != 0 {
			t.Fatalf("I6: late response Plane B archived KV %d times while Turn 2 was in flight", kvCalls.Load())
		}
	})

	t.Run("I7_KubectlNotFoundTripsBreakerNotActorGone", func(t *testing.T) {
		t.Parallel()
		cb := policy.NewCircuitBreaker(policy.CircuitBreakerConfig{FailureThreshold: 1, Cooldown: time.Minute})
		kPlane, err := NewKubectlATEActorPlane(KubectlATEConfig{
			Atespace: "default",
			Breaker:  cb,
			RunCmd: func(context.Context, string, ...string) ([]byte, error) {
				return nil, fmt.Errorf("exec: \"kubectl\": %w", exec.ErrNotFound)
			},
		})
		if err != nil {
			t.Fatalf("NewKubectlATEActorPlane: %v", err)
		}
		err = kPlane.SuspendActor(context.Background(), "agent-1", protocol.ActorActionRequest{})
		if err == nil || errors.Is(err, ErrActorGone) {
			t.Fatalf("I7: exec.ErrNotFound must not map to ErrActorGone, got %v", err)
		}
		if cb.State() != policy.CircuitOpen {
			t.Fatalf("I7: expected missing kubectl binary to trip circuit breaker, got %s", cb.State())
		}
	})

	t.Run("I9_DirectSyncStripsAcceptEncodingForTransparentGzip", func(t *testing.T) {
		t.Parallel()
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			plain := `{"id":"gz-1","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"decompressed ok"},"finish_reason":"stop"}]}`
			if strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Encoding", "gzip")
				gz := gzip.NewWriter(w)
				_, _ = gz.Write([]byte(plain))
				_ = gz.Close()
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(plain))
		}))
		defer upstream.Close()

		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			ActorPlane:        newRecordingActorPlane(),
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()
		srv := httptest.NewServer(orch.DataHandler())
		defer srv.Close()

		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-gz","model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept-Encoding", "gzip")
		req.Header.Set(protocol.HeaderAgentCallID, "gz:1:1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("gzip request: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "decompressed ok") {
			t.Fatalf("I9: gzip corrupted buffered SSE body: status=%d body=%q", resp.StatusCode, string(body))
		}
	})

	t.Run("I10_SSEImmediateDrainAndSubscriberCap", func(t *testing.T) {
		t.Parallel()
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer upstream.Close()

		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			ActorPlane:        newRecordingActorPlane(),
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			MaxSSESubscribers: 1,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()
		adminSrv := httptest.NewServer(orch.AdminHandler())
		defer adminSrv.Close()

		resp1, err := http.Get(adminSrv.URL + "/v1alpha/events")
		if err != nil || resp1.StatusCode != http.StatusOK {
			t.Fatalf("SSE #1 = %v, %v", resp1, err)
		}
		defer resp1.Body.Close()

		// 2nd subscriber exceeds MaxSSESubscribers=1 -> 503.
		resp2, err := http.Get(adminSrv.URL + "/v1alpha/events")
		if err != nil || resp2.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("SSE #2 cap = %v, %v; want 503", resp2, err)
		}
		_ = resp2.Body.Close()

		// BeginDrain MUST terminate open SSE stream immediately (well under 500ms).
		start := time.Now()
		orch.BeginDrain()
		_, _ = io.ReadAll(resp1.Body)
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("I10: SSE stream took %v to close on BeginDrain", elapsed)
		}
	})

	t.Run("Nits_StrictConfigUnknownFields_ExplicitZero_AndATEAPIAuth", func(t *testing.T) {
		t.Parallel()
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer upstream.Close()

		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			ActorPlane:        newRecordingActorPlane(),
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             policy.DefaultOptimizationFlags(),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()
		adminSrv := httptest.NewServer(orch.AdminHandler())
		defer adminSrv.Close()

		// Unknown JSON field rejected with 400.
		rUnk, err := http.Post(adminSrv.URL+"/v1alpha/config", "application/json", strings.NewReader(`{"typo_field":true}`))
		if err != nil || rUnk.StatusCode != http.StatusBadRequest {
			t.Fatalf("unknown field status = %v, %v; want 400", rUnk, err)
		}
		_ = rUnk.Body.Close()

		// Explicit 0 thresholds stick instead of reverting to package defaults.
		rZero, err := http.Post(adminSrv.URL+"/v1alpha/config", "application/json",
			strings.NewReader(`{"suspend_threshold_ms":0,"prewarm_lead_ms":0,"kv_offload_threshold_ms":0}`))
		if err != nil || rZero.StatusCode != http.StatusOK {
			t.Fatalf("explicit 0 config = %v, %v; want 200", rZero, err)
		}
		var view RuntimeConfigView
		_ = json.NewDecoder(rZero.Body).Decode(&view)
		_ = rZero.Body.Close()
		if view.SuspendThresholdMs != 0 || view.PrewarmLeadMs != 0 || view.KVOffloadThresholdMs != 0 {
			t.Fatalf("explicit 0 reverted to defaults: %+v", view)
		}

		// ATEAPIHTTPActorPlane returns error when configured TokenFile is missing AND passes atespace on wake URL.
		badTok, err := NewATEAPIHTTPActorPlane(ATEAPIHTTPConfig{
			BaseURL:   upstream.URL,
			Atespace:  "ns-a",
			TokenFile: "/nonexistent/ate-token-file",
		})
		if err != nil {
			t.Fatalf("NewATEAPIHTTPActorPlane: %v", err)
		}
		if err := badTok.SuspendActor(context.Background(), "actor-1", protocol.ActorActionRequest{}); err == nil {
			t.Fatal("expected missing ATE token file to return an error")
		}

		var gotWakePath, gotAtespace, gotWakeAuth string
		wakeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotWakePath = r.URL.Path
			gotAtespace = r.Header.Get("x-atespace")
			gotWakeAuth = r.Header.Get("Authorization")
			w.WriteHeader(http.StatusOK)
		}))
		defer wakeSrv.Close()

		tokFile := filepath.Join(t.TempDir(), "tok")
		if err := os.WriteFile(tokFile, []byte("ate-secret-tok"), 0o600); err != nil {
			t.Fatalf("write tok: %v", err)
		}
		cb := policy.NewCircuitBreaker(policy.CircuitBreakerConfig{FailureThreshold: 2})
		goodWake, err := NewATEAPIHTTPActorPlane(ATEAPIHTTPConfig{
			BaseURL:         upstream.URL,
			Atespace:        "ns-default",
			TokenFile:       tokFile,
			WakeURLTemplate: wakeSrv.URL + "/atespaces/%s/actors/%s/ready",
			Breaker:         cb,
			ControlHelper:   controlHTTPHelper{client: wakeSrv.Client(), timeout: time.Second},
		})
		if err != nil {
			t.Fatalf("NewATEAPIHTTPActorPlane goodWake: %v", err)
		}
		if err := goodWake.ResumeActor(context.Background(), "ns-custom/actor-9", protocol.ActorActionRequest{}); err != nil {
			t.Fatalf("ResumeActor wake: %v", err)
		}
		if gotWakePath != "/atespaces/ns-custom/actors/actor-9/ready" || gotAtespace != "ns-custom" || gotWakeAuth != "" {
			t.Fatalf("wake path=%q atespace=%q auth=%q (want empty auth on separate wake host)", gotWakePath, gotAtespace, gotWakeAuth)
		}
	})

	t.Run("R2_DisableInActorReplayLiveStillWakesSuspendedActor", func(t *testing.T) {
		t.Parallel()
		release := make(chan struct{})
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			<-release
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"woke","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
		}))
		defer upstream.Close()
		pred := newFixedPredictorServer(t, 2000)
		defer pred.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeDemandWake
		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			RouterPluginURL:   pred.URL,
			ActorPlane:        actorRec,
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()
		dataSrv := httptest.NewServer(orch.DataHandler())
		defer dataSrv.Close()
		adminSrv := httptest.NewServer(orch.AdminHandler())
		defer adminSrv.Close()

		// 1. Detach & suspend actor (503).
		req, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-r2flip","model":"m","messages":[{"role":"user","content":"long"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderActorName, "agent-r2flip")
		req.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleInActorAgent))
		req.Header.Set(protocol.HeaderAgentCallID, "r2flip:1:1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("detach status = %v, %v; want 503", resp, err)
		}
		_ = resp.Body.Close()

		// 2. Flip in_actor_replay OFF live while actor is suspended!
		cfgResp, err := http.Post(adminSrv.URL+"/v1alpha/config", "application/json", strings.NewReader(`{"in_actor_replay":false}`))
		if err != nil || cfgResp.StatusCode != http.StatusOK {
			t.Fatalf("disable in_actor_replay = %v, %v; want 200", cfgResp, err)
		}
		_ = cfgResp.Body.Close()

		// 3. Upstream completes -> actor MUST still wake and return to RUNNING!
		close(release)
		select {
		case <-actorRec.resumeCh:
		case <-time.After(time.Second):
			t.Fatal("actor stayed stranded SUSPENDED after disabling in_actor_replay live")
		}
		if _, resumes := actorRec.counts(); resumes != 1 {
			t.Fatalf("resumes = %d, want 1", resumes)
		}
		snap, ok := orch.engine.GetSession("s-r2flip")
		if !ok || snap.ActorState != protocol.ActorStateRunning {
			t.Fatalf("actor state after wake = (%v, %+v), want RUNNING", ok, snap)
		}
	})

	t.Run("R2_ShutdownCloseWakesStrandedReplayActors", func(t *testing.T) {
		t.Parallel()
		testDone := make(chan struct{})
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-testDone:
			}
		}))
		defer upstream.Close()
		defer close(testDone)
		pred := newFixedPredictorServer(t, 2000)
		defer pred.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeDemandWake
		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			RouterPluginURL:   pred.URL,
			ActorPlane:        actorRec,
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		srv := httptest.NewServer(orch.DataHandler())
		defer srv.Close()

		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-r2close","model":"m","messages":[{"role":"user","content":"exceed grace"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderActorName, "agent-r2close")
		req.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleInActorAgent))
		req.Header.Set(protocol.HeaderAgentCallID, "r2close:1:1")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("detach status = %v, %v; want 503", resp, err)
		}
		_ = resp.Body.Close()

		// Simulate WaitSyncWaiters timing out -> Close() must best-effort wake the suspended actor!
		orch.Close()
		if _, resumes := actorRec.counts(); resumes != 1 {
			t.Fatalf("expected Close() to wake replay-suspended actor (resumes=%d, want 1)", resumes)
		}
	})

	t.Run("R2_DirectSyncInActorReplayDefaultsMissingRoleToInActorAgent", func(t *testing.T) {
		t.Parallel()
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"ok","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
		}))
		defer upstream.Close()
		pred := newFixedPredictorServer(t, 2000)
		defer pred.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		orch, err := New(Config{
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
			RouterPluginURL:   pred.URL,
			ActorPlane:        actorRec,
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: upstream.URL,
			Flags:             flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()
		srv := httptest.NewServer(orch.DataHandler())
		defer srv.Close()

		// No X-Actor-Role AND no X-Agent-Call-Id: MUST NOT suspend!
		req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-r2norole","model":"m","messages":[{"role":"user","content":"no call id"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderActorName, "agent-r2norole")
		resp, err := http.DefaultClient.Do(req)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("no-role no-call-id resp = %v, %v; want 200", resp, err)
		}
		_ = resp.Body.Close()
		if suspends, _ := actorRec.counts(); suspends != 0 {
			t.Fatalf("expected 0 suspends for no-role caller without X-Agent-Call-Id, got %d", suspends)
		}
	})
}
