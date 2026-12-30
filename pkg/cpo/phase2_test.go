package cpo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liu-cong/xplane/pkg/policy"
	"github.com/liu-cong/xplane/pkg/protocol"
)

func TestSplitBreakers_ResumeResourceExhaustedExempt_AndIndependentFailure(t *testing.T) {
	t.Parallel()

	t.Run("ATEAPIHTTP_429ExemptAndIndependentBreakers", func(t *testing.T) {
		t.Parallel()

		var suspendStatus atomic.Int32
		var resumeStatus atomic.Int32
		suspendStatus.Store(http.StatusOK)
		resumeStatus.Store(http.StatusTooManyRequests)

		var suspendCalls atomic.Int32
		var resumeCalls atomic.Int32

		ateSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/suspend"):
				suspendCalls.Add(1)
				w.WriteHeader(int(suspendStatus.Load()))
			case strings.HasSuffix(r.URL.Path, "/resume"):
				resumeCalls.Add(1)
				w.WriteHeader(int(resumeStatus.Load()))
			default:
				http.NotFound(w, r)
			}
		}))
		defer ateSrv.Close()

		inferSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer inferSrv.Close()

		orch, err := New(Config{
			SyncInferURL:      inferSrv.URL,
			ActorBackend:      ActorBackendATEAPIHTTP,
			ATEEndpoint:       ateSrv.URL,
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: inferSrv.URL,
			BreakerThreshold:  2,
			BreakerCooldown:   10 * time.Second,
			ControlTimeout:    2 * time.Second,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()

		ctx := context.Background()
		req := protocol.ActorActionRequest{SessionID: "s-brk", Reason: "test"}

		// 1. Repeated HTTP 429 (ResourceExhausted) on ResumeActor must NEVER trip
		// resumeBreaker or suspendBreaker, so slot reclamation stays active.
		for i := 0; i < 5; i++ {
			err := orch.actorPlane.ResumeActor(ctx, "default/actor-1", req)
			if !errors.Is(err, ErrResourceExhausted) {
				t.Fatalf("resume 429 attempt %d err = %v, want ErrResourceExhausted", i, err)
			}
		}
		if got := resumeCalls.Load(); got != 5 {
			t.Fatalf("resume calls under 429 = %d, want 5 (must not short-circuit)", got)
		}
		m := orch.Metrics()
		if m.ResumeBreaker.State != policy.CircuitClosed || m.ResumeBreaker.ConsecutiveFailures != 0 {
			t.Fatalf("429 tripped resumeBreaker: %+v", m.ResumeBreaker)
		}
		if m.SuspendBreaker.State != policy.CircuitClosed || m.SuspendBreaker.ConsecutiveFailures != 0 {
			t.Fatalf("429 affected suspendBreaker: %+v", m.SuspendBreaker)
		}
		if err := orch.actorPlane.SuspendActor(ctx, "default/actor-1", req); err != nil {
			t.Fatalf("SuspendActor should succeed while ResumeActor sees 429: %v", err)
		}

		// 2. Repeated 500s on ResumeActor trip resumeBreaker ONLY; suspendBreaker
		// stays closed and SuspendActor keeps reclaiming slots.
		resumeStatus.Store(http.StatusInternalServerError)
		for i := 0; i < 2; i++ {
			if err := orch.actorPlane.ResumeActor(ctx, "default/actor-1", req); err == nil {
				t.Fatalf("resume 500 attempt %d unexpectedly succeeded", i)
			}
		}
		if err := orch.actorPlane.ResumeActor(ctx, "default/actor-1", req); !errors.Is(err, protocol.ErrCircuitOpen) {
			t.Fatalf("third resume after open = %v, want ErrCircuitOpen", err)
		}
		m = orch.Metrics()
		if m.ResumeBreaker.State != policy.CircuitOpen || m.ResumeBreaker.ShortCircuited < 1 {
			t.Fatalf("resumeBreaker did not open on 500s: %+v", m.ResumeBreaker)
		}
		if m.SuspendBreaker.State != policy.CircuitClosed {
			t.Fatalf("resume 500s leaked into suspendBreaker: %+v", m.SuspendBreaker)
		}
		beforeSusp := suspendCalls.Load()
		if err := orch.actorPlane.SuspendActor(ctx, "default/actor-1", req); err != nil {
			t.Fatalf("SuspendActor must still succeed while resumeBreaker is open: %v", err)
		}
		if suspendCalls.Load() != beforeSusp+1 {
			t.Fatalf("SuspendActor was short-circuited while only resumeBreaker was open")
		}

		// Verify /readyz reports degraded and exposes both split breakers.
		rec := httptest.NewRecorder()
		orch.AdminHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		var ready map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &ready); err != nil {
			t.Fatalf("decode /readyz: %v", err)
		}
		if ready["degraded"] != true || ready["resume_breaker"] != string(policy.CircuitOpen) || ready["suspend_breaker"] != string(policy.CircuitClosed) {
			t.Fatalf("unexpected /readyz payload: %+v", ready)
		}
	})

	t.Run("Suspend500TripsOnlySuspendBreaker_ResumeStaysClosed", func(t *testing.T) {
		t.Parallel()

		var suspendCalls atomic.Int32
		var resumeCalls atomic.Int32

		ateSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/suspend"):
				suspendCalls.Add(1)
				w.WriteHeader(http.StatusInternalServerError)
			case strings.HasSuffix(r.URL.Path, "/resume"):
				resumeCalls.Add(1)
				w.WriteHeader(http.StatusOK)
			default:
				http.NotFound(w, r)
			}
		}))
		defer ateSrv.Close()

		inferSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer inferSrv.Close()

		orch, err := New(Config{
			SyncInferURL:      inferSrv.URL,
			ActorBackend:      ActorBackendATEAPIHTTP,
			ATEEndpoint:       ateSrv.URL,
			KVBackend:         KVBackendSessionControl,
			SessionControlURL: inferSrv.URL,
			BreakerThreshold:  2,
			BreakerCooldown:   10 * time.Second,
			ControlTimeout:    2 * time.Second,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()

		ctx := context.Background()
		req := protocol.ActorActionRequest{SessionID: "s-susp", Reason: "test"}

		for i := 0; i < 2; i++ {
			if err := orch.actorPlane.SuspendActor(ctx, "default/actor-2", req); err == nil {
				t.Fatalf("suspend 500 attempt %d unexpectedly succeeded", i)
			}
		}
		if err := orch.actorPlane.SuspendActor(ctx, "default/actor-2", req); !errors.Is(err, protocol.ErrCircuitOpen) {
			t.Fatalf("third suspend after open = %v, want ErrCircuitOpen", err)
		}
		if suspendCalls.Load() != 2 {
			t.Fatalf("suspend calls = %d, want 2", suspendCalls.Load())
		}

		// ResumeActor must continue succeeding independently while suspendBreaker is open.
		if err := orch.actorPlane.ResumeActor(ctx, "default/actor-2", req); err != nil {
			t.Fatalf("ResumeActor failed while only suspendBreaker was open: %v", err)
		}
		if resumeCalls.Load() != 1 {
			t.Fatalf("resume calls = %d, want 1", resumeCalls.Load())
		}

		m := orch.Metrics()
		if m.SuspendBreaker.State != policy.CircuitOpen {
			t.Fatalf("suspendBreaker = %+v, want open", m.SuspendBreaker)
		}
		if m.ResumeBreaker.State != policy.CircuitClosed {
			t.Fatalf("resumeBreaker = %+v, want closed", m.ResumeBreaker)
		}
	})

	t.Run("KubectlATE_ResourceExhaustedExemptOnResume", func(t *testing.T) {
		t.Parallel()

		suspCB := policy.NewCircuitBreaker(policy.CircuitBreakerConfig{FailureThreshold: 2, Cooldown: 10 * time.Second})
		resCB := policy.NewCircuitBreaker(policy.CircuitBreakerConfig{FailureThreshold: 2, Cooldown: 10 * time.Second})

		plane, err := NewKubectlATEActorPlane(KubectlATEConfig{
			Atespace:       "default",
			SuspendBreaker: suspCB,
			ResumeBreaker:  resCB,
			RunCmd: func(_ context.Context, _ string, args ...string) ([]byte, error) {
				joined := strings.Join(args, " ")
				if strings.Contains(joined, "resume") {
					return []byte("Error: rpc error: code = ResourceExhausted desc = worker pool full"), errKubectlSubprocSentinel
				}
				return []byte("suspended"), nil
			},
		})
		if err != nil {
			t.Fatalf("NewKubectlATEActorPlane: %v", err)
		}

		for i := 0; i < 4; i++ {
			err := plane.ResumeActor(context.Background(), "default/a-1", protocol.ActorActionRequest{})
			if !errors.Is(err, ErrResourceExhausted) {
				t.Fatalf("kubectl resume attempt %d err = %v, want ErrResourceExhausted", i, err)
			}
			if !errors.Is(err, errKubectlSubprocSentinel) {
				t.Fatalf("kubectl resume err = %v did not preserve wrapped subprocess error via %%w", err)
			}
		}
		if resCB.State() != policy.CircuitClosed || suspCB.State() != policy.CircuitClosed {
			t.Fatalf("ResourceExhausted tripped breakers: suspend=%s resume=%s", suspCB.State(), resCB.State())
		}
		if err := plane.SuspendActor(context.Background(), "default/a-1", protocol.ActorActionRequest{}); err != nil {
			t.Fatalf("kubectl suspend failed: %v", err)
		}
	})
}

func TestTopo1_StreamingSSE_Frame1WakeMidStream_AndExactReplay(t *testing.T) {
	t.Parallel()

	t.Run("ChatCompletions_SSE_Frame1WakesBeforeDONE_ExactReplay", func(t *testing.T) {
		t.Parallel()

		chunk1 := "data: {\"id\":\"chatcmpl-f1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"Running tool...\"},\"finish_reason\":null}]}\n\n"
		chunk2 := "data: {\"id\":\"chatcmpl-f1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"bash\",\"arguments\":\"\"}}]},\"finish_reason\":null}]}\n\n"
		chunk3 := "data: {\"id\":\"chatcmpl-f1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"{\\\"cmd\\\":\\\"ls\\\"}\"}}]},\"finish_reason\":null}]}\n\n"
		chunk4 := "data: {\"id\":\"chatcmpl-f1\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
		wantSSE := chunk1 + chunk2 + chunk3 + chunk4

		releaseTail := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseTail) }) }
		var sawStreamTrue atomic.Bool
		var doneSent atomic.Bool

		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			raw, _ := io.ReadAll(r.Body)
			var req map[string]any
			if json.Unmarshal(raw, &req) == nil {
				if v, ok := req["stream"].(bool); ok && v {
					sawStreamTrue.Store(true)
				}
			}
			flusher := w.(http.Flusher)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, chunk1)
			flusher.Flush()
			_, _ = io.WriteString(w, chunk2)
			flusher.Flush()
			<-releaseTail
			_, _ = io.WriteString(w, chunk3)
			flusher.Flush()
			_, _ = io.WriteString(w, chunk4)
			flusher.Flush()
			doneSent.Store(true)
		}))
		defer upstream.Close()
		defer release()

		pred := newFixedPredictorServer(t, 2000)
		defer pred.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeFrame1
		flags.SuspendThresholdMs = 500

		orch, err := New(Config{
			SyncInferURL:      upstream.URL,
			RouterPluginURL:   pred.URL,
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

		payload := `{"session_id":"s-sse-chat","model":"qwen3","stream":true,"messages":[{"role":"user","content":"run ls"}]}`
		req1, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(payload))
		req1.Header.Set("Content-Type", "application/json")
		req1.Header.Set(protocol.HeaderTargetActor, "default/actor-sse")
		req1.Header.Set(protocol.HeaderAgentCallID, "sse-chat:1:1")

		resp1, err := http.DefaultClient.Do(req1)
		if err != nil {
			t.Fatalf("initial detach request: %v", err)
		}
		_ = resp1.Body.Close()
		if resp1.StatusCode != http.StatusServiceUnavailable || resp1.Header.Get(protocol.HeaderCPOSuspended) != "true" {
			t.Fatalf("detach response = %d X-CPO-Suspended=%q, want 503 true", resp1.StatusCode, resp1.Header.Get(protocol.HeaderCPOSuspended))
		}

		// Frame-1 MUST wake the suspended actor mid-stream BEFORE [DONE] is sent!
		select {
		case reason := <-actorRec.resumeCh:
			if reason != "topo1_sse_frame1_prewarm" {
				t.Fatalf("mid-stream wake reason = %q, want topo1_sse_frame1_prewarm", reason)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("OnFrame1ToolCall did not trigger ResumeActor mid-stream before [DONE]")
		}
		if doneSent.Load() {
			t.Fatal("ResumeActor fired only after [DONE] instead of mid-stream")
		}
		if !sawStreamTrue.Load() {
			t.Fatal("upstream did not receive stream: true")
		}

		// Now let upstream emit the decode tail and [DONE].
		release()

		// Replay request MUST return byte-for-byte identical SSE stream with Content-Type: text/event-stream.
		reqReplay, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(payload))
		reqReplay.Header.Set("Content-Type", "application/json")
		reqReplay.Header.Set(protocol.HeaderTargetActor, "default/actor-sse")
		reqReplay.Header.Set(protocol.HeaderAgentCallID, "sse-chat:1:1")

		respReplay, err := http.DefaultClient.Do(reqReplay)
		if err != nil {
			t.Fatalf("replay request: %v", err)
		}
		gotBody, _ := io.ReadAll(respReplay.Body)
		_ = respReplay.Body.Close()

		if respReplay.StatusCode != http.StatusOK {
			t.Fatalf("replay status = %d, want 200", respReplay.StatusCode)
		}
		if respReplay.Header.Get(protocol.HeaderCPOReplayHit) != "true" {
			t.Fatalf("replay hit header = %q, want true", respReplay.Header.Get(protocol.HeaderCPOReplayHit))
		}
		if !strings.HasPrefix(respReplay.Header.Get("Content-Type"), "text/event-stream") {
			t.Fatalf("replay Content-Type = %q, want text/event-stream", respReplay.Header.Get("Content-Type"))
		}
		if !bytes.Equal(gotBody, []byte(wantSSE)) {
			t.Fatalf("replayed SSE bytes differ:\ngot:  %q\nwant: %q", string(gotBody), wantSSE)
		}

		// Ensure demand_wake_on_complete did NOT issue a duplicate ResumeActor.
		waitUntil(t, time.Second, func() bool {
			snap, ok := orch.engine.GetSession("s-sse-chat")
			return ok && snap.InFlightLLM == 0
		}, "inFlightLLM drained")
		if susp, res := actorRec.counts(); susp != 1 || res != 1 {
			t.Fatalf("actor lifecycle counts = (suspend=%d, resume=%d), want (1, 1)", susp, res)
		}
	})

	t.Run("ResponsesAPI_SSE_Frame1WakesBeforeCompleted_ExactReplay", func(t *testing.T) {
		t.Parallel()

		part1 := "event: response.created\ndata: {\"type\":\"response.created\",\"response\":{\"id\":\"resp_1\",\"status\":\"in_progress\"}}\n\n"
		part2 := "event: response.output_item.added\ndata: {\"type\":\"response.output_item.added\",\"output_index\":0,\"item\":{\"id\":\"fc_1\",\"type\":\"function_call\",\"name\":\"exec_command\",\"call_id\":\"call_42\",\"arguments\":\"\"}}\n\n"
		part3 := "event: response.function_call_arguments.delta\ndata: {\"type\":\"response.function_call_arguments.delta\",\"item_id\":\"fc_1\",\"delta\":\"{\\\"cmd\\\":\\\"pwd\\\"}\"}\n\n" +
			"event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"object\":\"response\",\"output\":[{\"id\":\"fc_1\",\"type\":\"function_call\",\"name\":\"exec_command\",\"arguments\":\"{\\\"cmd\\\":\\\"pwd\\\"}\"}]}}\n\n"
		wantSSE := part1 + part2 + part3

		releaseTail := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseTail) }) }
		var doneSent atomic.Bool

		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			flusher := w.(http.Flusher)
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, part1)
			flusher.Flush()
			_, _ = io.WriteString(w, part2)
			flusher.Flush()
			<-releaseTail
			_, _ = io.WriteString(w, part3)
			flusher.Flush()
			doneSent.Store(true)
		}))
		defer upstream.Close()
		defer release()

		pred := newFixedPredictorServer(t, 2000)
		defer pred.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeFrame1
		flags.SuspendThresholdMs = 500

		orch, err := New(Config{
			SyncInferURL:      upstream.URL,
			RouterPluginURL:   pred.URL,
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

		payload := `{"session_id":"s-sse-resp","model":"gpt-5","stream":true,"input":"run pwd"}`
		req1, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/responses", strings.NewReader(payload))
		req1.Header.Set("Content-Type", "application/json")
		req1.Header.Set(protocol.HeaderTargetActor, "default/actor-resp")
		req1.Header.Set(protocol.HeaderAgentCallID, "sse-resp:1:1")

		resp1, err := http.DefaultClient.Do(req1)
		if err != nil {
			t.Fatalf("detach responses request: %v", err)
		}
		_ = resp1.Body.Close()
		if resp1.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("detach status = %d, want 503", resp1.StatusCode)
		}

		select {
		case reason := <-actorRec.resumeCh:
			if reason != "topo1_sse_frame1_prewarm" {
				t.Fatalf("Responses API wake reason = %q, want topo1_sse_frame1_prewarm", reason)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Responses API Frame-1 did not wake actor before response.completed")
		}
		if doneSent.Load() {
			t.Fatal("Responses API ResumeActor fired after completion instead of mid-stream")
		}

		release()

		reqReplay, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/responses", strings.NewReader(payload))
		reqReplay.Header.Set("Content-Type", "application/json")
		reqReplay.Header.Set(protocol.HeaderTargetActor, "default/actor-resp")
		reqReplay.Header.Set(protocol.HeaderAgentCallID, "sse-resp:1:1")

		respReplay, err := http.DefaultClient.Do(reqReplay)
		if err != nil {
			t.Fatalf("replay responses request: %v", err)
		}
		gotBody, _ := io.ReadAll(respReplay.Body)
		_ = respReplay.Body.Close()

		if respReplay.StatusCode != http.StatusOK || !strings.HasPrefix(respReplay.Header.Get("Content-Type"), "text/event-stream") {
			t.Fatalf("replay status=%d ct=%q, want 200 text/event-stream", respReplay.StatusCode, respReplay.Header.Get("Content-Type"))
		}
		if !bytes.Equal(gotBody, []byte(wantSSE)) {
			t.Fatalf("Responses API replayed SSE differs:\ngot:  %q\nwant: %q", string(gotBody), wantSSE)
		}
	})

	t.Run("NonStreaming_StreamFalse_StillWorksCleanly", func(t *testing.T) {
		t.Parallel()

		wantJSON := `{"id":"chatcmpl-nonstream","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"plain json ok"},"finish_reason":"stop"}]}`
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, wantJSON)
		}))
		defer upstream.Close()

		pred := newFixedPredictorServer(t, 2000)
		defer pred.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeFrame1
		flags.SuspendThresholdMs = 500

		orch, err := New(Config{
			SyncInferURL:      upstream.URL,
			RouterPluginURL:   pred.URL,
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

		payload := `{"session_id":"s-nonstream","model":"qwen3","stream":false,"messages":[{"role":"user","content":"hello"}]}`
		req1, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(payload))
		req1.Header.Set("Content-Type", "application/json")
		req1.Header.Set(protocol.HeaderTargetActor, "default/actor-json")
		req1.Header.Set(protocol.HeaderAgentCallID, "nonstream:1:1")

		resp1, err := http.DefaultClient.Do(req1)
		if err != nil {
			t.Fatalf("detach non-stream: %v", err)
		}
		_ = resp1.Body.Close()
		if resp1.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("detach status = %d, want 503", resp1.StatusCode)
		}

		// Must wake via demand_wake_on_complete when non-streaming JSON completes.
		select {
		case <-actorRec.resumeCh:
		case <-time.After(2 * time.Second):
			t.Fatal("non-streaming actor was not woken on completion")
		}

		reqReplay, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(payload))
		reqReplay.Header.Set("Content-Type", "application/json")
		reqReplay.Header.Set(protocol.HeaderTargetActor, "default/actor-json")
		reqReplay.Header.Set(protocol.HeaderAgentCallID, "nonstream:1:1")

		respReplay, err := http.DefaultClient.Do(reqReplay)
		if err != nil {
			t.Fatalf("replay non-stream: %v", err)
		}
		gotBody, _ := io.ReadAll(respReplay.Body)
		_ = respReplay.Body.Close()

		if respReplay.StatusCode != http.StatusOK || !strings.HasPrefix(respReplay.Header.Get("Content-Type"), "application/json") {
			t.Fatalf("non-stream replay status=%d ct=%q, want 200 application/json", respReplay.StatusCode, respReplay.Header.Get("Content-Type"))
		}
		if string(gotBody) != wantJSON {
			t.Fatalf("non-stream replay body = %q, want %q", string(gotBody), wantJSON)
		}
	})
}

func TestTopo1_PredictorFree_UnconditionalSuspend_Frame1Wake_AndObservedToolCallKVOffload(t *testing.T) {
	t.Parallel()

	t.Run("SuspendThresholdZero_ZeroPredictorHeaders_SSEFrame1AndToolCallKVOffload", func(t *testing.T) {
		t.Parallel()

		chunk1 := "data: {\"id\":\"chatcmpl-pf\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"checking\"},\"finish_reason\":null}]}\n\n"
		chunk2 := "data: {\"id\":\"chatcmpl-pf\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_pf\",\"type\":\"function\",\"function\":{\"name\":\"bash\",\"arguments\":\"\"}}]},\"finish_reason\":null}]}\n\n"
		chunk3 := "data: {\"id\":\"chatcmpl-pf\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
		wantSSE := chunk1 + chunk2 + chunk3

		releaseTail := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseTail) }) }
		var doneSent atomic.Bool
		var turn atomic.Int32
		var archiveCalls atomic.Int32
		var prefetchCalls atomic.Int32

		// Combined upstream vLLM/EPP server with ZERO latency predictor headers.
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case strings.HasSuffix(r.URL.Path, "/archive"):
				archiveCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				return
			case strings.HasSuffix(r.URL.Path, "/prefetch"):
				prefetchCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				return
			case r.URL.Path == "/v1/chat/completions":
				if turn.Add(1) == 1 {
					flusher := w.(http.Flusher)
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					_, _ = io.WriteString(w, chunk1)
					flusher.Flush()
					_, _ = io.WriteString(w, chunk2)
					flusher.Flush()
					<-releaseTail
					_, _ = io.WriteString(w, chunk3)
					flusher.Flush()
					doneSent.Store(true)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"id":"chatcmpl-t2","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"all done"},"finish_reason":"stop"}]}`)
			default:
				http.NotFound(w, r)
			}
		}))
		defer upstream.Close()
		defer release()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeFrame1
		flags.SetSuspendThresholdMs(0) // Predictor-free mode via --suspend-threshold-ms=0

		// Note: RouterPluginURL is intentionally EMPTY (zero router-predictor-proxy).
		orch, err := New(Config{
			SyncInferURL:      upstream.URL,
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

		payload1 := `{"session_id":"s-pf-zero","model":"qwen3","stream":true,"messages":[{"role":"user","content":"run tool"}]}`
		req1, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(payload1))
		req1.Header.Set("Content-Type", "application/json")
		req1.Header.Set(protocol.HeaderTargetActor, "default/actor-pf")
		req1.Header.Set(protocol.HeaderAgentCallID, "pf-zero:1:1")

		resp1, err := http.DefaultClient.Do(req1)
		if err != nil {
			t.Fatalf("turn1 detach: %v", err)
		}
		_ = resp1.Body.Close()
		if resp1.StatusCode != http.StatusServiceUnavailable || resp1.Header.Get(protocol.HeaderCPOSuspended) != "true" {
			t.Fatalf("predictor-free suspend = %d suspended=%q, want 503 true", resp1.StatusCode, resp1.Header.Get(protocol.HeaderCPOSuspended))
		}
		if resp1.Header.Get(protocol.HeaderLLMWaitEstimateMs) != "" {
			t.Fatalf("unexpected X-LLM-Wait-Estimate-Ms header in predictor-free mode: %q", resp1.Header.Get(protocol.HeaderLLMWaitEstimateMs))
		}

		// Mid-stream Frame-1 wake MUST fire before [DONE] with zero predictor headers.
		select {
		case reason := <-actorRec.resumeCh:
			if reason != "topo1_sse_frame1_prewarm" {
				t.Fatalf("wake reason = %q, want topo1_sse_frame1_prewarm", reason)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("predictor-free Frame-1 wake did not fire before [DONE]")
		}
		if doneSent.Load() {
			t.Fatal("Frame-1 wake fired after [DONE]")
		}

		// Finish upstream stream -> observed tool_calls MUST trigger KV offload with zero predictor headers!
		release()
		waitUntil(t, 2*time.Second, func() bool {
			m := orch.Metrics()
			return archiveCalls.Load() == 1 && m.ResponsePlaneBTriggers == 1 && m.KVOffloadsTriggered == 1
		}, "predictor-free observed tool_calls KV offload")

		// Verify exact SSE replay works cleanly.
		reqReplay, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(payload1))
		reqReplay.Header.Set("Content-Type", "application/json")
		reqReplay.Header.Set(protocol.HeaderTargetActor, "default/actor-pf")
		reqReplay.Header.Set(protocol.HeaderAgentCallID, "pf-zero:1:1")
		respReplay, err := http.DefaultClient.Do(reqReplay)
		if err != nil {
			t.Fatalf("turn1 replay: %v", err)
		}
		gotSSE, _ := io.ReadAll(respReplay.Body)
		_ = respReplay.Body.Close()
		if respReplay.StatusCode != http.StatusOK || !bytes.Equal(gotSSE, []byte(wantSSE)) {
			t.Fatalf("replay status=%d body=%q, want 200 %q", respReplay.StatusCode, string(gotSSE), wantSSE)
		}

		// Next turn on the same session MUST prefetch KV back to HBM.
		req2, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-pf-zero","model":"qwen3","stream":false,"messages":[{"role":"tool","content":"ok"}]}`))
		req2.Header.Set("Content-Type", "application/json")
		req2.Header.Set(protocol.HeaderTargetActor, "default/actor-pf")
		req2.Header.Set(protocol.HeaderAgentCallID, "pf-zero:2:1")
		resp2, err := http.DefaultClient.Do(req2)
		if err != nil {
			t.Fatalf("turn2 request: %v", err)
		}
		_ = resp2.Body.Close()
		waitUntil(t, 2*time.Second, func() bool {
			return prefetchCalls.Load() >= 1 && orch.Metrics().KVPrefetchesTriggered >= 1
		}, "turn2 KV prefetch back to HBM")
	})

	t.Run("UnconditionalSuspendFlag_StopSkipsKVOffload_FunctionCallOffloadsKV", func(t *testing.T) {
		t.Parallel()

		var archiveCalls atomic.Int32
		var respBody atomic.Value
		respBody.Store(`{"id":"chatcmpl-stop","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}]}`)

		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/archive") {
				archiveCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, respBody.Load().(string))
		}))
		defer upstream.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.UnconditionalSuspend = true // Default SuspendThresholdMs=500, overridden unconditionally
		flags.PrewarmMode = protocol.PrewarmModeDemandWake

		orch, err := New(Config{
			SyncInferURL:      upstream.URL,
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

		// 1. Plain finish_reason=stop response: unconditionally suspends actor,
		// wakes on completion, and MUST NOT trigger KV offload (no tool_calls).
		reqStop, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-pf-uncond","model":"qwen3","messages":[{"role":"user","content":"hi"}]}`))
		reqStop.Header.Set("Content-Type", "application/json")
		reqStop.Header.Set(protocol.HeaderTargetActor, "default/actor-u")
		reqStop.Header.Set(protocol.HeaderAgentCallID, "u:1:1")
		r1, err := http.DefaultClient.Do(reqStop)
		if err != nil {
			t.Fatalf("stop turn: %v", err)
		}
		_ = r1.Body.Close()
		if r1.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("unconditional suspend status = %d, want 503", r1.StatusCode)
		}
		select {
		case <-actorRec.resumeCh:
		case <-time.After(2 * time.Second):
			t.Fatal("actor not woken after stop turn")
		}
		waitUntil(t, time.Second, func() bool {
			snap, ok := orch.engine.GetSession("s-pf-uncond")
			return ok && snap.InFlightLLM == 0
		}, "stop turn completed")
		if archiveCalls.Load() != 0 {
			t.Fatalf("plain stop response unexpectedly offloaded KV: archiveCalls=%d", archiveCalls.Load())
		}

		// 2. Responses API function_call response (zero predictor headers):
		// unconditionally suspends actor AND triggers KV offload!
		respBody.Store(`{"id":"resp-fc","object":"response","output":[{"id":"fc_1","type":"function_call","name":"bash","arguments":"{\"cmd\":\"echo hi\"}"}]}`)
		reqFC, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/responses",
			strings.NewReader(`{"session_id":"s-pf-uncond","model":"gpt-5","input":"run echo"}`))
		reqFC.Header.Set("Content-Type", "application/json")
		reqFC.Header.Set(protocol.HeaderTargetActor, "default/actor-u")
		reqFC.Header.Set(protocol.HeaderAgentCallID, "u:2:1")
		r2, err := http.DefaultClient.Do(reqFC)
		if err != nil {
			t.Fatalf("function_call turn: %v", err)
		}
		_ = r2.Body.Close()
		if r2.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("unconditional suspend turn2 status = %d, want 503", r2.StatusCode)
		}
		waitUntil(t, 2*time.Second, func() bool {
			return archiveCalls.Load() == 1 && orch.Metrics().KVOffloadsTriggered == 1
		}, "Responses API observed function_call KV offload")
	})
}

var errKubectlSubprocSentinel = errors.New("kubectl subprocess exit status 1")

func TestTopo1_StreamingSSE_RouterPluginPredictTool_TriggersPlaneB(t *testing.T) {
	t.Parallel()

	t.Run("ChatCompletionsSSE_ReconstructedForPredictTool", func(t *testing.T) {
		t.Parallel()

		sseStream := strings.Join([]string{
			`data: {"id":"chatcmpl-rp1","object":"chat.completion.chunk","model":"qwen3","choices":[{"index":0,"delta":{"role":"assistant","content":"Calling tool"},"finish_reason":null}]}`,
			"",
			`data: {"id":"chatcmpl-rp1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_rp1","type":"function","function":{"name":"bash","arguments":"{\"cmd\":"}}]},"finish_reason":null}]}`,
			"",
			`data: {"id":"chatcmpl-rp1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"sleep 5\"}"}}]},"finish_reason":null}]}`,
			"",
			`data: {"id":"chatcmpl-rp1","object":"chat.completion.chunk","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
			"",
			`data: [DONE]`,
			"",
			"",
		}, "\n")

		var archiveCalls atomic.Int32
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/archive") {
				archiveCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, sseStream)
		}))
		defer upstream.Close()

		var predictToolCalls atomic.Int32
		var sawToolName atomic.Value
		routerPlugin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/predict/llm":
				writeJSON(w, http.StatusOK, PreRequestHints{
					Prediction:         LLMPrediction{EstimatedMs: 2000, BucketKey: "chat"},
					SuspendRecommended: true,
				})
			case "/v1/predict/tool":
				predictToolCalls.Add(1)
				var req struct {
					ResponseBody struct {
						Choices []struct {
							FinishReason string `json:"finish_reason"`
							Message      struct {
								ToolCalls []struct {
									Function struct {
										Name      string `json:"name"`
										Arguments string `json:"arguments"`
									} `json:"function"`
								} `json:"tool_calls"`
							} `json:"message"`
						} `json:"choices"`
					} `json:"response_body"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if len(req.ResponseBody.Choices) > 0 &&
					req.ResponseBody.Choices[0].FinishReason == "tool_calls" &&
					len(req.ResponseBody.Choices[0].Message.ToolCalls) == 1 {
					tc := req.ResponseBody.Choices[0].Message.ToolCalls[0]
					if tc.Function.Name == "bash" && tc.Function.Arguments == `{"cmd":"sleep 5"}` {
						sawToolName.Store(tc.Function.Name)
						writeJSON(w, http.StatusOK, ResponseCompleteHints{
							Prediction:           ToolPrediction{EstimatedMs: 3500},
							KVOffloadRecommended: true,
						})
						return
					}
				}
				writeJSON(w, http.StatusOK, ResponseCompleteHints{})
			default:
				http.NotFound(w, r)
			}
		}))
		defer routerPlugin.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeFrame1
		flags.SuspendThresholdMs = 500
		flags.KVOffloadThresholdMs = 1500

		orch, err := New(Config{
			SyncInferURL:      upstream.URL,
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

		req, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
			strings.NewReader(`{"session_id":"s-rp-chat","model":"qwen3","stream":true,"messages":[{"role":"user","content":"run sleep"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderTargetActor, "default/actor-rp")
		req.Header.Set(protocol.HeaderAgentCallID, "rp-chat:1:1")

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("request: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", resp.StatusCode)
		}

		waitUntil(t, 2*time.Second, func() bool {
			m := orch.Metrics()
			return predictToolCalls.Load() == 1 && archiveCalls.Load() == 1 && m.KVOffloadsTriggered == 1 && m.ResponsePlaneBTriggers == 1
		}, "streaming Chat Completions /v1/predict/tool triggered Plane B KV offload")

		if got, _ := sawToolName.Load().(string); got != "bash" {
			t.Fatalf("/v1/predict/tool reconstructed tool name = %q, want bash", got)
		}
	})

	t.Run("ResponsesAPISSE_ReconstructedForPredictTool", func(t *testing.T) {
		t.Parallel()

		sseStream := strings.Join([]string{
			`event: response.output_item.added`,
			`data: {"type":"response.output_item.added","output_index":0,"item":{"id":"fc_1","type":"function_call","name":"exec_command","call_id":"call_1","arguments":""}}`,
			"",
			`event: response.completed`,
			`data: {"type":"response.completed","response":{"id":"resp_rp","object":"response","output":[{"id":"fc_1","type":"function_call","name":"exec_command","arguments":"{\"cmd\":\"make test\"}"}]}}`,
			"",
			"",
		}, "\n")

		var archiveCalls atomic.Int32
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/archive") {
				archiveCalls.Add(1)
				w.WriteHeader(http.StatusOK)
				return
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, sseStream)
		}))
		defer upstream.Close()

		var predictToolCalls atomic.Int32
		routerPlugin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/predict/llm":
				writeJSON(w, http.StatusOK, PreRequestHints{
					Prediction:         LLMPrediction{EstimatedMs: 2000, BucketKey: "resp"},
					SuspendRecommended: true,
				})
			case "/v1/predict/tool":
				predictToolCalls.Add(1)
				var req struct {
					ResponseBody struct {
						Object string `json:"object"`
						Output []struct {
							Type string `json:"type"`
							Name string `json:"name"`
						} `json:"output"`
					} `json:"response_body"`
				}
				if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				if req.ResponseBody.Object == "response" && len(req.ResponseBody.Output) == 1 &&
					req.ResponseBody.Output[0].Type == "function_call" && req.ResponseBody.Output[0].Name == "exec_command" {
					writeJSON(w, http.StatusOK, ResponseCompleteHints{
						Prediction:           ToolPrediction{EstimatedMs: 4000},
						KVOffloadRecommended: true,
					})
					return
				}
				writeJSON(w, http.StatusOK, ResponseCompleteHints{})
			default:
				http.NotFound(w, r)
			}
		}))
		defer routerPlugin.Close()

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeFrame1
		flags.SuspendThresholdMs = 500
		flags.KVOffloadThresholdMs = 1500

		orch, err := New(Config{
			SyncInferURL:      upstream.URL,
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

		req, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/responses",
			strings.NewReader(`{"session_id":"s-rp-resp","model":"gpt-5","stream":true,"input":"run tests"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderTargetActor, "default/actor-rp2")
		req.Header.Set(protocol.HeaderAgentCallID, "rp-resp:1:1")

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("request: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", resp.StatusCode)
		}

		waitUntil(t, 2*time.Second, func() bool {
			return predictToolCalls.Load() == 1 && archiveCalls.Load() == 1 && orch.Metrics().KVOffloadsTriggered == 1
		}, "streaming Responses API /v1/predict/tool triggered Plane B KV offload")
	})
}

func TestTopo1_MultiLineSSEData_Frame1Wake_FinishReason_AndKVOffload(t *testing.T) {
	t.Parallel()

	multiLineChunk1 := strings.Join([]string{
		`data: {"id":"chatcmpl-ml","object":"chat.completion.chunk",`,
		`data: "choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_ml","type":"function",`,
		`data: "function":{"name":"bash","arguments":"{\"cmd\":\"ls\"}"}}]},"finish_reason":null}]}`,
		"",
		"",
	}, "\n")
	multiLineChunk2 := strings.Join([]string{
		`data: {"id":"chatcmpl-ml","object":"chat.completion.chunk",`,
		`data: "choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`,
		"",
		`data: [DONE]`,
		"",
		"",
	}, "\n")
	wantSSE := multiLineChunk1 + multiLineChunk2

	// Verify inferFinishReasonFromSSE and responseHasToolCalls directly on multi-line data.
	if fr := inferFinishReasonFromSSE([]byte(wantSSE)); fr != "tool_calls" {
		t.Fatalf("inferFinishReasonFromSSE(multi-line) = %q, want tool_calls", fr)
	}
	if !responseHasToolCalls("text/event-stream", []byte(wantSSE)) {
		t.Fatal("responseHasToolCalls(multi-line) = false, want true")
	}

	releaseTail := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseTail) }) }
	var archiveCalls atomic.Int32

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/archive") {
			archiveCalls.Add(1)
			w.WriteHeader(http.StatusOK)
			return
		}
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, multiLineChunk1)
		flusher.Flush()
		<-releaseTail
		_, _ = io.WriteString(w, multiLineChunk2)
		flusher.Flush()
	}))
	defer upstream.Close()
	defer release()

	actorRec := newRecordingActorPlane()
	flags := policy.DefaultOptimizationFlags()
	flags.InActorReplay = true
	flags.PrewarmMode = protocol.PrewarmModeFrame1
	flags.SetSuspendThresholdMs(0)

	orch, err := New(Config{
		SyncInferURL:      upstream.URL,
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

	req, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"session_id":"s-multiline","model":"qwen3","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(protocol.HeaderTargetActor, "default/actor-ml")
	req.Header.Set(protocol.HeaderAgentCallID, "ml:1:1")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}

	select {
	case reason := <-actorRec.resumeCh:
		if reason != "topo1_sse_frame1_prewarm" {
			t.Fatalf("multi-line SSE wake reason = %q, want topo1_sse_frame1_prewarm", reason)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("multi-line SSE Frame-1 did not wake actor mid-stream")
	}

	release()

	waitUntil(t, 2*time.Second, func() bool {
		return archiveCalls.Load() == 1 && orch.Metrics().KVOffloadsTriggered == 1
	}, "multi-line SSE observed tool_calls triggered KV offload")

	// Also verify InvokeSyncStream rejects oversized SSE body BEFORE firing onFrame1.
	t.Run("MaxBodyBytesCheckedBeforeOnFrame1", func(t *testing.T) {
		t.Parallel()

		oversizedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, multiLineChunk1)
		}))
		defer oversizedSrv.Close()

		plane, err := NewDirectSyncInferencePlane(DirectSyncInferenceConfig{
			UpstreamURL:  oversizedSrv.URL,
			MaxBodyBytes: 64, // Smaller than multiLineChunk1
		})
		if err != nil {
			t.Fatalf("NewDirectSyncInferencePlane: %v", err)
		}
		var fired atomic.Bool
		_, err = plane.InvokeSyncStream(context.Background(), "/v1/chat/completions", []byte(`{}`), http.Header{}, nil, "s-big", "a-big", func(Frame1ToolCallInfo) {
			fired.Store(true)
		})
		if !errors.Is(err, protocol.ErrBodyTooLarge) {
			t.Fatalf("InvokeSyncStream oversized err = %v, want ErrBodyTooLarge", err)
		}
		if fired.Load() {
			t.Fatal("onFrame1 fired despite SSE response exceeding maxBodyBytes")
		}
	})
}

func TestAsyncGateway_SyncInfer_Frame1EpochBump_StillTriggersPlaneB(t *testing.T) {
	t.Parallel()

	for _, detached := range []bool{true, false} {
		detached := detached
		name := "NonDetached"
		if detached {
			name = "Detached"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var offloadCalls atomic.Int32
			var frame1Posted atomic.Bool

			fakeGateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.URL.Path == "/v1/inference/background":
					var asyncReq protocol.AsyncInferRequest
					if err := json.NewDecoder(r.Body).Decode(&asyncReq); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)
						return
					}
					w.Header().Set(protocol.HeaderLLMWaitEstimateMs, "2000")
					w.WriteHeader(http.StatusAccepted)

					go func() {
						// 1. Fire /v1/callbacks/frame1 mid-turn (bumps s.epoch!).
						if asyncReq.Frame1CallbackURL != "" {
							f1Body, _ := json.Marshal(protocol.Frame1Notification{
								RequestID: asyncReq.RequestID,
								SessionID: asyncReq.SessionID,
								ToolName:  "bash",
								Stateful:  true,
								TurnIndex: asyncReq.TurnIndex,
							})
							resp, err := http.Post(asyncReq.Frame1CallbackURL, "application/json", bytes.NewReader(f1Body))
							if err == nil {
								_ = resp.Body.Close()
								if resp.StatusCode == http.StatusOK {
									frame1Posted.Store(true)
								}
							}
						}
						// 2. Deliver final completion with tool_calls and X-Tool-Wait-Estimate-Ms.
						resPayload, _ := json.Marshal(protocol.AsyncResult{
							RequestID:    asyncReq.RequestID,
							SessionID:    asyncReq.SessionID,
							StatusCode:   http.StatusOK,
							ContentType:  "application/json",
							FinishReason: "tool_calls",
							Headers: map[string]string{
								protocol.HeaderToolWaitEstimateMs: "3500",
							},
							RawBody: []byte(`{"id":"chatcmpl-ag","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","tool_calls":[{"id":"c1","type":"function","function":{"name":"bash","arguments":"{}"}}]},"finish_reason":"tool_calls"}]}`),
						})
						resp, err := http.Post(asyncReq.CallbackURL, "application/json", bytes.NewReader(resPayload))
						if err == nil {
							_ = resp.Body.Close()
						}
					}()
				case strings.HasSuffix(r.URL.Path, "/offload"):
					offloadCalls.Add(1)
					w.WriteHeader(http.StatusOK)
				case strings.HasSuffix(r.URL.Path, "/prefetch"):
					w.WriteHeader(http.StatusOK)
				default:
					http.NotFound(w, r)
				}
			}))
			defer fakeGateway.Close()

			actorRec := newRecordingActorPlane()
			flags := policy.DefaultOptimizationFlags()
			flags.InActorReplay = detached
			flags.Frame1ToolPrewarm = true
			flags.SuspendThresholdMs = 500
			flags.KVOffloadThresholdMs = 1500

			orch, err := New(Config{
				InferGatewayURL: fakeGateway.URL,
				ActorPlane:      actorRec,
				KVBackend:       KVBackendKVAPI,
				Flags:           flags,
				SyncTimeout:     10 * time.Second,
			})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer orch.Close()

			dataSrv := httptest.NewServer(orch.DataHandler())
			defer dataSrv.Close()
			orch.SetSelfBaseURL(dataSrv.URL)

			req, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
				strings.NewReader(`{"session_id":"s-ag-epoch","model":"qwen3","messages":[{"role":"user","content":"run tool"}]}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(protocol.HeaderTargetActor, "default/actor-ag")
			if detached {
				req.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleInActorAgent))
				req.Header.Set(protocol.HeaderAgentCallID, "ag-epoch:1:1")
			} else {
				req.Header.Set(protocol.HeaderActorRole, string(protocol.ActorRoleToolExecutor))
			}

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("sync infer request: %v", err)
			}
			_ = resp.Body.Close()

			wantStatus := http.StatusOK
			if detached {
				wantStatus = http.StatusServiceUnavailable
			}
			if resp.StatusCode != wantStatus {
				t.Fatalf("status = %d, want %d", resp.StatusCode, wantStatus)
			}

			waitUntil(t, 2*time.Second, func() bool {
				m := orch.Metrics()
				return frame1Posted.Load() && offloadCalls.Load() == 1 && m.ResponsePlaneBTriggers == 1 && m.KVOffloadsTriggered == 1
			}, "Plane B KV offload after /v1/callbacks/frame1 bumped epoch")
		})
	}
}

type overlappingFrame1ActorPlane struct {
	mu                sync.Mutex
	resumeAttempts    int
	failAttempts      int
	frame1Started     chan struct{}
	frame1StartedOnce sync.Once
	releaseFrame1Fail chan struct{}
	wokenReasons      []string
	wokenCh           chan string
}

func (p *overlappingFrame1ActorPlane) SuspendActor(context.Context, string, protocol.ActorActionRequest) error {
	return nil
}

func (p *overlappingFrame1ActorPlane) ResumeActor(_ context.Context, _ string, req protocol.ActorActionRequest) error {
	p.mu.Lock()
	p.resumeAttempts++
	attempt := p.resumeAttempts
	failN := p.failAttempts
	p.mu.Unlock()

	if attempt == 1 {
		p.frame1StartedOnce.Do(func() { close(p.frame1Started) })
		<-p.releaseFrame1Fail
	}
	if attempt <= failN {
		return ErrResourceExhausted
	}
	p.mu.Lock()
	p.wokenReasons = append(p.wokenReasons, req.Reason)
	p.mu.Unlock()
	select {
	case p.wokenCh <- req.Reason:
	default:
	}
	return nil
}

func (p *overlappingFrame1ActorPlane) SubmitTool(context.Context, []byte, http.Header, string, string) (UpstreamResponse, error) {
	return UpstreamResponse{}, ErrUnsupportedOperation
}

func (p *overlappingFrame1ActorPlane) NotifySessionState(context.Context, string, []byte, http.Header, string) (int, error) {
	return http.StatusOK, nil
}

func (p *overlappingFrame1ActorPlane) DeleteSession(context.Context, string, []byte) error {
	return nil
}

func (p *overlappingFrame1ActorPlane) Signals(context.Context) (protocol.AutoscalerSignals, error) {
	return protocol.AutoscalerSignals{RecommendedActorWorkers: 1}, nil
}

func TestTopo1_Frame1TransientResourceExhaustedOverlappingDONE_PostCompletionWakeSucceeds(t *testing.T) {
	t.Parallel()

	chunk1 := "data: {\"id\":\"chatcmpl-ov\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_ov\",\"type\":\"function\",\"function\":{\"name\":\"bash\",\"arguments\":\"\"}}]},\"finish_reason\":null}]}\n\n"
	chunk2 := "data: {\"id\":\"chatcmpl-ov\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"

	actorPlane := &overlappingFrame1ActorPlane{
		failAttempts:      3, // Fail all 3 Frame-1 retries with ErrResourceExhausted
		frame1Started:     make(chan struct{}),
		releaseFrame1Fail: make(chan struct{}),
		wokenCh:           make(chan string, 4),
	}
	var releaseOnce sync.Once
	releaseFrame1 := func() { releaseOnce.Do(func() { close(actorPlane.releaseFrame1Fail) }) }
	defer releaseFrame1()

	doneFlushed := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/archive") || strings.HasSuffix(r.URL.Path, "/prefetch") {
			w.WriteHeader(http.StatusOK)
			return
		}
		flusher := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, chunk1)
		flusher.Flush()
		// Wait until Frame-1 ResumeActor is in-flight, THEN flush [DONE] so
		// post-completion triggerActorPrewarm overlaps the failing Frame-1 prewarm.
		<-actorPlane.frame1Started
		_, _ = io.WriteString(w, chunk2)
		flusher.Flush()
		close(doneFlushed)
	}))
	defer upstream.Close()

	flags := policy.DefaultOptimizationFlags()
	flags.InActorReplay = true
	flags.PrewarmMode = protocol.PrewarmModeFrame1
	flags.SetSuspendThresholdMs(0)

	orch, err := New(Config{
		SyncInferURL:      upstream.URL,
		ActorPlane:        actorPlane,
		KVBackend:         KVBackendSessionControl,
		SessionControlURL: upstream.URL,
		Flags:             flags,
		SyncTimeout:       10 * time.Second,
		TimeScale:         10.0,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer orch.Close()

	dataSrv := httptest.NewServer(orch.DataHandler())
	defer dataSrv.Close()

	req, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions",
		strings.NewReader(`{"session_id":"s-overlap","model":"qwen3","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(protocol.HeaderTargetActor, "default/actor-ov")
	req.Header.Set(protocol.HeaderAgentCallID, "ov:1:1")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", resp.StatusCode)
	}

	// Wait until [DONE] has been flushed and replay cache is settled (meaning
	// post-completion triggerActorPrewarm is now overlapping the in-flight Frame-1
	// prewarm), then release Frame-1 to exhaust its 3 ResourceExhausted retries.
	<-doneFlushed
	waitUntil(t, 2*time.Second, func() bool {
		snap, ok := orch.engine.GetSession("s-overlap")
		return ok && snap.InFlightLLM == 0
	}, "detached upstream completed while Frame-1 still in flight")
	releaseFrame1()

	select {
	case reason := <-actorPlane.wokenCh:
		if reason != "demand_wake_on_complete" {
			t.Fatalf("post-completion fallback wake reason = %q, want demand_wake_on_complete", reason)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("actor stayed stranded Suspended after overlapping Frame-1 ResourceExhausted failure")
	}

	waitUntil(t, 2*time.Second, func() bool {
		snap, ok := orch.engine.GetSession("s-overlap")
		return ok && snap.ActorState == protocol.ActorStateRunning
	}, "actor transitioned to Running after post-completion wake")
}

type recordingKVPlane struct {
	offloads   atomic.Int32
	prefetches atomic.Int32
	lastTier   atomic.Value
}

func (p *recordingKVPlane) OffloadKV(_ context.Context, _ string, hint protocol.KVHint) error {
	p.offloads.Add(1)
	p.lastTier.Store(hint.TargetTier)
	return nil
}

func (p *recordingKVPlane) PrefetchKV(context.Context, string, protocol.KVHint) error {
	p.prefetches.Add(1)
	return nil
}

type customStreamingSyncPlane struct {
	syncCalls      atomic.Int32
	streamCalls    atomic.Int32
	sawOnFrame1    atomic.Bool
	streamFinished atomic.Bool
	sseBody        []byte
	jsonBody       []byte
	releaseTail    chan struct{}
	fireFrame1     bool
	streamErr      atomic.Pointer[error]
}

func (p *customStreamingSyncPlane) InvokeSync(context.Context, string, []byte, http.Header, map[string]string, string, string) (UpstreamResponse, error) {
	p.syncCalls.Add(1)
	hdr := make(http.Header)
	hdr.Set("Content-Type", "application/json")
	return UpstreamResponse{StatusCode: http.StatusOK, Headers: hdr, Body: p.jsonBody}, nil
}

func (p *customStreamingSyncPlane) InvokeSyncStream(ctx context.Context, _ string, _ []byte, _ http.Header, _ map[string]string, _, _ string, onFrame1 func(Frame1ToolCallInfo)) (UpstreamResponse, error) {
	p.streamCalls.Add(1)
	if onFrame1 != nil {
		p.sawOnFrame1.Store(true)
		if p.fireFrame1 {
			onFrame1(Frame1ToolCallInfo{ToolName: "bash", Stateful: true})
		}
	}
	if p.releaseTail != nil {
		select {
		case <-p.releaseTail:
		case <-ctx.Done():
			return UpstreamResponse{}, ctx.Err()
		}
	}
	if errPtr := p.streamErr.Load(); errPtr != nil && *errPtr != nil {
		return UpstreamResponse{}, *errPtr
	}
	p.streamFinished.Store(true)
	hdr := make(http.Header)
	hdr.Set("Content-Type", "text/event-stream")
	return UpstreamResponse{StatusCode: http.StatusOK, Headers: hdr, Body: p.sseBody}, nil
}

func TestStreamingInferencePlane_CustomSyncPlaneComposition(t *testing.T) {
	t.Parallel()

	var (
		_ SyncInferencePlane      = (*customStreamingSyncPlane)(nil)
		_ StreamingInferencePlane = (*customStreamingSyncPlane)(nil)
		_ StreamingInferencePlane = (*DirectSyncInferencePlane)(nil)
	)

	const wantSSE = "data: {\"id\":\"chatcmpl-custom\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"c1\",\"type\":\"function\",\"function\":{\"name\":\"bash\",\"arguments\":\"{}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\ndata: [DONE]\n\n"
	const wantJSON = `{"id":"chatcmpl-custom-json","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`

	t.Run("DetachedFrame1WakesViaCustomSyncPlane", func(t *testing.T) {
		t.Parallel()

		release := make(chan struct{})
		var releaseOnce sync.Once
		doRelease := func() { releaseOnce.Do(func() { close(release) }) }

		sp := &customStreamingSyncPlane{
			sseBody:     []byte(wantSSE),
			jsonBody:    []byte(wantJSON),
			releaseTail: release,
			fireFrame1:  true,
		}
		actorRec := newRecordingActorPlane()
		kvRec := &recordingKVPlane{}
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeFrame1
		flags.SetSuspendThresholdMs(0)

		orch, err := New(Config{
			SyncInferPlane: sp,
			ActorPlane:     actorRec,
			KVPlane:        kvRec,
			Flags:          flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()
		defer doRelease()

		dataSrv := httptest.NewServer(orch.DataHandler())
		defer dataSrv.Close()

		payload := `{"session_id":"s-custom-stream","model":"m","stream":true,"messages":[{"role":"user","content":"run"}]}`
		req, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(protocol.HeaderTargetActor, "default/actor-custom")
		req.Header.Set(protocol.HeaderAgentCallID, "custom-sse:1:1")

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("detach request: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get(protocol.HeaderCPOSuspended) != "true" {
			t.Fatalf("detach response = %d X-CPO-Suspended=%q, want 503 true", resp.StatusCode, resp.Header.Get(protocol.HeaderCPOSuspended))
		}

		select {
		case reason := <-actorRec.resumeCh:
			if reason != "topo1_sse_frame1_prewarm" {
				t.Fatalf("wake reason = %q, want topo1_sse_frame1_prewarm", reason)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("custom StreamingInferencePlane onFrame1 did not wake suspended actor")
		}
		if sp.streamFinished.Load() {
			t.Fatal("onFrame1 wake fired only after InvokeSyncStream returned")
		}
		if !sp.sawOnFrame1.Load() || sp.streamCalls.Load() != 1 || sp.syncCalls.Load() != 0 {
			t.Fatalf("unexpected dispatch counts: sawOnFrame1=%v streamCalls=%d syncCalls=%d",
				sp.sawOnFrame1.Load(), sp.streamCalls.Load(), sp.syncCalls.Load())
		}

		doRelease()

		replayReq, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(payload))
		replayReq.Header.Set("Content-Type", "application/json")
		replayReq.Header.Set(protocol.HeaderTargetActor, "default/actor-custom")
		replayReq.Header.Set(protocol.HeaderAgentCallID, "custom-sse:1:1")

		replayResp, err := http.DefaultClient.Do(replayReq)
		if err != nil {
			t.Fatalf("replay request: %v", err)
		}
		got, _ := io.ReadAll(replayResp.Body)
		_ = replayResp.Body.Close()
		if replayResp.StatusCode != http.StatusOK || replayResp.Header.Get(protocol.HeaderCPOReplayHit) != "true" {
			t.Fatalf("replay status=%d replay_hit=%q, want 200 true", replayResp.StatusCode, replayResp.Header.Get(protocol.HeaderCPOReplayHit))
		}
		if !strings.HasPrefix(replayResp.Header.Get("Content-Type"), "text/event-stream") || string(got) != wantSSE {
			t.Fatalf("replay ct=%q body=%q, want text/event-stream %q", replayResp.Header.Get("Content-Type"), string(got), wantSSE)
		}

		// activeEpoch continuity: Plane B KV offload fires after Frame-1 bumped epoch,
		// and demand_wake_on_complete does not issue a duplicate ResumeActor.
		waitUntil(t, 2*time.Second, func() bool {
			snap, ok := orch.engine.GetSession("s-custom-stream")
			m := orch.Metrics()
			return ok && snap.InFlightLLM == 0 && kvRec.offloads.Load() == 1 &&
				m.ResponsePlaneBTriggers == 1 && m.KVOffloadsTriggered == 1
		}, "activeEpoch continuity triggered KV offload after custom onFrame1")
		if gotTier, _ := kvRec.lastTier.Load().(protocol.KVTier); gotTier != protocol.KVTierDRAM {
			t.Fatalf("KV offload target tier = %q, want DRAM", gotTier)
		}
		if susp, res := actorRec.counts(); susp != 1 || res != 1 {
			t.Fatalf("actor lifecycle counts = (suspend=%d, resume=%d), want (1, 1)", susp, res)
		}
	})

	t.Run("DetachedStreamErrorReleasesReplaySlotAndRetries", func(t *testing.T) {
		t.Parallel()

		sp := &customStreamingSyncPlane{
			sseBody:    []byte(wantSSE),
			jsonBody:   []byte(wantJSON),
			fireFrame1: false,
		}
		streamResetErr := errors.New("upstream stream reset")
		sp.streamErr.Store(&streamResetErr)

		actorRec := newRecordingActorPlane()
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = true
		flags.PrewarmMode = protocol.PrewarmModeFrame1
		flags.SetSuspendThresholdMs(0)

		orch, err := New(Config{
			SyncInferPlane: sp,
			ActorPlane:     actorRec,
			KVPlane:        &recordingKVPlane{},
			Flags:          flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()

		dataSrv := httptest.NewServer(orch.DataHandler())
		defer dataSrv.Close()

		payload := `{"session_id":"s-custom-err","model":"m","stream":true,"messages":[{"role":"user","content":"retry"}]}`
		req1, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(payload))
		req1.Header.Set("Content-Type", "application/json")
		req1.Header.Set(protocol.HeaderTargetActor, "default/actor-err")
		req1.Header.Set(protocol.HeaderAgentCallID, "custom-err:1:1")

		resp1, err := http.DefaultClient.Do(req1)
		if err != nil {
			t.Fatalf("initial detach: %v", err)
		}
		_ = resp1.Body.Close()
		if resp1.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("initial detach status = %d, want 503", resp1.StatusCode)
		}

		// Wait for failed stream to finish, wake actor, and release replay slot.
		select {
		case <-actorRec.resumeCh:
		case <-time.After(2 * time.Second):
			t.Fatal("actor not resumed after failed detached stream")
		}
		waitUntil(t, 2*time.Second, func() bool {
			snap, ok := orch.engine.GetSession("s-custom-err")
			return ok && snap.InFlightLLM == 0 && orch.Metrics().ReplayEntries == 0
		}, "failed stream released replay slot without caching")

		// Clear upstream error and retry the same X-Agent-Call-Id: must re-execute upstream.
		sp.streamErr.Store(nil)
		req2, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(payload))
		req2.Header.Set("Content-Type", "application/json")
		req2.Header.Set(protocol.HeaderTargetActor, "default/actor-err")
		req2.Header.Set(protocol.HeaderAgentCallID, "custom-err:1:1")
		resp2, err := http.DefaultClient.Do(req2)
		if err != nil {
			t.Fatalf("retry detach: %v", err)
		}
		_ = resp2.Body.Close()
		if resp2.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("retry status = %d, want fresh 503 detach (no negative cache)", resp2.StatusCode)
		}

		reqHit, _ := http.NewRequest(http.MethodPost, dataSrv.URL+"/v1/chat/completions", strings.NewReader(payload))
		reqHit.Header.Set("Content-Type", "application/json")
		reqHit.Header.Set(protocol.HeaderTargetActor, "default/actor-err")
		reqHit.Header.Set(protocol.HeaderAgentCallID, "custom-err:1:1")
		respHit, err := http.DefaultClient.Do(reqHit)
		if err != nil {
			t.Fatalf("replay hit: %v", err)
		}
		got, _ := io.ReadAll(respHit.Body)
		_ = respHit.Body.Close()
		if respHit.StatusCode != http.StatusOK || respHit.Header.Get(protocol.HeaderCPOReplayHit) != "true" || string(got) != wantSSE {
			t.Fatalf("post-retry replay = status=%d hit=%q body=%q, want 200 true %q",
				respHit.StatusCode, respHit.Header.Get(protocol.HeaderCPOReplayHit), string(got), wantSSE)
		}
		if gotCalls := sp.streamCalls.Load(); gotCalls != 2 {
			t.Fatalf("streamCalls = %d, want 2 (re-executed after error)", gotCalls)
		}
	})

	t.Run("NonDetachedStreamAndFallbackToInvokeSync", func(t *testing.T) {
		t.Parallel()

		sp := &customStreamingSyncPlane{
			sseBody:  []byte(wantSSE),
			jsonBody: []byte(wantJSON),
		}
		flags := policy.DefaultOptimizationFlags()
		flags.InActorReplay = false
		flags.PrewarmMode = protocol.PrewarmModeDemandWake

		orch, err := New(Config{
			SyncInferPlane: sp,
			ActorPlane:     newRecordingActorPlane(),
			KVPlane:        noopKVPlane{},
			Flags:          flags,
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()

		dataSrv := httptest.NewServer(orch.DataHandler())
		defer dataSrv.Close()

		rStream, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"session_id":"s-custom-nd","model":"m","stream":true,"messages":[{"role":"user","content":"s"}]}`))
		if err != nil {
			t.Fatalf("stream request: %v", err)
		}
		gotSSE, _ := io.ReadAll(rStream.Body)
		_ = rStream.Body.Close()
		if rStream.StatusCode != http.StatusOK || !strings.HasPrefix(rStream.Header.Get("Content-Type"), "text/event-stream") || string(gotSSE) != wantSSE {
			t.Fatalf("stream status=%d ct=%q body=%q", rStream.StatusCode, rStream.Header.Get("Content-Type"), string(gotSSE))
		}
		if sp.streamCalls.Load() != 1 || sp.syncCalls.Load() != 0 || sp.sawOnFrame1.Load() {
			t.Fatalf("after stream:true counts = (stream=%d, sync=%d, sawOnFrame1=%v), want (1, 0, false)",
				sp.streamCalls.Load(), sp.syncCalls.Load(), sp.sawOnFrame1.Load())
		}

		rJSON, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"session_id":"s-custom-nd","model":"m","stream":false,"messages":[{"role":"user","content":"j"}]}`))
		if err != nil {
			t.Fatalf("non-stream request: %v", err)
		}
		gotJSON, _ := io.ReadAll(rJSON.Body)
		_ = rJSON.Body.Close()
		if rJSON.StatusCode != http.StatusOK || string(gotJSON) != wantJSON {
			t.Fatalf("non-stream status=%d body=%q", rJSON.StatusCode, string(gotJSON))
		}
		if sp.streamCalls.Load() != 1 || sp.syncCalls.Load() != 1 {
			t.Fatalf("after stream:false counts = (stream=%d, sync=%d), want (1, 1)", sp.streamCalls.Load(), sp.syncCalls.Load())
		}
	})

	t.Run("NonStreamingSyncPlaneFallsBackToInvokeSyncOnStreamTrue", func(t *testing.T) {
		t.Parallel()

		minSync := &minSyncPlane{}
		if _, ok := any(minSync).(StreamingInferencePlane); ok {
			t.Fatal("minSyncPlane must not implement StreamingInferencePlane")
		}
		orch, err := New(Config{
			SyncInferPlane: minSync,
			ActorPlane:     newRecordingActorPlane(),
			KVPlane:        noopKVPlane{},
			Flags:          policy.DefaultOptimizationFlags(),
		})
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		defer orch.Close()

		dataSrv := httptest.NewServer(orch.DataHandler())
		defer dataSrv.Close()

		resp, err := http.Post(dataSrv.URL+"/v1/chat/completions", "application/json",
			strings.NewReader(`{"session_id":"s-min-stream","model":"m","stream":true,"messages":[{"role":"user","content":"hi"}]}`))
		if err != nil {
			t.Fatalf("non-streaming stream:true request: %v", err)
		}
		got, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(got), `"min-sync"`) {
			t.Fatalf("fallback status=%d body=%q, want 200 containing min-sync", resp.StatusCode, string(got))
		}
		if minSync.hits.Load() != 1 {
			t.Fatalf("minSync hits = %d, want 1", minSync.hits.Load())
		}
	})
}
