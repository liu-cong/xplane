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
			InferGatewayURL:   inferSrv.URL,
			InferMode:         InferModeDirectSync,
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
			InferGatewayURL:   inferSrv.URL,
			InferMode:         InferModeDirectSync,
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
					return []byte("Error: rpc error: code = ResourceExhausted desc = worker pool full"), errors.New("exit status 1")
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
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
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
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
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
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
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
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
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
			InferGatewayURL:   upstream.URL,
			InferMode:         InferModeDirectSync,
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
