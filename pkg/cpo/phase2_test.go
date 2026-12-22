package cpo

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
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
