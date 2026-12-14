package policy

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/liu-cong/xplane/pkg/protocol"
)

func TestActorRoleGatingAndAdminBindImmutability(t *testing.T) {
	t.Parallel()

	eng := NewEngine(EngineConfig{
		Flags:           DefaultOptimizationFlags(),
		StopGraceWindow: 20 * time.Millisecond,
		IdleTimeout:     time.Minute,
	})
	defer eng.Close()

	if err := eng.BindSession("sess-agent", "default/agent-1", protocol.ActorRoleInActorAgent); err != nil {
		t.Fatalf("BindSession failed: %v", err)
	}

	// Data-plane BeginLLMRequest with conflicting actor/role must NOT overwrite admin bind.
	res, err := eng.BeginLLMRequest("sess-agent", "evil/actor-2", protocol.ActorRoleToolExecutor)
	if err != nil {
		t.Fatalf("BeginLLMRequest failed: %v", err)
	}
	if res.ActorID != "default/agent-1" {
		t.Fatalf("BeginLLMRequest overwrote admin bind: got %q, want default/agent-1", res.ActorID)
	}
	snap, _ := eng.GetSession("sess-agent")
	if snap.ActorRole != protocol.ActorRoleInActorAgent || !snap.AdminBound {
		t.Fatalf("admin bind corrupted: %+v", snap)
	}

	// Long LLM wait must NOT suspend an in-actor-agent harness.
	dec := eng.OnLLMAccepted("sess-agent", res.Epoch, 5000.0)
	if dec.ShouldSuspend || !dec.SkippedRole {
		t.Fatalf("OnLLMAccepted for in-actor-agent = %+v, want ShouldSuspend=false SkippedRole=true", dec)
	}

	// Frame-1 prewarm must also be skipped for in-actor-agent, and unknown sessions must not be created.
	pw := eng.OnFrame1ToolCall("sess-agent", true)
	if pw.ShouldPrewarm || !pw.SkippedRole {
		t.Fatalf("OnFrame1ToolCall for in-actor-agent = %+v, want ShouldPrewarm=false SkippedRole=true", pw)
	}
	pwUnknown := eng.OnFrame1ToolCall("never-seen", true)
	if pwUnknown.ShouldPrewarm || eng.SessionCount() != 1 {
		t.Fatalf("Frame-1 on unknown session should not create session: dec=%+v count=%d", pwUnknown, eng.SessionCount())
	}

	// ApplySessionState idle while LLM is in flight must NOT suspend in-actor-agent mid-decode.
	tr, err := eng.ApplySessionState("sess-agent", protocol.SessionStateRequest{State: protocol.SessionStateIdle})
	if err != nil {
		t.Fatalf("ApplySessionState failed: %v", err)
	}
	if tr.ShouldSuspendActor || tr.ShouldOffloadKV {
		t.Fatalf("ApplySessionState(idle) during active LLM should not suspend/offload: %+v", tr)
	}

	// Stop grace must also NOT suspend in-actor-agent.
	var fired atomic.Int32
	eng.EndLLMRequest("sess-agent", "stop", func(_ string, done chan struct{}) {
		fired.Add(1)
		eng.CompleteSuspend("sess-agent", "default/agent-1", done, true)
	})
	time.Sleep(50 * time.Millisecond)
	if fired.Load() != 0 {
		t.Fatalf("stop grace unexpectedly suspended in-actor-agent %d times", fired.Load())
	}
}

func TestStopGraceAntiFlappingAndRebindSafety(t *testing.T) {
	t.Parallel()

	eng := NewEngine(EngineConfig{
		Flags:           DefaultOptimizationFlags(),
		StopGraceWindow: 40 * time.Millisecond,
		IdleTimeout:     time.Minute,
	})
	defer eng.Close()

	if err := eng.BindSession("s1", "default/exec-1", protocol.ActorRoleToolExecutor); err != nil {
		t.Fatalf("BindSession: %v", err)
	}

	// Turn 1 ends with "stop", arming dwell timer.
	if _, err := eng.BeginLLMRequest("s1", "", ""); err != nil {
		t.Fatalf("BeginLLMRequest turn 1: %v", err)
	}
	var graceCount atomic.Int32
	eng.EndLLMRequest("s1", "stop", func(_ string, done chan struct{}) {
		graceCount.Add(1)
		eng.CompleteSuspend("s1", "default/exec-1", done, true)
	})

	// Turn 2 arrives before dwell expires, bumping epoch and canceling timer.
	time.Sleep(15 * time.Millisecond)
	if _, err := eng.BeginLLMRequest("s1", "", ""); err != nil {
		t.Fatalf("BeginLLMRequest turn 2: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	if graceCount.Load() != 0 {
		t.Fatalf("epoch guard failed: stop-grace fired %d times", graceCount.Load())
	}

	// While a tool is in flight, O1 suspend is suppressed.
	if _, err := eng.BeginToolRequest("s1", "", ""); err != nil {
		t.Fatalf("BeginToolRequest: %v", err)
	}
	suspDec := eng.OnLLMAccepted("s1", 0, 2500.0)
	if suspDec.ShouldSuspend || !suspDec.SkippedBusy {
		t.Fatalf("OnLLMAccepted during active tool = %+v, want SkippedBusy=true", suspDec)
	}
	eng.EndToolRequest("s1")

	// End Turn 2 cleanly and let dwell timer fire.
	doneCh := make(chan struct{})
	eng.EndLLMRequest("s1", "stop", func(actorID string, done chan struct{}) {
		graceCount.Add(1)
		eng.CompleteSuspend("s1", actorID, done, true)
		close(doneCh)
	})
	select {
	case <-doneCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timed out waiting for stop-grace suspend")
	}
	snap, ok := eng.GetSession("s1")
	if !ok || snap.ActorState != protocol.ActorStateSuspended {
		t.Fatalf("session snapshot = %+v, want ActorState=SUSPENDED", snap)
	}

	// Stale CompleteSuspend for an old actor after admin rebind must not corrupt new actor state.
	eng.MarkActorRunning("s1")
	_ = eng.BindSession("s1", "default/exec-2", protocol.ActorRoleToolExecutor)
	eng.CompleteSuspend("s1", "default/exec-1", nil, true)
	snap2, _ := eng.GetSession("s1")
	if snap2.ActorState != protocol.ActorStateRunning {
		t.Fatalf("stale CompleteSuspend corrupted rebound actor: %+v", snap2)
	}
}

func TestSingleFlightLinearizationSuspendThenPrewarm(t *testing.T) {
	t.Parallel()

	eng := NewEngine(EngineConfig{Flags: DefaultOptimizationFlags()})
	defer eng.Close()

	beginRes, err := eng.BeginLLMRequest("s-lin", "default/box-1", protocol.ActorRoleToolExecutor)
	if err != nil {
		t.Fatalf("BeginLLMRequest: %v", err)
	}
	susp := eng.OnLLMAccepted("s-lin", beginRes.Epoch, 2000.0)
	if !susp.ShouldSuspend || susp.Done == nil {
		t.Fatalf("expected O1 suspend decision, got %+v", susp)
	}

	// Second concurrent suspend attempt is coalesced.
	if susp2 := eng.OnLLMAccepted("s-lin", beginRes.Epoch, 2000.0); susp2.ShouldSuspend {
		t.Fatal("second concurrent suspend should not fire while first is in flight")
	}

	// Frame-1 arrives while suspend is in flight: captures WaitSuspend.
	pw := eng.OnFrame1ToolCall("s-lin", true)
	if !pw.ShouldPrewarm || pw.WaitSuspend != susp.Done || pw.Done == nil {
		t.Fatalf("Frame-1 prewarm = %+v, want WaitSuspend=%p", pw, susp.Done)
	}

	// Stateless tool under O3 skips prewarm.
	pwStateless := eng.OnFrame1ToolCall("s-lin", false)
	if pwStateless.ShouldPrewarm || !pwStateless.SkippedStateless {
		t.Fatalf("stateless Frame-1 = %+v, want SkippedStateless=true", pwStateless)
	}

	eng.CompleteSuspend("s-lin", susp.ActorID, susp.Done, true)
	<-pw.WaitSuspend
	eng.CompletePrewarm("s-lin", pw.ActorID, pw.Done, true)

	snap, _ := eng.GetSession("s-lin")
	if snap.ActorState != protocol.ActorStateRunning {
		t.Fatalf("after suspend+prewarm, ActorState = %s, want RUNNING", snap.ActorState)
	}
}

func TestCircuitBreaker_GenerationGuardAndHalfOpenProbe(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	now := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}

	cb := NewCircuitBreaker(CircuitBreakerConfig{
		FailureThreshold: 2,
		Cooldown:         10 * time.Second,
		Now:              nowFn,
	})

	ok1, g1 := cb.Allow()
	ok2, g2 := cb.Allow()
	okStale, gStale := cb.Allow()
	if !ok1 || !ok2 || !okStale {
		t.Fatal("expected Allow() = true while closed")
	}

	cb.RecordFailure(g1)
	cb.RecordFailure(g2) // Opens breaker and bumps generation!
	if cb.State() != CircuitOpen {
		t.Fatalf("state after 2 failures = %s, want open", cb.State())
	}

	// Stale success from gStale MUST NOT close the newly opened breaker!
	cb.RecordSuccess(gStale)
	if cb.State() != CircuitOpen {
		t.Fatalf("stale RecordSuccess closed open breaker: state=%s", cb.State())
	}

	// During cooldown, Allow() fails open.
	if allowed, _ := cb.Allow(); allowed {
		t.Fatal("Allow() = true while circuit open before cooldown")
	}

	// After cooldown, one probe is admitted; concurrent callers short-circuit.
	advance(10 * time.Second)
	allowedProbe, gProbe := cb.Allow()
	if !allowedProbe {
		t.Fatal("expected half-open probe to be allowed after cooldown")
	}
	if allowed2, _ := cb.Allow(); allowed2 {
		t.Fatal("expected second concurrent caller to short-circuit during probe")
	}

	// ReleaseProbe (e.g. caller canceled) releases slot without tripping breaker.
	cb.ReleaseProbe(gProbe)
	allowedRetry, gRetry := cb.Allow()
	if !allowedRetry {
		t.Fatal("expected half-open probe retry after ReleaseProbe")
	}
	cb.RecordSuccess(gRetry)
	if cb.State() != CircuitClosed {
		t.Fatalf("state after probe success = %s, want closed", cb.State())
	}
}

func TestBoundedSessions_FailOpenCap_Delete_Backoff_AndUnconditionalGC(t *testing.T) {
	t.Parallel()

	base := time.Date(2026, 12, 14, 1, 0, 0, 0, time.UTC)
	now := base
	eng := NewEngine(EngineConfig{
		Flags:         DefaultOptimizationFlags(),
		IdleTimeout:   5 * time.Minute,
		IdleRetention: 10 * time.Minute,
		MaxSessions:   2,
		Now:           func() time.Time { return now },
	})
	defer eng.Close()

	if _, err := eng.BeginLLMRequest("s1", "default/b1", protocol.ActorRoleToolExecutor); err != nil {
		t.Fatalf("s1 failed: %v", err)
	}
	eng.EndLLMRequest("s1", "", nil)
	if _, err := eng.BeginLLMRequest("s2", "default/b2", protocol.ActorRoleToolExecutor); err != nil {
		t.Fatalf("s2 failed: %v", err)
	}
	eng.EndLLMRequest("s2", "", nil)

	// B2: At MaxSessions cap, live LLM traffic fails open (Untracked=true, nil error)
	// while session table stays capped at 2. Admin BindSession still returns ErrMaxSessionsReached.
	res3, err := eng.BeginLLMRequest("s3", "default/b3", protocol.ActorRoleToolExecutor)
	if err != nil || !res3.Untracked || eng.SessionCount() != 2 {
		t.Fatalf("s3 at cap = (%+v, %v, count=%d), want Untracked=true err=nil count=2", res3, err, eng.SessionCount())
	}
	if err := eng.BindSession("s3", "default/b3", protocol.ActorRoleToolExecutor); !errors.Is(err, protocol.ErrMaxSessionsReached) {
		t.Fatalf("admin BindSession at cap error = %v, want ErrMaxSessionsReached", err)
	}

	// Delete + FinalizeDelete removes s1 and frees capacity so s1 can be recreated.
	if _, ok := eng.DeleteSession("s1"); !ok {
		t.Fatal("DeleteSession(s1) returned false")
	}
	eng.FinalizeDeleteSession("s1")
	if eng.SessionCount() != 1 {
		t.Fatalf("SessionCount after finalize delete = %d, want 1", eng.SessionCount())
	}
	if _, err := eng.BeginLLMRequest("s1", "default/b1", protocol.ActorRoleToolExecutor); err != nil {
		t.Fatalf("recreating deleted session s1 failed: %v", err)
	}
	eng.EndLLMRequest("s1", "", nil)

	// B2: Transient suspend failure stays idle (does NOT revert to open) with backoff,
	// while SuspendActorGone (404/410) marks actor suspended immediately.
	now = base.Add(6 * time.Minute)
	cands := eng.FindIdleCandidates(now)
	if len(cands) != 2 {
		t.Fatalf("FindIdleCandidates = %d, want 2", len(cands))
	}
	for _, c := range cands {
		cl := eng.TryClaimIdleSuspend(c.SessionID, c.Epoch, now)
		if c.SessionID == "s1" {
			eng.CompleteIdleSuspend(cl.SessionID, cl.ActorID, cl.Epoch, cl.SuspendDone, SuspendTransientError)
		} else {
			eng.CompleteIdleSuspend(cl.SessionID, cl.ActorID, cl.Epoch, cl.SuspendDone, SuspendActorGone)
		}
	}
	if snap1, _ := eng.GetSession("s1"); snap1.State != protocol.SessionStateIdle {
		t.Fatalf("transient suspend failure should keep s1 in idle, got %s", snap1.State)
	}
	if snap2, _ := eng.GetSession("s2"); snap2.ActorState != protocol.ActorStateSuspended {
		t.Fatalf("SuspendActorGone should mark s2 suspended, got %s", snap2.ActorState)
	}
	// Backoff suppresses immediate retry on s1, allows retry after 30s.
	if retryNow := eng.FindIdleCandidates(now.Add(10 * time.Second)); len(retryNow) != 0 {
		t.Fatalf("expected backoff to suppress immediate retry, got %+v", retryNow)
	}
	if retryLater := eng.FindIdleCandidates(now.Add(35 * time.Second)); len(retryLater) != 1 || retryLater[0].SessionID != "s1" {
		t.Fatalf("expected s1 backoff retry after 35s, got %+v", retryLater)
	}

	// Both s1 (even with failed suspend!) and s2 are collected once IdleRetention elapses!
	now = now.Add(11 * time.Minute)
	if removed := eng.GCExpiredSessions(now); removed != 2 {
		t.Fatalf("GCExpiredSessions removed %d, want 2", removed)
	}
	if eng.SessionCount() != 0 {
		t.Fatalf("SessionCount after GC = %d, want 0", eng.SessionCount())
	}

	// O5 disabled + canceled Delete tombstone both still get garbage-collected!
	flagsNoO5 := DefaultOptimizationFlags()
	flagsNoO5.SessionIdleSleep = false
	engNoO5 := NewEngine(EngineConfig{
		Flags:         flagsNoO5,
		IdleTimeout:   5 * time.Minute,
		IdleRetention: 5 * time.Minute,
		Now:           func() time.Time { return now },
	})
	defer engNoO5.Close()
	_, _ = engNoO5.BeginLLMRequest("s-open", "default/b", protocol.ActorRoleToolExecutor)
	engNoO5.EndLLMRequest("s-open", "", nil)
	_, _ = engNoO5.BeginLLMRequest("s-tomb", "default/b", protocol.ActorRoleToolExecutor)
	engNoO5.EndLLMRequest("s-tomb", "", nil)
	_, _ = engNoO5.DeleteSession("s-tomb") // Never finalized (simulating canceled DELETE).

	if removed := engNoO5.GCExpiredSessions(now); removed != 1 {
		t.Fatalf("expected canceled DELETE tombstone to GC immediately, removed=%d", removed)
	}
	now = now.Add(11 * time.Minute)
	if removed := engNoO5.GCExpiredSessions(now); removed != 1 {
		t.Fatalf("expected open session with O5=false to GC after idle+retention, removed=%d", removed)
	}

	// I1: Admin-bound in-actor-agent session MUST survive inactivity GC (only explicit DELETE removes it).
	if err := engNoO5.BindSession("s-admin-agent", "default/agent-host", protocol.ActorRoleInActorAgent); err != nil {
		t.Fatalf("BindSession admin-agent: %v", err)
	}
	_, _ = engNoO5.ApplySessionState("s-admin-agent", protocol.SessionStateRequest{State: protocol.SessionStateIdle})
	now = now.Add(2 * time.Hour)
	if removed := engNoO5.GCExpiredSessions(now); removed != 0 {
		t.Fatalf("I1: admin-bound session was garbage-collected (removed=%d, want 0)", removed)
	}
	if snap, ok := engNoO5.GetSession("s-admin-agent"); !ok || !snap.AdminBound || snap.ActorRole != protocol.ActorRoleInActorAgent {
		t.Fatalf("I1: admin-bound session lost or mutated after GC: ok=%v snap=%+v", ok, snap)
	}
}

func TestInActorReplayPolicy_PrewarmModesAndLiveConfigUpdate(t *testing.T) {
	t.Parallel()

	flags := DefaultOptimizationFlags()
	flags.InActorReplay = false
	flags.PrewarmMode = protocol.PrewarmModeOpenLoopTimer
	flags.PrewarmLeadMs = 400.0
	eng := NewEngine(EngineConfig{Flags: flags})
	defer eng.Close()

	if err := eng.BindSession("s-agent", "default/agent-1", protocol.ActorRoleInActorAgent); err != nil {
		t.Fatalf("BindSession: %v", err)
	}
	begin, err := eng.BeginLLMRequest("s-agent", "", "")
	if err != nil {
		t.Fatalf("BeginLLMRequest: %v", err)
	}

	// 1. InActorReplay=false skips in-actor-agent EVEN WITH hasCallID=true.
	if dec := eng.OnLLMAcceptedWithCallID("s-agent", begin.Epoch, 1500, true); dec.ShouldSuspend || !dec.SkippedRole {
		t.Fatalf("InActorReplay=false should skip in-actor-agent, got %+v", dec)
	}

	// 2. Atomically enable InActorReplay via UpdateFlags.
	if _, err := eng.UpdateFlags(func(f *OptimizationFlags) error {
		f.InActorReplay = true
		f.PrewarmMode = protocol.PrewarmModeOpenLoopTimer
		f.PrewarmLeadMs = 400
		return nil
	}); err != nil {
		t.Fatalf("UpdateFlags enable InActorReplay: %v", err)
	}

	// 3. InActorReplay=true STILL skips in-actor-agent when hasCallID=false!
	if dec := eng.OnLLMAcceptedWithCallID("s-agent", begin.Epoch, 1500, false); dec.ShouldSuspend || !dec.SkippedRole {
		t.Fatalf("hasCallID=false must NEVER suspend in-actor-agent, got %+v", dec)
	}

	// 4. InActorReplay=true + hasCallID=true suspends and computes open-loop-timer delay = 1500 - 400 = 1100ms.
	dec := eng.OnLLMAcceptedWithCallID("s-agent", begin.Epoch, 1500, true)
	if !dec.ShouldSuspend || dec.ActorID != "default/agent-1" || dec.PrewarmMode != protocol.PrewarmModeOpenLoopTimer || dec.PrewarmDelayMs != 1100 {
		t.Fatalf("expected O1 suspend with open-loop-timer 1100ms, got %+v", dec)
	}
	eng.CompleteSuspend("s-agent", dec.ActorID, dec.Done, true)

	// 5. ClaimActorPrewarm wakes suspended in-actor-agent when hasCallID=true.
	pw := eng.ClaimActorPrewarm("s-agent", true)
	if !pw.ShouldPrewarm || pw.ActorID != "default/agent-1" {
		t.Fatalf("ClaimActorPrewarm failed: %+v", pw)
	}
	eng.CompletePrewarm("s-agent", pw.ActorID, pw.Done, true)

	// 6. Invalid UpdateFlags (bad PrewarmMode / negative threshold) fails hard without mutating active flags.
	if _, err := eng.UpdateFlags(func(f *OptimizationFlags) error {
		f.PrewarmMode = protocol.PrewarmMode("bogus")
		return nil
	}); !errors.Is(err, protocol.ErrInvalidPrewarmMode) {
		t.Fatalf("invalid PrewarmMode err = %v, want ErrInvalidPrewarmMode", err)
	}
	if _, err := eng.UpdateFlags(func(f *OptimizationFlags) error {
		f.SuspendThresholdMs = -10
		return nil
	}); !errors.Is(err, protocol.ErrInvalidConfig) {
		t.Fatalf("negative threshold err = %v, want ErrInvalidConfig", err)
	}
	if cur := eng.Flags(); cur.PrewarmMode != protocol.PrewarmModeOpenLoopTimer || !cur.InActorReplay {
		t.Fatalf("active flags mutated on failed UpdateFlags: %+v", cur)
	}
}
