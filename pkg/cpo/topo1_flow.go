package cpo

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/liu-cong/xplane/pkg/policy"
	"github.com/liu-cong/xplane/pkg/protocol"
	"github.com/liu-cong/xplane/pkg/replay"
)

type sessionKVTimer struct {
	cancel context.CancelFunc
}

type detachedOutcome struct {
	resp      UpstreamResponse
	err       error
	statusErr int
}

// isCacheableReplayStatus reports whether an upstream HTTP status code should
// be stored in the idempotency replay cache. Retryable failures (429, 5xx) are
// never cached so retries execute cleanly once upstream recovers.
func isCacheableReplayStatus(statusCode int) bool {
	if statusCode >= 200 && statusCode < 300 {
		return true
	}
	if statusCode >= 400 && statusCode < 500 && statusCode != http.StatusTooManyRequests {
		return true
	}
	return false
}

func (o *CrossPlaneOrchestrator) handleDirectSyncInfer(
	w http.ResponseWriter,
	r *http.Request,
	hopStart time.Time,
	responseObject string,
	syncReq protocol.SyncInferRequest,
	rawBody []byte,
	sessionID string,
	actorID string,
	role protocol.ActorRole,
	callID string,
	replayKey string,
	flags policy.OptimizationFlags,
	replayOwned bool,
	replaySettled *bool,
) {
	// On direct synchronous calls with InActorReplay enabled, default unbound
	// sessions without an explicit role header to in-actor-agent so requests
	// without X-Agent-Call-Id are never suspended mid-LLM wait.
	if role == "" && flags.InActorReplay {
		role = protocol.ActorRoleInActorAgent
	}

	beginRes, err := o.engine.BeginLLMRequest(sessionID, actorID, role)
	if err != nil {
		writeJSONError(w, policyErrorStatus(err), err.Error())
		return
	}
	resolvedActor := beginRes.ActorID

	o.directSyncRequests.Add(1)
	if syncReq.Stream {
		o.syncStreamed.Add(1)
	}
	if beginRes.Untracked {
		o.sessionsUntrackedCap.Add(1)
	} else {
		// Cancel any lingering response-triggered Plane B timer from the previous
		// tool round and ensure KV is warm in HBM before calling the LLM.
		o.cancelSessionKVTimer(sessionID)
		if beginRes.ShouldKVPrewarm || o.engine.NeedsKVPrefetch(sessionID) {
			o.triggerKVPrefetchAsync(sessionID, syncReq.TurnIndex, "direct_sync_kv_prewarm")
		}
	}

	// Preserve client streaming mode in Topology 1 so DirectSyncInferencePlane
	// can tee SSE frames for mid-decode Frame-1 actor wake and exact SSE replay,
	// while keeping non-streaming (stream: false) payloads intact.
	fwdBody := rawBody

	inputTok := syncReq.InputTokensTotal
	if inputTok == 0 {
		inputTok = estimateSyncInputTokens(syncReq)
	}
	appendTok := syncReq.NewlyAppendTokens
	if appendTok == 0 && syncReq.PrefixTokens < inputTok {
		appendTok = inputTok - syncReq.PrefixTokens
	}
	estOut := syncReq.EstOutputTokens
	if estOut == 0 {
		switch {
		case syncReq.MaxOutputTokens > 0:
			estOut = syncReq.MaxOutputTokens
		case syncReq.MaxTokens > 0:
			estOut = syncReq.MaxTokens
		default:
			estOut = 256
		}
	}
	preInput := PreRequestInput{
		SessionID:       sessionID,
		Model:           strings.TrimSpace(syncReq.Model),
		InputTokens:     inputTok,
		PrefixTokens:    syncReq.PrefixTokens,
		AppendTokens:    appendTok,
		EstOutputTokens: estOut,
		RawBody:         rawBody,
	}

	var preHints PreRequestHints
	if o.inferPredictor != nil {
		var preErr error
		preHints, preErr = o.inferPredictor.PreRequest(r.Context(), preInput)
		if preErr != nil {
			o.controlErrorsFailOpen.Add(1)
			o.emitEvent(DecisionEvent{
				Type:      "predictor_error",
				Plane:     "plane_a",
				SessionID: sessionID,
				ActorID:   resolvedActor,
				CallID:    callID,
				Summary:   fmt.Sprintf("Router plugin PreRequest failed (failing open): %v", preErr),
			})
		}
	}

	// Only trust latency estimates emitted by the configured router-plugin
	// PreRequest hook; never trust untrusted client request headers.
	estLLMMs := resolvePreRequestWaitMs(preHints)
	if preHints.QueueDepth > 0 {
		o.sigMu.Lock()
		o.inferPeak.observe(preHints.QueueDepth, o.now())
		o.sigMu.Unlock()
	} else if qRaw := preHints.Headers[protocol.HeaderLLMQueueDepth]; qRaw != "" {
		o.observeInferHeaders(http.Header{protocol.HeaderLLMQueueDepth: []string{qRaw}})
	}

	// Gate O1 suspension strictly on replayOwned (the exact replay slot claimed
	// under our captured flags snapshot), never raw hasCallID.
	var dec policy.SuspendDecision
	if !beginRes.Untracked {
		dec = o.engine.OnLLMAcceptedWithCallID(sessionID, beginRes.Epoch, estLLMMs, replayOwned)
		if dec.SkippedRole {
			o.roleSuspendsSkipped.Add(1)
		}
	}

	// Topology 1 DetachAndReplay path: when InActorReplay was enabled when the
	// request entered, this request owns a replay slot, and O1 decides to
	// suspend, detach upstream inference from the client socket and suspend.
	if flags.InActorReplay && replayOwned && dec.ShouldSuspend {
		reqURI := r.URL.RequestURI()
		reqHeaders := r.Header.Clone()
		upstreamDone := make(chan struct{})
		inlineCh := make(chan detachedOutcome, 1)
		suspendTimedOut := make(chan bool, 1)

		detachCtx, detachCancel := context.WithTimeout(context.WithoutCancel(r.Context()), o.syncTimeout)
		stopCancel := context.AfterFunc(o.ctx, detachCancel)

		// Hand replay ownership to the detached goroutine before suspending.
		*replaySettled = true
		o.trackDetachedStart()
		o.bgWG.Add(1)
		go func() {
			defer o.bgWG.Done()
			defer o.trackDetachedDone()
			defer stopCancel()
			defer detachCancel()

			var activeEpoch atomic.Uint64
			activeEpoch.Store(beginRes.Epoch)

			var onFrame1 func(Frame1ToolCallInfo)
			if !beginRes.Untracked && dec.PrewarmMode == protocol.PrewarmModeFrame1 {
				onFrame1 = func(info Frame1ToolCallInfo) {
					f1Dec := o.engine.OnFrame1ToolCall(sessionID, info.Stateful)
					if f1Dec.Epoch > 0 {
						activeEpoch.Store(f1Dec.Epoch)
					}
					if f1Dec.SkippedStateless {
						o.statelessPrewarmsSkipped.Add(1)
						return
					}
					if !f1Dec.ShouldPrewarm {
						return
					}
					o.bgWG.Add(1)
					go func() {
						defer o.bgWG.Done()
						o.executePrewarmWithReason(o.ctx, sessionID, f1Dec.ActorID, info.ToolName, "topo1_sse_frame1_prewarm", syncReq.TurnIndex, callID, f1Dec.WaitSuspend, f1Dec.Done)
					}()
				}
			}

			var upResp UpstreamResponse
			var upErr error
			if streamPlane, ok := o.syncInferPlane.(StreamingInferencePlane); ok && (syncReq.Stream || dec.PrewarmMode == protocol.PrewarmModeFrame1) {
				upResp, upErr = streamPlane.InvokeSyncStream(detachCtx, reqURI, fwdBody, reqHeaders, preHints.Headers, sessionID, resolvedActor, onFrame1)
			} else {
				upResp, upErr = o.syncInferPlane.InvokeSync(detachCtx, reqURI, fwdBody, reqHeaders, preHints.Headers, sessionID, resolvedActor)
			}
			close(upstreamDone)

			ambiguousSuspend := false
			select {
			case ambiguousSuspend = <-suspendTimedOut:
			default:
			}

			if upErr != nil {
				code := http.StatusBadGateway
				if errors.Is(upErr, context.DeadlineExceeded) {
					code = http.StatusGatewayTimeout
				}
				// Release without negative-caching so retries execute cleanly.
				o.replayStore.Release(replayKey, code, upErr.Error(), replay.ErrCallReleased)
				inlineCh <- detachedOutcome{err: upErr, statusErr: code}
				if !beginRes.Untracked {
					o.engine.EndLLMRequest(sessionID, "", nil)
					o.triggerActorPrewarm(o.ctx, sessionID, true, "upstream_failed", syncReq.TurnIndex, callID)
					if ambiguousSuspend {
						o.bestEffortResume(o.ctx, sessionID, dec.ActorID, "ambiguous_suspend_timeout", syncReq.TurnIndex, callID)
					}
				}
				return
			}

			if upResp.Headers == nil {
				upResp.Headers = make(http.Header)
			}
			var postHints ResponseCompleteHints
			if o.inferPredictor != nil && upResp.StatusCode < 400 && len(upResp.Body) > 0 {
				if h, err := o.inferPredictor.ResponseComplete(detachCtx, preInput, upResp.Body); err == nil {
					postHints = h
					mergeHeaderMap(upResp.Headers, h.Headers)
				}
			}

			contentType := upResp.Headers.Get("Content-Type")
			if contentType == "" && isAlreadySSE("", upResp.Body) {
				contentType = "text/event-stream"
				upResp.Headers.Set("Content-Type", contentType)
			}

			if isCacheableReplayStatus(upResp.StatusCode) {
				_ = o.replayStore.Complete(replayKey, replay.StoredResponse{
					StatusCode:  upResp.StatusCode,
					ContentType: contentType,
					Headers:     upResp.Headers,
					Body:        upResp.Body,
					CompletedAt: o.now(),
				})
			} else {
				o.replayStore.Release(replayKey, upResp.StatusCode, strings.TrimSpace(string(upResp.Body)), replay.ErrCallReleased)
			}
			inlineCh <- detachedOutcome{resp: upResp}

			if !beginRes.Untracked {
				finishReason := inferFinishReason(protocol.AsyncResult{ContentType: contentType, RawBody: upResp.Body})
				o.engine.EndLLMRequest(sessionID, finishReason, func(aID string, done chan struct{}) {
					o.executeStopGraceSuspend(sessionID, aID, done, syncReq.TurnIndex)
				})
				// Trigger guarded O4 BEFORE waking the actor so a fast next turn
				// cannot race with stale Plane B offload.
				o.maybeTriggerResponsePlaneB(sessionID, activeEpoch.Load(), syncReq.TurnIndex, upResp.Headers, postHints, upResp.Body)
				o.triggerActorPrewarm(o.ctx, sessionID, true, "demand_wake_on_complete", syncReq.TurnIndex, callID)
				if ambiguousSuspend {
					o.bestEffortResume(o.ctx, sessionID, dec.ActorID, "ambiguous_suspend_timeout", syncReq.TurnIndex, callID)
				}
			}
		}()

		suspendErr := o.executeSuspendSync(o.ctx, sessionID, dec.ActorID, dec.Done, "in_actor_replay_suspend", syncReq.TurnIndex, callID, estLLMMs)
		if suspendErr != nil {
			// SuspendActor failed: do NOT return 503 X-CPO-Suspended: true.
			// Keep the client waiting inline on the detached upstream call so
			// the actor receives its live response cleanly.
			if errors.Is(suspendErr, context.DeadlineExceeded) {
				suspendTimedOut <- true
			}
			select {
			case out := <-inlineCh:
				if out.err != nil {
					writeJSONError(w, out.statusErr, out.err.Error())
					return
				}
				o.writeDirectSyncHTTPResponse(w, responseObject, syncReq.Stream, sessionID, callID, callID != "", preHints.Headers, out.resp)
				o.recordHopSample(proxyOnlyDurationMs(time.Since(hopStart), 0))
				return
			case <-r.Context().Done():
				writeJSONError(w, http.StatusGatewayTimeout, r.Context().Err().Error())
				return
			case <-o.ctx.Done():
				writeJSONError(w, http.StatusServiceUnavailable, protocol.ErrServiceClosed.Error())
				return
			}
		}

		if dec.PrewarmMode == protocol.PrewarmModeOpenLoopTimer {
			o.armOpenLoopPrewarmTimer(sessionID, true, dec.PrewarmDelayMs, syncReq.TurnIndex, callID, upstreamDone)
		}

		o.recordHopSample(proxyOnlyDurationMs(time.Since(hopStart), 0))
		writeSuspended503(w, sessionID, callID, dec.ActorID, estLLMMs, dec.PrewarmMode, dec.PrewarmDelayMs, preHints.Headers)
		return
	}

	// Non-detach direct-sync path: proxy synchronously to upstream vLLM/router.
	// Only suspend tool-executor actors in background here (never in-actor-agent).
	upstreamDone := make(chan struct{})
	bgSuspended := dec.ShouldSuspend && dec.ActorRole != protocol.ActorRoleInActorAgent
	if dec.ShouldSuspend && !bgSuspended {
		// Release barrier without suspending an in-actor-agent over a live socket.
		o.engine.CompleteSuspend(sessionID, dec.ActorID, dec.Done, false)
	}
	if bgSuspended {
		o.bgWG.Add(1)
		go func() {
			defer o.bgWG.Done()
			err := o.executeSuspendSync(o.ctx, sessionID, dec.ActorID, dec.Done, "direct_sync_llm_wait", syncReq.TurnIndex, callID, estLLMMs)
			if err == nil && dec.PrewarmMode == protocol.PrewarmModeOpenLoopTimer {
				o.armOpenLoopPrewarmTimer(sessionID, replayOwned, dec.PrewarmDelayMs, syncReq.TurnIndex, callID, upstreamDone)
			}
		}()
	}

	endCalled := false
	finishReason := ""
	endLLM := func(fr string) {
		if endCalled || beginRes.Untracked {
			return
		}
		endCalled = true
		o.engine.EndLLMRequest(sessionID, fr, func(aID string, done chan struct{}) {
			o.executeStopGraceSuspend(sessionID, aID, done, syncReq.TurnIndex)
		})
	}
	defer func() {
		endLLM(finishReason)
	}()

	upstreamStart := time.Now()
	var activeEpoch atomic.Uint64
	activeEpoch.Store(beginRes.Epoch)
	var upResp UpstreamResponse
	var upErr error
	if streamPlane, ok := o.syncInferPlane.(StreamingInferencePlane); ok && syncReq.Stream {
		var onFrame1 func(Frame1ToolCallInfo)
		if bgSuspended && dec.PrewarmMode == protocol.PrewarmModeFrame1 {
			onFrame1 = func(info Frame1ToolCallInfo) {
				f1Dec := o.engine.OnFrame1ToolCall(sessionID, info.Stateful)
				if f1Dec.Epoch > 0 {
					activeEpoch.Store(f1Dec.Epoch)
				}
				if f1Dec.SkippedStateless {
					o.statelessPrewarmsSkipped.Add(1)
					return
				}
				if !f1Dec.ShouldPrewarm {
					return
				}
				o.bgWG.Add(1)
				go func() {
					defer o.bgWG.Done()
					o.executePrewarmWithReason(o.ctx, sessionID, f1Dec.ActorID, info.ToolName, "topo1_sse_frame1_prewarm", syncReq.TurnIndex, callID, f1Dec.WaitSuspend, f1Dec.Done)
				}()
			}
		}
		upResp, upErr = streamPlane.InvokeSyncStream(r.Context(), r.URL.RequestURI(), fwdBody, r.Header, preHints.Headers, sessionID, resolvedActor, onFrame1)
	} else {
		upResp, upErr = o.syncInferPlane.InvokeSync(r.Context(), r.URL.RequestURI(), fwdBody, r.Header, preHints.Headers, sessionID, resolvedActor)
	}
	upstreamDur := time.Since(upstreamStart)
	close(upstreamDone)

	if bgSuspended {
		o.triggerActorPrewarm(o.ctx, sessionID, replayOwned, "demand_wake_on_complete", syncReq.TurnIndex, callID)
	}

	if upErr != nil {
		statusCode := http.StatusBadGateway
		if errors.Is(upErr, context.DeadlineExceeded) {
			statusCode = http.StatusGatewayTimeout
		}
		if replayOwned {
			o.replayStore.Release(replayKey, statusCode, upErr.Error(), replay.ErrCallReleased)
			*replaySettled = true
		}
		writeJSONError(w, statusCode, upErr.Error())
		return
	}

	if upResp.Headers == nil {
		upResp.Headers = make(http.Header)
	}
	var postHints ResponseCompleteHints
	if o.inferPredictor != nil && upResp.StatusCode < 400 && len(upResp.Body) > 0 {
		if h, err := o.inferPredictor.ResponseComplete(r.Context(), preInput, upResp.Body); err == nil {
			postHints = h
			mergeHeaderMap(upResp.Headers, h.Headers)
		}
	}

	finishReason = inferFinishReason(protocol.AsyncResult{ContentType: upResp.Headers.Get("Content-Type"), RawBody: upResp.Body})
	if replayOwned {
		if isCacheableReplayStatus(upResp.StatusCode) {
			_ = o.replayStore.Complete(replayKey, replay.StoredResponse{
				StatusCode:  upResp.StatusCode,
				ContentType: upResp.Headers.Get("Content-Type"),
				Headers:     upResp.Headers,
				Body:        upResp.Body,
				CompletedAt: o.now(),
			})
		} else {
			o.replayStore.Release(replayKey, upResp.StatusCode, strings.TrimSpace(string(upResp.Body)), replay.ErrCallReleased)
		}
		*replaySettled = true
	}

	// Decrement inFlightLLM before evaluating epoch-guarded response Plane B.
	endLLM(finishReason)
	if !beginRes.Untracked {
		o.maybeTriggerResponsePlaneB(sessionID, activeEpoch.Load(), syncReq.TurnIndex, upResp.Headers, postHints, upResp.Body)
	}

	o.writeDirectSyncHTTPResponse(w, responseObject, syncReq.Stream, sessionID, callID, callID != "", preHints.Headers, upResp)
	o.recordHopSample(proxyOnlyDurationMs(time.Since(hopStart), upstreamDur))
}

func (o *CrossPlaneOrchestrator) writeDirectSyncHTTPResponse(
	w http.ResponseWriter,
	responseObject string,
	stream bool,
	sessionID, callID string,
	hasCallID bool,
	preHeaders map[string]string,
	upResp UpstreamResponse,
) {
	copySafeResponseHeaders(w.Header(), upResp.Headers)
	for k, v := range preHeaders {
		if w.Header().Get(k) == "" {
			w.Header().Set(k, v)
		}
	}
	w.Header().Set(protocol.HeaderSessionID, sessionID)
	if hasCallID {
		w.Header().Set(protocol.HeaderAgentCallID, callID)
		w.Header().Set(protocol.HeaderCPOReplayHit, "false")
	}

	code := upResp.StatusCode
	if code == 0 {
		code = http.StatusOK
	}
	if code < 400 && stream {
		if isAlreadySSE(upResp.Headers.Get("Content-Type"), upResp.Body) {
			w.Header().Set(protocol.HeaderBridgeMode, "direct-sync-sse")
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(code)
			_, _ = w.Write(upResp.Body)
		} else {
			w.Header().Set(protocol.HeaderBridgeMode, "direct-sync-buffered-sse")
			writeBufferedSSE(w, responseObject, upResp.Body)
		}
		return
	}

	w.Header().Set(protocol.HeaderBridgeMode, "direct-sync")
	if w.Header().Get("Content-Type") == "" {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(code)
	_, _ = w.Write(upResp.Body)
}

func (o *CrossPlaneOrchestrator) executeSuspendSync(
	ctx context.Context,
	sessionID, actorID string,
	done chan struct{},
	reason string,
	turnIdx int,
	callID string,
	estLLMMs float64,
) error {
	err := o.actorPlane.SuspendActor(ctx, actorID, protocol.ActorActionRequest{
		SessionID: sessionID,
		Reason:    reason,
		TurnIndex: turnIdx,
	})
	o.engine.CompleteSuspend(sessionID, actorID, done, err == nil)
	if err != nil {
		o.emitEvent(DecisionEvent{
			Type:      "suspend_error",
			Plane:     "plane_a",
			SessionID: sessionID,
			ActorID:   actorID,
			CallID:    callID,
			Summary:   fmt.Sprintf("SuspendActor(%s) failed: %v", actorID, err),
		})
		return err
	}
	o.actorSuspendsTriggered.Add(1)
	o.emitEvent(DecisionEvent{
		Type:      "suspend",
		Plane:     "plane_a",
		SessionID: sessionID,
		ActorID:   actorID,
		CallID:    callID,
		Summary:   fmt.Sprintf("Suspended actor %s (%s, est=%.0fms)", actorID, reason, estLLMMs),
		Details:   map[string]any{"reason": reason, "est_llm_ms": estLLMMs, "turn_index": turnIdx},
	})
	return nil
}

func (o *CrossPlaneOrchestrator) bestEffortResume(
	ctx context.Context,
	sessionID, actorID, reason string,
	turnIdx int,
	callID string,
) {
	if actorID == "" {
		return
	}
	if err := o.actorPlane.ResumeActor(ctx, actorID, protocol.ActorActionRequest{
		SessionID: sessionID,
		Reason:    reason,
		TurnIndex: turnIdx,
	}); err == nil {
		o.actorPrewarmsTriggered.Add(1)
		o.engine.MarkActorRunning(sessionID)
		o.emitEvent(DecisionEvent{
			Type:      "prewarm",
			Plane:     "plane_a",
			SessionID: sessionID,
			ActorID:   actorID,
			CallID:    callID,
			Summary:   fmt.Sprintf("Resumed actor %s (%s)", actorID, reason),
		})
	}
}

func (o *CrossPlaneOrchestrator) triggerActorPrewarm(
	ctx context.Context,
	sessionID string,
	replayOwned bool,
	reason string,
	turnIdx int,
	callID string,
) {
	dec := o.engine.ClaimActorPrewarm(sessionID, replayOwned)
	if !dec.ShouldPrewarm && dec.WaitPrewarm != nil {
		select {
		case <-dec.WaitPrewarm:
		case <-ctx.Done():
			return
		}
		// Re-claim once in case the in-flight prewarm (for example mid-stream
		// Frame-1 retrying transient ResourceExhausted) failed and left the
		// actor suspended.
		dec = o.engine.ClaimActorPrewarm(sessionID, replayOwned)
	}
	if !dec.ShouldPrewarm {
		return
	}
	o.executePrewarmWithReason(ctx, sessionID, dec.ActorID, "", reason, turnIdx, callID, dec.WaitSuspend, dec.Done)
}

func (o *CrossPlaneOrchestrator) armOpenLoopPrewarmTimer(
	sessionID string,
	replayOwned bool,
	delayMs float64,
	turnIdx int,
	callID string,
	cancelCh <-chan struct{},
) {
	o.bgWG.Add(1)
	go func() {
		defer o.bgWG.Done()
		timerCtx, cancel := context.WithCancel(o.ctx)
		defer cancel()

		if cancelCh != nil {
			go func() {
				select {
				case <-cancelCh:
					cancel()
				case <-timerCtx.Done():
				}
			}()
		}

		if delayMs > 0 {
			if err := sleepScaledMs(timerCtx, delayMs, o.timeScale); err != nil {
				return
			}
		}
		if timerCtx.Err() != nil {
			return
		}
		o.triggerActorPrewarm(o.ctx, sessionID, replayOwned, "open_loop_timer", turnIdx, callID)
	}()
}

// maybeTriggerResponsePlaneB inspects LLM completion headers, optional
// router-plugin ResponseCompleteHints, and (in predictor-free mode) observed
// tool_calls presence in respBody, triggering epoch-guarded O4 KV offload.
func (o *CrossPlaneOrchestrator) maybeTriggerResponsePlaneB(
	sessionID string,
	completedEpoch uint64,
	turnIdx int,
	respHeaders http.Header,
	postHints ResponseCompleteHints,
	respBody []byte,
) {
	toolEstMs := postHints.Prediction.EstimatedMs
	if respHeaders != nil {
		if v, ok := protocol.ParseNonNegativeFloat(respHeaders.Get(protocol.HeaderToolWaitEstimateMs)); ok && v > toolEstMs {
			toolEstMs = v
		}
	}
	offloadRec := postHints.KVOffloadRecommended
	if !offloadRec && respHeaders != nil {
		offloadRec = strings.EqualFold(strings.TrimSpace(respHeaders.Get(protocol.HeaderKVOffloadRecommended)), "true")
	}
	if offloadRec && toolEstMs <= 0 {
		toolEstMs = o.engine.Flags().EffectiveKVOffloadThresholdMs()
	}

	var dec policy.KVOffloadDecision
	reason := "response_plane_b"
	if toolEstMs > 0 {
		dec = o.engine.OnResponseToolWait(sessionID, completedEpoch, toolEstMs)
	} else if o.engine.Flags().IsPredictorFree() {
		ct := ""
		if respHeaders != nil {
			ct = respHeaders.Get("Content-Type")
		}
		if responseHasToolCalls(ct, respBody) {
			dec = o.engine.OnResponseObservedToolCalls(sessionID, completedEpoch)
			reason = "response_observed_tool_calls"
		}
	}
	if !dec.ShouldOffload {
		return
	}
	o.responsePlaneBTriggers.Add(1)
	o.triggerKVOffloadAndPrefetchForSession(sessionID, completedEpoch, dec, turnIdx, reason)
}

// responseHasToolCalls reports whether an OpenAI Chat Completions or Responses
// API response body (either JSON or SSE stream) contains observed tool calls.
func responseHasToolCalls(contentType string, rawBody []byte) bool {
	if len(bytes.TrimSpace(rawBody)) == 0 {
		return false
	}
	if isAlreadySSE(contentType, rawBody) {
		found := false
		forEachSSEEvent(rawBody, func(currentEvent string, data []byte) bool {
			if _, ok := detectSSEFrame1ToolCall(currentEvent, data); ok {
				found = true
				return false
			}
			var chunk struct {
				Type    string `json:"type"`
				Choices []struct {
					FinishReason string `json:"finish_reason"`
				} `json:"choices"`
				Response struct {
					Output []struct {
						Type string `json:"type"`
					} `json:"output"`
				} `json:"response"`
			}
			if json.Unmarshal(data, &chunk) != nil {
				return true
			}
			for _, ch := range chunk.Choices {
				if ch.FinishReason == "tool_calls" {
					found = true
					return false
				}
			}
			if chunk.Type == "response.completed" || currentEvent == "response.completed" {
				for _, item := range chunk.Response.Output {
					if item.Type == "function_call" {
						found = true
						return false
					}
				}
			}
			return true
		})
		return found
	}

	var resp struct {
		Choices []struct {
			FinishReason string `json:"finish_reason"`
			Message      struct {
				ToolCalls []json.RawMessage `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Output []struct {
			Type string `json:"type"`
		} `json:"output"`
	}
	if json.Unmarshal(rawBody, &resp) != nil {
		return false
	}
	for _, ch := range resp.Choices {
		if ch.FinishReason == "tool_calls" || len(ch.Message.ToolCalls) > 0 {
			return true
		}
	}
	for _, item := range resp.Output {
		if item.Type == "function_call" {
			return true
		}
	}
	return false
}

func (o *CrossPlaneOrchestrator) cancelSessionKVTimer(sessionID string) {
	o.routeMu.Lock()
	if entry, ok := o.sessionKVTimers[sessionID]; ok {
		entry.cancel()
		delete(o.sessionKVTimers, sessionID)
	}
	o.routeMu.Unlock()
}

func (o *CrossPlaneOrchestrator) triggerKVOffloadAndPrefetchForSession(
	sessionID string,
	completedEpoch uint64,
	dec policy.KVOffloadDecision,
	turnIdx int,
	reason string,
) {
	timerCtx, cancelFn := context.WithCancel(o.ctx)
	entry := &sessionKVTimer{cancel: cancelFn}
	o.routeMu.Lock()
	if prev, ok := o.sessionKVTimers[sessionID]; ok {
		prev.cancel()
	}
	o.sessionKVTimers[sessionID] = entry
	o.routeMu.Unlock()

	o.bgWG.Add(1)
	go func() {
		defer o.bgWG.Done()
		defer cancelFn()
		defer func() {
			o.routeMu.Lock()
			if cur, ok := o.sessionKVTimers[sessionID]; ok && cur == entry {
				delete(o.sessionKVTimers, sessionID)
			}
			o.routeMu.Unlock()
		}()

		o.runKVOffloadLifecycle(timerCtx, sessionID, "", completedEpoch, dec, turnIdx, reason)
	}()
}

// resolvePreRequestWaitMs extracts the predicted LLM wait time strictly from
// the configured router-plugin PreRequest response, never from untrusted client
// request headers.
func resolvePreRequestWaitMs(preHints PreRequestHints) float64 {
	if preHints.Prediction.EstimatedMs > 0 {
		return preHints.Prediction.EstimatedMs
	}
	if preHints.Headers != nil {
		if v, ok := protocol.ParseNonNegativeFloat(preHints.Headers[protocol.HeaderLLMWaitEstimateMs]); ok {
			return v
		}
	}
	return 0
}

func resolveReplayAtespace(actorID, defaultAtespace string) string {
	if as, _, ok := strings.Cut(strings.TrimSpace(actorID), "/"); ok && as != "" {
		return as
	}
	return strings.TrimSpace(defaultAtespace)
}

func mergeHeaderMap(dst http.Header, extra map[string]string) {
	if dst == nil || len(extra) == 0 {
		return
	}
	for k, v := range extra {
		dst.Set(k, v)
	}
}

func retryAfterSeconds(estLLMMs, prewarmDelayMs float64) int {
	ms := prewarmDelayMs
	if ms <= 0 {
		ms = estLLMMs
	}
	sec := int(math.Ceil(ms / 1000.0))
	if sec < 1 {
		sec = 1
	}
	return sec
}

func writeSuspended503(
	w http.ResponseWriter,
	sessionID, callID, actorID string,
	estLLMMs float64,
	prewarmMode protocol.PrewarmMode,
	prewarmDelayMs float64,
	extraHeaders map[string]string,
) {
	for k, v := range extraHeaders {
		w.Header().Set(k, v)
	}
	w.Header().Set(protocol.HeaderCPOSuspended, "true")
	w.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds(estLLMMs, prewarmDelayMs)))
	w.Header().Set(protocol.HeaderAgentCallID, callID)
	w.Header().Set(protocol.HeaderSessionID, sessionID)
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{
		"status":            "suspended",
		"call_id":           callID,
		"session_id":        sessionID,
		"actor_id":          actorID,
		"estimated_llm_ms":  round2(estLLMMs),
		"prewarm_mode":      prewarmMode,
		"prewarm_delay_ms":  round2(prewarmDelayMs),
		"retry_with_header": protocol.HeaderAgentCallID,
	})
}

func writeReplayResponse(
	w http.ResponseWriter,
	responseObject string,
	stream bool,
	sessionID, callID string,
	res replay.ClaimResult,
) {
	copySafeResponseHeaders(w.Header(), res.Response.Headers)
	w.Header().Set(protocol.HeaderCPOReplayHit, "true")
	w.Header().Set(protocol.HeaderAgentCallID, callID)
	if sessionID != "" {
		w.Header().Set(protocol.HeaderSessionID, sessionID)
	}

	if res.Status == replay.StatusFailed {
		code := res.Response.StatusCode
		if code < 400 || code > 599 {
			code = http.StatusBadGateway
		}
		writeJSON(w, code, map[string]any{
			"error": map[string]any{
				"message": res.Response.ErrorMsg,
				"type":    "xplane_replay_upstream_error",
			},
			"call_id": callID,
		})
		return
	}

	code := res.Response.StatusCode
	if code == 0 {
		code = http.StatusOK
	}
	if code < 400 && stream {
		if isAlreadySSE(res.Response.ContentType, res.Response.Body) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(code)
			_, _ = w.Write(res.Response.Body)
			return
		}
		writeBufferedSSE(w, responseObject, res.Response.Body)
		return
	}

	if w.Header().Get("Content-Type") == "" {
		ct := res.Response.ContentType
		if ct == "" {
			ct = "application/json"
		}
		w.Header().Set("Content-Type", ct)
	}
	w.WriteHeader(code)
	_, _ = w.Write(res.Response.Body)
}

func stringMapToHeader(src map[string]string) http.Header {
	if len(src) == 0 {
		return nil
	}
	h := make(http.Header, len(src))
	for k, v := range src {
		h.Set(k, v)
	}
	return h
}
