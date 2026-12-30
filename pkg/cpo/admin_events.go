package cpo

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/liu-cong/xplane/pkg/policy"
	"github.com/liu-cong/xplane/pkg/protocol"
)

const (
	defaultEventRingCapacity = 128
	defaultSSESubscriberBuf  = 64
	defaultMaxSSESubscribers = 64
	defaultSSEKeepalive      = 15 * time.Second
	defaultSSEWriteTimeout   = 10 * time.Second
)

// DecisionEvent represents a structured cross-plane orchestration decision
// streamed over GET /v1alpha/events (`text/event-stream`).
type DecisionEvent struct {
	ID        int64          `json:"id"`
	Timestamp string         `json:"timestamp"`
	Type      string         `json:"type"`
	Plane     string         `json:"plane"`
	SessionID string         `json:"session_id,omitempty"`
	ActorID   string         `json:"actor_id,omitempty"`
	CallID    string         `json:"call_id,omitempty"`
	Summary   string         `json:"summary"`
	Details   map[string]any `json:"details,omitempty"`
}

// RuntimeConfigView is returned by GET /v1alpha/config and POST /v1alpha/config.
// It exposes all OptimizationFlags together with read-only upstream inference
// capability booleans, actor/KV backend selectors, and Topology 1 gateway-ui
// aliases (`plane_a_enabled`, `plane_b_enabled`, `actor_prewarm_lead_ms`).
type RuntimeConfigView struct {
	policy.OptimizationFlags
	PlaneAEnabled      bool         `json:"plane_a_enabled"`
	PlaneBEnabled      bool         `json:"plane_b_enabled"`
	ActorPrewarmLeadMs float64      `json:"actor_prewarm_lead_ms"`
	SyncInference      bool         `json:"sync_inference"`
	AsyncInference     bool         `json:"async_inference"`
	ActorBackend       ActorBackend `json:"actor_backend"`
	KVBackend          KVBackend    `json:"kv_backend"`
}

// RuntimeConfigPatch supports atomic partial live updates via POST /v1alpha/config.
type RuntimeConfigPatch struct {
	ActorSuspendOnLLMWait    *bool                 `json:"actor_suspend_on_llm_wait,omitempty"`
	Frame1ToolPrewarm        *bool                 `json:"frame1_tool_prewarm,omitempty"`
	StatelessToolRouting     *bool                 `json:"stateless_tool_routing,omitempty"`
	KVOffloadOnToolWait      *bool                 `json:"kv_offload_on_tool_wait,omitempty"`
	SessionIdleSleep         *bool                 `json:"session_idle_sleep,omitempty"`
	SessionInvokeKVPrewarm   *bool                 `json:"session_invoke_kv_prewarm,omitempty"`
	InActorReplay            *bool                 `json:"in_actor_replay,omitempty"`
	UnconditionalSuspend     *bool                 `json:"unconditional_suspend,omitempty"`
	PrewarmMode              *protocol.PrewarmMode `json:"prewarm_mode,omitempty"`
	PrewarmLeadMs            *float64              `json:"prewarm_lead_ms,omitempty"`
	SuspendThresholdMs       *float64              `json:"suspend_threshold_ms,omitempty"`
	KVOffloadThresholdMs     *float64              `json:"kv_offload_threshold_ms,omitempty"`
	KVG3ToolThresholdMs      *float64              `json:"kv_g3_tool_threshold_ms,omitempty"`
	KVPrefetchMaxEstMs       *float64              `json:"kv_prefetch_max_est_ms,omitempty"`
	KVPrefetchLeadFraction   *float64              `json:"kv_prefetch_lead_fraction,omitempty"`
	KVPrefetchWatchdogWaitMs *float64              `json:"kv_prefetch_watchdog_wait_ms,omitempty"`

	// Topology 1 / gateway-ui compatible aliases.
	PlaneAEnabled      *bool    `json:"plane_a_enabled,omitempty"`
	PlaneBEnabled      *bool    `json:"plane_b_enabled,omitempty"`
	ActorPrewarmLeadMs *float64 `json:"actor_prewarm_lead_ms,omitempty"`
}

// RuntimeConfig returns a race-free snapshot of the active runtime configuration.
func (o *CrossPlaneOrchestrator) RuntimeConfig() RuntimeConfigView {
	f := o.engine.Flags()
	f.PrewarmMode = f.EffectivePrewarmMode()
	f.PrewarmLeadMs = f.EffectivePrewarmLeadMs()
	f.SuspendThresholdMs = f.EffectiveSuspendThresholdMs()
	f.KVOffloadThresholdMs = f.EffectiveKVOffloadThresholdMs()
	f.KVG3ToolThresholdMs = f.EffectiveKVG3ToolThresholdMs()
	f.KVPrefetchMaxEstMs = f.EffectiveKVPrefetchMaxEstMs()
	f.KVPrefetchLeadFraction = f.EffectiveKVPrefetchLeadFraction()
	f.KVPrefetchWatchdogWaitMs = f.EffectiveKVPrefetchWatchdogWaitMs()
	return RuntimeConfigView{
		OptimizationFlags:  f,
		PlaneAEnabled:      f.ActorSuspendOnLLMWait,
		PlaneBEnabled:      f.KVOffloadOnToolWait,
		ActorPrewarmLeadMs: f.PrewarmLeadMs,
		SyncInference:      o.syncInferPlane != nil,
		AsyncInference:     o.asyncInferPlane != nil,
		ActorBackend:       o.actorBackend,
		KVBackend:          o.kvBackend,
	}
}

func (o *CrossPlaneOrchestrator) handleGetConfig(w http.ResponseWriter) {
	writeJSON(w, http.StatusOK, o.RuntimeConfig())
}

func (o *CrossPlaneOrchestrator) handlePostConfig(w http.ResponseWriter, r *http.Request) {
	raw, statusErr, err := o.readBoundedBody(w, r)
	if err != nil {
		writeJSONError(w, statusErr, err.Error())
		return
	}

	var patch RuntimeConfigPatch
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&patch); err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("%s: %v", protocol.ErrInvalidPayload, err))
		return
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("%s: unexpected trailing JSON data", protocol.ErrInvalidPayload))
		return
	}

	updated, err := o.engine.UpdateFlags(func(f *policy.OptimizationFlags) error {
		if patch.PlaneAEnabled != nil {
			f.ActorSuspendOnLLMWait = *patch.PlaneAEnabled
		}
		if patch.PlaneBEnabled != nil {
			f.KVOffloadOnToolWait = *patch.PlaneBEnabled
		}
		if patch.ActorPrewarmLeadMs != nil {
			f.SetPrewarmLeadMs(*patch.ActorPrewarmLeadMs)
		}
		if patch.ActorSuspendOnLLMWait != nil {
			f.ActorSuspendOnLLMWait = *patch.ActorSuspendOnLLMWait
		}
		if patch.Frame1ToolPrewarm != nil {
			f.Frame1ToolPrewarm = *patch.Frame1ToolPrewarm
		}
		if patch.StatelessToolRouting != nil {
			f.StatelessToolRouting = *patch.StatelessToolRouting
		}
		if patch.KVOffloadOnToolWait != nil {
			f.KVOffloadOnToolWait = *patch.KVOffloadOnToolWait
		}
		if patch.SessionIdleSleep != nil {
			f.SessionIdleSleep = *patch.SessionIdleSleep
		}
		if patch.SessionInvokeKVPrewarm != nil {
			f.SessionInvokeKVPrewarm = *patch.SessionInvokeKVPrewarm
		}
		if patch.InActorReplay != nil {
			f.InActorReplay = *patch.InActorReplay
		}
		if patch.UnconditionalSuspend != nil {
			f.UnconditionalSuspend = *patch.UnconditionalSuspend
		}
		if patch.PrewarmMode != nil {
			if !patch.PrewarmMode.Valid() {
				return fmt.Errorf("%w: %q", protocol.ErrInvalidPrewarmMode, *patch.PrewarmMode)
			}
			f.PrewarmMode = *patch.PrewarmMode
		}
		if patch.PrewarmLeadMs != nil {
			f.SetPrewarmLeadMs(*patch.PrewarmLeadMs)
		}
		if patch.SuspendThresholdMs != nil {
			f.SetSuspendThresholdMs(*patch.SuspendThresholdMs)
		}
		if patch.KVOffloadThresholdMs != nil {
			f.SetKVOffloadThresholdMs(*patch.KVOffloadThresholdMs)
		}
		if patch.KVG3ToolThresholdMs != nil {
			f.KVG3ToolThresholdMs = *patch.KVG3ToolThresholdMs
		}
		if patch.KVPrefetchMaxEstMs != nil {
			f.KVPrefetchMaxEstMs = *patch.KVPrefetchMaxEstMs
		}
		if patch.KVPrefetchLeadFraction != nil {
			f.KVPrefetchLeadFraction = *patch.KVPrefetchLeadFraction
		}
		if patch.KVPrefetchWatchdogWaitMs != nil {
			f.KVPrefetchWatchdogWaitMs = *patch.KVPrefetchWatchdogWaitMs
		}
		return nil
	})
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	view := o.RuntimeConfig()
	o.emitEvent(DecisionEvent{
		Type:    "config_updated",
		Plane:   "config",
		Summary: fmt.Sprintf("Updated xplane config: o1=%v o4=%v in_actor_replay=%v prewarm=%s", updated.ActorSuspendOnLLMWait, updated.KVOffloadOnToolWait, updated.InActorReplay, updated.EffectivePrewarmMode()),
		Details: map[string]any{"config": view},
	})
	writeJSON(w, http.StatusOK, view)
}

func (o *CrossPlaneOrchestrator) emitEvent(ev DecisionEvent) {
	o.eventMu.Lock()
	o.eventSeq++
	ev.ID = o.eventSeq
	if ev.Timestamp == "" {
		ev.Timestamp = o.now().UTC().Format(time.RFC3339Nano)
	}
	if len(o.eventRing) >= o.eventRingCap {
		copy(o.eventRing, o.eventRing[1:])
		o.eventRing[len(o.eventRing)-1] = ev
	} else {
		o.eventRing = append(o.eventRing, ev)
	}
	for ch := range o.eventSubs {
		select {
		case ch <- ev:
		default:
			// Drop oldest buffered event for slow subscriber so the data plane never stalls.
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- ev:
			default:
			}
		}
	}
	o.eventMu.Unlock()
}

func (o *CrossPlaneOrchestrator) subscribeEvents() (chan DecisionEvent, []DecisionEvent, bool) {
	ch := make(chan DecisionEvent, defaultSSESubscriberBuf)
	o.eventMu.Lock()
	if len(o.eventSubs) >= o.maxSSESubs {
		o.eventMu.Unlock()
		return nil, nil, false
	}
	history := make([]DecisionEvent, len(o.eventRing))
	copy(history, o.eventRing)
	o.eventSubs[ch] = struct{}{}
	o.eventMu.Unlock()
	return ch, history, true
}

func (o *CrossPlaneOrchestrator) unsubscribeEvents(ch chan DecisionEvent) {
	o.eventMu.Lock()
	delete(o.eventSubs, ch)
	o.eventMu.Unlock()
}

func (o *CrossPlaneOrchestrator) handleEventsSSE(w http.ResponseWriter, r *http.Request) {
	if o.draining.Load() || o.closed.Load() {
		writeJSONError(w, http.StatusServiceUnavailable, protocol.ErrDraining.Error())
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSONError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	ch, history, admitted := o.subscribeEvents()
	if !admitted {
		writeJSONError(w, http.StatusServiceUnavailable, "too many concurrent SSE subscribers")
		return
	}
	defer o.unsubscribeEvents(ch)

	rc := http.NewResponseController(w)
	setWriteDeadline := func() {
		_ = rc.SetWriteDeadline(time.Now().Add(defaultSSEWriteTimeout))
	}
	clearWriteDeadline := func() {
		_ = rc.SetWriteDeadline(time.Time{})
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	setWriteDeadline()
	for _, ev := range history {
		if err := writeDecisionSSE(w, ev); err != nil {
			return
		}
	}
	flusher.Flush()
	clearWriteDeadline()

	keepalive := time.NewTicker(defaultSSEKeepalive)
	defer keepalive.Stop()

	for {
		select {
		case ev := <-ch:
			setWriteDeadline()
			if err := writeDecisionSSE(w, ev); err != nil {
				return
			}
			flusher.Flush()
			clearWriteDeadline()
		case <-keepalive.C:
			setWriteDeadline()
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
			clearWriteDeadline()
		case <-o.sseStopCh:
			return
		case <-r.Context().Done():
			return
		case <-o.ctx.Done():
			return
		}
	}
}

func writeDecisionSSE(w io.Writer, ev DecisionEvent) error {
	raw, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", ev.ID, ev.Type, raw)
	return err
}
