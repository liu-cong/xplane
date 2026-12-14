# xplane Architecture and Wire Contracts

This design document describes the internal architecture, concurrency invariants, security boundaries, optimization policies (`O1`-`O6`), and HTTP wire contracts implemented by `xplane`.

## 1. Plane Separation: Data Plane vs. Admin Plane

`xplane` serves two isolated `http.Handler` surfaces bound to separate TCP listeners:

| Surface | Flag | Endpoints | Purpose |
| --- | --- | --- | --- |
| **Data Plane** | `--addr` (`:8080`) | `POST /v1/inference/background`, `POST /v1/chat/completions`, `POST /v1/responses`, `POST /v1/tools/execute`, `POST /v1/callbacks/infer`, `POST /v1/callbacks/frame1`, `POST /v1/callbacks/tool`, `POST /v1/callbacks/pubsub-push`, `POST /internal/sync-complete/{req_id}`, `POST /v1/sessions/{id}/state` (`open`, `idle`, `archive` only) | Request forwarding, Sync-to-Async bridging, and authenticated callback ingestion. No unvalidated `/v1/actors/*` or `/v1/kv/*` passthrough routes exist on this port. |
| **Admin Plane** | `--admin-addr` (`:9090`) | `GET /healthz`, `GET /readyz`, `GET/POST /v1alpha/config`, `GET /v1alpha/events` (SSE), `GET /v1alpha/metrics` (JSON), `GET /v1alpha/signals`, `POST /v1alpha/sessions/{id}/bind`, `GET /v1alpha/sessions/{id}`, `DELETE /v1alpha/sessions/{id}` | Kubernetes probes, live atomic policy toggles, real-time SSE decision feed, JSON operational metrics, KEDA/HPA autoscaler signals, authoritative session bindings, and session deletion. |

## 1.5 Pluggable Plane Backends: Topology 2 vs. Topology 1

`pkg/cpo` separates cross-plane orchestration from transport mechanics through three pluggable interfaces (`pkg/cpo/planes.go`), allowing Topology 1 and Topology 2 to share 100% of `pkg/protocol` and `pkg/policy`:

| Interface | Topology 2 Default | Topology 1 Adapters (`pkg/cpo/adapters_topo1.go`) |
| --- | --- | --- |
| `InferencePlane` | `HTTPAsyncInferencePlane` (`--infer-mode=async-gateway`) | `DirectSyncInferencePlane` (`--infer-mode=direct-sync`, forwarding `/v1/chat/completions` and `/v1/responses` directly to `vLLM` / `llm-d-router`, plus optional `--router-plugin-url` `/v1/predict/llm` and `/v1/predict/tool` hooks) |
| `ActorPlane` | `HTTPToolExecutorActorPlane` (`--actor-backend=tool-executor`) | `KubectlATEActorPlane` (`--actor-backend=kubectl-ate`, shell-free `kubectl ate suspend/resume/get actor` or HTTP `--wake-url-template`) and `ATEAPIHTTPActorPlane` (`--actor-backend=ateapi-http`) |
| `KVPlane` | `HTTPKVPlane` (`--kv-backend=kv-api`, `/v1/kv/{id}/{offload,prefetch}`) | `SessionControlKVPlane` (`--kv-backend=session-control`, `llm-d-router` `/v1alpha/sessions/{id}/{archive,prefetch}` with `x-atespace`) |

### Topology 1 Detach-and-Replay (`pkg/replay`) and Prewarm Modes

When `--in-actor-replay=true` and an `in-actor-agent` request carries `X-Agent-Call-Id` with `E[T_llm_ms] >= --suspend-threshold-ms`:

1. `xplane` validates session/actor boundaries FIRST, then claims the scoped key `(session_id, atespace, X-Agent-Call-Id, sha256(body))` in the entry- and byte-bounded, TTL-evicting single-flight replay store (`pkg/replay`, default `4096` entries / `64 MiB` / `10m` TTL). Retryable failures (`429`, `5xx`), transport errors, and client disconnects release the slot via `Release` without negative-caching.
2. Upstream inference runs detached from the client socket (`context.WithoutCancel` bounded by `--sync-timeout`, tracked in `WaitSyncWaiters` for graceful shutdown drain), while `xplane` calls `SuspendActor` and returns HTTP `503 Service Unavailable` with `X-CPO-Suspended: true`, `Retry-After`, and `X-Agent-Call-Id`. If `SuspendActor` fails, `xplane` does NOT emit `503` and instead keeps the client waiting inline for the live response. Latency estimates in `direct-sync` mode are accepted strictly from `--router-plugin-url` `PreRequest`, never from untrusted client headers.
3. Actor wake follows `--prewarm-mode`:
   - `frame1` (default for Topology 2): early Frame-1 tool callback (`O2`).
   - `open-loop-timer`: schedules `ResumeActor` at `max(0, E[T_llm_ms] - --prewarm-lead-ms)` (default `400ms`), with early wake if upstream completes first.
   - `demand-wake`: wakes the actor as soon as detached upstream inference completes (`demand_wake_on_complete`), with bounded retry on transient `ResumeActor` failures so actors are never stranded suspended.
4. When the woken actor retries with the identical session, atespace, `X-Agent-Call-Id`, and body, `xplane` either blocks on the pending entry's `doneCh` (honoring `r.Context().Done()`) or immediately serves the cached response with `X-CPO-Replay-Hit: true` and zero duplicate upstream LLM calls.
5. **Safety invariant**: If `X-Agent-Call-Id` is absent, `--in-actor-replay=false`, or the request did not claim replay ownership (`replayOwned == false`), `xplane` NEVER suspends an `in-actor-agent` mid-LLM call.

### Response-Triggered Plane B

In `--infer-mode=direct-sync` (and on completed async responses carrying tool-wait headers), tools execute inside the actor without calling `/v1/tools/execute`. Whenever an LLM completion carries `X-Tool-Wait-Estimate-Ms` or `X-KV-Offload-Recommended: true` (from upstream or `--router-plugin-url` `/v1/predict/tool`), `xplane` evaluates `OnResponseToolWait` (requiring `inFlightLLM == 0` and `epoch == completedEpoch`) and triggers `O4` (`OffloadKV` -> lead-time `PrefetchKV` -> heavy-tail clean-evict to `G3`) directly from the response path. Arrival of the next LLM turn cancels any pending session timer and prefetches KV immediately if it is still offloaded.

### Live Config and SSE Decision Feed

- `GET /v1alpha/config` and `POST /v1alpha/config` read and atomically update `O1`-`O6` flags, `in_actor_replay`, `prewarm_mode`, `prewarm_lead_ms`, `suspend_threshold_ms`, and `kv_offload_threshold_ms` (plus `plane_a_enabled`, `plane_b_enabled`, and `actor_prewarm_lead_ms` aliases) under lock with strict validation (`DisallowUnknownFields` and explicit `0` threshold support).
- `GET /v1alpha/events` serves `text/event-stream` with initial ring-buffer history replay (`128` events), `15s` keepalives, bounded concurrent subscribers (`64`), bounded per-subscriber channels (`64` events, non-blocking drop-oldest), and immediate exit on `BeginDrain()` so `adminSrv.Shutdown` completes without waiting for timeouts.

## 2. Inference Gateway Boundary (`llm-d-async:v1.1.0`)

`ghcr.io/llm-d/llm-d-async:v1.1.0` is an asynchronous queue worker (pulling requests from Redis or GCP Pub/Sub, calling `llm-d-router`, and publishing `ResultMessage` payloads to a results queue). It does not expose `POST /v1/inference/background`, `202` wait headers, or `/v1/kv/*` directly.

In production, `xplane` fronts an **HTTP Inference Gateway / Async Adapter** that:

1. Accepts `POST /v1/inference/background` (forwarding `AsyncInferRequest.Payload` onto the `llm-d-async` request queue), returns `202 Accepted` with `X-LLM-Wait-Estimate-Ms` and `X-LLM-Queue-Depth`, and optionally emits Frame-1 tool notifications.
2. Delivers `llm-d-async` `ResultMessage` completions either to the per-request authenticated `callback_url` (`/internal/sync-complete/{req_id}?token=...` or `/v1/callbacks/infer?route_id=...&token=...`) or via a single GCP Pub/Sub Push subscription targeting the fixed `POST /v1/callbacks/pubsub-push` endpoint authenticated with `--callback-secret`.

## 3. Sync-to-Async Translation Bridge and Buffered SSE

Synchronous clients call `POST /v1/chat/completions` or `POST /v1/responses`. `xplane` forwards the exact raw request bytes in `AsyncInferRequest.Payload` (preserving all messages, tools, sampling parameters, and `Authorization`/`Traceparent` headers) and relays the upstream `ResultMessage` body and status code verbatim:

```mermaid
sequenceDiagram
    participant C as Sync OpenAI Client
    participant X as xplane (:8080)
    participant I as Inference Gateway + llm-d-async
    participant T as Tool Plane (tool_executor)

    C->>X: POST /v1/chat/completions (Authorization, X-Agent-Session-Id: s1)
    X->>X: Generate 128-bit serverReqID + token; increment inFlightLLM
    X->>I: POST /v1/inference/background (raw payload, auth callback + frame1 URLs)
    I-->>X: 202 Accepted (X-LLM-Wait-Estimate-Ms: 1800, X-LLM-Queue-Depth: 6)
    Note over X,T: O1: Wait >= 500ms & role=tool-executor -> SuspendActor
    X--)T: POST /v1/actors/{actor}/suspend (async, circuit-broken)
    Note over I,T: O2: Early Frame-1 overlaps restore with decode tail
    I->>X: POST /v1/callbacks/frame1?route_id=...&token=... (stateful=true)
    X--)T: POST /v1/actors/{actor}/prewarm (linearized after suspendDone)
    I->>X: POST /internal/sync-complete/{serverReqID}?token=... (or /v1/callbacks/pubsub-push)
    X->>X: Verify token, wake waiter, decrement inFlightLLM, arm StopGrace if stop
    X-->>C: Verbatim 200 OK JSON (or buffered OpenAI SSE when stream=true)
```

### Streaming and Error Semantics

- **`stream: true` (Buffered SSE)**: `xplane` rewrites `"stream": false` (and drops `stream_options`) in the forwarded upstream payload so async workers return a single JSON completion body, then emits `Content-Type: text/event-stream` and `X-XPlane-Bridge-Mode: sync-to-async-buffered-sse`. For `/v1/chat/completions`, it emits OpenAI `chat.completion.chunk` frames with explicit `"index"` fields on every tool call delta plus `data: [DONE]`. For `/v1/responses`, it emits `response.created`, per-item `response.output_item.added`, text/argument deltas, `response.output_item.done`, and `response.completed`. If an upstream still returns `text/event-stream`, `xplane` relays it verbatim without double-wrapping.
- **Status Code Mapping**: Upstream status codes in `[200, 599]` are relayed verbatim. When `status_code == 0`, `error_code == "DEADLINE_EXCEEDED"` maps to `504 Gateway Timeout`, and other errors map to `502 Bad Gateway`. Status codes outside `[200, 599]` (including `1xx`) map to `502 Bad Gateway`.
- **Pub/Sub Push Ingress Note**: `xplane` serves plain HTTP on `--addr`. For GCP Pub/Sub push subscriptions (which require public HTTPS), front `xplane` with a TLS-terminating Ingress/Load Balancer and configure `?token=<callback-secret>` in the push URL when GCP OIDC tokens occupy the `Authorization` header. Recently completed sync request IDs are acked with `200 OK` (bounded tombstone ring) so Pub/Sub does not redeliver until retention expires.
- **Timeouts and Cancellation**: Sync waiters are bounded by `--sync-timeout` (default `5m`, returning `504`). Client disconnects unblock immediately via `r.Context().Done()` and release `inFlightLLM`.

## 4. In-Band `202 Accepted` Header Contract

| Header | Emitted By | Type | Consumed By xplane |
| --- | --- | --- | --- |
| `X-Agent-Session-Id` | Client / xplane | string | Correlates inference turns, tool calls, and session lifecycle updates (`X-Session-Id` accepted as fallback). |
| `X-Actor-Role` | Client / Admin Bind | `tool-executor` \| `in-actor-agent` | Gates O1/O2 actor suspension and pre-warming (immutable once bound via admin API). |
| `Ate-Target-Actor` | Client | `<atespace>/<actor>[:<port>]` | Validated for DNS-1123 syntax, anti-smuggling, and atespace allowlist membership. Falls back to `Host` subdomain (`<actor>.<atespace>.<actor-domain>`) only when `--actor-domain` is set and the session is not admin-bound. |
| `X-LLM-Wait-Estimate-Ms` | Inference Gateway | float64 >= 0 | Triggers O1 `SuspendActor` when `>= --suspend-threshold-ms`. |
| `X-LLM-Queue-Depth` | Inference Gateway | int >= 0 | Tracked in rolling 1-minute peak window and propagated on bridged responses. |
| `X-Tool-Wait-Estimate-Ms` | Tool Plane | float64 >= 0 | Triggers O4 `KVHint` offload (`DRAM` vs `G3`) and proactive prefetch. |
| `X-Tool-Queue-Depth` | Tool Plane | int >= 0 | Tracked in rolling 1-minute peak window for fallback autoscaler telemetry. |
| `X-Tool-Stateful` | Tool Plane | bool | Informational header propagated through to clients. |
| `X-Tool-Route-Target` | Tool Plane | `substrate-actor` \| `stateless-pod-pool` | Informational header propagated through to clients. |
| `X-Orchestrator-Wake-Wait-Ms` | xplane | float64 >= 0 | Reports wall-clock milliseconds a tool request waited behind in-flight suspend/prewarm barriers. |
| `X-XPlane-Bridge-Mode` | xplane | `sync-to-async` \| `sync-to-async-buffered-sse` \| `direct-sync` \| `direct-sync-buffered-sse` \| `direct-sync-sse` | Identifies Sync-to-Async or Direct-Sync bridged responses. |
| `X-Agent-Call-Id` | In-Actor Client / xplane | string | Deterministic idempotency key (`<session_id>:<turn>:<call>`) enabling Topology 1 mid-LLM suspend + zero-duplicate replay when `--in-actor-replay=true`. |
| `X-Actor-Name` | In-Actor Client | string | Fallback actor name header when `Ate-Target-Actor` and body `actor_id` are absent (still subject to `--atespaces` allowlist when enabled). |
| `X-CPO-Suspended` | xplane | `true` | Returned on HTTP `503` with `Retry-After` when an `in-actor-agent` turn is detached and suspended mid-LLM wait. |
| `X-CPO-Replay-Hit` | xplane | `true` \| `false` | Indicates whether an `X-Agent-Call-Id` response was served from the replay store (`true`) or live upstream (`false`). |
| `X-KV-Offload-Recommended` | Router / Router Plugin | `true` \| `false` | Triggers response-path `O4` KV offload when tools run inside the actor without `/v1/tools/execute`. |

All RFC 7230 hop-by-hop response headers (`Connection`, `Keep-Alive`, `Proxy-Authenticate`, `Proxy-Authorization`, `Te`, `Trailer`, `Transfer-Encoding`, `Upgrade`, and headers listed in `Connection`) plus `Content-Length` are stripped before relaying upstream responses.

## 5. Optimization Policy Engine (`O1`-`O6`)

| ID | Flag | Trigger | Cross-Plane Action | Safeguards |
| --- | --- | --- | --- | --- |
| **O1** | `--o1-actor-suspend` | `202` with `X-LLM-Wait-Estimate-Ms >= 500ms` or `finish_reason=stop` after `--stop-grace` | `POST /v1/actors/{id}/suspend` | Skipped for `in-actor-agent`; skipped if `inFlightTools > 0`; single-flight `suspendDone`; re-verifies actor binding on completion. |
| **O2** | `--o2-frame1-prewarm` | Authenticated `POST /v1/callbacks/frame1` | `POST /v1/actors/{id}/prewarm` | Resolves actor solely from server-side session binding; linearized behind `suspendDone`; skipped for `in-actor-agent`. |
| **O3** | `--o3-stateless-routing` | Frame-1 `stateful: false` (tool plane routes stateless tools to pod pool) | Skip actor pre-warm in `xplane` | Increments `stateless_prewarms_skipped`; avoids waking stateful sandbox for stateless tools. |
| **O4** | `--o4-kv-offload` | `202` with `X-Tool-Wait-Estimate-Ms >= 1500ms` | `POST /v1/kv/{sid}/offload` (`KVHint` to `DRAM` or `G3` if `>= 30s`), lead-time `prefetch` (`0.85 * est - 150ms`), heavy-tail watchdog re-offload to `G3`, plus immediate prefetch if the tool completes early while KV is still offloaded | Route completion tombstone prevents arming timers when a fast callback beats `202`; tool callback cancels active timers and prefetches immediately if KV is outside `HBM`. |
| **O5** | `--o5-session-idle` | Bounded-concurrency idle sweep after `--idle-timeout` or explicit `state=idle` | `SuspendActor` + `KVHint` offload (`G3`) | Re-checks `epoch` and `inFlightLLM == 0 && inFlightTools == 0` before each RPC; treats `404`/`410` as actor gone; transient failures stay `idle` and retry with exponential backoff. |
| **O6** | `--o6-session-kv-prewarm` | `idle`/`archive` -> `open` via LLM request, tool request, or `state=open` | `POST /v1/kv/{sid}/prefetch` (`KVHint` to `HBM`) | Only fires when tracked KV residency is outside `HBM`. |

## 6. Session Lifecycle, Security, and Concurrency Invariants

```mermaid
stateDiagram-v2
    [*] --> open
    open --> idle : IdleTimeout (inFlightLLM==0 && inFlightTools==0) / SuspendActor + KVHint(G3)
    open --> archive : POST /v1/sessions/{id}/state=archive
    idle --> open : LLM/Tool Request or state=open / O6 KVHint(HBM)
    archive --> open : LLM/Tool Request or state=open / O6 KVHint(HBM)
    idle --> [*] : IdleRetention GC
    archive --> [*] : IdleRetention GC
    open --> delete : Admin DELETE /v1alpha/sessions/{id}
    idle --> delete : Admin DELETE /v1alpha/sessions/{id}
    archive --> delete : Admin DELETE /v1alpha/sessions/{id}
    delete --> [*] : Drain barriers + FinalizeDeleteSession
```

- **Callback Authentication & Delivery**: Every rewritten callback URL embeds a 128-bit random `route_id` and 128-bit `token` verified with `subtle.ConstantTimeCompare`. Unknown route IDs return `404 Not Found` (never `200`). Tool and async-infer completion callbacks deliver downstream FIRST and delete the route ONLY on `2xx`, guarding refcount release with a once-flag so retries never lose results or double-decrement refcounts.
- **Anti-SSRF Callback Policy**: Client `callback_url` and `frame1_callback_url` values are checked against `--callback-allowlist` at admission and validated at dial time via `net.Dialer.Control`, blocking loopback, link-local, metadata, and RFC1918 IPs (unless explicitly allowlisted by exact `host:port`) with HTTP redirects disabled.
- **Generation-Guarded Circuit Breakers**: `inferBreaker` and `toolBreaker` count only `5xx` and transport/timeout errors (ignoring `4xx` and caller `context.Canceled`). A monotonic `generation` counter discards stale completions from prior generations.
- **Graceful Shutdown**: On `SIGINT`/`SIGTERM`, `BeginDrain()` flips `/readyz` to `503` and rejects new client intake with `503` while keeping callback routes open until in-flight sync waiters drain (up to `--shutdown-grace`), then shuts down HTTP servers and drains background goroutines.
- **Single-Replica Stateful Design**: Waiters, callback routes, and session state live in process memory. Deploy with `replicas: 1` (`strategy: Recreate`), or for horizontal scale use per-pod `--self-url=http://$(POD_IP):8080` plus session-affine ingress routing (or an external shared route store).

## 7. Wire Contracts: `KVHint`, `SessionState`, and `AutoscalerSignals`

### `KVHint` (`POST /v1/kv/{id}/offload` and `POST /v1/kv/{id}/prefetch`)

```json
{
  "session_id": "sess-42",
  "action": "kv.move",
  "source_tier": "HBM",
  "target_tier": "DRAM",
  "reason": "xplane_tool_wait_202",
  "turn_index": 3,
  "timestamp": "2026-12-14T00:00:00Z"
}
```

Valid `action` values: `kv.retain`, `kv.move`, `kv.prefetch`, `kv.release`.

### `SessionStateRequest` (`POST /v1/sessions/{id}/state`)

```json
{
  "state": "idle",
  "actor_id": "default/sandbox-01",
  "actor_role": "tool-executor",
  "turn_index": 3,
  "reason": "user_paused",
  "source": "client-runtime"
}
```

Valid data-plane `state` values: `open`, `idle`, `archive` (`delete` is restricted to admin `DELETE /v1alpha/sessions/{id}`).

### `AutoscalerSignals` (`GET /v1alpha/signals` on `--admin-addr`)

Queries `/v1/signals` on both planes in parallel and merges them with rolling 1-minute in-band `202` peak depths. If an upstream `/v1/signals` endpoint is unreachable, `xplane` sets `infer_degraded` or `tool_degraded` to `true` and reports `0` for that plane's recommended replicas so autoscalers do not misinterpret an outage as a scale-down directive:

```json
{
  "infer_queue_depth": 7,
  "tool_queue_depth": 4,
  "peak_infer_queue_depth": 9,
  "peak_tool_queue_depth": 5,
  "recommended_gpu_replicas": 3,
  "recommended_actor_workers": 5
}
```
