# xplane Architecture and Wire Contracts

The [proposed data-plane contract](data-plane-contract.md) gives inference and tool calls a shared lifecycle with distinct inputs and results. Temporary adapters translate that contract for existing backends.

The sections below describe **what `xplane` implements today**. The proposed call resources are not live endpoints.

## 1. Current HTTP Surface: Data Plane vs. Admin Plane

`xplane` serves two isolated `http.Handler` surfaces bound to separate TCP listeners. On `--addr` (`:8080`), the data plane exposes separate per-plane HTTP routes for inference and tool execution:

| Surface | Flag | Endpoints | Purpose |
| --- | --- | --- | --- |
| **Inference** | `--addr` (`:8080`) | `POST /v1/inference/background`, `POST /v1/chat/completions`, `POST /v1/responses`. Callbacks: `POST /v1/callbacks/infer`, `POST /v1/callbacks/frame1`, `POST /internal/sync-complete/{req_id}` | Direct synchronous forwarding, async background submission (`501 Not Implemented` without `--infer-url`), Sync-to-Async bridging, and per-request token-authenticated inference, Frame-1, and sync-bridge callbacks. |
| **Tool execution** | `--addr` (`:8080`) | `POST /v1/tools/execute`. Callback: `POST /v1/callbacks/tool` | Async tool execution forwarding and per-request token-authenticated tool completion callbacks. Supported only with `--actor-backend=tool-executor` (`kubectl-ate`, `ateapi-http`, and `ateapi-grpc` return `501 Not Implemented`). |
| **Admin Plane** | `--admin-addr` (`:9090`) | `GET /healthz`, `GET /readyz`, `GET/POST /v1alpha/config`, `GET /v1alpha/events` (SSE), `GET /v1alpha/metrics` (JSON), `GET /v1alpha/signals`, `POST /v1alpha/sessions/{id}/bind`, `GET /v1alpha/sessions/{id}`, `DELETE /v1alpha/sessions/{id}` | Kubernetes probes, live atomic policy toggles, real-time SSE decision feed, JSON operational metrics, KEDA/HPA autoscaler signals, authoritative session bindings, and session deletion. |

Two additional routes run on `--addr` (`:8080`) outside the per-plane rows above:

- **Shared session state**: `POST /v1/sessions/{id}/state` accepts `open`, `idle`, and `archive` transitions across both planes. Session deletion (`delete`) returns `403 Forbidden` and is restricted to admin `DELETE /v1alpha/sessions/{id}`.
- **Transport-specific fixed callback route**: `POST /v1/callbacks/pubsub-push` receives GCP Pub/Sub Push envelopes for bridged `llm-d-async` inference completions on a fixed path authenticated with `--callback-secret`. It returns `403 Forbidden` when `--callback-secret` is unset.

No unvalidated `/v1/actors/*` or `/v1/kv/*` passthrough routes exist on `--addr`.

## 1.5 Current Pluggable Plane Backends: Composable Endpoints, Topology 2, and Topology 1

`pkg/cpo` separates cross-plane orchestration from transport mechanics through pluggable capability interfaces (`pkg/cpo/planes.go` and `pkg/cpo/adapters_topo1.go`), allowing Topology 1, Topology 2, and paired setups to share 100% of `pkg/protocol` and `pkg/policy`:

| Interface | Async / Topology 2 Adapter | Direct / Topology 1 Adapters |
| --- | --- | --- |
| `AsyncInferencePlane` | `HTTPAsyncInferencePlane` (`--infer-url`, `POST /v1/inference/background`, `/v1/sessions/{id}/state`, `/v1/signals`) | Optional (omit `--infer-url` for direct-only) |
| `SyncInferencePlane` | Optional (omit `--sync-infer-url` to bridge through `--infer-url`) | `DirectSyncInferencePlane` (`--sync-infer-url`, forwarding `/v1/chat/completions` and `/v1/responses` to `vLLM` or `llm-d-router`, plus optional `--router-plugin-url` `/v1/predict/llm` and `/v1/predict/tool` hooks). Implements optional `StreamingInferencePlane` (`InvokeSyncStream`) to tee SSE frames verbatim into a bounded buffer and fire Frame-1 tool-call callbacks (`onFrame1`). |
| `ActorPlane` | `HTTPToolExecutorActorPlane` (`--actor-backend=tool-executor`, tool execution + actor lifecycle) | `KubectlATEActorPlane` (`--actor-backend=kubectl-ate`, shell-free `kubectl ate` or HTTP `--wake-url-template`), `ATEAPIHTTPActorPlane` (`--actor-backend=ateapi-http`, HTTP bridge), and `ATEAPIGRPCActorPlane` (`--actor-backend=ateapi-grpc`, direct `substrate.ateapi.v1.Control` gRPC with reloadable CA/mTLS and projected SA JWT bearer tokens) |
| `KVPlane` | `HTTPKVPlane` (`--kv-backend=kv-api`, `/v1/kv/{id}/{offload,prefetch}`) | `SessionControlKVPlane` (`--kv-backend=session-control`, `llm-d-router` `/v1alpha/sessions/{id}/{archive,prefetch}` with `x-atespace`) |

### Composable Inference Routing and Paired Defaults

Configure `--infer-url`, `--sync-infer-url`, or both. The CLI defaults `--infer-url` to `http://127.0.0.1:8081` only when neither flag is supplied. Passing `--sync-infer-url` alone never enables an implicit gateway. In Go, `cpo.New` requires at least one inference URL (`InferGatewayURL` or `SyncInferURL`) or injected plane (`AsyncInferPlane` or `SyncInferPlane`). It rejects non-empty URLs with whitespace, non-HTTP(S) schemes, missing hostnames, userinfo, queries, or fragments with `protocol.ErrInvalidConfig`.

- **Direct only (`--sync-infer-url`)**: Synchronous endpoints forward directly without `--self-url`. `POST /v1/inference/background` fails fast with `501 Not Implemented` before session or callback side effects. Direct-only setups perform no HTTP inference session-state fanout and report local in-flight count with `recommended_gpu_replicas: 1` for `/v1alpha/signals`.
- **Gateway only (`--infer-url`)**: `POST /v1/inference/background` returns `202 Accepted` with callback delivery. Synchronous endpoints bridge through `POST /v1/inference/background` and require a valid `--self-url`.
- **Paired (`--sync-infer-url` and `--infer-url` for the same logical plane)**:
  - Synchronous endpoints forward directly to `--sync-infer-url` (`--self-url` is not required for sync requests). Background requests submit to `--infer-url` (`202 Accepted` with callback delivery).
  - `xplane` never probes endpoints or retries a request on the alternate endpoint.
  - Inference session-state fanout (`POST /v1/sessions/{id}/state`, admin `DELETE /v1alpha/sessions/{id}`) and upstream `/v1/signals` target `--infer-url`.
  - `--kv-backend=kv-api` targets `--infer-url`, falling back to `--sync-infer-url` when `--infer-url` is unset. `--kv-backend=session-control` uses explicit `--session-control-url`, then `--sync-infer-url`, then `--infer-url`.
  - Direct sync uses a default HTTP timeout of `max(30s, --sync-timeout + 10s)` without inflating the gateway client's `30s` timeout.

### Current Actor Backend and Data-Plane Boundaries

Today's implemented backends expose asymmetric capabilities across planes and providers:

- **Tool-executor backend (`--actor-backend=tool-executor`)**: Supports both async tool execution (`POST /v1/tools/execute` with `202` wait headers and `/v1/callbacks/tool` delivery) and actor lifecycle (`POST /v1/actors/{id}/suspend`, `POST /v1/actors/{id}/prewarm`). It also supports upstream `/v1/sessions/{id}/state` fanout and `/v1/signals`.
- **Lifecycle-only Agent Substrate backends (`--actor-backend=kubectl-ate`, `--actor-backend=ateapi-http`, `--actor-backend=ateapi-grpc`)**: Support `SuspendActor` and `ResumeActor` only, because tools run inside the actor rather than through `xplane`. All three return `501 Not Implemented` on `POST /v1/tools/execute`, resume on `state=open` without upstream delete fanout, and report `recommended_actor_workers: 1` for `/v1alpha/signals`. `ateapi-grpc` dials `substrate.ateapi.v1.Control` with `round_robin` load balancing, reloads `--ate-ca-file` per handshake and `--ate-token-file` per call, closes cleanly on shutdown, and exempts gRPC `ResourceExhausted` from tripping `resumeBreaker`.
- **Current data-plane limits**: `xplane` does not expose a direct synchronous tool route or durable call status and result-retrieval endpoints today. Async calls use `202 Accepted` with push callbacks, while synchronous inference uses direct forwarding, in-memory bridging, or bounded `X-Agent-Call-Id` replay. See [Proposed data-plane contract](data-plane-contract.md) for the target contract.

### Topology 1 Detach-and-Replay (`pkg/replay`) and Prewarm Modes

When `--in-actor-replay=true` and an `in-actor-agent` request carries `X-Agent-Call-Id` on `--sync-infer-url` with either `E[T_llm_ms] >= --suspend-threshold-ms` or `--unconditional-suspend=true` (or on a bridged `--infer-url` `202` that includes `X-LLM-Wait-Estimate-Ms`):

1. `xplane` validates session/actor boundaries FIRST, then claims the scoped key `(session_id, atespace, X-Agent-Call-Id, sha256(body))` in the entry- and byte-bounded, TTL-evicting single-flight replay store (`pkg/replay`, default `4096` entries / `64 MiB` / `10m` TTL). Retryable failures (`429`, `5xx`), transport errors, and client disconnects release the slot via `Release` without negative-caching.
2. Upstream inference runs detached from the client socket (`context.WithoutCancel` bounded by `--sync-timeout`, tracked in `WaitSyncWaiters` for graceful shutdown drain), while `xplane` calls `SuspendActor` and returns HTTP `503 Service Unavailable` with `X-CPO-Suspended: true`, `Retry-After`, and `X-Agent-Call-Id`. If `SuspendActor` fails, `xplane` does NOT emit `503` and instead keeps the client waiting inline for the live response. On direct synchronous inference (`--sync-infer-url`), latency estimates come strictly from `--router-plugin-url` `PreRequest`, never from untrusted client headers. When `stream: true` (or `prewarm_mode=frame1` on detached replay), `DirectSyncInferencePlane.InvokeSyncStream` tees SSE verbatim into a bounded buffer and scans frames incrementally for Frame-1 tool calls.
3. Actor wake follows `--prewarm-mode`:
   - `frame1` (default for Topology 2; also supported on direct-sync SSE via `StreamingInferencePlane`): early Frame-1 tool callback (`O2`).
   - `open-loop-timer`: schedules `ResumeActor` at `max(0, E[T_llm_ms] - --prewarm-lead-ms)` (default `400ms`), with early wake if upstream completes first.
   - `demand-wake`: wakes the actor as soon as detached upstream inference completes (`demand_wake_on_complete`), with bounded retry on transient `ResumeActor` failures so actors are never stranded suspended.
4. When the woken actor retries with the identical session, atespace, `X-Agent-Call-Id`, and body, `xplane` either blocks on the pending entry's `doneCh` (honoring `r.Context().Done()`) or immediately serves the cached response with `X-CPO-Replay-Hit: true` and zero duplicate upstream LLM calls.
5. **Safety invariant**: If `X-Agent-Call-Id` is absent, `--in-actor-replay=false`, or the request did not claim replay ownership (`replayOwned == false`), `xplane` NEVER suspends an `in-actor-agent` mid-LLM call.

### Response-Triggered Plane B

On direct synchronous responses (`--sync-infer-url`) and on completed bridged async responses carrying tool-wait headers, tools execute inside the actor without calling `/v1/tools/execute`. Whenever an LLM completion carries `X-Tool-Wait-Estimate-Ms` or `X-KV-Offload-Recommended: true` (from upstream or `--router-plugin-url` `/v1/predict/tool`), `xplane` evaluates `OnResponseToolWait` (requiring `inFlightLLM == 0` and `epoch == completedEpoch`) and triggers `O4` (`OffloadKV` -> lead-time `PrefetchKV` -> heavy-tail clean-evict to `G3`) directly from the response path. In predictor-free mode (`--unconditional-suspend=true`, `--suspend-threshold-ms=0`, or `--kv-offload-threshold-ms=0` via `IsPredictorFree()`), when no tool-wait hint is present, `xplane` detects `tool_calls` (or Responses API `function_call`) in the JSON or SSE response body and triggers `O4` via `OnResponseObservedToolCalls` (`DRAM` only, `SchedulePrefetch: false`, no lead-time prefetch timer). Arrival of the next LLM turn cancels any pending session timer and prefetches KV immediately if it is still offloaded.

### Live Config and SSE Decision Feed

- `GET /v1alpha/config` and `POST /v1alpha/config` read and atomically update `O1`-`O6` flags, `in_actor_replay`, `unconditional_suspend`, `prewarm_mode`, `prewarm_lead_ms`, `suspend_threshold_ms`, and `kv_offload_threshold_ms` (plus `plane_a_enabled`, `plane_b_enabled`, and `actor_prewarm_lead_ms` aliases) under lock with strict validation (`DisallowUnknownFields` and explicit `0` threshold support). `GET /v1alpha/config` omits `unconditional_suspend` when `false` (`omitempty`) and exposes read-only upstream capability booleans (`sync_inference` and `async_inference`) alongside `actor_backend` and `kv_backend`, without exposing upstream URLs.
- `GET /v1alpha/events` serves `text/event-stream` with initial ring-buffer history replay (`128` events), `15s` keepalives, bounded concurrent subscribers (`64`), bounded per-subscriber channels (`64` events, non-blocking drop-oldest), and immediate exit on `BeginDrain()` so `adminSrv.Shutdown` completes without waiting for timeouts.

## 2. Current Inference Gateway Boundary (`llm-d-async:v1.1.0`)

This section describes today's `llm-d-async:v1.1.0` transport boundary. `ghcr.io/llm-d/llm-d-async:v1.1.0` is an asynchronous queue worker (pulling requests from Redis or GCP Pub/Sub, calling `llm-d-router`, and publishing `ResultMessage` payloads to a results queue). It does not expose `POST /v1/inference/background`, `202` wait headers, or `/v1/kv/*` directly.

In production, `xplane` fronts an **HTTP Inference Gateway / Async Adapter** that:

1. Accepts `POST /v1/inference/background` (forwarding `AsyncInferRequest.Payload` onto the `llm-d-async` request queue), returns `202 Accepted` with `X-LLM-Wait-Estimate-Ms` and `X-LLM-Queue-Depth`, and optionally emits Frame-1 tool notifications.
2. Delivers `llm-d-async` `ResultMessage` completions either to the per-request authenticated `callback_url` (`/internal/sync-complete/{req_id}?token=...` or `/v1/callbacks/infer?route_id=...&token=...`) or via a single GCP Pub/Sub Push subscription targeting the fixed `POST /v1/callbacks/pubsub-push` endpoint authenticated with `--callback-secret`.

## 3. Sync-to-Async Translation Bridge and Buffered SSE

Synchronous clients call `POST /v1/chat/completions` or `POST /v1/responses`. When `--sync-infer-url` is unset, `xplane` bridges them onto `--infer-url` inside `AsyncInferRequest.Payload`, preserving messages, tools, sampling parameters, and `Authorization`/`Traceparent` headers. Non-streaming requests forward the raw request bytes and relay the upstream `ResultMessage` body and status code verbatim. For `stream: true`, `xplane` rewrites the upstream payload to non-streaming and returns buffered OpenAI SSE (see below):

```mermaid
sequenceDiagram
    participant C as Sync OpenAI Client
    participant X as xplane (:8080)
    participant I as Inference Gateway + llm-d-async
    participant T as Tool Plane (tool_executor)

    C->>X: POST /v1/chat/completions (Authorization, X-Agent-Session-Id: s1)
    X->>X: Generate 128-bit serverReqID + token, increment inFlightLLM
    X->>I: POST /v1/inference/background (payload, auth callback + frame1 URLs)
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
| `X-XPlane-Bridge-Mode` | xplane | `sync-to-async` \| `sync-to-async-buffered-sse` \| `direct-sync` \| `direct-sync-buffered-sse` \| `direct-sync-sse` | Identifies bridged async or direct synchronous responses. |
| `X-Agent-Call-Id` | In-Actor Client / xplane | string | Deterministic idempotency key (`<session_id>:<turn>:<call>`) enabling Topology 1 mid-LLM suspend + zero-duplicate replay when `--in-actor-replay=true`. |
| `X-Actor-Name` | In-Actor Client | string | Fallback actor name header when `Ate-Target-Actor` and body `actor_id` are absent (still subject to `--atespaces` allowlist when enabled). |
| `X-CPO-Suspended` | xplane | `true` | Returned on HTTP `503` with `Retry-After` when an `in-actor-agent` turn is detached and suspended mid-LLM wait. |
| `X-CPO-Replay-Hit` | xplane | `true` \| `false` | Indicates whether an `X-Agent-Call-Id` response was served from the replay store (`true`) or live upstream (`false`). |
| `X-KV-Offload-Recommended` | Router / Router Plugin | `true` \| `false` | Triggers response-path `O4` KV offload when tools run inside the actor without `/v1/tools/execute`. |

All RFC 7230 hop-by-hop response headers (`Connection`, `Keep-Alive`, `Proxy-Authenticate`, `Proxy-Authorization`, `Te`, `Trailer`, `Transfer-Encoding`, `Upgrade`, and headers listed in `Connection`) plus `Content-Length` are stripped before relaying upstream responses.

## 5. Optimization Policy Engine (`O1`-`O6`)

| ID | Flag | Trigger | Cross-Plane Action | Safeguards |
| --- | --- | --- | --- | --- |
| **O1** | `--o1-actor-suspend` | On `--sync-infer-url`: `--router-plugin-url` prediction or `--unconditional-suspend=true`. On bridged `--infer-url`: `202` with `X-LLM-Wait-Estimate-Ms` (`>= 500ms`, or any estimate when `--unconditional-suspend=true`; `202` without that header does not suspend). Or `finish_reason=stop` after `--stop-grace` | `SuspendActor` (`POST /v1/actors/{id}/suspend` or ATE suspend) | Skipped for `in-actor-agent` unless `--in-actor-replay=true` with `X-Agent-Call-Id`. Skipped if `inFlightTools > 0`. Single-flight `suspendDone`, re-verifying actor binding on completion. |
| **O2** | `--o2-frame1-prewarm` | Authenticated `POST /v1/callbacks/frame1` or direct-sync SSE Frame-1 via `StreamingInferencePlane.InvokeSyncStream` | `POST /v1/actors/{id}/prewarm` (or ATE resume) | Resolves actor solely from server-side session binding; linearized behind `suspendDone`. Direct-sync SSE fires `onFrame1` when `prewarm_mode=frame1` on detached replay or background-suspended `tool-executor` calls. |
| **O3** | `--o3-stateless-routing` | Frame-1 `stateful: false` (tool plane routes stateless tools to pod pool) | Skip actor pre-warm in `xplane` | Increments `stateless_prewarms_skipped`; avoids waking stateful sandbox for stateless tools. |
| **O4** | `--o4-kv-offload` | `202` or LLM completion headers with `X-Tool-Wait-Estimate-Ms >= 1500ms` (`X-KV-Offload-Recommended: true` / `--router-plugin-url` prediction), or observed `tool_calls`/`function_call` in predictor-free mode (`--unconditional-suspend=true`, `--suspend-threshold-ms=0`, or `--kv-offload-threshold-ms=0`) | Hint path: `OffloadKV` (`DRAM` or `G3` if `>= 30s`), lead-time `PrefetchKV` (`0.85 * est - 150ms`), heavy-tail watchdog to `G3`, plus immediate prefetch on early tool completion or next LLM turn. Predictor-free observed `tool_calls`: `DRAM` offload only (`SchedulePrefetch: false`, no prefetch timer) | Route completion tombstone prevents arming timers when a fast callback beats `202`. Response-path `O4` requires `inFlightLLM == 0` and matching `epoch` (updated atomically on Frame-1). |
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
- **Generation-Guarded Circuit Breakers**: `inferBreaker`, `suspendBreaker`, and `resumeBreaker` count only `5xx` (or gRPC error) and transport/timeout failures (ignoring `4xx` and caller `context.Canceled`). `tool_breaker` mirrors `suspendBreaker` in `/healthz`, `/readyz`, and `/v1alpha/metrics` for compatibility. `ErrResourceExhausted` is exempted on `resumeBreaker` by `ateapi-grpc` (which also exempts gRPC `NotFound`) and `kubectl-ate`, while HTTP `429` is exempted on both `suspendBreaker` and `resumeBreaker` via `controlHTTPHelper`. A monotonic `generation` counter discards stale completions from prior generations.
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

Valid `action` values: `kv.retain`, `kv.move`, `kv.prefetch`, `kv.release`. With `--kv-backend=kv-api`, `xplane` targets `--infer-url` when set and falls back to `--sync-infer-url`. With `--kv-backend=session-control`, `xplane` calls `llm-d-router` `SessionControlAPI` (`/v1alpha/sessions/{id}/{archive,prefetch}` with `x-atespace`), preferring `--session-control-url`, then `--sync-infer-url`, then `--infer-url`.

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

Valid data-plane `state` values: `open`, `idle`, `archive` (`delete` is restricted to admin `DELETE /v1alpha/sessions/{id}`). Inference-side state updates and admin deletes forward to `--infer-url` when configured, including paired setups. Direct-only setups perform no HTTP inference state fanout. On the tool plane, `--actor-backend=tool-executor` forwards `/v1/sessions/{id}/state` for state updates and admin deletes. Lifecycle-only backends (`kubectl-ate`, `ateapi-http`, `ateapi-grpc`) resume the bound actor on `open` and perform no upstream delete fanout.

### `AutoscalerSignals` (`GET /v1alpha/signals` on `--admin-addr`)

Collects inference and tool signals in parallel and merges them with rolling 1-minute in-band `202` peak depths. On the inference side, `xplane` queries `<infer-url>/v1/signals` when `--infer-url` is configured (gateway-only or paired), and reports local in-flight count with `recommended_gpu_replicas: 1` when direct-only. On the tool side, `xplane` queries `<tool-url>/v1/signals` for `--actor-backend=tool-executor`, and reports `recommended_actor_workers: 1` for lifecycle-only backends (`kubectl-ate`, `ateapi-http`, `ateapi-grpc`). If an upstream `/v1/signals` endpoint is unreachable, `xplane` sets `infer_degraded` or `tool_degraded` to `true` and reports `0` for that plane's recommended replicas so autoscalers do not misinterpret an outage as a scale-down directive:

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
