# Scope, Non-Goals, and Architectural Principles

This document defines the boundaries and invariants of **xplane**. Every protocol field, policy rule, and failure mode traces directly back to these 8 principles.

## Scope

`xplane` sits between agent clients (synchronous OpenAI or async-native background clients) and two specialized execution planes:

1. **Inference Plane**: Composes one or both upstream endpoint contracts (see [README.md](../README.md#inference-apis) for the routing matrix):
   - **Direct synchronous endpoint (`--sync-infer-url`)**: Fronts OpenAI-compatible servers such as `vLLM` or `llm-d-router` for synchronous clients, buffering full responses up to `--max-body-bytes`. With only `--sync-infer-url` configured, `POST /v1/inference/background` returns `501 Not Implemented`.
   - **Asynchronous gateway (`--infer-url`)**: Fronts `llm-d-async` workers and `llm-d-router` for native background clients (`POST /v1/inference/background`) and bridges async results to synchronous clients when `--sync-infer-url` is unset.
2. **Tool Execution Plane**: Sandbox and tool execution controllers such as async `tool_executor` and Agent Substrate (`go.ate.dev/substrate`).

`xplane` uses backend signals (Principle 1) to track bounded session state and issue advisory actor and KV hints, reducing idle compute and GPU HBM waste.

## Explicit Non-Goals

- **Not a token-by-token streaming proxy**: For synchronous clients, both inference endpoints buffer the full response before writing it, even for `stream: true`. SSE changes the framing, not when the first token arrives.
- **Not a distributed consensus store**: Waiters, callback routes, and session state live in process memory (`replicas: 1` by default). Horizontal scaling requires either a shared route store or per-pod `--self-url` with session-affine routing.
- **Not an authz source of truth**: `xplane` enforces zero-trust boundary parsing, callback token authentication, anti-SSRF rules, and atespace allowlists, while forwarding caller `Authorization` headers to upstream planes.

## The 8 Core Architectural Principles

```mermaid
flowchart TD
    classDef p fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20
    classDef s fill:#e3f2fd,stroke:#1565c0,color:#0d47a1

    P1["1. Use Signals from Each Backend"]:::p
    P2["2. Advisory & Fail-Open Always"]:::p
    P3["3. Clear Plane Ownership Boundaries"]:::p
    P4["4. Separate Forwarding, Submission & Result Delivery"]:::s
    P5["5. Hysteresis, Refcounting & Anti-Flapping"]:::s
    P6["6. Runtime Abstraction via tool_executor"]:::s
    P7["7. Zero-Trust Identity, Auth & Anti-SSRF"]:::p
    P8["8. Bounded Memory & Observable by Default"]:::p

    P1 --> P3
    P2 --> P5
    P4 --> P1
    P6 --> P3
    P7 --> P8
```

### 1. Use Signals from Each Backend

`xplane` reads wait and queue signals from each backend instead of requiring a separate telemetry broker. Async backends (`--infer-url` gateways and `tool-executor`) return HTTP `202 Accepted` with wait and depth headers (`X-LLM-Wait-Estimate-Ms`, `X-LLM-Queue-Depth`, `X-Tool-Wait-Estimate-Ms`, `X-Tool-Queue-Depth`). When `--self-url` is set, `xplane` intercepts async gateway completion callbacks and optional inference Frame-1 events. From `tool-executor`, `xplane` intercepts only tool completion callbacks. On direct synchronous inference (`--sync-infer-url`), `202` responses and callbacks do not apply. Instead, `xplane` reads optional `--router-plugin-url` predictions or upstream response headers.

### 2. Advisory and Fail-Open Always

Every cross-plane optimization (`O1`-`O6`) is strictly advisory. If a control-plane RPC fails with `5xx` or a transport timeout, `xplane` records the failure in an independent generation-guarded circuit breaker while live data-plane traffic continues uninterrupted. Client `4xx` errors and caller cancellations never trip the shared breaker.

### 3. Clear Plane Ownership Boundaries

Each component owns one authoritative state domain:

- **Inference plane** owns GPU batching, KV residency tiers (`HBM`, `DRAM`, `G3`, `EVICTED`), and inference queueing.
- **Tool plane** owns sandbox containers, checkpoint/restore execution, stateless pod-pool routing, and tool queueing.
- **xplane** owns cross-plane session correlation, hysteresis timers, optimization policy (`O1`-`O6`), direct API forwarding, async submission, and result delivery.

### 4. Separate Forwarding, Submission, and Result Delivery

`xplane` separates work submission from result delivery without probing or cross-endpoint retries. When `--sync-infer-url` is set, `xplane` forwards synchronous requests directly to that endpoint, even when `--infer-url` is also set. When only `--infer-url` is set, background and synchronous callers share one background submission path (`POST /v1/inference/background`). For background clients, `xplane` returns `202 Accepted` and delivers completions by callback. For synchronous bridge callers, `xplane` waits and writes the buffered response, using SSE framing for `stream: true`. On bridged failures, `xplane` maps `DEADLINE_EXCEEDED` to `504` and transport errors to `502`. With `--in-actor-replay=true`, either sync path replays settled responses by `X-Agent-Call-Id`.

### 5. Hysteresis, Refcounting, and Anti-Flapping

`xplane` prevents suspend/resume thrashing with four mechanisms:

- **In-flight refcounts** (`inFlightLLM`, `inFlightTools`): Track active turns until completion or callback TTL expiry. Async calls without `--self-url` leave callbacks untracked and release on `202`. Idle sweeps never suspend an actor while any tracked turn is active.
- **Epoch generation guard**: Every new request or admin bind bumps a monotonic `epoch`, invalidating stale stop-grace timers and stale idle candidates.
- **Stop-grace dwell timer**: After `finish_reason=stop`, wait `--stop-grace` before suspending `tool-executor` actors.
- **Single-flight barriers** (`suspendDone`, `prewarmDone`): Linearize Frame-1 pre-warms, incoming tool calls, and admin deletes behind in-flight suspends.

### 6. Runtime Abstraction via `tool_executor`

`xplane` talks to the tool plane strictly over HTTP (`/v1/tools/execute`, `/v1/actors/{id}/suspend`, `/v1/actors/{id}/prewarm`, `/v1/sessions/{id}/state`, `/v1/signals`). Whether execution uses Agent Substrate gRPC, `codex-exec-server` behind a WebSocket bridge, Firecracker, or a stateless Kubernetes pod pool stays encapsulated behind `tool_executor`.

### 7. Zero-Trust Identity, Auth, and Anti-SSRF

All routing and callback boundaries are validated strictly at ingress:

- `Ate-Target-Actor` must be a single header containing DNS-1123 `<atespace>/<actor>[:<port>]`. Duplicate headers and comma-joined values fail fast with `400 Bad Request`.
- Optional `Host` subdomain fallback (`<actor>.<atespace>.<actor-domain>`) is disabled by default unless `--actor-domain` is explicitly set, skipped for admin-bound sessions, and rejects IPv4/IPv6 literals and `*.svc` hostnames.
- Optional `--atespaces` enforces an immutable atespace allowlist (`403 Forbidden` on disallowed tenants).
- All rewritten callback URLs use cryptographically random 128-bit route IDs and per-request tokens verified in constant time; fixed `POST /v1/callbacks/pubsub-push` requires `--callback-secret`.
- Client-provided `callback_url` values are validated against `--callback-allowlist` and dial-time IP checks (`--callback-allow-cidr`) that allow approved cluster-internal private ranges while blocking loopback and link-local/metadata ranges (preventing SSRF against `--admin-addr`), with redirects disabled.
- Admin routes (`/healthz`, `/readyz`, `/v1alpha/*`, including session binding and deletion) live exclusively on `--admin-addr`; unvalidated `/v1/actors/*` and `/v1/kv/*` passthrough routes do not exist on `--addr`, and admin bindings are immutable from the data plane.

### 8. Bounded Memory and Observable by Default

Every in-memory structure in `xplane` is explicitly bounded:

- Tracked sessions are capped by `--max-sessions` (default `10000`). Live data-plane traffic fails open untracked (`sessions_untracked_cap`) rather than rejecting user requests with `429`; inactive sessions are garbage-collected unconditionally by last activity regardless of state, suspend failures, or `--o5-session-idle`.
- Request and upstream response bodies are bounded via `--max-body-bytes` (default 4 MiB, `http.MaxBytesReader` returning `413 Request Entity Too Large`).
- Proxy hop latency (`avg`, `p50`, `p95`) uses a fixed-capacity circular ring buffer (`O(1)` insert, constant RAM).
- Pending callback routes are evicted automatically after `--callback-ttl` (default `1h`), releasing any orphaned refcounts.
- `/healthz`, `/readyz`, `/v1alpha/metrics` (JSON), and `/v1alpha/signals` expose full operational telemetry.
