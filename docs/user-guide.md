# xplane Operator and Developer User Guide

This guide covers deploying, configuring, observing, and tuning **xplane** across Topology 2 (Modes A-C), Topology 1 (Mode D), and paired endpoint deployments.

## 1. Deployment Modes

> **Upgrading from mode-based deployments:** Remove any legacy inference mode flag and declare upstream endpoints with `--sync-infer-url`, `--infer-url`, or both. Read the `sync_inference` and `async_inference` booleans on `GET /v1alpha/config` instead of a mode field.

### Mode A: Sync OpenAI Harness (Sync-to-Async Bridge)

Use Mode A when running OpenAI-compatible synchronous harnesses against an async inference gateway (`--infer-url` only).

1. Start `xplane` with `--infer-url` pointing to your async gateway and `--self-url` reachable by the gateway (for `/internal/sync-complete/{req_id}` and `/v1/callbacks/frame1`).
2. Point the client OpenAI base URL to `http://<xplane-data-host>:8080/v1`.
3. Send a unique `X-Agent-Session-Id` per conversation (or `session_id` in payload/metadata) so sessions do not collide.
4. Note on streaming: when a client sends `stream: true`, `xplane` buffers until async completion arrives and then emits OpenAI SSE frames (`X-XPlane-Bridge-Mode: sync-to-async-buffered-sse`).
5. See [examples/sync-opencode](../examples/sync-opencode/README.md) and [examples/sync-codex](../examples/sync-codex/README.md).

### Mode B: Async-Native Runtime

Use Mode B when your agent runtime natively handles asynchronous callbacks and `202 Accepted` responses against an async gateway (`--infer-url`).

1. Allowlist your client callback receiver host via `--callback-allowlist`.
2. Submit inference turns to `POST http://<xplane-data-host>:8080/v1/inference/background`.
3. Submit tool executions to `POST http://<xplane-data-host>:8080/v1/tools/execute`.
4. Emit explicit lifecycle transitions (`open`, `idle`, `archive`) via `POST http://<xplane-data-host>:8080/v1/sessions/{id}/state`.
5. See [examples/async-native](../examples/async-native/README.md) for a runnable curl workflow.

### Mode C: GKE with Inference Gateway + `llm-d-async:v1.1.0`

Use Mode C on Kubernetes clusters running an HTTP Inference Gateway / Async Adapter in front of `ghcr.io/llm-d/llm-d-async:v1.1.0` and `llm-d-router`.

1. Deploy `xplane` as a single stateful replica (`replicas: 1`, `strategy: Recreate`) because waiters and callback routes live in process memory. For multi-replica HA, use per-pod `--self-url=http://$(POD_IP):8080` with session-affine routing or an external route store.
2. Configure `--callback-secret` if GCP Pub/Sub pushes completions to fixed `POST /v1/callbacks/pubsub-push`.
3. Restrict tenant atespaces with `--atespaces=default,agents` and callback hosts with `--callback-allowlist`.
4. Isolate `--admin-addr=:9090` with a `NetworkPolicy` allowing only monitoring and control namespaces.
5. Apply [examples/gke-llmd-async/xplane-deployment.yaml](../examples/gke-llmd-async/xplane-deployment.yaml) (or build from source with `make docker` to enable `--sync-infer-url` or Topology 1 flags).

### Mode D: Topology 1 In-Actor Always-On Harness (`--sync-infer-url` + Replay)

Use Mode D when the agent harness runs inside the sandbox actor itself (for example Hermes or OpenCode in Agent Substrate) and calls `vLLM` or `llm-d-router` synchronously without an external `tool_executor` or async queue gateway.

1. Start `xplane` with `--sync-infer-url=<vllm-or-router-url>`, `--kv-backend=session-control`, `--atespaces=<your-atespace>`, and `--in-actor-replay=true`. Omit `--infer-url` to run direct-only.
2. Select an actor backend: `--actor-backend=ateapi-grpc` (direct `substrate.ateapi.v1.Control` gRPC with reloadable CA/mTLS and projected SA tokens), `--actor-backend=ateapi-http` (HTTP bridge for distroless containers), or `--actor-backend=kubectl-ate` (with optional `--kubectl-path`) for local dev or images bundling `kubectl`.
3. Choose a prewarm strategy via `--prewarm-mode=frame1` (direct-sync SSE Frame-1 detection via `StreamingInferencePlane`), `--prewarm-mode=open-loop-timer` (`--prewarm-lead-ms=400`), or `--prewarm-mode=demand-wake`.
4. Point `--router-plugin-url` at `router-predictor-proxy` for trusted `PreRequest` (`E[T_llm_ms]`) and `ResponseComplete` (`E[T_tool_ms]` / `X-KV-Offload-Recommended`) predictions. Alternatively, set `--unconditional-suspend=true` to suspend actors during LLM calls and offload KV on observed `tool_calls` (or `function_call`) without a predictor. Direct synchronous requests ignore client `X-LLM-Wait-Estimate-Ms` headers.
5. Stamp every outbound actor LLM request with a deterministic `X-Agent-Call-Id: <session_id>:<turn>:<call>` and retry on TCP disconnect or `503` with `X-CPO-Suspended: true`. Replay cache entries are scoped by `(session_id, atespace, call_id, sha256(body))`, bounded by `--replay-max-entries` and `--replay-max-bytes`, and never negative-cache `429`, `5xx`, or client disconnects. With `stream: true` on `--sync-infer-url`, `xplane` tees upstream SSE verbatim into a bounded buffer (`X-XPlane-Bridge-Mode: direct-sync-sse`) for Frame-1 wake and exact SSE replay, and wraps non-SSE JSON as `direct-sync-buffered-sse`.
6. See [examples/in-actor-replay](../examples/in-actor-replay/README.md) for a Kubernetes manifest and runnable script.

### Paired Direct and Async Endpoints

Pass both `--sync-infer-url` and `--infer-url` when one logical inference plane exposes both endpoints:

- Sync requests (`/v1/chat/completions`, `/v1/responses`) forward directly to `--sync-infer-url` without requiring `--self-url`.
- Background requests (`/v1/inference/background`) submit to `--infer-url` and return `202 Accepted` with callback delivery.
- `xplane` never probes endpoints or retries a request on the alternate endpoint.
- Inference session-state fanout, `/v1alpha/signals`, and `--kv-backend=kv-api` use `--infer-url`. `--kv-backend=session-control` uses `--session-control-url`, then `--sync-infer-url`, then `--infer-url`.

## 2. CLI Flag Reference

| Flag | Default | Description |
| --- | --- | --- |
| `--addr` | `:8080` | Data-plane HTTP listen address. |
| `--admin-addr` | `:9090` | Isolated admin-plane HTTP listen address (`/healthz`, `/readyz`, `/v1alpha/*`). Set empty to disable. |
| `--infer-url` | `http://127.0.0.1:8081` (only when neither inference URL is set) | Upstream async inference gateway base URL for `/v1/inference/background` and sync-to-async bridging. Omitting it with `--sync-infer-url` runs direct-only. Explicit empty or whitespace values fail startup. |
| `--sync-infer-url` | `""` | Direct OpenAI-compatible inference base URL (`vLLM` or `llm-d-router`) for `/v1/chat/completions` and `/v1/responses`. Explicit empty or whitespace values fail startup. |
| `--actor-backend` | `tool-executor` | Plane A actor backend: `tool-executor` (Topology 2), `kubectl-ate`, `ateapi-http`, or `ateapi-grpc` (Topology 1). |
| `--kv-backend` | `kv-api` | Plane B KV backend: `kv-api` (`/v1/kv/*`, targets `--infer-url`, else `--sync-infer-url`) or `session-control` (`llm-d-router` `/v1alpha/sessions/{id}/{archive,prefetch}`). |
| `--tool-url` | `http://127.0.0.1:8082` | Upstream async tool executor (`tool-executor`) or `ateapi` HTTP bridge base URL (not required for `kubectl-ate` or `ateapi-grpc`). |
| `--router-plugin-url` | `""` | Optional `router-predictor-proxy` base URL for direct synchronous (`--sync-infer-url`) `PreRequest` (`/v1/predict/llm`) and `ResponseComplete` (`/v1/predict/tool`) advisory calls. |
| `--session-control-url` | `""` | `llm-d-router` `SessionControlAPI` base URL for `--kv-backend=session-control`. Defaults to `--sync-infer-url`, then `--infer-url`. |
| `--atespace` | `default` | Default Agent Substrate atespace for `kubectl-ate`, `ateapi-http`, `ateapi-grpc`, and `session-control` backends. |
| `--ate-endpoint` | `""` | ATE API endpoint (or `ATE_API_ENDPOINT`). Required for `ateapi-grpc` (must be `host:port` or a gRPC target, not an HTTP URL); optional for `kubectl-ate` and `ateapi-http`. |
| `--ate-token-file` | `""` | Optional ATE token file (`kubectl-ate` and `ateapi-grpc` default to `ATE_TOKEN_FILE` or `/var/run/ate/token` if mounted; `ateapi-http` defaults to `ATE_TOKEN_FILE`). |
| `--ate-ca-file` | `""` | Optional ATE API TLS CA bundle path for `ateapi-grpc` (defaults to `ATE_CA_FILE` or `/var/run/ate/ca.crt` if mounted; reloaded per TLS handshake). |
| `--ate-client-cert-file` | `""` | Optional client certificate PEM path for mTLS with `ateapi-grpc` (defaults to `ATE_CLIENT_CERT_FILE`). |
| `--ate-client-key-file` | `""` | Optional client private key PEM path for mTLS with `ateapi-grpc` (defaults to `ATE_CLIENT_KEY_FILE`). |
| `--ate-server-name` | `""` | Optional TLS SNI / server name override for `ateapi-grpc` (defaults to `ATE_SERVER_NAME` or endpoint host). |
| `--wake-url-template` | `""` | Optional HTTP GET wake URL template for `ResumeActor` (supports `%s` for actor or `%s/.../%s` for atespace + actor). |
| `--kubectl-path` | `kubectl` | Path to the `kubectl` binary when using `--actor-backend=kubectl-ate` (local dev or custom images). |
| `--in-actor-replay` | `false` | Enable mid-LLM actor suspension and `X-Agent-Call-Id` replay for `in-actor-agent` actors on sync endpoints (`--sync-infer-url` or bridged `--infer-url`). |
| `--unconditional-suspend` | `false` | Predictor-free mode: suspend actors on `--sync-infer-url` LLM calls (or bridged `--infer-url` `202` responses that include `X-LLM-Wait-Estimate-Ms`) and offload KV to `DRAM` (without a prefetch timer) on observed `tool_calls` / `function_call`. |
| `--prewarm-mode` | `frame1` | Actor prewarm strategy after O1 suspend: `frame1` (Topology 2 callback or direct-sync SSE Frame-1), `open-loop-timer`, or `demand-wake`. |
| `--prewarm-lead-ms` | `400` | Lead time in ms before `E[T_llm_ms]` for `open-loop-timer` actor prewarm. |
| `--replay-max-entries` | `4096` | Maximum cached/in-flight `X-Agent-Call-Id` entries in the replay store. |
| `--replay-max-bytes` | `67108864` | Maximum total cached payload bytes (64 MiB default) retained in the replay store. |
| `--replay-ttl` | `10m` | TTL before settled entries are evicted from the replay store. |
| `--self-url` | `http://127.0.0.1:8080` | Externally reachable URL of `xplane` data plane for async gateway and tool callbacks. Required for sync-to-async bridging when `--sync-infer-url` is unset. |
| `--atespaces` | `""` | Comma-separated DNS-1123 allowlisted atespaces (empty disables allowlist). |
| `--actor-domain` | `""` | Optional Host subdomain suffix for `<actor>.<atespace>.<actor-domain>` fallback (empty disables Host fallback). |
| `--callback-allowlist` | `""` | Comma-separated allowlisted callback `host`, `host:port`, or `*.domain` entries. Allowlisted DNS hostnames may resolve to RFC1918/ULA cluster IPs while loopback and link-local remain blocked unless explicitly permitted via `--callback-allow-cidr` or exact `IP:port`. |
| `--callback-allow-cidr` | `""` | Comma-separated IP CIDRs permitted at dial time for callback delivery (for example `10.0.0.0/8,172.16.0.0/12,192.168.0.0/16` for cluster Pod/Service ranges). Always pair with `--callback-allowlist` (and exclude `xplane`'s own pod IP/port) so callers cannot target `xplane` itself. |
| `--callback-secret` | `""` | Shared secret authenticating fixed `POST /v1/callbacks/pubsub-push` requests (empty disables endpoint). Behind HTTPS ingress with GCP Pub/Sub OIDC push subscriptions, pass `?token=<secret>` in the push URL. |
| `--max-body-bytes` | `4194304` | Maximum HTTP request and upstream response body size in bytes (4 MiB default; increase for large multimodal payloads). |
| `--max-sessions` | `10000` | Maximum tracked in-memory sessions. Live data-plane traffic fails open untracked (`sessions_untracked_cap`) when full; admin `/bind` returns `429`. |
| `--idle-timeout` | `10m` | Inactivity window before background idle sweep suspends actors and offloads KV cache to `G3`. |
| `--idle-retention` | `1h` | Retention window before non-admin-bound inactive sessions are garbage-collected. Admin-bound sessions persist until explicit admin `DELETE /v1alpha/sessions/{id}`. |
| `--stop-grace` | `2s` | Dwell window after `finish_reason=stop` before suspending `tool-executor` actors. |
| `--callback-ttl` | `1h` | TTL before evicting undelivered callback routes and releasing orphaned refcounts. |
| `--reconcile-interval` | `5s` | Background sweep interval for idle sessions, callback TTL eviction, and session GC. |
| `--control-timeout` | `2s` | Timeout for advisory cross-plane control RPCs (`suspend`, `prewarm`, `KVHint`). |
| `--sync-timeout` | `5m` | Maximum wait duration for bridged synchronous and detached replay requests before returning `504` (direct sync uses `max(30s, --sync-timeout + 10s)`). |
| `--drain-delay` | `0s` | Delay after flipping `/readyz` to `503` on shutdown to allow load-balancer propagation. |
| `--shutdown-grace` | `25s` | Maximum wait for in-flight sync waiters to complete while callbacks stay open during shutdown. |
| `--suspend-threshold-ms` | `500` | Minimum predicted LLM wait in ms (`202` header or `--router-plugin-url`) to trigger O1 actor suspend. |
| `--kv-offload-threshold-ms` | `1500` | Minimum predicted tool wait in ms (`202` header, response header, or `--router-plugin-url`) to trigger O4 KV offload. |
| `--o1-actor-suspend` | `true` | Toggle O1 actor suspend on long LLM wait and stop-grace. |
| `--o2-frame1-prewarm` | `true` | Toggle O2 Frame-1 actor pre-warming. |
| `--o3-stateless-routing` | `true` | Toggle O3 skipping actor pre-warm when Frame-1 indicates `stateful: false`. |
| `--o4-kv-offload` | `true` | Toggle O4 KV offload, proactive prefetch, and heavy-tail watchdog. |
| `--o5-session-idle` | `true` | Toggle O5 idle session sleep. |
| `--o6-session-kv-prewarm` | `true` | Toggle O6 KV prefetch on session reopen. |

## 3. Admin API and Observability

Query all administrative endpoints against `--admin-addr` (`:9090`):

```bash
# Liveness and readiness probes (/readyz returns 503 immediately on SIGTERM drain)
curl -s http://127.0.0.1:9090/healthz
curl -s http://127.0.0.1:9090/readyz

# Bind a session authoritatively (immutable from data plane)
curl -s -X POST http://127.0.0.1:9090/v1alpha/sessions/sess-1/bind \
  -H "Content-Type: application/json" \
  -d '{"actor_id":"team-a/codex-host","actor_role":"in-actor-agent"}'

# Inspect live session state, refcounts, KV tier, and actor state
curl -s http://127.0.0.1:9090/v1alpha/sessions/sess-1 | jq .

# Inspect capabilities (sync_inference, async_inference, no URLs) or live-update flags and thresholds (also supports unconditional_suspend)
curl -s http://127.0.0.1:9090/v1alpha/config | jq .
curl -s -X POST http://127.0.0.1:9090/v1alpha/config \
  -H "Content-Type: application/json" \
  -d '{"in_actor_replay":true,"unconditional_suspend":false,"prewarm_mode":"open-loop-timer","prewarm_lead_ms":350,"suspend_threshold_ms":500}' | jq .

# Stream live cross-plane decision events over SSE (with ring-buffer history replay)
curl -N http://127.0.0.1:9090/v1alpha/events

# Inspect JSON metrics, circuit breaker states, replay hits, and bounded ring-buffer hop latency
curl -s http://127.0.0.1:9090/v1alpha/metrics | jq .

# Inspect merged queue depths for KEDA / HPA autoscaling
curl -s http://127.0.0.1:9090/v1alpha/signals | jq .

# Delete a session, drain in-flight barriers, and remove it from memory
curl -s -X DELETE http://127.0.0.1:9090/v1alpha/sessions/sess-1
```

## 4. Tuning `O1`-`O6` Thresholds and Graceful Shutdown

1. **`--suspend-threshold-ms` (O1)**: Set above `2x * (suspend_latency_ms + resume_latency_ms)`. For Agent Substrate checkpoints (~`64ms` suspend + `93ms` restore), `500ms` delivers net compute savings safely.
2. **`--stop-grace` (O1 dwell)**: Keep at `2s`-`5s` for interactive coding harnesses where follow-up turns arrive rapidly; lower to `500ms` for batch loops.
3. **`--kv-offload-threshold-ms` (O4)**: Set above the round-trip HBM -> DRAM -> HBM transfer time of a typical prompt prefix (`1500ms` separates fast shell commands from heavy builds/tests).
4. **`--callback-ttl`**: Keep at or above your maximum tool execution duration (default `1h`) so long build/test tools never expire before delivering results.
5. **Graceful shutdown on Kubernetes**: Set `--drain-delay=2s`, `--shutdown-grace=25s`, and `terminationGracePeriodSeconds: 40` so `/readyz` flips to `503`, kube-proxy stops sending new requests, and in-flight sync callbacks finish before the container exits.
