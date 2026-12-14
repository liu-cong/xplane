# xplane Operator and Developer User Guide

This guide covers deploying, configuring, observing, and tuning **xplane** across all three operating modes.

## 1. Deployment Modes

### Mode A: Sync OpenAI Harness (Sync-to-Async Bridge)

Use Mode A when running OpenAI-compatible synchronous harnesses against an async inference gateway.

1. Start `xplane` with `--self-url` pointing to an address reachable by the inference gateway (for `/internal/sync-complete/{req_id}` and `/v1/callbacks/frame1`).
2. Point the client OpenAI base URL to `http://<xplane-data-host>:8080/v1`.
3. Send a unique `X-Agent-Session-Id` per conversation (or `session_id` in payload/metadata) so sessions do not collide.
4. Note on streaming: when a client sends `stream: true`, `xplane` buffers until async completion arrives and then emits OpenAI SSE frames (`X-XPlane-Bridge-Mode: sync-to-async-buffered-sse`).
5. See [examples/sync-opencode](../examples/sync-opencode/README.md) and [examples/sync-codex](../examples/sync-codex/README.md).

### Mode B: Async-Native Runtime

Use Mode B when your agent runtime natively handles asynchronous callbacks and `202 Accepted` responses.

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
5. Apply [examples/gke-llmd-async/xplane-deployment.yaml](../examples/gke-llmd-async/xplane-deployment.yaml).

## 2. CLI Flag Reference

| Flag | Default | Description |
| --- | --- | --- |
| `--addr` | `:8080` | Data-plane HTTP listen address. |
| `--admin-addr` | `:9090` | Isolated admin-plane HTTP listen address (`/healthz`, `/readyz`, `/v1alpha/*`). Set empty to disable. |
| `--infer-url` | `http://127.0.0.1:8081` | Upstream async inference gateway base URL. |
| `--tool-url` | `http://127.0.0.1:8082` | Upstream async tool executor base URL. |
| `--self-url` | `http://127.0.0.1:8080` | Externally reachable URL of `xplane` data plane used for callback interception. |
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
| `--sync-timeout` | `5m` | Maximum wait duration for bridged synchronous requests before returning `504`. |
| `--drain-delay` | `0s` | Delay after flipping `/readyz` to `503` on shutdown to allow load-balancer propagation. |
| `--shutdown-grace` | `25s` | Maximum wait for in-flight sync waiters to complete while callbacks stay open during shutdown. |
| `--suspend-threshold-ms` | `500` | Minimum `X-LLM-Wait-Estimate-Ms` on `202` to trigger O1 actor suspend. |
| `--kv-offload-threshold-ms` | `1500` | Minimum `X-Tool-Wait-Estimate-Ms` on `202` to trigger O4 KV offload. |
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

# Inspect JSON metrics, circuit breaker states, and bounded ring-buffer hop latency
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
