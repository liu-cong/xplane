# Topology 1: In-Actor Always-On Harness with `X-Agent-Call-Id` Replay

This example configures **xplane** in Topology 1 mode where the agent harness (such as Hermes or OpenCode) runs inside the sandbox actor itself and calls `vLLM` / `llm-d-router` directly without an external `tool_executor` or async queue gateway.

## What Topology 1 Enables

- **Direct synchronous inference (`--sync-infer-url`)**: Forwards `POST /v1/chat/completions` and `POST /v1/responses` directly to `llm-d-router` or `vLLM`, with optional `--router-plugin-url` `PreRequest` (`/v1/predict/llm`) and `ResponseComplete` (`/v1/predict/tool`) advisory hooks.
- **Mid-LLM actor suspend + idempotent replay (`--in-actor-replay=true`)**: When an `in-actor-agent` request carries `X-Agent-Call-Id` and `E[T_llm_ms] >= --suspend-threshold-ms`, `xplane` detaches the upstream LLM call, invokes `SuspendActor` (`--actor-backend=kubectl-ate` or `ateapi-http`), and returns HTTP `503` with `X-CPO-Suspended: true` and `Retry-After`. On actor wake, retrying with the same `X-Agent-Call-Id` returns the cached `200 OK` response (`X-CPO-Replay-Hit: true`) with zero duplicate inference. Requests without `X-Agent-Call-Id` are never suspended.
- **Prewarm strategies (`--prewarm-mode`)**:
  - `open-loop-timer`: wakes the actor at `max(0, E[T_llm_ms] - --prewarm-lead-ms)` (default `400ms`), or earlier if upstream finishes first.
  - `demand-wake`: wakes the actor immediately when detached upstream inference finishes (`demand_wake_on_complete`).
- **Response-triggered Plane B (`--kv-backend=session-control`)**: When a completed LLM response carries `X-Tool-Wait-Estimate-Ms` or `X-KV-Offload-Recommended: true`, `xplane` calls `llm-d-router` `SessionControlAPI` (`/v1alpha/sessions/{id}/archive` and `/prefetch`) with lead-time prefetch and heavy-tail clean-evict.
- **Live Admin Config & SSE Feed (`--admin-addr=:9090`)**: Toggle `O1`-`O6`, `in_actor_replay`, `prewarm_mode`, and thresholds live via `POST /v1alpha/config` and stream decisions on `GET /v1alpha/events`.

## Quick Run (Local)

```bash
# Start xplane in Topology 1 mode (edit env vars to match your local endpoints)
INFER_URL=http://127.0.0.1:8000 \
ROUTER_PLUGIN_URL=http://127.0.0.1:8086 \
PREWARM_MODE=open-loop-timer \
./examples/in-actor-replay/run.sh
```

## Quick Test (`curl`)

```bash
# 1. Watch live cross-plane decision events on the admin plane
curl -N http://127.0.0.1:9090/v1alpha/events

# 2. Send an in-actor request with deterministic X-Agent-Call-Id
curl -i -X POST http://127.0.0.1:8080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-Agent-Session-Id: sess-demo" \
  -H "X-Actor-Name: agent-demo" \
  -H "X-Actor-Role: in-actor-agent" \
  -H "X-Agent-Call-Id: sess-demo:1:1" \
  -d '{"model":"qwen3-32b","messages":[{"role":"user","content":"run pytest"}]}'

# 3. Retry with the exact same X-Agent-Call-Id after wake -> 200 OK + X-CPO-Replay-Hit: true
curl -i -X POST http://127.0.0.1:8080/v1/chat/completions \
  -H "Content-Type: application/json" \
  -H "X-Agent-Session-Id: sess-demo" \
  -H "X-Actor-Name: agent-demo" \
  -H "X-Actor-Role: in-actor-agent" \
  -H "X-Agent-Call-Id: sess-demo:1:1" \
  -d '{"model":"qwen3-32b","messages":[{"role":"user","content":"run pytest"}]}'

# 4. Toggle prewarm mode live on the admin plane
curl -s -X POST http://127.0.0.1:9090/v1alpha/config \
  -H "Content-Type: application/json" \
  -d '{"prewarm_mode":"demand-wake"}' | jq .
```

## Kubernetes Deployment

Build and load an image from this repository, update `image:` in [xplane-topo1.yaml](xplane-topo1.yaml) if pushing to a registry, and apply it in your Agent Substrate / `llm-d` namespace. The deployment uses `--actor-backend=ateapi-http` (which runs natively inside the distroless `xplane` image with zero `kubectl` binary dependency) and enforces `--atespaces=agent-hermes-interactive`. Use `--actor-backend=kubectl-ate` (with optional `--kubectl-path`) for local development or custom images that bundle `kubectl` and the `kubectl-ate` plugin.

```bash
make docker IMAGE=xplane:local
kubectl apply -f examples/in-actor-replay/xplane-topo1.yaml
```
