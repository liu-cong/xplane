# xplane

**xplane** is a lightweight, zero-dependency Go Cross-Plane Orchestrator supporting both **Topology 2** (external harness bridging an async inference gateway and async `tool_executor`) and **Topology 1** (in-actor always-on harness fronting `vLLM` / `llm-d-router` directly with idempotent `X-Agent-Call-Id` replay, `kubectl ate` / `ateapi` actor control, and `SessionControlAPI` KV tiering) from one unified codebase.

Agentic workloads alternate between two expensive, mutually blocking resource planes: GPU HBM holding KV cache during tool runs, and sandbox actor compute sitting idle during long LLM queue and prefill waits. **xplane** coordinates both planes through three pluggable backend interfaces (`InferencePlane`, `ActorPlane`, `KVPlane`) sharing 100% of `pkg/protocol` and `pkg/policy`.

## Why xplane

- **Composable planes**: Combine inference, actor, KV, and policy flags independently. Two common examples:
  - **Topology 2 (default)**: `--infer-mode=async-gateway`, `--actor-backend=tool-executor`, `--kv-backend=kv-api`. Uses HTTP `202` wait headers and Frame-1 (`O2`) callbacks.
  - **Topology 1 (in-actor)**: `--infer-mode=direct-sync`, `--actor-backend=kubectl-ate` (or `ateapi-http`), `--kv-backend=session-control`, `--in-actor-replay=true`. Detaches long LLM waits to suspend actors, replays settled responses from a bounded cache, and reads `--router-plugin-url` or response-header hints.
- **Reclaims idle compute and GPU HBM without coupling planes**: Suspends actors during long LLM waits (`O1`), overlaps actor restore via Frame-1 (`O2`), `open-loop-timer`, or `demand-wake`, skips actor pre-warming when Frame-1 marks a tool stateless (`O3`), offloads KV cache during long tool executions (`O4`), sweeps idle sessions (`O5`), and prefetches KV cache on reopen (`O6`).
- **Live admin controls and real-time SSE decision feed**: Toggle `O1`-`O6`, `--in-actor-replay`, prewarm modes, and thresholds atomically at runtime via `GET`/`POST /v1alpha/config` and stream cross-plane decisions over `GET /v1alpha/events` (`text/event-stream`) with non-blocking slow-subscriber protection.
- **Advisory and fail-open by design**: Independent generation-guarded circuit breakers isolate control-plane `5xx` and transport failures so live data-plane traffic never stalls.
- **Zero-trust boundaries and bounded memory**: Separated data (`--addr`) and admin (`--admin-addr`) listeners, per-request cryptographic callback tokens, dial-time anti-SSRF callback policies, DNS-1123 atespace allowlists, capped sessions (`--max-sessions`), bounded replay cache (`--replay-max-entries`, `--replay-ttl`), idle session GC, and fixed-capacity ring-buffer metrics.
- **Stdlib-only Go binary**: Zero third-party dependencies, multi-arch distroless container build, and fast `-race` test suite.

## Inference APIs

`--infer-mode` selects the inference adapter, not the deployment topology. Sync clients call `POST /v1/chat/completions` or `POST /v1/responses`. Background clients call `POST /v1/inference/background`.

| Backend (`--infer-mode`) | Sync clients | Background clients |
| --- | --- | --- |
| `direct-sync` | Forward to the same endpoint on `--infer-url` | `501 Not Implemented` |
| `async-gateway` (default) | Wait for completion and reply inline (requires `--self-url`) | Return `202 Accepted`, then deliver the result by callback |

With `async-gateway`, `xplane` submits a background job for either client API. The client endpoint determines how `xplane` returns the result.

For sync clients, `xplane` buffers the full response on either backend, even with `stream: true`. Set `--in-actor-replay=true` to enable `X-Agent-Call-Id` replay on either sync endpoint.

## Architecture

The diagram below shows the default Topology 2 configuration (`--infer-mode=async-gateway`, `--actor-backend=tool-executor`, `--kv-backend=kv-api`).

```mermaid
flowchart LR
    classDef client fill:#e3f2fd,stroke:#1565c0,color:#0d47a1
    classDef xplane fill:#fff3e0,stroke:#e65100,color:#bf360c
    classDef infer fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20
    classDef tool fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c
    classDef admin fill:#eceff1,stroke:#455a64,color:#263238

    SyncClient["Sync OpenAI Client<br/>(OpenCode / Codex)"]:::client
    AsyncClient["Async-Native Runtime"]:::client

    subgraph XP["xplane Cross-Plane Orchestrator (single-replica stateful)"]
        Data["Data Plane (:8080)<br/>Sync-to-Async Bridge + Auth Callbacks"]:::xplane
        Policy["Policy Engine (O1-O6)<br/>Hysteresis + Refcounts + Circuit Breakers"]:::xplane
        Admin["Admin Plane (:9090)<br/>/healthz /readyz /v1alpha/*"]:::admin
    end

    Infer["Inference Gateway / Async Adapter<br/>(fronting llm-d-async + llm-d-router)"]:::infer
    Tool["Tool Execution Plane<br/>(tool_executor / Agent Substrate)"]:::tool

    SyncClient -->|"POST /v1/chat/completions<br/>POST /v1/responses"| Data
    AsyncClient -->|"POST /v1/inference/background<br/>POST /v1/tools/execute"| Data
    Data <--> Policy
    Policy <--> Admin

    Data -->|"202 + X-LLM-Wait-Estimate-Ms"| Infer
    Infer -.->|"Token-Auth Frame-1 + Pub/Sub Push"| Data
    Policy -.->|"Advisory KVHint Offload / Prefetch"| Infer

    Data -->|"202 + X-Tool-Wait-Estimate-Ms"| Tool
    Tool -.->|"Token-Auth Tool Callback"| Data
    Policy -.->|"Advisory Actor Suspend / Prewarm"| Tool
```

## Quickstart

Build, verify, and run `xplane` in 5 commands:

```bash
# 1. Clone the repository
git clone https://github.com/liu-cong/xplane.git && cd xplane

# 2. Verify formatting, static checks, and race-free tests
make check

# 3. Build the static binary
make build

# 4. Run xplane with separated data (:8080) and admin (:9090) listeners
./bin/xplane \
  --addr=:8080 \
  --admin-addr=:9090 \
  --infer-url=http://127.0.0.1:8081 \
  --tool-url=http://127.0.0.1:8082 \
  --self-url=http://127.0.0.1:8080 \
  --callback-allowlist=127.0.0.1:9999

# 5. Inspect live health, JSON metrics, and merged autoscaler signals
curl -s http://127.0.0.1:9090/v1alpha/metrics | jq .
```

## Documentation

- [Design Principles & Scope](docs/principles.md): Scope, non-goals, HA boundaries, and the 8 architectural invariants governing `xplane`.
- [Architecture & Wire Contracts](docs/architecture.md): Data/admin separation, faithful Sync-to-Async bridge + buffered SSE, `O1`-`O6` state machine, authenticated anti-SSRF callbacks, circuit breakers, `KVHint` and `SessionState` wire contracts.
- [Operator & Developer User Guide](docs/user-guide.md): Deployment modes, complete CLI flag reference, HTTP headers, observability endpoints, graceful shutdown, and tuning.

## Examples

- [Topology 1 In-Actor Replay](examples/in-actor-replay/README.md): Run `xplane` in `--infer-mode=direct-sync` with `--in-actor-replay=true`, `--actor-backend=kubectl-ate`, `--kv-backend=session-control`, and live admin config/SSE events.
- [Sync OpenCode](examples/sync-opencode/README.md): Point OpenCode at `xplane`'s `/v1/chat/completions` Sync-to-Async bridge.
- [Sync Codex](examples/sync-codex/README.md): Point Codex `0.175.0` at `xplane`'s `/v1/responses` bridge alongside a `codex-ws-proxy` exec sidecar.
- [Async-Native Client](examples/async-native/README.md): Exercise `/v1/inference/background`, `/v1/tools/execute`, `202` headers, and `idle` -> `open` lifecycle transitions.
- [GKE Inference Gateway + `llm-d-async:v1.1.0`](examples/gke-llmd-async/xplane-deployment.yaml): Single-replica Kubernetes deployment with `NetworkPolicy`, `--callback-allow-cidr`, and authenticated `POST /v1/callbacks/pubsub-push`.

## License

Apache License 2.0. See [LICENSE](LICENSE).
