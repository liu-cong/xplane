# xplane

**xplane** is a lightweight Go Cross-Plane Orchestrator supporting both **Topology 2** (external harness bridging an async inference gateway and async `tool_executor`) and **Topology 1** (in-actor always-on harness fronting `vLLM` / `llm-d-router` directly with idempotent `X-Agent-Call-Id` replay, `kubectl ate` / `ateapi` actor control, and `SessionControlAPI` KV tiering) from one unified codebase.

Agentic workloads alternate between two expensive, mutually blocking resource planes: GPU HBM holding KV cache during tool runs, and sandbox actor compute sitting idle during long LLM queue and prefill waits. **xplane** coordinates both planes through pluggable inference (`SyncInferencePlane` with optional `StreamingInferencePlane` for SSE Frame-1, `AsyncInferencePlane`), actor (`ActorPlane`), and KV (`KVPlane`) interfaces sharing 100% of `pkg/protocol` and `pkg/policy`.

## Why xplane

- **Composable planes**: Combine inference endpoints (`--infer-url`, `--sync-infer-url`, or both), actor, KV, and policy flags independently. Two common examples:
  - **Topology 2 (default)**: `--infer-url`, `--actor-backend=tool-executor`, `--kv-backend=kv-api`. Uses HTTP `202` wait headers and Frame-1 (`O2`) callbacks.
  - **Topology 1 (in-actor)**: `--sync-infer-url`, `--actor-backend=kubectl-ate` (or `ateapi-http`, `ateapi-grpc`), `--kv-backend=session-control`, `--in-actor-replay=true`. Detaches long LLM waits to suspend actors, replays settled responses from a bounded cache, and reads `--router-plugin-url`, response-header hints, or `--unconditional-suspend=true`.
- **Reclaims idle compute and GPU HBM without coupling planes**: Suspends actors during long LLM waits (`O1`), overlaps actor restore via Frame-1 (`O2`), `open-loop-timer`, or `demand-wake`, skips actor pre-warming when Frame-1 marks a tool stateless (`O3`), offloads KV cache during long tool executions (`O4`), sweeps idle sessions (`O5`), and prefetches KV cache on reopen (`O6`).
- **Live admin controls and real-time SSE decision feed**: Toggle `O1`-`O6`, `--in-actor-replay`, prewarm modes, and thresholds atomically at runtime via `GET`/`POST /v1alpha/config` and stream cross-plane decisions over `GET /v1alpha/events` (`text/event-stream`) with non-blocking slow-subscriber protection.
- **Advisory and fail-open by design**: Independent generation-guarded circuit breakers isolate control-plane `5xx` and transport failures so live data-plane traffic never stalls.
- **Zero-trust boundaries and bounded memory**: Separated data (`--addr`) and admin (`--admin-addr`) listeners, per-request cryptographic callback tokens, dial-time anti-SSRF callback policies, DNS-1123 atespace allowlists, capped sessions (`--max-sessions`), bounded replay cache (`--replay-max-entries`, `--replay-ttl`), idle session GC, and fixed-capacity ring-buffer metrics.
- **Minimal-dependency Go binary**: Only two direct dependencies (`google.golang.org/grpc` and `google.golang.org/protobuf` for `ateapi-grpc`), multi-arch distroless container build, and fast `-race` test suite.

## Inference APIs

Declare inference capabilities by endpoint: `--sync-infer-url` for a direct OpenAI-compatible server, `--infer-url` for an async background gateway, or both. When neither flag is set, `--infer-url` defaults to `http://127.0.0.1:8081`. Sync clients call `POST /v1/chat/completions` or `POST /v1/responses`. Background clients call `POST /v1/inference/background`.

| Configured endpoints | Sync clients | Background clients |
| --- | --- | --- |
| `--sync-infer-url` only | Forward directly to `--sync-infer-url` | `501 Not Implemented` |
| `--infer-url` only (default) | Bridge via background job and reply inline (requires `--self-url`) | Return `202 Accepted`, then deliver by callback |
| Both `--sync-infer-url` and `--infer-url` | Forward directly to `--sync-infer-url` (`--self-url` not needed) | Submit to `--infer-url` (`202 Accepted` + callback) |

Two backend operations support three request paths.

```mermaid
flowchart LR
  S["Sync client"] -->|"Direct endpoint set"| D["InvokeSync"]
  D --> R["Buffered HTTP response"]
  S -->|"Gateway only"| A["SubmitAsync"]
  A -->|"Sync client"| W["Wait for completion"]
  W --> R
  B["Background client"] -->|"Gateway set"| A
  A -->|"Background client"| C["202 Accepted, then callback"]
  B -->|"Direct only"| N["501 Not Implemented"]
  classDef op fill:#e8f0fe,stroke:#4285f4,color:#174ea6
  classDef success fill:#e6f4ea,stroke:#34a853,color:#0d652d
  classDef unavailable fill:#fce8e6,stroke:#ea4335,color:#a50e0e
  class D,A op
  class R,C success
  class N unavailable
```

`xplane` never probes endpoints or retries a request on the alternate endpoint. With `--infer-url` only, both client APIs share one background submission path and differ only in result delivery.

For sync clients, `xplane` still buffers the full response before writing it. On `--sync-infer-url`, `stream: true` preserves upstream SSE verbatim (`direct-sync-sse`) and scans frames incrementally for Frame-1 tool calls via `StreamingInferencePlane`; non-SSE JSON replies wrap as `direct-sync-buffered-sse`. On bridged `--infer-url`, `stream: true` rewrites upstream to non-streaming and returns `sync-to-async-buffered-sse`. Set `--in-actor-replay=true` to enable `X-Agent-Call-Id` replay on either sync path. See [Architecture & Wire Contracts](docs/architecture.md#composable-inference-routing-and-paired-defaults) for paired control-plane defaults.

## Architecture

The diagram below shows the default Topology 2 configuration.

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

- [Topology 1 In-Actor Replay](examples/in-actor-replay/README.md): Run `xplane` with `--sync-infer-url`, `--in-actor-replay=true`, `--actor-backend=kubectl-ate`, `--kv-backend=session-control`, and live admin config and SSE events.
- [Sync OpenCode](examples/sync-opencode/README.md): Point OpenCode at `xplane`'s `/v1/chat/completions` Sync-to-Async bridge.
- [Sync Codex](examples/sync-codex/README.md): Point Codex `0.175.0` at `xplane`'s `/v1/responses` bridge alongside a `codex-ws-proxy` exec sidecar.
- [Async-Native Client](examples/async-native/README.md): Exercise `/v1/inference/background`, `/v1/tools/execute`, `202` headers, and `idle` -> `open` lifecycle transitions.
- [GKE Inference Gateway + `llm-d-async:v1.1.0`](examples/gke-llmd-async/xplane-deployment.yaml): Single-replica Kubernetes deployment with `NetworkPolicy`, `--callback-allow-cidr`, and authenticated `POST /v1/callbacks/pubsub-push`.

## License

Apache License 2.0. See [LICENSE](LICENSE).
