# Sync Codex 0.175.0 Behind xplane

Connect Codex (`0.175.0`) to an async inference gateway through `xplane`'s `/v1/responses` Sync-to-Async bridge, alongside a `codex-ws-proxy` sidecar for remote sandbox execution.

## Architecture and Caveats

- **Buffered SSE streaming on `/v1/responses`**: Codex streams `/v1/responses` by default (`stream: true`). `xplane` bridges each turn through `POST /v1/inference/background`, waits for completion, and emits OpenAI Responses SSE framing (`response.output_text.delta` + `response.completed`) with `X-XPlane-Bridge-Mode: sync-to-async-buffered-sse`. True incremental token streaming requires a dedicated SSE proxy.
- **WebSocket exec-server requires `codex-ws-proxy`**: Codex's remote `codex-exec-server` speaks WebSocket, NOT `xplane`'s HTTP `POST /v1/tools/execute`. Do **not** point Codex's exec endpoint directly at `xplane`. Instead, run a `codex-ws-proxy` sidecar that terminates Codex's exec WebSocket and forwards tool lifecycle/execution calls to `xplane` (`POST /v1/tools/execute`) with a valid `callback_url` allowlisted via `--callback-allowlist`.
- **Per-conversation session ID**: `config.toml` sets a placeholder `X-Agent-Session-Id` for single-session testing. Generate a unique session ID per Codex session in multi-user environments so concurrent sessions remain isolated.

## Quickstart

```bash
# 1. Start xplane (allowlist your codex-ws-proxy callback listener)
./bin/xplane \
  --addr=:8080 \
  --admin-addr=:9090 \
  --infer-url=http://127.0.0.1:8081 \
  --tool-url=http://127.0.0.1:8082 \
  --self-url=http://127.0.0.1:8080 \
  --atespaces=default \
  --callback-allowlist=127.0.0.1:8095

# 2. Run your codex-ws-proxy sidecar on 127.0.0.1:8095 bridging WebSocket exec
#    calls to http://127.0.0.1:8080/v1/tools/execute.

# 3. Install Codex config and environment reference
mkdir -p ~/.codex
cp examples/sync-codex/config.toml ~/.codex/config.toml
cp examples/sync-codex/environments.toml ~/.codex/environments.toml

# 4. Run Codex
export XPLANE_API_KEY="local-dev"
codex --profile xplane
```
