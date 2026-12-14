# Sync OpenCode Behind xplane

Connect OpenCode to an async inference gateway through `xplane`'s `/v1/chat/completions` Sync-to-Async bridge.

## Important Caveats

- **Buffered SSE streaming**: OpenCode requests `stream: true` by default. `xplane` bridges the turn asynchronously and emits valid OpenAI `chat.completion.chunk` SSE frames once the inference completes (`X-XPlane-Bridge-Mode: sync-to-async-buffered-sse`). True token-by-token streaming requires a dedicated SSE proxy ahead of the model server.
- **Per-conversation session ID**: `opencode.json` below uses a static `X-Agent-Session-Id` for single-session local testing. For concurrent conversations, inject a unique session ID per conversation via an outer proxy or per-workspace config so sessions do not share one refcount/lifecycle record.
- **Local vs. remote tools (`O4`)**: By default OpenCode executes shell/file tools in its own local process, so `O1` (actor suspend during LLM wait) and `O2` (Frame-1 pre-warm) apply when OpenCode is paired with a remote `tool-executor` sandbox, while `O4` (KV offload on long tool waits) fires only when tool executions are routed through `xplane`'s `POST /v1/tools/execute` (for example via an MCP tool bridge).

## Quickstart

```bash
# 1. Start xplane pointing at your inference gateway and tool_executor
./bin/xplane \
  --addr=:8080 \
  --admin-addr=:9090 \
  --infer-url=http://127.0.0.1:8081 \
  --tool-url=http://127.0.0.1:8082 \
  --self-url=http://127.0.0.1:8080 \
  --atespaces=default

# 2. Copy opencode.json into your project root (replace session/actor IDs per workspace)
cp examples/sync-opencode/opencode.json ./opencode.json

# 3. Launch OpenCode
export XPLANE_API_KEY="local-dev"
opencode
```
