# Async-Native Runtime Example

Exercise `xplane`'s symmetric dual-plane asynchronous APIs directly using `curl`:

1. Bind a session authoritatively to a `tool-executor` actor on the admin plane (`:9090`).
2. Submit an asynchronous LLM turn with a full prompt payload to `POST /v1/inference/background` and inspect in-band `202` headers (`X-LLM-Wait-Estimate-Ms`, `X-LLM-Queue-Depth`).
3. Submit an asynchronous tool execution to `POST /v1/tools/execute` and inspect `X-Tool-Wait-Estimate-Ms`, `X-Tool-Queue-Depth`, `X-Tool-Route-Target`, and `X-Orchestrator-Wake-Wait-Ms`.
4. Transition session lifecycle state (`idle` -> `open`) via `POST /v1/sessions/{id}/state`.
5. Inspect JSON admin metrics (`/v1alpha/metrics`) and merged autoscaler signals (`/v1alpha/signals`).

## Usage

Start `xplane` with an async gateway (`--infer-url`) and your client callback host allowlisted (`--callback-allowlist=127.0.0.1:9999`), then run `client.sh`:

```bash
chmod +x examples/async-native/client.sh
XPLANE_DATA_URL=http://127.0.0.1:8080 \
XPLANE_ADMIN_URL=http://127.0.0.1:9090 \
CLIENT_CALLBACK_URL=http://127.0.0.1:9999 \
./examples/async-native/client.sh
```
