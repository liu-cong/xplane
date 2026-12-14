#!/usr/bin/env bash
set -euo pipefail

XPLANE_DATA_URL="${XPLANE_DATA_URL:-http://127.0.0.1:8080}"
XPLANE_ADMIN_URL="${XPLANE_ADMIN_URL:-http://127.0.0.1:9090}"
CLIENT_CALLBACK_URL="${CLIENT_CALLBACK_URL:-http://127.0.0.1:9999}"
SESSION_ID="${SESSION_ID:-async-demo-01}"
ACTOR_ID="${ACTOR_ID:-default/sandbox-01}"

echo "==> 1. Bind session ${SESSION_ID} authoritatively to ${ACTOR_ID} (tool-executor)"
curl -sS -X POST "${XPLANE_ADMIN_URL}/v1alpha/sessions/${SESSION_ID}/bind" \
  -H "Content-Type: application/json" \
  -d "{\"actor_id\":\"${ACTOR_ID}\",\"actor_role\":\"tool-executor\"}"
echo ""

echo "==> 2. Submit async LLM inference turn with full prompt payload (inspect 202 headers)"
curl -i -sS -X POST "${XPLANE_DATA_URL}/v1/inference/background" \
  -H "Content-Type: application/json" \
  -H "X-Agent-Session-Id: ${SESSION_ID}" \
  -H "Ate-Target-Actor: ${ACTOR_ID}" \
  -d "{
    \"request_id\": \"llm-turn-1\",
    \"session_id\": \"${SESSION_ID}\",
    \"actor_id\": \"${ACTOR_ID}\",
    \"turn_index\": 1,
    \"model\": \"qwen3-coder-32b\",
    \"input_tokens_total\": 16384,
    \"prefix_tokens\": 12288,
    \"newly_append_tokens\": 4096,
    \"est_output_tokens\": 512,
    \"has_tools\": true,
    \"callback_url\": \"${CLIENT_CALLBACK_URL}/infer-done\",
    \"frame1_callback_url\": \"${CLIENT_CALLBACK_URL}/frame1\",
    \"payload\": {
      \"model\": \"qwen3-coder-32b\",
      \"messages\": [{\"role\": \"user\", \"content\": \"Run go test -race ./... and report any failures.\"}]
    }
  }"
echo ""

echo "==> 3. Submit async tool execution (inspect 202 headers and wake wait)"
curl -i -sS -X POST "${XPLANE_DATA_URL}/v1/tools/execute" \
  -H "Content-Type: application/json" \
  -H "X-Agent-Session-Id: ${SESSION_ID}" \
  -H "Ate-Target-Actor: ${ACTOR_ID}" \
  -d "{
    \"request_id\": \"tool-call-1\",
    \"session_id\": \"${SESSION_ID}\",
    \"actor_id\": \"${ACTOR_ID}\",
    \"turn_index\": 1,
    \"tool_name\": \"go_test\",
    \"args_json\": \"{\\\"cmd\\\":\\\"go test -race ./...\\\"}\",
    \"callback_url\": \"${CLIENT_CALLBACK_URL}/tool-done\"
  }"
echo ""

echo "==> 4. Transition session lifecycle state (idle -> open) across both planes"
curl -sS -X POST "${XPLANE_DATA_URL}/v1/sessions/${SESSION_ID}/state" \
  -H "Content-Type: application/json" \
  -d '{"state":"idle","reason":"user_paused"}'
echo ""
curl -sS -X POST "${XPLANE_DATA_URL}/v1/sessions/${SESSION_ID}/state" \
  -H "Content-Type: application/json" \
  -d '{"state":"open","reason":"user_resumed"}'
echo ""

echo "==> 5. Inspect JSON admin metrics and merged autoscaler signals"
curl -sS "${XPLANE_ADMIN_URL}/v1alpha/metrics"
echo ""
curl -sS "${XPLANE_ADMIN_URL}/v1alpha/signals"
echo ""
