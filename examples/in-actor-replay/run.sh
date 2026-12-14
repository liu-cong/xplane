#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BIN="${ROOT_DIR}/bin/xplane"

if [[ ! -x "${BIN}" ]]; then
  echo "Building xplane binary..."
  (cd "${ROOT_DIR}" && make build)
fi

INFER_URL="${INFER_URL:-http://127.0.0.1:8000}"
ROUTER_PLUGIN_URL="${ROUTER_PLUGIN_URL:-}"
SESSION_CONTROL_URL="${SESSION_CONTROL_URL:-${INFER_URL}}"
ACTOR_BACKEND="${ACTOR_BACKEND:-kubectl-ate}"
ATESPACE="${ATESPACE:-default}"
PREWARM_MODE="${PREWARM_MODE:-open-loop-timer}"
PREWARM_LEAD_MS="${PREWARM_LEAD_MS:-400}"

ARGS=(
  --addr="${ADDR:-:8080}"
  --admin-addr="${ADMIN_ADDR:-:9090}"
  --infer-mode=direct-sync
  --infer-url="${INFER_URL}"
  --actor-backend="${ACTOR_BACKEND}"
  --kv-backend=session-control
  --session-control-url="${SESSION_CONTROL_URL}"
  --atespace="${ATESPACE}"
  --in-actor-replay=true
  --prewarm-mode="${PREWARM_MODE}"
  --prewarm-lead-ms="${PREWARM_LEAD_MS}"
  --replay-max-entries="${REPLAY_MAX_ENTRIES:-4096}"
  --replay-ttl="${REPLAY_TTL:-10m}"
)

if [[ -n "${ROUTER_PLUGIN_URL}" ]]; then
  ARGS+=(--router-plugin-url="${ROUTER_PLUGIN_URL}")
fi
if [[ -n "${WAKE_URL_TEMPLATE:-}" ]]; then
  ARGS+=(--wake-url-template="${WAKE_URL_TEMPLATE}")
fi

exec "${BIN}" "${ARGS[@]}"
