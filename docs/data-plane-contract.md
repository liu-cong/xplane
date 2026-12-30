# A common call contract for inference and tool execution

**Proposal for backend implementers.** The [current X-Plane binary](architecture.md) does not serve these routes. The agent still decides what to run next.

A suspended agent needs to recover a finished model answer without running inference again. Reconnecting after a file edit must not repeat the edit.

Each call gets a stable name owned by its plane. Both planes share admission, recovery, and cancellation, with separate payloads and execution policy.

| Plane | Call resource (relative to base URL) | Successful result |
| --- | --- | --- |
| Inference | `/v1/inference/calls/{call_id}` | Model response, including proposed tool calls |
| Tool execution | `/v1/tools/calls/{call_id}` | Outcome of one named tool invocation |

`PUT` submits a call. Omit `Prefer` to wait for `200`, or send `Prefer: respond-async` for `202` and `GET` polling. X-Plane can wait on a durable call for a synchronous client. Neither request names a callback, worker, delivery mechanism, or cache tier.

## Wire format

Use authenticated HTTPS and `application/json`. `call_id` is a case-sensitive path segment matching `[A-Za-z0-9_-]{1,128}`. Scope calls to `(tenant, caller, plane, call_id)`, not a connection, process, or delivery ID. Pass an opaque unique ID mapped from that full tuple to downstream stores and executors, never a bare `call_id`. Authorize every operation (`PUT`, `GET`, `:cancel`). `session_id` is context, not authority.

Requests require `session_id` (nonempty string), `deadline` (RFC 3339 UTC), and `input` (object). `deadline` is the latest start time, not a stop guarantee. Unstarted calls past `deadline` never start and settle as `failed` (`deadline_elapsed`).

### Inference

`PUT /v1/inference/calls/turn7` with `Prefer: respond-async`:

```json
{
  "session_id":"s1",
  "deadline":"2030-01-01T12:00:00Z",
  "input":{
    "format":"chat.completions",
    "request":{
      "model":"m1",
      "messages":[{"role":"user","content":"What is in notes.txt?"}],
      "tools":[{"type":"function","function":{"name":"read_file","parameters":{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}}}]
    }
  }
}
```

`format` is `chat.completions` or `responses`. `request` is the non-streaming OpenAI-compatible request including `model`. `output` uses the matching response schema, preserving tool-call IDs and arguments. Proposed tool calls do **not** authorize execution. Streaming is separate.

After `202 Accepted` with `Location: /v1/inference/calls/turn7`, `GET` can return:

```json
{
  "call_id":"turn7","session_id":"s1","state":"succeeded","expires_at":"2030-01-02T12:00:00Z",
  "output":{
    "id":"resp7","model":"m1","created":1893499190,"object":"chat.completion",
    "choices":[{"index":0,"finish_reason":"tool_calls","message":{"role":"assistant","content":null,"tool_calls":[{"id":"call_42","type":"function","function":{"name":"read_file","arguments":"{\"path\":\"notes.txt\"}"}}]}}]
  }
}
```

### Tool execution

After validating the proposal, send `PUT /v1/tools/calls/turn7_read1` with `Prefer: respond-async` (`202 Accepted`, `Location: /v1/tools/calls/turn7_read1`):

```json
{
  "session_id":"s1",
  "deadline":"2030-01-01T12:01:00Z",
  "input":{"name":"read_file","arguments":{"path":"notes.txt"},"tool_call_id":"call_42","environment_id":"workspace7"}
}
```

`name` is a nonempty registered tool name and `arguments` is a schema-validated object. Optional `tool_call_id` correlates with the proposal, **not** retries. Stateful tools (per registry) require a nonempty session-bound `environment_id`, while stateless tools omit it. Never switch environments or fall back to a stateless pool.

Separate tool outcomes from execution failures:

- **`succeeded`**: confirmed invocation returning `output.result` (JSON value) and `output.is_error` (boolean). Nonzero exits and application errors complete with `is_error: true`.
- **`failed`**: confirmed failure before uncertain side effects (start-deadline expiry or pre-execution rejection).
- **`unknown` (`outcome_unknown`)**: unverified execution after crash, connection loss, or lost result. Never report `is_error: true` or blindly redispatch.

## Admission, snapshots, and recovery

Endpoints declare `inline`, `durable`, or both out of band. Never probe with a real call.

| Capability | Sync `PUT` | Async `PUT` (`Prefer: respond-async`) | `GET` and `:cancel` |
| --- | --- | --- | --- |
| `inline` and `durable` | `200` terminal | `202` + `Location` (`200` if terminal) | Supported |
| `durable` only | `501` before dispatch | `202` + `Location` (`200` if terminal) | Supported |
| `inline` only | `200` terminal | `501` before dispatch | `501` |

All endpoints must atomically reserve the scoped ID and record the request identity before dispatch. Keep the reservation across restarts through at least `deadline`. An `inline`-only endpoint need not retain the result. An identical `PUT` joins a running call or returns `410 expired` if the result is unavailable. Leave non-idempotent synchronous APIs on their existing `POST` routes.

A `durable` endpoint also commits the validated request and the obligation to execute it before dispatch or `202`, whichever comes first. Pending calls must survive a restart. Return a `pending` snapshot and `Location` equal to the call path on `202`. Commit the terminal snapshot before exposing the result.

- `GET` returns `200` with the latest snapshot. Include `Retry-After` in whole seconds while pending.
- `POST {call-path}:cancel` with an empty body requests cancellation, not deletion. Return the snapshot with `202` while pending or `200` once terminal. Repeating cancellation has no further effect.
- Both operations return `404` for an unknown or collected ID and `410` for a retired ID with a tombstone.

### Snapshot and hints

Snapshots require `call_id`, `session_id`, and `state`. Durable calls start `pending` (no `output`, `error`, or `expires_at`) and transition once to an immutable terminal state: `succeeded` (`output` only), or `failed`, `cancelled`, or `unknown` (`error: {code: string, message: string}`). The first committed terminal snapshot wins. Report `cancelled` only after confirming that execution stopped or never started. Cancellation does not imply rollback. Durable terminal snapshots carry non-shortening `expires_at` (RFC 3339 UTC).

Optional `hints` carry nonnegative integers `estimated_remaining_ms` and `queue_depth` (waiting calls), inference `next_tool: {name}`, and ordering via `as_of` (RFC 3339 UTC), monotonic `revision` (nonnegative int), or both. Absence means unknown, not zero. Ignore malformed hints, older `as_of`/`revision`, or stale hints past a freshness threshold. Hints guide prewarming or KV movement only and never authorize tools, alter results, or prove suspend safety.

Example `202` admission and later `200` `GET` snapshots for `turn7_read1`:

```json
{"call_id":"turn7_read1","session_id":"s1","state":"pending","hints":{"estimated_remaining_ms":850,"queue_depth":2,"as_of":"2030-01-01T12:00:05Z","revision":1}}
```

```json
{"call_id":"turn7_read1","session_id":"s1","state":"succeeded","output":{"result":"Meeting at noon","is_error":false},"expires_at":"2030-01-02T12:01:00Z"}
```

### Precedence, retention, and failures

On `PUT`, authenticate the caller, authorize the request, validate the JSON (reject duplicate keys), and check the requested capability. Look up the scoped ID before checking the start deadline:

- **Identical JSON** (ignoring key order, whitespace, `Prefer`): join without duplicate dispatch. Durable endpoints return `202` + `Location` if `pending`, wait for `200` on sync `inline`+`durable`, or return `200` if terminal (even past `deadline`). `inline`-only waits if running or returns `410 expired` if gone.
- **Different payload** (`session_id`, `deadline`, `input`): `409 conflict`.
- **Tombstoned or discarded**: `410 expired`.
- **New call past `deadline`**: `422 deadline_elapsed`.

Durable endpoints declare minimum retention out of band. Keep results through `expires_at`. If the result expires before the start deadline, retain a tombstone until the deadline passes. After collection, the original `PUT` fails with `422`. Callers must never reuse a `call_id`.

Admission dedup does not make side effects exactly once. Executors reconcile by the opaque scoped ID after crashes or connection loss, settling unverified outcomes as `unknown` (`outcome_unknown`). Reconcile `unknown` before retrying mutations.

**Admission errors** return `{"error":{"code":"invalid_request","message":"Missing input"}}` (`400 invalid_request`, `401 unauthenticated`, `403 forbidden`, `404 not_found`, `409 conflict`, `410 expired`, `422 deadline_elapsed`, `429 overloaded` with optional `Retry-After`, `501 unsupported`, `503 unavailable`). Post-acceptance failures belong in the `200` snapshot. After timeouts or lost responses, check `GET` on `durable` endpoints, or reconcile `410` on `inline`-only rather than minting a new `call_id`.

## Temporary sidecars and retirement

[X-Plane today](architecture.md) proxies `POST` routes with callbacks and in-memory replay. In the proposed design, X-Plane would call the same API whether a backend implements it natively or through a sidecar. It would translate snapshots to the client's expected response or callback without owning the durable record.

Until native support lands, a temporary sidecar implements those routes in front of a backend, owning external durable storage (scoped claims, requests, outbox/dispatch records, snapshots, tombstones) and adapting backend transport:

| Backend | Temporary sidecar mapping |
| --- | --- |
| [llm-d-async](https://github.com/llm-d/llm-d-async) over Pub/Sub | Execution-only queue worker. Own durable store and outbox, map `(tenant, caller, plane, call_id)` to an opaque unique worker `id` (never bare `call_id` into shared Pub/Sub or `messageId`), check durable state on broker redelivery, map `status_code`/`error_code`, and persist before acking. |
| Direct OpenAI | Non-idempotent sync API. Keep on `POST` unless fronted by a durable sidecar owning claims, storage, and dedup. |
| Existing `tool_executor` | Callback `/v1/tools/execute`. Front with durable scoped records and persist snapshots before acking callbacks. |
| [Agent Substrate](https://github.com/agent-substrate/substrate) | Lifecycle APIs manage actors and checkpoints only. Target an in-actor guest tool service via `ate-target-actor`. |
| AX in [llm-d-demos](https://github.com/llm-d-incubation/llm-d-demos) | In the always-on sandboxed agent demo, AX manages `Task` lifecycles without a tool-execute API. Route to a harness tool shim inside `Task`, not an assumed AX execute route. |
| [ate-env](https://github.com/agent-substrate/env) | Adapt MCP `tools/call` (`/v1alpha/envs/{id}/mcp`) and guest process APIs. Cannot infer success from MCP `isError` alone (RPC errors can set `isError: true`, nonzero exits can return `isError: false`). Require a confirmed result for `succeeded` (`output.is_error`), else `unknown` (`outcome_unknown`). |

Sidecars alone cannot make side effects exactly once. Executors must deduplicate or reconcile by the opaque scoped ID, or settle unverified failures as `unknown`.

To remove a sidecar, pass conformance (lost ack/result, duplicate submission/redelivery, restarts, cancellation races, stale hints) on the native backend. Route only **new** calls natively while the sidecar drains old calls and honors retained lookups, dedup, and tombstones until `expires_at` and `deadline` pass, then delete it.
