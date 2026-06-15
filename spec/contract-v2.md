# mk-council MCP Contract v2

## 1. Scope and non-goals

- This document defines the contract between an MCP client (e.g. Claude Code) and mk-council (the coordination plane).
- v2 only covers the routing substrate and task queue core.
- Q2 governance enforcement (risk tiers, TTL-based freeze, side-effect governance) is not implemented yet; the data model is reserved for future phases.
- mk-council is the default coordination path when available, but not a monopoly; explicit fast path fallback to direct MCP tools is preserved.

## 2. Intents and modes

- `intent` is an enum and must be one of:
  - `memory_read`
  - `memory_write`
  - `llm_delegate`
  - `code_exec`
  - `search`
  - `governance_vote` (reserved for future governance model)
- `mode`:
  - `sync` — caller waits for completion within `deadline_ms`.
  - `async` — caller only enqueues task, must poll later.
  - `auto` — mk-council may upgrade to async if needed.

## 3. Fallback policies

- `fallback_policy`:
  - `strict`
  - `allow_fallback`
  - `queue_if_degraded`
  - `best_effort`
- In v2, `fallback_policy` is purely routing semantics (not governance).
- Governance state (risk tier, provisional freeze, etc.) is represented in `dissent_queue` and `governance_proposals`, but not yet enforced.

## 4. Deadlines and timeouts

- `deadline_ms` default: `9000`.
- SQLite `busy_timeout` is configured to `7000` ms.
- This means:
  - mk-council may spend up to ~7 seconds waiting on DB locks.
  - The remaining budget (~2 seconds) is for backend execution and council processing.
- Callers must not assume that the entire `deadline_ms` is available to the backend.

## 5. Idempotency

- For write-like operations (`memory_write`, `code_exec`, `llm_delegate`, etc.) callers SHOULD provide `idempotency_key`.
- mk-council uses the tuple `(created_by, intent, idempotency_key)` as the idempotency scope.
- Optional `payload_fingerprint` may be provided to detect conflicting usage.
- Semantics:
  - If a task with the same `(created_by, intent, idempotency_key)` and same `payload_fingerprint` already exists and is still within retention:
    - mk-council returns the same task envelope, rather than creating a new task.
  - If a task exists but `payload_fingerprint` differs:
    - mk-council returns `CONFLICTING_IDEMPOTENCY_KEY` with `INVALID_ARGUMENT` category.
  - mk-council MUST NOT surface a raw uniqueness violation to Claude Code as the primary signal.

## 6. Task lifecycle and states

- `status` enum:
  - `queued`
  - `running`
  - `succeeded`
  - `failed`
  - `cancelled`
  - `partial`
  - `deadletter`
- `TASK_EXPIRED` is a derived condition:
  - `deadline_at` has passed and the task is not in a terminal state.
  - In v2, this is not tied to retention or tombstones.
- Retention:
  - `retention_until` and `task_tombstones` exist in the schema but MVP does not guarantee a strict distinction between `NOT_FOUND` and "expired and cleaned".
  - mk-council may respond with `TASK_NOT_FOUND` for both cases.

## 7. Cancellation

- A new tool `cancel_task` is added:
  - Input: `task_id`, optional `reason`.
  - Behavior:
    - If the task is `queued`, mark `cancel_requested_at` and set `status = cancelled`.
    - If the task is `running`, mark `cancel_requested_at` and attempt a best-effort cancellation; the final status may still be `succeeded` or `failed`.
    - If the task is already in a terminal state, return `TASK_ALREADY_COMPLETED`.
- Cancellation is best-effort, not guaranteed.

## 8. Errors and categories

- Error categories (exhaustive):
  - `BACKEND_UNAVAILABLE`
  - `BACKEND_TIMEOUT`
  - `INVALID_ARGUMENT`
  - `INTERNAL_ERROR`
  - `TASK_NOT_FOUND`
  - `TASK_ALREADY_COMPLETED`
  - `COUNCIL_UNAVAILABLE`
  - `BYPASS_RECOMMENDED`
  - `CONFLICTING_IDEMPOTENCY_KEY`

- `COUNCIL_UNAVAILABLE`:
  - mk-council is not able to accept or process tasks (startup failures, DB corruption, repeated health check failures).

- `BYPASS_RECOMMENDED`:
  - mk-council is degraded and explicitly advises Claude Code to use direct MCP tools for this session.

## 9. Fast path and bypass clause

- Principle:
  - mk-council should be the default coordination path when healthy.
  - The client must retain an explicit fast path to call downstream tools directly when the council is down.
- Clause:
  - When mk-council returns `COUNCIL_UNAVAILABLE` or `BYPASS_RECOMMENDED`, or when the client fails two consecutive health probes:
    - The client is allowed and encouraged to bypass mk-council and use direct MCP tools (e.g. `mem0`, `codex-cli`, `gemini-cli`, `llm-hub`, or any RAG backend) for the remainder of that session.
- The older language:
  - The earlier stricter rule ("the client must never call backends directly when mk-council is available") is refined to:
    - "... should not rely on direct calls as the default steady-state pattern while mk-council is healthy."

## 10. Single writer and leases

- mk-council relies on a single writer worker for task queue mutations.
- Schema:
  - `singleton_leases(role, worker_id, generation, lease_until, meta_json)`.
- Writer role:
  - There SHOULD be at most one row with `role = "writer"`.
- Fencing:
  - Every write-side operation executed by the writer must:
    - Read the current `generation` for `role = "writer"`.
    - Include its `writer_generation` in the API call context.
    - Validate that the DB value still matches its local generation before mutating state.
  - If generations differ, the writer must abort and surface an error.

## 11. Governance model (reserved)

- Intents:
  - `governance_vote` is defined but its behavior is not part of the MVP.
- Schema:
  - `dissent_queue`, `governance_proposals`, and `governance_votes` exist with fields:
    - `risk_tier`, `governance_state`, `dissent_ttl_until`, `frozen_until`, `side_effect_state`.
- In v2:
  - These fields are not binding; they are informational and reserved.
  - Governance semantics (High provisional with 48h TTL, Critical block) are reserved for a future phase.

## 12. ACA L5 Decision primitives

- Decision lifecycle APIs are added on top of the routing substrate:
  - `POST /propose_decision`
  - `POST /review_decision`
  - `POST /submit_review`
  - `POST /ratify_decision`
  - `POST /veto_decision`
  - `GET /decision/{decision_id}`
  - `GET /decisions?status=...&risk_level=...`
- Decisions use status values:
  - `proposed`
  - `under_review`
  - `ratified`
  - `in_effect`
  - `superseded`
  - `revoked`
- Risk levels are `low`, `medium`, `high`, and `critical`.
- Risk classification may upgrade caller-provided risk based on proposal content; it must not downgrade explicit caller risk.
- Ratification rules:
  - `low` decisions may self-ratify from `proposed`.
  - `medium` and higher decisions require separation of duties between proposer and ratifier.
  - `high` and higher decisions require at least one independent review.
  - `critical` decisions require at least one substantive review.
