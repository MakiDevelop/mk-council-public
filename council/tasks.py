from __future__ import annotations

import json
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from council.db import Database
from council.envelope import (
    Envelope,
    EnvelopeError,
    ErrorCategory,
    ExecutionMode,
    NextAction,
    TaskStatus,
)
from council.idempotency import LookupStatus, compute_fingerprint, lookup_existing_task
from council.writer import FencingLost, WRITER_ROLE, Writer

DEFAULT_CREATED_BY = "claude_code"
DEFAULT_DEADLINE_MS = 9000
DEFAULT_POLL_AFTER_MS = 3000
_ISO_8601_UTC = "%Y-%m-%dT%H:%M:%SZ"
_VALID_INTENTS = frozenset(
    {
        "memory_read",
        "memory_write",
        "llm_delegate",
        "code_exec",
        "search",
        "governance_vote",
    }
)
_VALID_FALLBACK_POLICIES = frozenset(
    {"strict", "allow_fallback", "queue_if_degraded", "best_effort"}
)
_TERMINAL_STATUSES = frozenset(
    {
        TaskStatus.SUCCEEDED.value,
        TaskStatus.FAILED.value,
        TaskStatus.CANCELLED.value,
        TaskStatus.PARTIAL.value,
        TaskStatus.DEADLETTER.value,
    }
)


@dataclass(slots=True, frozen=True)
class TaskCreate:
    task_id: str
    intent: str
    mode: str
    fallback_policy: str
    preferred_backend: str | None
    idempotency_key: str | None
    payload_json: str
    payload_fingerprint: str
    created_by: str
    created_at: str
    updated_at: str
    deadline_at: str


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def _format_timestamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime(_ISO_8601_UTC)


def _serialize_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _decode_json(value: str | None) -> Any:
    if value is None:
        return None
    return json.loads(value)


def _make_error_envelope(
    category: ErrorCategory,
    *,
    task_id: str | None = None,
    message: str,
    next_action: NextAction,
    details: dict[str, Any] | None = None,
    retryable: bool = False,
) -> Envelope:
    return Envelope(
        ok=False,
        task_id=task_id,
        next_action=next_action,
        error=EnvelopeError(
            category=category,
            retryable=retryable,
            message=message,
            details=details or {},
        ),
    )


def _invalid_argument(message: str, *, details: dict[str, Any] | None = None) -> Envelope:
    return _make_error_envelope(
        ErrorCategory.INVALID_ARGUMENT,
        message=message,
        next_action=NextAction.REVISE_INPUT,
        details=details,
    )


def _conflicting_idempotency(
    *,
    task_id: str | None,
    idempotency_key: str,
    existing_fingerprint: str | None,
    requested_fingerprint: str,
) -> Envelope:
    return _make_error_envelope(
        ErrorCategory.CONFLICTING_IDEMPOTENCY_KEY,
        task_id=task_id,
        message="idempotency_key reused with a different payload",
        next_action=NextAction.REVISE_INPUT,
        details={
            "idempotency_key": idempotency_key,
            "existing_fingerprint": existing_fingerprint,
            "requested_fingerprint": requested_fingerprint,
        },
    )


def _task_not_found(task_id: str) -> Envelope:
    return _make_error_envelope(
        ErrorCategory.TASK_NOT_FOUND,
        task_id=task_id,
        message="task_id not found",
        next_action=NextAction.STOP_AND_SURFACE,
    )


def _task_already_completed(task_id: str, status: str) -> Envelope:
    return _make_error_envelope(
        ErrorCategory.TASK_ALREADY_COMPLETED,
        task_id=task_id,
        message=f"task is already terminal ({status})",
        next_action=NextAction.STOP_AND_SURFACE,
        details={"status": status},
    )


def _council_unavailable(message: str) -> Envelope:
    return _make_error_envelope(
        ErrorCategory.COUNCIL_UNAVAILABLE,
        message=message,
        next_action=NextAction.CHOOSE_FALLBACK,
        retryable=True,
    )


def _internal_error(message: str) -> Envelope:
    return _make_error_envelope(
        ErrorCategory.INTERNAL_ERROR,
        message=message,
        next_action=NextAction.STOP_AND_SURFACE,
    )


def _choose_execution_mode(mode: str) -> ExecutionMode:
    requested_mode = ExecutionMode(mode)
    if requested_mode is ExecutionMode.AUTO:
        return ExecutionMode.ASYNC
    return requested_mode


def _next_action_for_status(status: TaskStatus) -> NextAction:
    if status in {TaskStatus.QUEUED, TaskStatus.RUNNING}:
        return NextAction.POLL_WITH_GET_TASK
    if status is TaskStatus.SUCCEEDED:
        return NextAction.USE_RESULT
    return NextAction.STOP_AND_SURFACE


def _poll_after_ms_for_status(status: TaskStatus) -> int | None:
    if status in {TaskStatus.QUEUED, TaskStatus.RUNNING}:
        return DEFAULT_POLL_AFTER_MS
    return None


def _decode_error_json(error_json: str | None) -> EnvelopeError | None:
    payload = _decode_json(error_json)
    if payload is None:
        return None

    return EnvelopeError(
        category=ErrorCategory(payload["category"]),
        retryable=payload.get("retryable", False),
        backend=payload.get("backend"),
        breaker_state=payload.get("breaker_state"),
        suggested_backends=payload.get("suggested_backends", []),
        message=payload.get("message"),
        details=payload.get("details", {}),
    )


def _task_snapshot(row: sqlite3.Row) -> dict[str, Any]:
    return {
        "task_id": row["task_id"],
        "intent": row["intent"],
        "status": row["status"],
        "execution_mode": row["mode"],
        "fallback_policy": row["fallback_policy"],
        "preferred_backend": row["preferred_backend"],
        "selected_backend": row["selected_backend"],
        "payload_fingerprint": row["payload_fingerprint"],
        "created_by": row["created_by"],
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
        "started_at": row["started_at"],
        "finished_at": row["finished_at"],
        "deadline_at": row["deadline_at"],
        "cancel_requested_at": row["cancel_requested_at"],
        "result": _decode_json(row["result_json"]),
        "error": _decode_json(row["error_json"]),
    }


def _event_history(connection: sqlite3.Connection, task_id: str) -> list[dict[str, Any]]:
    rows = connection.execute(
        """
        SELECT seq, event_type, backend_id, payload_json, created_at
        FROM task_events
        WHERE task_id = ?
        ORDER BY seq
        """,
        (task_id,),
    ).fetchall()
    return [
        {
            "seq": row["seq"],
            "event_type": row["event_type"],
            "backend_id": row["backend_id"],
            "payload": _decode_json(row["payload_json"]),
            "created_at": row["created_at"],
        }
        for row in rows
    ]


def _fetch_task_row(connection: sqlite3.Connection, task_id: str) -> sqlite3.Row | None:
    return connection.execute(
        """
        SELECT
            task_id,
            intent,
            status,
            mode,
            fallback_policy,
            preferred_backend,
            selected_backend,
            payload_fingerprint,
            result_json,
            error_json,
            created_by,
            created_at,
            updated_at,
            started_at,
            finished_at,
            deadline_at,
            cancel_requested_at
        FROM tasks
        WHERE task_id = ?
        """,
        (task_id,),
    ).fetchone()


def _build_task_envelope(
    connection: sqlite3.Connection,
    row: sqlite3.Row,
    *,
    include_history: bool = False,
) -> Envelope:
    status = TaskStatus(row["status"])
    result: dict[str, Any] = {"task": _task_snapshot(row)}
    if include_history:
        result["history"] = _event_history(connection, row["task_id"])

    return Envelope(
        ok=True,
        task_id=row["task_id"],
        status=status,
        execution_mode=ExecutionMode(row["mode"]),
        selected_backend=row["selected_backend"],
        fallback_used=False,
        next_action=_next_action_for_status(status),
        poll_after_ms=_poll_after_ms_for_status(status),
        result=result,
        error=_decode_error_json(row["error_json"]),
    )


def _assert_valid_submit_input(
    *,
    intent: str,
    payload: dict[str, Any],
    mode: str,
    fallback_policy: str,
    preferred_backend: str | None,
    idempotency_key: str | None,
    deadline_ms: int,
    created_by: str,
) -> Envelope | None:
    if intent not in _VALID_INTENTS:
        return _invalid_argument("intent is invalid", details={"intent": intent})
    if not isinstance(payload, dict):
        return _invalid_argument("payload must be a JSON object")
    if mode not in {member.value for member in ExecutionMode}:
        return _invalid_argument("mode is invalid", details={"mode": mode})
    if fallback_policy not in _VALID_FALLBACK_POLICIES:
        return _invalid_argument(
            "fallback_policy is invalid",
            details={"fallback_policy": fallback_policy},
        )
    if preferred_backend is not None and not isinstance(preferred_backend, str):
        return _invalid_argument("preferred_backend must be a string or null")
    if idempotency_key is not None and not isinstance(idempotency_key, str):
        return _invalid_argument("idempotency_key must be a string or null")
    if isinstance(deadline_ms, bool) or not isinstance(deadline_ms, int) or deadline_ms <= 0:
        return _invalid_argument(
            "deadline_ms must be a positive integer",
            details={"deadline_ms": deadline_ms},
        )
    if not isinstance(created_by, str) or not created_by:
        return _invalid_argument("created_by must be a non-empty string")
    return None


def _assert_valid_cancel_input(task_id: str, reason: str | None) -> Envelope | None:
    if not isinstance(task_id, str) or not task_id:
        return _invalid_argument("task_id must be a non-empty string")
    if reason is not None and not isinstance(reason, str):
        return _invalid_argument("reason must be a string or null")
    return None


def _assert_valid_get_input(task_id: str, include_history: bool) -> Envelope | None:
    if not isinstance(task_id, str) or not task_id:
        return _invalid_argument("task_id must be a non-empty string")
    if not isinstance(include_history, bool):
        return _invalid_argument("include_history must be a boolean")
    return None


def _writer_guard_holds(
    connection: sqlite3.Connection,
    *,
    worker_id: str,
    generation: int,
    now_text: str,
) -> bool:
    row = connection.execute(
        """
        SELECT 1
        FROM singleton_leases
        WHERE role = ?
          AND worker_id = ?
          AND generation = ?
          AND lease_until >= ?
        """,
        (WRITER_ROLE, worker_id, generation, now_text),
    ).fetchone()
    return row is not None


def _insert_task_row(
    connection: sqlite3.Connection,
    task: TaskCreate,
    *,
    worker_id: str,
    generation: int,
    now_text: str,
) -> None:
    cursor = connection.execute(
        """
        INSERT INTO tasks (
            task_id,
            intent,
            status,
            mode,
            fallback_policy,
            preferred_backend,
            idempotency_key,
            payload_fingerprint,
            payload_json,
            created_by,
            created_at,
            updated_at,
            deadline_at
        )
        SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
        WHERE EXISTS (
            SELECT 1
            FROM singleton_leases
            WHERE role = ?
              AND worker_id = ?
              AND generation = ?
              AND lease_until >= ?
        )
        """,
        (
            task.task_id,
            task.intent,
            TaskStatus.QUEUED.value,
            task.mode,
            task.fallback_policy,
            task.preferred_backend,
            task.idempotency_key,
            task.payload_fingerprint,
            task.payload_json,
            task.created_by,
            task.created_at,
            task.updated_at,
            task.deadline_at,
            WRITER_ROLE,
            worker_id,
            generation,
            now_text,
        ),
    )
    if cursor.rowcount == 1:
        return
    if not _writer_guard_holds(
        connection,
        worker_id=worker_id,
        generation=generation,
        now_text=now_text,
    ):
        raise FencingLost("writer lost lease generation during guarded insert")
    raise RuntimeError("guarded task insert affected zero rows unexpectedly")


def _append_task_event(
    connection: sqlite3.Connection,
    *,
    task_id: str,
    event_type: str,
    created_at: str,
    payload: dict[str, Any] | None,
    worker_id: str,
    generation: int,
    now_text: str,
) -> None:
    next_seq = connection.execute(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM task_events WHERE task_id = ?",
        (task_id,),
    ).fetchone()[0]
    cursor = connection.execute(
        """
        INSERT INTO task_events (
            task_id,
            seq,
            event_type,
            backend_id,
            payload_json,
            created_at
        )
        SELECT ?, ?, ?, ?, ?, ?
        WHERE EXISTS (
            SELECT 1
            FROM singleton_leases
            WHERE role = ?
              AND worker_id = ?
              AND generation = ?
              AND lease_until >= ?
        )
        """,
        (
            task_id,
            next_seq,
            event_type,
            None,
            _serialize_json(payload) if payload is not None else None,
            created_at,
            WRITER_ROLE,
            worker_id,
            generation,
            now_text,
        ),
    )
    if cursor.rowcount == 1:
        return
    if not _writer_guard_holds(
        connection,
        worker_id=worker_id,
        generation=generation,
        now_text=now_text,
    ):
        raise FencingLost("writer lost lease generation during event insert")
    raise RuntimeError("guarded task event insert affected zero rows unexpectedly")


def submit_task(
    db: Database,
    writer: Writer,
    *,
    intent: str,
    payload: dict[str, Any],
    mode: str = ExecutionMode.AUTO.value,
    fallback_policy: str = "queue_if_degraded",
    preferred_backend: str | None = None,
    idempotency_key: str | None = None,
    payload_fingerprint: str | None = None,
    deadline_ms: int = DEFAULT_DEADLINE_MS,
    created_by: str = DEFAULT_CREATED_BY,
) -> Envelope:
    del db
    del payload_fingerprint

    invalid = _assert_valid_submit_input(
        intent=intent,
        payload=payload,
        mode=mode,
        fallback_policy=fallback_policy,
        preferred_backend=preferred_backend,
        idempotency_key=idempotency_key,
        deadline_ms=deadline_ms,
        created_by=created_by,
    )
    if invalid is not None:
        return invalid

    now = _utc_now()
    created_at = _format_timestamp(now)
    execution_mode = _choose_execution_mode(mode)
    task = TaskCreate(
        task_id=f"tsk_{uuid.uuid4().hex}",
        intent=intent,
        mode=execution_mode.value,
        fallback_policy=fallback_policy,
        preferred_backend=preferred_backend,
        idempotency_key=idempotency_key,
        payload_json=_serialize_json(payload),
        payload_fingerprint=compute_fingerprint(payload),
        created_by=created_by,
        created_at=created_at,
        updated_at=created_at,
        deadline_at=_format_timestamp(now + timedelta(milliseconds=deadline_ms)),
    )

    try:
        return writer.run_in_transaction(
            lambda connection, generation, now_text: _submit_task_in_transaction(
                connection,
                writer=writer,
                task=task,
                generation=generation,
                now_text=now_text,
            )
        )
    except FencingLost as exc:
        return _council_unavailable(str(exc))
    except sqlite3.DatabaseError as exc:
        return _council_unavailable(f"sqlite failure while submitting task: {exc}")
    except Exception as exc:
        return _internal_error(f"unexpected submit_task failure: {exc}")


def _submit_task_in_transaction(
    connection: sqlite3.Connection,
    *,
    writer: Writer,
    task: TaskCreate,
    generation: int,
    now_text: str,
) -> Envelope:
    lookup = lookup_existing_task(
        connection,
        task.created_by,
        task.intent,
        task.idempotency_key,
        task.payload_fingerprint,
    )
    if lookup.status is LookupStatus.FOUND_SAME_PAYLOAD:
        existing_row = _fetch_task_row(connection, lookup.task_id)
        if existing_row is None:
            raise RuntimeError("idempotency lookup returned a missing task row")
        return _build_task_envelope(connection, existing_row)
    if lookup.status is LookupStatus.CONFLICT_DIFFERENT_PAYLOAD:
        return _conflicting_idempotency(
            task_id=lookup.task_id,
            idempotency_key=task.idempotency_key or "",
            existing_fingerprint=lookup.existing_fingerprint,
            requested_fingerprint=task.payload_fingerprint,
        )

    try:
        _insert_task_row(
            connection,
            task,
            worker_id=writer.worker_id,
            generation=generation,
            now_text=now_text,
        )
    except sqlite3.IntegrityError:
        relookup = lookup_existing_task(
            connection,
            task.created_by,
            task.intent,
            task.idempotency_key,
            task.payload_fingerprint,
        )
        if relookup.status is LookupStatus.FOUND_SAME_PAYLOAD:
            existing_row = _fetch_task_row(connection, relookup.task_id)
            if existing_row is None:
                raise RuntimeError("re-lookup found no task after IntegrityError")
            return _build_task_envelope(connection, existing_row)
        if relookup.status is LookupStatus.CONFLICT_DIFFERENT_PAYLOAD:
            return _conflicting_idempotency(
                task_id=relookup.task_id,
                idempotency_key=task.idempotency_key or "",
                existing_fingerprint=relookup.existing_fingerprint,
                requested_fingerprint=task.payload_fingerprint,
            )
        raise RuntimeError("task insert raised IntegrityError without a canonical idempotency hit")

    _append_task_event(
        connection,
        task_id=task.task_id,
        event_type="task_submitted",
        created_at=task.created_at,
        payload={
            "status": TaskStatus.QUEUED.value,
            "execution_mode": task.mode,
            "payload_fingerprint": task.payload_fingerprint,
        },
        worker_id=writer.worker_id,
        generation=generation,
        now_text=now_text,
    )
    return Envelope(
        ok=True,
        task_id=task.task_id,
        status=TaskStatus.QUEUED,
        execution_mode=ExecutionMode(task.mode),
        selected_backend=None,
        fallback_used=False,
        next_action=NextAction.POLL_WITH_GET_TASK,
        poll_after_ms=DEFAULT_POLL_AFTER_MS,
    )


def get_task(
    db: Database,
    *,
    task_id: str,
    include_history: bool = False,
) -> Envelope:
    invalid = _assert_valid_get_input(task_id, include_history)
    if invalid is not None:
        return invalid

    try:
        with db.session() as connection:
            row = _fetch_task_row(connection, task_id)
            if row is None:
                return _task_not_found(task_id)
            return _build_task_envelope(
                connection,
                row,
                include_history=include_history,
            )
    except sqlite3.DatabaseError as exc:
        return _council_unavailable(f"sqlite failure while reading task: {exc}")
    except Exception as exc:
        return _internal_error(f"unexpected get_task failure: {exc}")


def cancel_task(
    db: Database,
    writer: Writer,
    *,
    task_id: str,
    reason: str | None = None,
) -> Envelope:
    del db

    invalid = _assert_valid_cancel_input(task_id, reason)
    if invalid is not None:
        return invalid

    try:
        return writer.run_in_transaction(
            lambda connection, generation, now_text: _cancel_task_in_transaction(
                connection,
                writer=writer,
                task_id=task_id,
                reason=reason,
                generation=generation,
                now_text=now_text,
            )
        )
    except FencingLost as exc:
        return _council_unavailable(str(exc))
    except sqlite3.DatabaseError as exc:
        return _council_unavailable(f"sqlite failure while cancelling task: {exc}")
    except Exception as exc:
        return _internal_error(f"unexpected cancel_task failure: {exc}")


def _cancel_task_in_transaction(
    connection: sqlite3.Connection,
    *,
    writer: Writer,
    task_id: str,
    reason: str | None,
    generation: int,
    now_text: str,
) -> Envelope:
    row = _fetch_task_row(connection, task_id)
    if row is None:
        return _task_not_found(task_id)

    status = row["status"]
    if status in _TERMINAL_STATUSES:
        return _task_already_completed(task_id, status)

    cancel_requested_at = _format_timestamp(_utc_now())
    if status == TaskStatus.QUEUED.value:
        cursor = connection.execute(
            """
            UPDATE tasks
            SET status = ?,
                cancel_requested_at = ?,
                finished_at = ?,
                updated_at = ?
            WHERE task_id = ?
              AND status = ?
              AND EXISTS (
                  SELECT 1
                  FROM singleton_leases
                  WHERE role = ?
                    AND worker_id = ?
                    AND generation = ?
                    AND lease_until >= ?
              )
            """,
            (
                TaskStatus.CANCELLED.value,
                cancel_requested_at,
                cancel_requested_at,
                cancel_requested_at,
                task_id,
                TaskStatus.QUEUED.value,
                WRITER_ROLE,
                writer.worker_id,
                generation,
                now_text,
            ),
        )
        if cursor.rowcount != 1:
            if not _writer_guard_holds(
                connection,
                worker_id=writer.worker_id,
                generation=generation,
                now_text=now_text,
            ):
                raise FencingLost("writer lost lease generation during queued cancel")
            raise RuntimeError("queued task cancel affected zero rows unexpectedly")

        _append_task_event(
            connection,
            task_id=task_id,
            event_type="task_cancelled",
            created_at=cancel_requested_at,
            payload={"reason": reason},
            worker_id=writer.worker_id,
            generation=generation,
            now_text=now_text,
        )
    else:
        cursor = connection.execute(
            """
            UPDATE tasks
            SET cancel_requested_at = ?,
                updated_at = ?
            WHERE task_id = ?
              AND status = ?
              AND EXISTS (
                  SELECT 1
                  FROM singleton_leases
                  WHERE role = ?
                    AND worker_id = ?
                    AND generation = ?
                    AND lease_until >= ?
              )
            """,
            (
                cancel_requested_at,
                cancel_requested_at,
                task_id,
                TaskStatus.RUNNING.value,
                WRITER_ROLE,
                writer.worker_id,
                generation,
                now_text,
            ),
        )
        if cursor.rowcount != 1:
            if not _writer_guard_holds(
                connection,
                worker_id=writer.worker_id,
                generation=generation,
                now_text=now_text,
            ):
                raise FencingLost("writer lost lease generation during running cancel")
            raise RuntimeError("running task cancel affected zero rows unexpectedly")

        _append_task_event(
            connection,
            task_id=task_id,
            event_type="cancel_requested",
            created_at=cancel_requested_at,
            payload={"reason": reason},
            worker_id=writer.worker_id,
            generation=generation,
            now_text=now_text,
        )

    updated_row = _fetch_task_row(connection, task_id)
    if updated_row is None:
        raise RuntimeError("task disappeared after cancel update")
    return _build_task_envelope(connection, updated_row)
