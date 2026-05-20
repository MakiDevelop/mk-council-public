from __future__ import annotations

import json
import re
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, TypeVar

from council.db import Database


WRITER_ROLE = "writer"
DEFAULT_LEASE_TTL_SECONDS = 30
DEFAULT_RENEWAL_INTERVAL_SECONDS = 10
_ISO_8601_UTC = "%Y-%m-%dT%H:%M:%SZ"
_T = TypeVar("_T")


class LeaseUnavailable(RuntimeError):
    """Raised when another worker already owns the active writer lease."""


class FencingLost(RuntimeError):
    """Raised when a writer can no longer prove it owns the current generation."""


@dataclass(slots=True, frozen=True)
class LeaseRecord:
    role: str
    worker_id: str
    generation: int
    leased_at: str
    lease_until: str


def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


def _format_timestamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime(_ISO_8601_UTC)


def _append_fencing_clause(sql: str, *, use_named_parameters: bool) -> str:
    stripped = sql.strip().rstrip(";")
    normalized = stripped.lstrip().upper()
    if not (normalized.startswith("UPDATE ") or normalized.startswith("DELETE ")):
        raise ValueError("fenced_execute only supports UPDATE or DELETE statements")

    # Option B from spec/v2.1-delta: keep the generation check inside the same SQL
    # statement so the mutation and writer fence are evaluated atomically.
    if use_named_parameters:
        clause = (
            "EXISTS ("
            "SELECT 1 FROM singleton_leases "
            "WHERE role = :__writer_role "
            "AND worker_id = :__writer_id "
            "AND generation = :__writer_generation "
            "AND lease_until >= :__writer_now"
            ")"
        )
    else:
        clause = (
            "EXISTS ("
            "SELECT 1 FROM singleton_leases "
            "WHERE role = ? "
            "AND worker_id = ? "
            "AND generation = ? "
            "AND lease_until >= ?"
            ")"
        )
    separator = " AND " if re.search(r"\bWHERE\b", stripped, flags=re.IGNORECASE) else " WHERE "
    return f"{stripped}{separator}{clause}"


def _merge_fencing_parameters(
    parameters: tuple[Any, ...] | dict[str, Any],
    *,
    worker_id: str,
    generation: int,
    now_text: str,
) -> tuple[Any, ...] | dict[str, Any]:
    if isinstance(parameters, dict):
        merged = dict(parameters)
        merged.update(
            {
                "__writer_role": WRITER_ROLE,
                "__writer_id": worker_id,
                "__writer_generation": generation,
                "__writer_now": now_text,
            }
        )
        return merged

    return tuple(parameters) + (WRITER_ROLE, worker_id, generation, now_text)


class Writer:
    def __init__(
        self,
        db: Database,
        *,
        worker_id: str | None = None,
        lease_ttl_seconds: int = DEFAULT_LEASE_TTL_SECONDS,
        renewal_interval_seconds: int = DEFAULT_RENEWAL_INTERVAL_SECONDS,
        meta: dict[str, Any] | None = None,
    ) -> None:
        if lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be positive")
        if renewal_interval_seconds <= 0:
            raise ValueError("renewal_interval_seconds must be positive")
        if renewal_interval_seconds > lease_ttl_seconds:
            raise ValueError("renewal_interval_seconds cannot exceed lease_ttl_seconds")

        self.db = db
        self.worker_id = worker_id or str(uuid.uuid4())
        self.lease_ttl_seconds = lease_ttl_seconds
        self.renewal_interval_seconds = renewal_interval_seconds
        self.meta = meta or {}
        self.worker_generation: int | None = None

    def _build_lease_record(self, *, generation: int, leased_at: str, lease_until: str) -> LeaseRecord:
        return LeaseRecord(
            role=WRITER_ROLE,
            worker_id=self.worker_id,
            generation=generation,
            leased_at=leased_at,
            lease_until=lease_until,
        )

    def _require_generation(self) -> int:
        if self.worker_generation is None:
            raise FencingLost("writer does not currently hold a lease")
        return self.worker_generation

    def _lease_is_current(
        self,
        connection: sqlite3.Connection,
        *,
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
            (WRITER_ROLE, self.worker_id, generation, now_text),
        ).fetchone()
        return row is not None

    def acquire_lease(self) -> LeaseRecord:
        now = _utc_now()
        leased_at = _format_timestamp(now)
        lease_until = _format_timestamp(now + timedelta(seconds=self.lease_ttl_seconds))
        meta_json = json.dumps(self.meta, ensure_ascii=False, sort_keys=True)

        with self.db.session() as connection:
            row = connection.execute(
                """
                SELECT role, worker_id, generation, leased_at, lease_until
                FROM singleton_leases
                WHERE role = ?
                """,
                (WRITER_ROLE,),
            ).fetchone()

            if row is None:
                try:
                    connection.execute(
                        """
                        INSERT INTO singleton_leases (
                            role,
                            worker_id,
                            generation,
                            leased_at,
                            lease_until,
                            meta_json
                        )
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        (
                            WRITER_ROLE,
                            self.worker_id,
                            1,
                            leased_at,
                            lease_until,
                            meta_json,
                        ),
                    )
                except sqlite3.IntegrityError as exc:
                    raise LeaseUnavailable("writer lease was claimed concurrently") from exc

                self.worker_generation = 1
                return self._build_lease_record(
                    generation=1,
                    leased_at=leased_at,
                    lease_until=lease_until,
                )

            if (
                row["worker_id"] == self.worker_id
                and self.worker_generation == row["generation"]
                and row["lease_until"] >= leased_at
            ):
                return self._build_lease_record(
                    generation=row["generation"],
                    leased_at=row["leased_at"],
                    lease_until=row["lease_until"],
                )

            if row["lease_until"] >= leased_at:
                raise LeaseUnavailable("writer lease is still active")

            next_generation = row["generation"] + 1
            cursor = connection.execute(
                """
                UPDATE singleton_leases
                SET worker_id = ?,
                    generation = ?,
                    leased_at = ?,
                    lease_until = ?,
                    meta_json = ?
                WHERE role = ?
                  AND generation = ?
                  AND lease_until < ?
                """,
                (
                    self.worker_id,
                    next_generation,
                    leased_at,
                    lease_until,
                    meta_json,
                    WRITER_ROLE,
                    row["generation"],
                    leased_at,
                ),
            )
            if cursor.rowcount != 1:
                raise LeaseUnavailable("writer lease takeover lost compare-and-swap race")

        self.worker_generation = next_generation
        return self._build_lease_record(
            generation=next_generation,
            leased_at=leased_at,
            lease_until=lease_until,
        )

    def renew_lease(self) -> LeaseRecord:
        generation = self._require_generation()
        now = _utc_now()
        leased_at = _format_timestamp(now)
        lease_until = _format_timestamp(now + timedelta(seconds=self.lease_ttl_seconds))
        meta_json = json.dumps(self.meta, ensure_ascii=False, sort_keys=True)

        with self.db.session() as connection:
            cursor = connection.execute(
                """
                UPDATE singleton_leases
                SET leased_at = ?,
                    lease_until = ?,
                    meta_json = ?
                WHERE role = ?
                  AND worker_id = ?
                  AND generation = ?
                  AND lease_until >= ?
                """,
                (
                    leased_at,
                    lease_until,
                    meta_json,
                    WRITER_ROLE,
                    self.worker_id,
                    generation,
                    leased_at,
                ),
            )
            if cursor.rowcount != 1:
                raise FencingLost("writer lease expired or was taken over before renewal")

        return self._build_lease_record(
            generation=generation,
            leased_at=leased_at,
            lease_until=lease_until,
        )

    def release_lease(self) -> bool:
        generation = self._require_generation()
        released = self.db.execute(
            """
            DELETE FROM singleton_leases
            WHERE role = ?
              AND worker_id = ?
              AND generation = ?
            """,
            (WRITER_ROLE, self.worker_id, generation),
        )
        if released == 1:
            self.worker_generation = None
            return True
        return False

    def is_current_writer(self) -> bool:
        generation = self.worker_generation
        if generation is None:
            return False

        now_text = _format_timestamp(_utc_now())
        with self.db.session() as connection:
            return self._lease_is_current(
                connection,
                generation=generation,
                now_text=now_text,
            )

    def run_in_transaction(
        self,
        operation: Callable[[sqlite3.Connection, int, str], _T],
    ) -> _T:
        generation = self._require_generation()
        now_text = _format_timestamp(_utc_now())

        with self.db.session() as connection:
            if not connection.in_transaction:
                connection.execute("BEGIN IMMEDIATE")
            if not self._lease_is_current(
                connection,
                generation=generation,
                now_text=now_text,
            ):
                raise FencingLost("writer lost lease generation before transaction start")
            return operation(connection, generation, now_text)

    def fenced_execute(
        self,
        sql: str,
        parameters: tuple[Any, ...] | dict[str, Any] = (),
    ) -> int:
        generation = self._require_generation()
        now_text = _format_timestamp(_utc_now())
        fenced_sql = _append_fencing_clause(
            sql,
            use_named_parameters=isinstance(parameters, dict),
        )
        fenced_parameters = _merge_fencing_parameters(
            parameters,
            worker_id=self.worker_id,
            generation=generation,
            now_text=now_text,
        )

        with self.db.session() as connection:
            cursor = connection.execute(fenced_sql, fenced_parameters)
            rowcount = cursor.rowcount
            if rowcount != 0:
                return rowcount

            if not self._lease_is_current(
                connection,
                generation=generation,
                now_text=now_text,
            ):
                raise FencingLost("writer lost lease generation during fenced mutation")
            return 0
