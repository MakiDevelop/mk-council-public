from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from council.db import init_db


CORE_TABLES = {
    "backends",
    "breaker_state",
    "routing_rules",
    "backend_health",
    "dissent_queue",
    "decisions",
    "decision_reviews",
}


def _connect(db_path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(db_path)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def _insert_backend(connection: sqlite3.Connection, backend_id: str) -> None:
    connection.execute(
        """
        INSERT INTO backends (
            backend_id,
            backend_type,
            enabled,
            priority,
            supports_intents,
            config_json,
            created_at,
            updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            backend_id,
            "http",
            1,
            100,
            '["search"]',
            "{}",
            "2026-04-12T00:00:00Z",
            "2026-04-12T00:00:00Z",
        ),
    )


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "council.db"
    init_db(path)
    return path


def test_ddl_executes_cleanly(tmp_path: Path) -> None:
    db_path = tmp_path / "fresh.db"
    init_db(db_path)

    assert db_path.exists()
    with _connect(db_path) as connection:
        journal_mode = connection.execute("PRAGMA journal_mode").fetchone()[0]
    assert journal_mode.lower() == "wal"


def test_core_tables_exist(db_path: Path) -> None:
    with _connect(db_path) as connection:
        rows = connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table'"
        ).fetchall()

    assert CORE_TABLES.issubset({row["name"] for row in rows})


def test_backend_routing_view_exists(db_path: Path) -> None:
    with _connect(db_path) as connection:
        row = connection.execute(
            """
            SELECT name
            FROM sqlite_master
            WHERE type = 'view' AND name = 'backend_routing_view'
            """
        ).fetchone()

    assert row is not None


def test_routing_rules_unique_intent_rank(db_path: Path) -> None:
    with _connect(db_path) as connection:
        _insert_backend(connection, "backend-a")
        _insert_backend(connection, "backend-b")
        connection.execute(
            """
            INSERT INTO routing_rules (
                intent,
                backend_id,
                rank,
                when_json,
                created_at
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            ("search", "backend-a", 1, "{}", "2026-04-12T00:00:00Z"),
        )

        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                """
                INSERT INTO routing_rules (
                    intent,
                    backend_id,
                    rank,
                    when_json,
                    created_at
                )
                VALUES (?, ?, ?, ?, ?)
                """,
                ("search", "backend-b", 1, "{}", "2026-04-12T00:00:00Z"),
            )


def test_breaker_state_backend_fk_is_enforced(db_path: Path) -> None:
    with _connect(db_path) as connection:
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                """
                INSERT INTO breaker_state (
                    backend_id,
                    state,
                    half_open_probe_limit,
                    half_open_probe_inflight,
                    failure_threshold,
                    success_threshold,
                    cooldown_seconds,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                ("missing", "closed", 1, 0, 3, 2, 60, "2026-04-12T00:00:00Z"),
            )


def test_half_open_probe_limit_trigger(db_path: Path) -> None:
    with _connect(db_path) as connection:
        _insert_backend(connection, "backend-trigger")
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                """
                INSERT INTO breaker_state (
                    backend_id,
                    state,
                    half_open_probe_limit,
                    half_open_probe_inflight,
                    failure_threshold,
                    success_threshold,
                    cooldown_seconds,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                ("backend-trigger", "half_open", 1, 2, 3, 2, 60, "2026-04-12T00:00:00Z"),
            )


def test_dissent_status_check_constraint(db_path: Path) -> None:
    with _connect(db_path) as connection:
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                """
                INSERT INTO dissent_queue (
                    dissent_id,
                    source_agent,
                    severity,
                    reason,
                    proposed_action,
                    status,
                    created_at,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    "dis_1",
                    "codex",
                    "high",
                    "reason",
                    "do something else",
                    "pending",
                    "2026-04-12T00:00:00Z",
                    "2026-04-12T00:00:00Z",
                ),
            )
