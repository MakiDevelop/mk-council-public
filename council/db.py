from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator


DEFAULT_BUSY_TIMEOUT_MS = 7000
DEFAULT_SCHEMA_PATH = Path(__file__).resolve().parent.parent / "spec" / "schema-v2.sql"


def _configure_connection(connection: sqlite3.Connection) -> None:
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute(f"PRAGMA busy_timeout = {DEFAULT_BUSY_TIMEOUT_MS}")
    journal_mode = connection.execute("PRAGMA journal_mode = WAL").fetchone()[0]
    if str(journal_mode).lower() != "wal":
        raise RuntimeError(f"expected WAL journal mode, got {journal_mode!r}")


def _open_connection(db_path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(
        db_path,
        timeout=DEFAULT_BUSY_TIMEOUT_MS / 1000,
        check_same_thread=False,
    )
    _configure_connection(connection)
    return connection


def init_db(db_path: str | Path, schema_path: str | Path = DEFAULT_SCHEMA_PATH) -> Path:
    resolved_db_path = Path(db_path)
    resolved_schema_path = Path(schema_path)

    if not resolved_schema_path.exists():
        raise FileNotFoundError(f"schema file not found: {resolved_schema_path}")

    resolved_db_path.parent.mkdir(parents=True, exist_ok=True)
    schema_sql = resolved_schema_path.read_text(encoding="utf-8")

    connection = _open_connection(resolved_db_path)
    try:
        connection.executescript(schema_sql)
        _configure_connection(connection)
        connection.commit()
    finally:
        connection.close()

    return resolved_db_path


class Database:
    """Thread-safe single-connection wrapper for mk-council's SQLite DB."""

    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        self._lock = threading.RLock()
        self._connection = _open_connection(self.db_path)

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def __enter__(self) -> Database:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    @contextmanager
    def session(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            try:
                yield self._connection
                self._connection.commit()
            except Exception:
                self._connection.rollback()
                raise

    def fetchone(self, sql: str, parameters: tuple | dict = ()) -> sqlite3.Row | None:
        with self.session() as connection:
            return connection.execute(sql, parameters).fetchone()

    def fetchall(self, sql: str, parameters: tuple | dict = ()) -> list[sqlite3.Row]:
        with self.session() as connection:
            return connection.execute(sql, parameters).fetchall()

    def execute(self, sql: str, parameters: tuple | dict = ()) -> int:
        with self.session() as connection:
            cursor = connection.execute(sql, parameters)
            return cursor.rowcount

    def executescript(self, sql_script: str) -> None:
        with self.session() as connection:
            connection.executescript(sql_script)
