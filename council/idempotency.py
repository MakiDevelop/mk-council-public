from __future__ import annotations

import hashlib
import json
import re
import sqlite3
from dataclasses import dataclass
from enum import StrEnum

from council.db import Database

FINGERPRINT_VERSION = "v1"
_KNOWN_FINGERPRINT_VERSIONS = frozenset({FINGERPRINT_VERSION})
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")


class LookupStatus(StrEnum):
    NOT_FOUND = "not_found"
    FOUND_SAME_PAYLOAD = "found_same_payload"
    CONFLICT_DIFFERENT_PAYLOAD = "conflict_different_payload"


@dataclass(slots=True, frozen=True)
class LookupResult:
    status: LookupStatus
    task_id: str | None = None
    existing_fingerprint: str | None = None
    task_status: str | None = None


def compute_fingerprint(payload: dict) -> str:
    """Return a versioned fingerprint for a payload.

    v1 canonicalization rule (single-Python-runtime scope):
    JSON serialization uses sorted keys, compact separators, and UTF-8 bytes
    without NFC or RFC 8785 normalization. Producers outside that scope should
    coordinate before sharing this fingerprint space.
    """

    serialized = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    digest = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
    return f"{FINGERPRINT_VERSION}:{digest}"


def parse_fingerprint(value: str) -> tuple[str, str]:
    """Parse a versioned fingerprint produced under the v1 canonicalization scope."""

    version, separator, digest = value.partition(":")
    if not separator:
        raise ValueError(f"malformed fingerprint (missing version separator): {value!r}")
    if version not in _KNOWN_FINGERPRINT_VERSIONS:
        raise ValueError(f"unknown fingerprint version: {version!r}")
    if not _SHA256_HEX_RE.fullmatch(digest):
        raise ValueError(f"malformed fingerprint digest: {value!r}")
    return version, digest


def _fetchone(
    db_or_connection: Database | sqlite3.Connection,
    sql: str,
    parameters: tuple | dict = (),
) -> sqlite3.Row | None:
    if isinstance(db_or_connection, Database):
        return db_or_connection.fetchone(sql, parameters)
    return db_or_connection.execute(sql, parameters).fetchone()


def lookup_existing_task(
    db_or_connection: Database | sqlite3.Connection,
    created_by: str,
    intent: str,
    idempotency_key: str | None,
    payload_fingerprint: str | None,
) -> LookupResult:
    if idempotency_key is None:
        return LookupResult(status=LookupStatus.NOT_FOUND)

    row = _fetchone(
        db_or_connection,
        """
        SELECT task_id, payload_fingerprint, status
        FROM tasks
        WHERE created_by = ?
          AND intent = ?
          AND idempotency_key = ?
          AND idempotency_key IS NOT NULL
        LIMIT 1
        """,
        (created_by, intent, idempotency_key),
    )
    if row is None:
        return LookupResult(status=LookupStatus.NOT_FOUND)

    existing_fingerprint = row["payload_fingerprint"]
    if (
        payload_fingerprint is None
        or existing_fingerprint is None
        or payload_fingerprint == existing_fingerprint
    ):
        return LookupResult(
            status=LookupStatus.FOUND_SAME_PAYLOAD,
            task_id=row["task_id"],
            existing_fingerprint=existing_fingerprint,
            task_status=row["status"],
        )

    return LookupResult(
        status=LookupStatus.CONFLICT_DIFFERENT_PAYLOAD,
        task_id=row["task_id"],
        existing_fingerprint=existing_fingerprint,
        task_status=row["status"],
    )
