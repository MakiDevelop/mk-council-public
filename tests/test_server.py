from __future__ import annotations

import json
import sqlite3
import threading
from http import HTTPStatus
from pathlib import Path
from urllib import error, request

import pytest

from council.backends.mock import MockBackend, MockBehavior
from council.db import init_db
from council.server import CouncilRuntime, build_server


def _connect(db_path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(db_path, check_same_thread=False)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def _fetch_backend_health(db_path: Path, backend_id: str) -> sqlite3.Row | None:
    with _connect(db_path) as connection:
        return connection.execute(
            """
            SELECT backend_id, consecutive_failures, consecutive_successes,
                   sample_count, recent_error_rate, last_ok_at, last_error_at,
                   avg_latency_ms, last_error_category
            FROM backend_health
            WHERE backend_id = ?
            """,
            (backend_id,),
        ).fetchone()


def _fetch_breaker_state(db_path: Path, backend_id: str) -> sqlite3.Row | None:
    with _connect(db_path) as connection:
        return connection.execute(
            """
            SELECT backend_id, state, open_until, half_open_probe_inflight
            FROM breaker_state
            WHERE backend_id = ?
            """,
            (backend_id,),
        ).fetchone()


def _fetch_dissent(db_path: Path, dissent_id: str) -> sqlite3.Row | None:
    with _connect(db_path) as connection:
        return connection.execute(
            """
            SELECT dissent_id, source_agent, target_plan, severity, reason,
                   proposed_action, status
            FROM dissent_queue
            WHERE dissent_id = ?
            """,
            (dissent_id,),
        ).fetchone()


def _trip_breaker(runtime: CouncilRuntime, backend_id: str, failures: int = 3) -> None:
    for _ in range(failures):
        runtime._record_health_outcome(
            backend_id,
            ok=False,
            latency_ms=1,
            error_category="timeout",
        )


def _post_json(base_url: str, path: str, payload: dict[str, object]) -> tuple[int, dict[str, object]]:
    req = request.Request(
        f"{base_url}{path}",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with request.urlopen(req, timeout=2) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def _post_raw(base_url: str, path: str, payload: bytes) -> tuple[int, dict[str, object]]:
    req = request.Request(
        f"{base_url}{path}",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with request.urlopen(req, timeout=2) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def _get_json(base_url: str, path: str) -> tuple[int, dict[str, object]]:
    req = request.Request(f"{base_url}{path}", method="GET")
    try:
        with request.urlopen(req, timeout=2) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "council.db"
    init_db(path)
    return path


@pytest.fixture
def server_success(db_path: Path):
    try:
        server, runtime = build_server(
            db_path,
            host="127.0.0.1",
            port=0,
            backends=[MockBackend(behavior=MockBehavior.SUCCESS)],
        )
    except PermissionError as exc:
        pytest.skip(f"socket bind not permitted in sandbox: {exc}")
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base_url = f"http://127.0.0.1:{server.server_port}"
    try:
        yield base_url, runtime
    finally:
        server.shutdown()
        thread.join(timeout=2)
        server.server_close()
        runtime.close()


def test_invoke_success_returns_direct_result(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path, backends=[MockBackend(behavior=MockBehavior.SUCCESS)])
    try:
        status_code, body = runtime.handle_tool_request(
            "/submit_task",
            {"intent": "search", "payload": {"query": "hello"}},
        )
    finally:
        runtime.close()

    assert status_code == HTTPStatus.OK
    assert body == {
        "ok": True,
        "result": {
            "backend_id": "mock-memory",
            "intent": "search",
            "echo": {"query": "hello"},
        },
        "selected_backend": "mock-memory",
        "next_action": "use_result",
    }


def test_success_updates_backend_health(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path, backends=[MockBackend(behavior=MockBehavior.SUCCESS)])
    try:
        runtime.handle_tool_request("/submit_task", {"intent": "search", "payload": {"query": "hello"}})
    finally:
        runtime.close()

    health = _fetch_backend_health(db_path, "mock-memory")
    assert health is not None
    assert health["consecutive_failures"] == 0
    assert health["consecutive_successes"] >= 1
    assert health["last_ok_at"] is not None
    assert health["avg_latency_ms"] is not None


def test_failure_updates_backend_health(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path, backends=[MockBackend(behavior=MockBehavior.ERROR)])
    try:
        runtime.handle_tool_request("/submit_task", {"intent": "search", "payload": {"query": "hello"}})
    finally:
        runtime.close()

    health = _fetch_backend_health(db_path, "mock-memory")
    assert health is not None
    assert health["consecutive_failures"] >= 1
    assert health["consecutive_successes"] == 0
    assert health["last_error_at"] is not None
    assert health["last_error_category"] == "app_error"


def test_routing_prefers_fallback_when_primary_breaker_is_open(db_path: Path) -> None:
    runtime = CouncilRuntime(
        db_path,
        backends=[
            MockBackend(backend_id="primary", behavior=MockBehavior.SUCCESS, supports_intents=["search"]),
            MockBackend(backend_id="secondary", behavior=MockBehavior.SUCCESS, supports_intents=["search"]),
        ],
    )
    _trip_breaker(runtime, "primary")
    try:
        _, body = runtime.handle_tool_request("/submit_task", {"intent": "search", "payload": {"query": "hello"}})
    finally:
        runtime.close()

    assert body["ok"] is True
    assert body["selected_backend"] == "secondary"


def test_strict_preferred_backend_returns_unavailable_when_breaker_is_open(db_path: Path) -> None:
    runtime = CouncilRuntime(
        db_path,
        backends=[
            MockBackend(backend_id="primary", behavior=MockBehavior.SUCCESS, supports_intents=["search"]),
            MockBackend(backend_id="secondary", behavior=MockBehavior.SUCCESS, supports_intents=["search"]),
        ],
    )
    _trip_breaker(runtime, "primary")
    try:
        _, body = runtime.handle_tool_request(
            "/submit_task",
            {
                "intent": "search",
                "payload": {"query": "hello"},
                "preferred_backend": "primary",
                "fallback_policy": "strict",
            },
        )
    finally:
        runtime.close()

    assert body["ok"] is False
    assert body["error"]["category"] == "BACKEND_UNAVAILABLE"
    assert body["error"]["backend"] == "primary"


def test_bypass_is_returned_when_all_matching_backends_are_open(db_path: Path) -> None:
    runtime = CouncilRuntime(
        db_path,
        backends=[MockBackend(backend_id="only", behavior=MockBehavior.SUCCESS, supports_intents=["search"])],
    )
    _trip_breaker(runtime, "only")
    try:
        _, body = runtime.handle_tool_request("/submit_task", {"intent": "search", "payload": {"query": "hello"}})
    finally:
        runtime.close()

    assert body["ok"] is False
    assert body["error"]["category"] == "BYPASS_RECOMMENDED"
    assert body["next_action"] == "bypass_council"


def test_half_open_probe_slot_is_released_after_invoke(db_path: Path) -> None:
    runtime = CouncilRuntime(
        db_path,
        backends=[MockBackend(backend_id="probe", behavior=MockBehavior.SUCCESS, supports_intents=["search"])],
    )
    _trip_breaker(runtime, "probe")
    with _connect(db_path) as connection:
        connection.execute(
            "UPDATE breaker_state SET open_until = ? WHERE backend_id = ?",
            ("2000-01-01T00:00:00Z", "probe"),
        )
    try:
        _, body = runtime.handle_tool_request(
            "/submit_task",
            {
                "intent": "search",
                "payload": {"query": "probe"},
                "preferred_backend": "probe",
                "fallback_policy": "strict",
            },
        )
    finally:
        runtime.close()

    assert body["ok"] is True
    breaker = _fetch_breaker_state(db_path, "probe")
    assert breaker is not None
    assert breaker["half_open_probe_inflight"] == 0


def test_record_dissent_persists_row_without_task_fk(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        status_code, body = runtime.handle_tool_request(
            "/record_dissent",
            {
                "dissenter": "codex",
                "risk_tier": "high",
                "reason": "routing is too optimistic",
                "proposed_action": "prefer strict fallback",
                "target_plan": "plan-001",
            },
        )
    finally:
        runtime.close()

    assert status_code == HTTPStatus.CREATED
    row = _fetch_dissent(db_path, str(body["dissent_id"]))
    assert row is not None
    assert row["source_agent"] == "codex"
    assert row["severity"] == "high"
    assert row["status"] == "open"


def test_list_backends_returns_routing_hints_and_filter(db_path: Path) -> None:
    runtime = CouncilRuntime(
        db_path,
        backends=[
            MockBackend(backend_id="search-primary", supports_intents=["search"]),
            MockBackend(backend_id="memory-only", supports_intents=["memory_write"]),
        ],
    )
    try:
        _, body = runtime.handle_tool_request("/list_backends", {"intent": "search"})
    finally:
        runtime.close()

    assert body["ok"] is True
    assert body["routing_hints"]["search"]["primary_backend_id"] == "search-primary"
    assert [backend["backend_id"] for backend in body["backends"]] == ["search-primary"]


def test_backend_health_write_failures_do_not_break_request(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path, backends=[MockBackend(behavior=MockBehavior.SUCCESS)])
    with _connect(db_path) as connection:
        connection.execute("DROP TABLE backend_health")
    try:
        _, body = runtime.handle_tool_request("/submit_task", {"intent": "search", "payload": {"query": "hello"}})
    finally:
        runtime.close()

    assert body["ok"] is True
    assert body["selected_backend"] == "mock-memory"


def test_health_endpoint_returns_ok(server_success) -> None:
    base_url, _ = server_success
    status_code, body = _get_json(base_url, "/health")
    assert status_code == HTTPStatus.OK
    assert body == {"ok": True, "council_status": "healthy", "bypass_recommended": False}


def test_submit_task_via_http_returns_direct_result(server_success) -> None:
    base_url, _ = server_success
    status_code, body = _post_json(
        base_url,
        "/submit_task",
        {"intent": "search", "payload": {"query": "hello"}},
    )
    assert status_code == HTTPStatus.OK
    assert body["ok"] is True
    assert body["selected_backend"] == "mock-memory"
    assert body["result"]["echo"] == {"query": "hello"}


def test_http_handler_rejects_invalid_json(server_success) -> None:
    base_url, _ = server_success
    status_code, body = _post_raw(base_url, "/submit_task", b"{bad json")
    assert status_code == HTTPStatus.BAD_REQUEST
    assert body["ok"] is False
    assert body["error"]["category"] == "INVALID_ARGUMENT"
