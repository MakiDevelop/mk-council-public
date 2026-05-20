from __future__ import annotations

from pathlib import Path

import pytest

from council.backends.mock import MockBackend, MockBehavior
from council.db import init_db
from council.envelope import EXPECTED_ERROR_CATEGORIES
from council.server import CouncilRuntime


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "council.db"
    init_db(path)
    return path


def test_error_category_enum_matches_documented_contract() -> None:
    assert tuple(EXPECTED_ERROR_CATEGORIES) == (
        "INVALID_ARGUMENT",
        "TASK_NOT_FOUND",
        "TASK_ALREADY_COMPLETED",
        "BACKEND_UNAVAILABLE",
        "BACKEND_TIMEOUT",
        "BACKEND_ERROR",
        "ROUTING_ERROR",
        "QUEUE_FULL",
        "COUNCIL_UNAVAILABLE",
        "BYPASS_RECOMMENDED",
        "CONFLICTING_IDEMPOTENCY_KEY",
        "INTERNAL_ERROR",
        "DIRECT_BYPASS_FAILED",
    )


def test_invalid_argument_is_emitted_for_bad_submit_input(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        _, body = runtime.handle_tool_request("/submit_task", {"intent": 123})
    finally:
        runtime.close()

    assert body["ok"] is False
    assert body["error"]["category"] == "INVALID_ARGUMENT"
    assert body["next_action"] == "revise_input"


def test_backend_unavailable_is_emitted_for_unavailable_backend(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path, backends=[MockBackend(behavior=MockBehavior.UNAVAILABLE)])
    try:
        _, body = runtime.handle_tool_request(
            "/submit_task",
            {"intent": "memory_write", "payload": {"text": "hello"}},
        )
    finally:
        runtime.close()

    assert body["ok"] is False
    assert body["error"]["category"] == "BACKEND_UNAVAILABLE"
    assert body["error"]["retryable"] is True


def test_backend_timeout_is_emitted_for_timeout_backend(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path, backends=[MockBackend(behavior=MockBehavior.TIMEOUT)])
    try:
        _, body = runtime.handle_tool_request(
            "/submit_task",
            {"intent": "memory_write", "payload": {"text": "hello"}, "deadline_ms": 10},
        )
    finally:
        runtime.close()

    assert body["ok"] is False
    assert body["error"]["category"] == "BACKEND_TIMEOUT"
    assert body["error"]["retryable"] is True


def test_backend_error_is_emitted_for_app_error_backend(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path, backends=[MockBackend(behavior=MockBehavior.ERROR)])
    try:
        _, body = runtime.handle_tool_request(
            "/submit_task",
            {"intent": "memory_write", "payload": {"text": "hello"}},
        )
    finally:
        runtime.close()

    assert body["ok"] is False
    assert body["error"]["category"] == "BACKEND_ERROR"
    assert body["next_action"] == "stop_and_surface"


def test_routing_error_is_emitted_when_no_backend_supports_intent(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        _, body = runtime.handle_tool_request("/submit_task", {"intent": "llm_delegate"})
    finally:
        runtime.close()

    assert body["ok"] is False
    assert body["error"]["category"] == "ROUTING_ERROR"


def test_council_unavailable_is_emitted_when_startup_error_is_set(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    runtime.startup_error = "startup failed"
    try:
        _, body = runtime.handle_tool_request("/submit_task", {"intent": "search"})
    finally:
        runtime.close()

    assert body["ok"] is False
    assert body["error"]["category"] == "COUNCIL_UNAVAILABLE"


def test_bypass_recommended_is_emitted_after_repeated_council_failures(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path, bypass_failure_threshold=2)
    runtime.startup_error = "startup failed"
    try:
        runtime.handle_tool_request("/submit_task", {"intent": "search"})
        _, body = runtime.handle_tool_request("/submit_task", {"intent": "search"})
    finally:
        runtime.close()

    assert body["ok"] is False
    assert body["error"]["category"] == "BYPASS_RECOMMENDED"


def test_record_dissent_rejects_empty_request(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        _, body = runtime.handle_tool_request("/record_dissent", {})
    finally:
        runtime.close()

    assert body["ok"] is False
    assert body["error"]["category"] == "INVALID_ARGUMENT"


def test_list_backends_rejects_invalid_intent_filter(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path)
    try:
        _, body = runtime.handle_tool_request("/list_backends", {"intent": 123})
    finally:
        runtime.close()

    assert body["ok"] is False
    assert body["error"]["category"] == "INVALID_ARGUMENT"


def test_health_view_surfaces_bypass_after_threshold(db_path: Path) -> None:
    runtime = CouncilRuntime(db_path, bypass_failure_threshold=2)
    runtime.startup_error = "db not ready"
    try:
        runtime.health_view()
        status_code, body = runtime.health_view()
    finally:
        runtime.close()

    assert status_code == 503
    assert body["ok"] is False
    assert body["bypass_recommended"] is True
