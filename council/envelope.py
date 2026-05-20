from __future__ import annotations

from enum import StrEnum
from typing import Any


EXPECTED_ERROR_CATEGORIES = (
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


class NextAction(StrEnum):
    USE_RESULT = "use_result"
    POLL_WITH_GET_TASK = "poll_with_get_task"
    CHOOSE_FALLBACK = "choose_fallback"
    BYPASS_COUNCIL = "bypass_council"
    REVISE_INPUT = "revise_input"
    STOP_AND_SURFACE = "stop_and_surface"


class ErrorCategory(StrEnum):
    INVALID_ARGUMENT = "INVALID_ARGUMENT"
    TASK_NOT_FOUND = "TASK_NOT_FOUND"
    TASK_ALREADY_COMPLETED = "TASK_ALREADY_COMPLETED"
    BACKEND_UNAVAILABLE = "BACKEND_UNAVAILABLE"
    BACKEND_TIMEOUT = "BACKEND_TIMEOUT"
    BACKEND_ERROR = "BACKEND_ERROR"
    ROUTING_ERROR = "ROUTING_ERROR"
    QUEUE_FULL = "QUEUE_FULL"
    COUNCIL_UNAVAILABLE = "COUNCIL_UNAVAILABLE"
    BYPASS_RECOMMENDED = "BYPASS_RECOMMENDED"
    CONFLICTING_IDEMPOTENCY_KEY = "CONFLICTING_IDEMPOTENCY_KEY"
    INTERNAL_ERROR = "INTERNAL_ERROR"
    DIRECT_BYPASS_FAILED = "DIRECT_BYPASS_FAILED"


def _validate_error_enum() -> None:
    actual = tuple(category.value for category in ErrorCategory)
    if actual != EXPECTED_ERROR_CATEGORIES:
        raise RuntimeError(
            "ErrorCategory enum drifted from the documented contract: "
            f"expected {EXPECTED_ERROR_CATEGORIES!r}, got {actual!r}"
        )


def build_error_response(
    category: ErrorCategory,
    *,
    message: str,
    next_action: NextAction,
    retryable: bool = False,
    backend: str | None = None,
    breaker_state: str | None = None,
    suggested_backends: list[str] | None = None,
    details: dict[str, Any] | None = None,
    **extra: Any,
) -> dict[str, Any]:
    payload = {
        "ok": False,
        "next_action": next_action.value,
        "error": {
            "category": category.value,
            "retryable": retryable,
            "backend": backend,
            "breaker_state": breaker_state,
            "suggested_backends": list(suggested_backends or []),
            "message": message,
            "details": details or {},
        },
    }
    payload.update(extra)
    return payload


def build_success_response(
    *,
    result: Any = None,
    selected_backend: str | None = None,
    next_action: NextAction = NextAction.USE_RESULT,
    **extra: Any,
) -> dict[str, Any]:
    payload = {
        "ok": True,
        "result": result,
        "selected_backend": selected_backend,
        "next_action": next_action.value,
    }
    payload.update(extra)
    return payload


_validate_error_enum()
