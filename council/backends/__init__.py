from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any, Protocol


class BackendState(StrEnum):
    CLOSED = "closed"
    HALF_OPEN = "half_open"
    OPEN = "open"


class BackendOutcome(StrEnum):
    SUCCESS = "success"
    APP_ERROR = "app_error"
    TIMEOUT = "timeout"
    UNAVAILABLE = "unavailable"


class BackendUnavailableError(RuntimeError):
    """Raised when a backend cannot accept work at all."""


@dataclass(slots=True, frozen=True)
class HealthResult:
    ok: bool
    enabled: bool = True
    state: BackendState = BackendState.CLOSED
    recent_error_rate: float | None = None
    p95_latency_ms: int | None = None
    message: str | None = None


@dataclass(slots=True, frozen=True)
class TaskPayload:
    task_id: str
    intent: str
    payload: dict[str, Any]
    created_by: str
    fallback_policy: str
    preferred_backend: str | None = None


@dataclass(slots=True, frozen=True)
class BackendResult:
    outcome: BackendOutcome
    payload: dict[str, Any] | None = None
    message: str | None = None
    details: dict[str, Any] = field(default_factory=dict)
    retryable: bool = False
    latency_ms: int | None = None


class Backend(Protocol):
    backend_id: str
    backend_type: str
    supports_intents: list[str]

    def health_check(self) -> HealthResult: ...

    def execute(self, task: TaskPayload, deadline_ms: int) -> BackendResult: ...
