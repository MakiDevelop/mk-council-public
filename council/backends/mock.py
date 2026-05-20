from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from council.backends import (
    BackendOutcome,
    BackendResult,
    BackendState,
    BackendUnavailableError,
    HealthResult,
    TaskPayload,
)

DEFAULT_SUPPORTS_INTENTS = ["memory_read", "memory_write", "search"]


class MockBehavior(StrEnum):
    SUCCESS = "success"
    TIMEOUT = "timeout"
    UNAVAILABLE = "unavailable"
    ERROR = "error"
    FLAKY = "flaky"


@dataclass(slots=True)
class MockBackend:
    backend_id: str = "mock-memory"
    backend_type: str = "mock"
    behavior: MockBehavior = MockBehavior.SUCCESS
    success_payload: dict[str, Any] | None = None
    error_message: str = "mock backend reported an application error"
    timeout_padding_ms: int = 25
    supports_intents: list[str] | None = None
    _lock: threading.Lock = field(init=False, repr=False)
    _calls: int = field(init=False, default=0, repr=False)

    def __post_init__(self) -> None:
        if self.supports_intents is None:
            self.supports_intents = list(DEFAULT_SUPPORTS_INTENTS)
        self._lock = threading.Lock()
        self._calls = 0

    def health_check(self) -> HealthResult:
        if self.behavior is MockBehavior.UNAVAILABLE:
            return HealthResult(
                ok=False,
                state=BackendState.OPEN,
                recent_error_rate=1.0,
                p95_latency_ms=None,
                message="mock backend is unavailable",
            )
        if self.behavior is MockBehavior.FLAKY:
            return HealthResult(
                ok=True,
                state=BackendState.HALF_OPEN,
                recent_error_rate=0.5,
                p95_latency_ms=200,
                message="mock backend is flaky",
            )
        if self.behavior is MockBehavior.TIMEOUT:
            return HealthResult(
                ok=True,
                state=BackendState.HALF_OPEN,
                recent_error_rate=0.25,
                p95_latency_ms=250,
                message="mock backend is slow",
            )
        if self.behavior is MockBehavior.ERROR:
            return HealthResult(
                ok=True,
                state=BackendState.CLOSED,
                recent_error_rate=0.4,
                p95_latency_ms=45,
                message="mock backend is returning app errors",
            )
        return HealthResult(
            ok=True,
            state=BackendState.CLOSED,
            recent_error_rate=0.0,
            p95_latency_ms=12,
            message="mock backend healthy",
        )

    def _next_behavior(self) -> MockBehavior:
        if self.behavior is not MockBehavior.FLAKY:
            return self.behavior
        with self._lock:
            self._calls += 1
            return MockBehavior.SUCCESS if self._calls % 2 == 1 else MockBehavior.ERROR

    def _success_payload(self, task: TaskPayload) -> dict[str, Any]:
        if self.success_payload is not None:
            return dict(self.success_payload)
        return {
            "backend_id": self.backend_id,
            "intent": task.intent,
            "echo": task.payload,
        }

    def execute(self, task: TaskPayload, deadline_ms: int) -> BackendResult:
        behavior = self._next_behavior()
        started_at = time.monotonic()

        if behavior is MockBehavior.UNAVAILABLE:
            raise BackendUnavailableError("mock backend unavailable before execute")
        if behavior is MockBehavior.TIMEOUT:
            time.sleep(max(deadline_ms + self.timeout_padding_ms, 1) / 1000)
            latency_ms = int((time.monotonic() - started_at) * 1000)
            return BackendResult(
                outcome=BackendOutcome.TIMEOUT,
                message="mock backend exceeded deadline",
                details={"deadline_ms": deadline_ms},
                retryable=True,
                latency_ms=latency_ms,
            )
        if behavior is MockBehavior.ERROR:
            latency_ms = int((time.monotonic() - started_at) * 1000)
            return BackendResult(
                outcome=BackendOutcome.APP_ERROR,
                message=self.error_message,
                details={"reason": "mock_error"},
                retryable=False,
                latency_ms=latency_ms,
            )

        latency_ms = int((time.monotonic() - started_at) * 1000)
        return BackendResult(
            outcome=BackendOutcome.SUCCESS,
            payload=self._success_payload(task),
            latency_ms=latency_ms,
        )
