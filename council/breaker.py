from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from council.backends import BackendState


@dataclass(slots=True, frozen=True)
class BreakerInput:
    current_state: BackendState
    consecutive_failures: int
    consecutive_successes: int
    recent_error_rate: float
    opened_at: datetime | None
    open_until: datetime | None
    half_open_probe_inflight: int
    failure_threshold: int
    success_threshold: int
    cooldown_seconds: int
    half_open_probe_limit: int
    error_rate_threshold: float | None = None
    min_error_samples: int = 0
    sample_count: int = 0
    avg_latency_ms: float | None = None
    latency_threshold_ms: int | None = None


@dataclass(slots=True, frozen=True)
class BreakerDecision:
    next_state: BackendState
    allow_request: bool
    consume_probe_slot: bool
    reason: str


def evaluate_breaker(inp: BreakerInput, now: datetime) -> BreakerDecision:
    recent_error_rate = max(inp.recent_error_rate, 0.0)

    if inp.current_state is BackendState.CLOSED:
        if inp.consecutive_failures >= inp.failure_threshold:
            return BreakerDecision(
                next_state=BackendState.OPEN,
                allow_request=False,
                consume_probe_slot=False,
                reason="failure threshold reached; opening breaker",
            )
        if (
            inp.error_rate_threshold is not None
            and inp.sample_count >= inp.min_error_samples
            and recent_error_rate >= inp.error_rate_threshold
        ):
            return BreakerDecision(
                next_state=BackendState.OPEN,
                allow_request=False,
                consume_probe_slot=False,
                reason=f"error rate {recent_error_rate:.3f} >= threshold {inp.error_rate_threshold}; opening breaker",
            )
        if (
            inp.error_rate_threshold is None
            and recent_error_rate >= 0.5
            and inp.consecutive_failures >= 2
        ):
            return BreakerDecision(
                next_state=BackendState.OPEN,
                allow_request=False,
                consume_probe_slot=False,
                reason="error rate elevated with repeated failures; opening breaker",
            )
        if (
            inp.latency_threshold_ms is not None
            and inp.avg_latency_ms is not None
            and inp.sample_count >= inp.min_error_samples
            and inp.avg_latency_ms > inp.latency_threshold_ms
        ):
            return BreakerDecision(
                next_state=BackendState.OPEN,
                allow_request=False,
                consume_probe_slot=False,
                reason=f"avg latency {inp.avg_latency_ms:.0f}ms exceeds threshold {inp.latency_threshold_ms}ms; opening breaker",
            )
        return BreakerDecision(
            next_state=BackendState.CLOSED,
            allow_request=True,
            consume_probe_slot=False,
            reason="breaker remains closed",
        )

    if inp.current_state is BackendState.OPEN:
        if inp.open_until is None or now >= inp.open_until:
            return BreakerDecision(
                next_state=BackendState.HALF_OPEN,
                allow_request=True,
                consume_probe_slot=True,
                reason="cooldown elapsed; allowing half-open probe",
            )
        return BreakerDecision(
            next_state=BackendState.OPEN,
            allow_request=False,
            consume_probe_slot=False,
            reason="breaker cooldown in progress",
        )

    if inp.consecutive_successes >= inp.success_threshold:
        return BreakerDecision(
            next_state=BackendState.CLOSED,
            allow_request=True,
            consume_probe_slot=False,
            reason="success threshold reached; closing breaker",
        )
    if inp.consecutive_failures >= 1:
        return BreakerDecision(
            next_state=BackendState.OPEN,
            allow_request=False,
            consume_probe_slot=False,
            reason="half-open probe failed; reopening breaker",
        )
    if inp.half_open_probe_inflight >= inp.half_open_probe_limit:
        return BreakerDecision(
            next_state=BackendState.HALF_OPEN,
            allow_request=False,
            consume_probe_slot=False,
            reason="half-open probe slot is full",
        )
    return BreakerDecision(
        next_state=BackendState.HALF_OPEN,
        allow_request=True,
        consume_probe_slot=True,
        reason="allowing half-open probe",
    )
