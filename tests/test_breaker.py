from __future__ import annotations

from datetime import datetime, timedelta, timezone

from council.backends import BackendState
from council.breaker import BreakerInput, evaluate_breaker


def _now() -> datetime:
    return datetime(2026, 4, 7, 12, 0, 0, tzinfo=timezone.utc)


def _input(**overrides: object) -> BreakerInput:
    base = {
        "current_state": BackendState.CLOSED,
        "consecutive_failures": 0,
        "consecutive_successes": 0,
        "recent_error_rate": 0.0,
        "opened_at": None,
        "open_until": None,
        "half_open_probe_inflight": 0,
        "failure_threshold": 3,
        "success_threshold": 2,
        "cooldown_seconds": 60,
        "half_open_probe_limit": 1,
        "error_rate_threshold": None,
        "min_error_samples": 5,
        "sample_count": 0,
    }
    base.update(overrides)
    return BreakerInput(**base)


def test_closed_stays_closed_when_healthy() -> None:
    decision = evaluate_breaker(_input(), _now())

    assert decision.next_state is BackendState.CLOSED
    assert decision.allow_request is True
    assert decision.consume_probe_slot is False


def test_closed_opens_after_failure_threshold() -> None:
    decision = evaluate_breaker(_input(consecutive_failures=3), _now())

    assert decision.next_state is BackendState.OPEN
    assert decision.allow_request is False
    assert decision.consume_probe_slot is False


def test_closed_opens_on_high_error_rate_with_repeated_failures() -> None:
    decision = evaluate_breaker(
        _input(consecutive_failures=2, recent_error_rate=0.6),
        _now(),
    )

    assert decision.next_state is BackendState.OPEN
    assert decision.allow_request is False


def test_closed_opens_on_pure_error_rate_when_min_samples_met() -> None:
    """sustained degradation: high error_rate + enough samples → OPEN"""
    decision = evaluate_breaker(
        _input(
            sample_count=6,
            recent_error_rate=0.42,
            error_rate_threshold=0.4,
            min_error_samples=5,
        ),
        _now(),
    )

    assert decision.next_state is BackendState.OPEN
    assert decision.allow_request is False
    assert "error rate" in decision.reason


def test_closed_stays_closed_during_cold_start() -> None:
    """cold start guard: high error_rate but not enough samples → stay CLOSED"""
    decision = evaluate_breaker(
        _input(
            sample_count=2,
            recent_error_rate=1.0,
            error_rate_threshold=0.4,
            min_error_samples=5,
        ),
        _now(),
    )

    assert decision.next_state is BackendState.CLOSED
    assert decision.allow_request is True


def test_legacy_hybrid_rule_when_threshold_not_configured() -> None:
    """backward compat: error_rate_threshold=None → use old 0.5+consecutive>=2 rule"""
    decision = evaluate_breaker(
        _input(
            sample_count=10,
            consecutive_failures=2,
            recent_error_rate=0.6,
            error_rate_threshold=None,
        ),
        _now(),
    )

    assert decision.next_state is BackendState.OPEN
    assert decision.allow_request is False


def test_open_stays_open_before_cooldown_expires() -> None:
    now = _now()
    decision = evaluate_breaker(
        _input(
            current_state=BackendState.OPEN,
            open_until=now + timedelta(seconds=10),
        ),
        now,
    )

    assert decision.next_state is BackendState.OPEN
    assert decision.allow_request is False
    assert decision.consume_probe_slot is False


def test_open_becomes_half_open_after_cooldown() -> None:
    now = _now()
    decision = evaluate_breaker(
        _input(
            current_state=BackendState.OPEN,
            open_until=now - timedelta(seconds=1),
        ),
        now,
    )

    assert decision.next_state is BackendState.HALF_OPEN
    assert decision.allow_request is True
    assert decision.consume_probe_slot is True


def test_half_open_closes_after_success_threshold() -> None:
    decision = evaluate_breaker(
        _input(
            current_state=BackendState.HALF_OPEN,
            consecutive_successes=2,
        ),
        _now(),
    )

    assert decision.next_state is BackendState.CLOSED
    assert decision.allow_request is True
    assert decision.consume_probe_slot is False


def test_half_open_reopens_after_failure() -> None:
    decision = evaluate_breaker(
        _input(
            current_state=BackendState.HALF_OPEN,
            consecutive_failures=1,
        ),
        _now(),
    )

    assert decision.next_state is BackendState.OPEN
    assert decision.allow_request is False
    assert decision.consume_probe_slot is False


def test_half_open_blocks_when_probe_limit_is_full() -> None:
    decision = evaluate_breaker(
        _input(
            current_state=BackendState.HALF_OPEN,
            half_open_probe_inflight=1,
            half_open_probe_limit=1,
        ),
        _now(),
    )

    assert decision.next_state is BackendState.HALF_OPEN
    assert decision.allow_request is False
    assert decision.consume_probe_slot is False


def test_closed_opens_when_latency_exceeds_threshold() -> None:
    decision = evaluate_breaker(
        _input(avg_latency_ms=6000.0, latency_threshold_ms=5000, sample_count=5),
        _now(),
    )

    assert decision.next_state is BackendState.OPEN
    assert decision.allow_request is False
    assert "latency" in decision.reason


def test_closed_stays_closed_when_latency_below_threshold() -> None:
    decision = evaluate_breaker(
        _input(avg_latency_ms=3000.0, latency_threshold_ms=5000),
        _now(),
    )

    assert decision.next_state is BackendState.CLOSED
    assert decision.allow_request is True


def test_closed_stays_closed_when_latency_threshold_not_set() -> None:
    decision = evaluate_breaker(
        _input(avg_latency_ms=9000.0, latency_threshold_ms=None),
        _now(),
    )

    assert decision.next_state is BackendState.CLOSED
    assert decision.allow_request is True


def test_closed_stays_closed_when_latency_data_missing() -> None:
    decision = evaluate_breaker(
        _input(avg_latency_ms=None, latency_threshold_ms=5000),
        _now(),
    )

    assert decision.next_state is BackendState.CLOSED
    assert decision.allow_request is True
