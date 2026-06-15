from __future__ import annotations
import argparse
import json
import os
import sqlite3
import sys
import threading
import time
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse
from uuid import uuid4
from council.backends import Backend, BackendOutcome, BackendResult, BackendState, BackendUnavailableError, TaskPayload
from council.backends.mock import MockBackend, MockBehavior
from council.breaker import BreakerDecision, BreakerInput, evaluate_breaker
from council.db import Database, init_db
from council.envelope import ErrorCategory, NextAction, build_error_response, build_success_response
MAX_REQUEST_BYTES = 1024 * 1024
DEFAULT_HOST = '127.0.0.1'
DEFAULT_PORT = 18791
DEFAULT_BYPASS_THRESHOLD = 2
DEFAULT_MOCK_BACKEND_ID = 'mock-memory'
_BREAKER_POLICY_DEFAULTS: dict[str, float | int | None] = {'ewma_alpha': 0.2, 'error_rate_threshold': None, 'min_error_samples': 5, 'latency_threshold_ms': None, 'failure_threshold': None}
_BREAKER_POLICY_OVERRIDES: dict[str, dict[str, float | int | None]] = {'mem0': {'ewma_alpha': 0.35, 'error_rate_threshold': 0.4, 'min_error_samples': 5, 'latency_threshold_ms': 30000, 'failure_threshold': 10}, 'ollama': {'ewma_alpha': 0.35, 'error_rate_threshold': 0.4, 'min_error_samples': 5, 'latency_threshold_ms': 30000}}
_ISO_8601_UTC = '%Y-%m-%dT%H:%M:%SZ'
_RISK_LEVELS = ('low', 'medium', 'high', 'critical')
_DECISION_STATUSES = ('proposed', 'under_review', 'ratified', 'in_effect', 'superseded', 'revoked')
_REVIEW_POSITIONS = ('approve', 'oppose', 'conditional_approve')

def _breaker_policy(backend_id: str) -> dict[str, float | int | None]:
    return {**_BREAKER_POLICY_DEFAULTS, **_BREAKER_POLICY_OVERRIDES.get(backend_id, {})}

def _serialize_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))

def _decode_json(value: str | None) -> Any:
    if value is None:
        return None
    return json.loads(value)

def _now_text() -> str:
    return _format_timestamp(_utc_now())

def _utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)

def _format_timestamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).replace(microsecond=0).strftime(_ISO_8601_UTC)

def _parse_timestamp(value: str | None) -> datetime | None:
    if value is None:
        return None
    return datetime.strptime(value, _ISO_8601_UTC).replace(tzinfo=timezone.utc)

def _risk_rank(risk_level: str) -> int:
    return _RISK_LEVELS.index(risk_level)

def _max_risk(left: str, right: str) -> str:
    return left if _risk_rank(left) >= _risk_rank(right) else right

def _json_text_contains(value: Any, needles: tuple[str, ...]) -> bool:
    haystack = json.dumps(value, ensure_ascii=False).lower()
    return any(needle in haystack for needle in needles)

def _classify_risk(requested_risk: str, proposal: Mapping[str, Any]) -> str:
    risk_level = requested_risk
    if _json_text_contains(proposal, ('production', 'prod', 'deploy', 'migration', 'database', 'secrets')):
        risk_level = _max_risk(risk_level, 'high')
    if _json_text_contains(proposal, ('irreversible', 'delete production', 'drop table', 'credential leak')):
        risk_level = _max_risk(risk_level, 'critical')
    return risk_level

def _envelope_dict(category: ErrorCategory, *, message: str, next_action: NextAction, http_status: HTTPStatus=HTTPStatus.OK, backend: str | None=None, breaker_state: str | None=None, retryable: bool=False, suggested_backends: list[str] | None=None, details: dict[str, Any] | None=None, **extra: Any) -> tuple[int, dict[str, Any]]:
    return (http_status, build_error_response(category, message=message, next_action=next_action, retryable=retryable, backend=backend, breaker_state=breaker_state, suggested_backends=suggested_backends, details=details, **extra))

def _invalid_argument(message: str, *, details: dict[str, Any] | None=None, http_status: HTTPStatus=HTTPStatus.BAD_REQUEST) -> tuple[int, dict[str, Any]]:
    return _envelope_dict(ErrorCategory.INVALID_ARGUMENT, message=message, next_action=NextAction.REVISE_INPUT, details=details, http_status=http_status)

def _internal_error(message: str) -> tuple[int, dict[str, Any]]:
    return _envelope_dict(ErrorCategory.INTERNAL_ERROR, message=message, next_action=NextAction.STOP_AND_SURFACE)

def _backend_error_json(category: ErrorCategory, *, backend_id: str, message: str, retryable: bool, details: dict[str, Any] | None=None) -> str:
    return _serialize_json(build_error_response(category, message=message, next_action=NextAction.STOP_AND_SURFACE, backend=backend_id, retryable=retryable, details=details)['error'])

class CouncilRuntime:

    def __init__(self, db_path: str | Path, *, backends: list[Backend] | None=None, bypass_failure_threshold: int=DEFAULT_BYPASS_THRESHOLD) -> None:
        self.db_path = Path(db_path)
        self.db = Database(self.db_path)
        self.backends = {backend.backend_id: backend for backend in backends or [MockBackend()]}
        self.bypass_failure_threshold = max(1, bypass_failure_threshold)
        self._lock = threading.Lock()
        self._consecutive_council_failures = 0
        self.startup_error: str | None = None
        self._sync_backends_to_db()
        self._sync_routing_rules_to_db()

    def close(self) -> None:
        self.db.close()

    def _db_backend_type(self, backend_type: str) -> str:
        if backend_type == 'mock':
            return 'local'
        if backend_type == 'subprocess':
            return 'cli'
        return backend_type

    def _sync_backends_to_db(self) -> None:
        now_text = _now_text()
        with self.db.session() as connection:
            for backend in self.backends.values():
                connection.execute('INSERT INTO backends ( backend_id, backend_type, enabled, priority, supports_intents, config_json, created_at, updated_at ) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(backend_id) DO UPDATE SET backend_type = excluded.backend_type, enabled = excluded.enabled, priority = excluded.priority, supports_intents = excluded.supports_intents, config_json = excluded.config_json, updated_at = excluded.updated_at', (backend.backend_id, self._db_backend_type(backend.backend_type), 1, 100, _serialize_json(backend.supports_intents), _serialize_json({'driver': backend.backend_type}), now_text, now_text))

    def _sync_routing_rules_to_db(self) -> None:
        now_text = _now_text()
        rank_counter: dict[str, int] = {}
        with self.db.session() as connection:
            existing = connection.execute('SELECT COUNT(*) AS count FROM routing_rules').fetchone()
            if existing is not None and int(existing['count']) > 0:
                return
            for backend in self.backends.values():
                for intent in backend.supports_intents:
                    rank = rank_counter.get(intent, 0) + 1
                    rank_counter[intent] = rank
                    connection.execute('INSERT OR IGNORE INTO routing_rules ( intent, backend_id, rank, created_at ) VALUES (?, ?, ?, ?)', (intent, backend.backend_id, rank, now_text))

    def _load_breaker_row(self, connection: sqlite3.Connection, backend_id: str) -> sqlite3.Row:
        policy = _breaker_policy(backend_id)
        failure_threshold = policy.get('failure_threshold') or 3
        connection.execute('INSERT INTO breaker_state ( backend_id, state, opened_at, open_until, error_rate_threshold, min_error_samples, ewma_alpha, latency_threshold_ms, failure_threshold, reason_json, updated_at ) VALUES (?, ?, NULL, NULL, ?, ?, ?, ?, ?, NULL, ?) ON CONFLICT(backend_id) DO UPDATE SET latency_threshold_ms = CASE WHEN breaker_state.latency_threshold_ms IS NULL THEN excluded.latency_threshold_ms ELSE breaker_state.latency_threshold_ms END, failure_threshold = CASE WHEN excluded.failure_threshold > breaker_state.failure_threshold THEN excluded.failure_threshold ELSE breaker_state.failure_threshold END, updated_at = excluded.updated_at', (backend_id, BackendState.CLOSED.value, policy['error_rate_threshold'], policy['min_error_samples'], policy['ewma_alpha'], policy['latency_threshold_ms'], failure_threshold, _now_text()))
        row = connection.execute('SELECT * FROM breaker_state WHERE backend_id = ?', (backend_id,)).fetchone()
        if row is None:
            raise RuntimeError(f'breaker_state row missing for backend {backend_id}')
        return row

    def _load_backend_health_row(self, connection: sqlite3.Connection, backend_id: str) -> sqlite3.Row | None:
        try:
            return connection.execute('SELECT * FROM backend_health WHERE backend_id = ?', (backend_id,)).fetchone()
        except sqlite3.DatabaseError:
            return None

    def _breaker_input_from_rows(self, breaker_row: sqlite3.Row, health_row: sqlite3.Row | None) -> BreakerInput:
        latency_threshold_raw = breaker_row['latency_threshold_ms'] if 'latency_threshold_ms' in breaker_row.keys() else None
        return BreakerInput(current_state=BackendState(breaker_row['state']), consecutive_failures=int(health_row['consecutive_failures']) if health_row is not None else 0, consecutive_successes=int(health_row['consecutive_successes']) if health_row is not None else 0, recent_error_rate=float(health_row['recent_error_rate']) if health_row is not None else 0.0, opened_at=_parse_timestamp(breaker_row['opened_at']), open_until=_parse_timestamp(breaker_row['open_until']), half_open_probe_inflight=int(breaker_row['half_open_probe_inflight']), failure_threshold=int(breaker_row['failure_threshold']), success_threshold=int(breaker_row['success_threshold']), cooldown_seconds=int(breaker_row['cooldown_seconds']), half_open_probe_limit=int(breaker_row['half_open_probe_limit']), error_rate_threshold=float(breaker_row['error_rate_threshold']) if breaker_row['error_rate_threshold'] is not None else None, min_error_samples=int(breaker_row['min_error_samples']), sample_count=int(health_row['sample_count']) if health_row is not None else 0, avg_latency_ms=float(health_row['avg_latency_ms']) if health_row is not None and health_row['avg_latency_ms'] is not None else None, latency_threshold_ms=int(latency_threshold_raw) if latency_threshold_raw is not None else None)

    def _apply_breaker_decision(self, connection: sqlite3.Connection, *, backend_id: str, breaker_row: sqlite3.Row, decision: BreakerDecision, now: datetime) -> None:
        current_state = BackendState(breaker_row['state'])
        current_inflight = int(breaker_row['half_open_probe_inflight'])
        next_state = decision.next_state
        next_inflight = current_inflight
        opened_at = breaker_row['opened_at']
        open_until = breaker_row['open_until']
        reason_json = breaker_row['reason_json']
        if next_state is BackendState.OPEN:
            opened_at = _format_timestamp(now)
            open_until = _format_timestamp(now + timedelta(seconds=int(breaker_row['cooldown_seconds'])))
            next_inflight = 0
        elif next_state is BackendState.CLOSED:
            opened_at = None
            open_until = None
            next_inflight = 0
        elif current_state is not BackendState.HALF_OPEN:
            next_inflight = 0
            if opened_at is None:
                opened_at = _format_timestamp(now)
        if decision.consume_probe_slot:
            next_inflight += 1
        if next_state is not current_state:
            reason_json = _serialize_json({'reason': decision.reason, 'from_state': current_state.value, 'to_state': next_state.value, 'evaluated_at': _format_timestamp(now)})
        connection.execute('UPDATE breaker_state SET state = ?, opened_at = ?, open_until = ?, half_open_probe_inflight = ?, reason_json = ?, updated_at = ? WHERE backend_id = ?', (next_state.value, opened_at, open_until, next_inflight, reason_json, _format_timestamp(now), backend_id))

    def _refresh_breaker_state(self, connection: sqlite3.Connection, backend_id: str, *, now: datetime, reserve_probe_slot: bool) -> BreakerDecision:
        breaker_row = self._load_breaker_row(connection, backend_id)
        health_row = self._load_backend_health_row(connection, backend_id)
        decision = evaluate_breaker(self._breaker_input_from_rows(breaker_row, health_row), now)
        if not reserve_probe_slot and decision.consume_probe_slot:
            decision = BreakerDecision(next_state=decision.next_state, allow_request=decision.allow_request, consume_probe_slot=False, reason=decision.reason)
        if decision.next_state is not BackendState(breaker_row['state']) or decision.consume_probe_slot:
            self._apply_breaker_decision(connection, backend_id=backend_id, breaker_row=breaker_row, decision=decision, now=now)
        return decision

    def _evaluate_backend_breaker(self, backend_id: str) -> BreakerDecision:
        now = _utc_now()
        with self.db.session() as connection:
            return self._refresh_breaker_state(connection, backend_id, now=now, reserve_probe_slot=True)

    def _release_half_open_probe_slot(self, backend_id: str) -> None:
        now_text = _now_text()
        try:
            with self.db.session() as connection:
                row = connection.execute('SELECT state, half_open_probe_inflight FROM breaker_state WHERE backend_id = ?', (backend_id,)).fetchone()
                if row is None:
                    return
                inflight = int(row['half_open_probe_inflight'])
                if inflight <= 0:
                    return
                next_inflight = max(inflight - 1, 0) if row['state'] == BackendState.HALF_OPEN.value else 0
                connection.execute('UPDATE breaker_state SET half_open_probe_inflight = ?, updated_at = ? WHERE backend_id = ?', (next_inflight, now_text, backend_id))
        except Exception as exc:
            print(f'mk-council: failed to release breaker probe slot for {backend_id}: {exc}', file=sys.stderr, flush=True)

    def _record_health_outcome(self, backend_id: str, *, ok: bool, latency_ms: int | None=None, error_category: str | None=None) -> None:
        now = _utc_now()
        now_text = _format_timestamp(now)
        error_sample = 0.0 if ok else 1.0
        try:
            with self.db.session() as connection:
                breaker_row = self._load_breaker_row(connection, backend_id)
                ewma_alpha = float(breaker_row['ewma_alpha'])
                ewma_keep = 1.0 - ewma_alpha
                params = {'backend_id': backend_id, 'now_text': now_text, 'last_ok_at': now_text if ok else None, 'last_error_at': None if ok else now_text, 'consecutive_failures': 0 if ok else 1, 'consecutive_successes': 1 if ok else 0, 'sample_count': 1, 'recent_error_rate': error_sample * ewma_alpha, 'avg_latency_ms': float(latency_ms) if ok and latency_ms is not None else None, 'error_category': None if ok else error_category, 'error_sample': error_sample, 'ok_int': 1 if ok else 0, 'ewma_alpha': ewma_alpha, 'ewma_keep': ewma_keep}
                connection.execute('INSERT INTO backend_health ( backend_id, last_check_at, last_ok_at, last_error_at, consecutive_failures, consecutive_successes, sample_count, recent_error_rate, avg_latency_ms, p95_latency_ms, last_error_category, last_error_json, updated_at ) VALUES ( :backend_id, :now_text, :last_ok_at, :last_error_at, :consecutive_failures, :consecutive_successes, :sample_count, :recent_error_rate, :avg_latency_ms, NULL, :error_category, NULL, :now_text ) ON CONFLICT(backend_id) DO UPDATE SET last_check_at = excluded.last_check_at, last_ok_at = CASE WHEN :ok_int = 1 THEN excluded.last_ok_at ELSE backend_health.last_ok_at END, last_error_at = CASE WHEN :ok_int = 1 THEN backend_health.last_error_at ELSE excluded.last_error_at END, consecutive_failures = CASE WHEN :ok_int = 1 THEN 0 ELSE backend_health.consecutive_failures + 1 END, consecutive_successes = CASE WHEN :ok_int = 1 THEN backend_health.consecutive_successes + 1 ELSE 0 END, sample_count = COALESCE(backend_health.sample_count, 0) + 1, recent_error_rate = (COALESCE(backend_health.recent_error_rate, 0.0) * :ewma_keep) + (:error_sample * :ewma_alpha), avg_latency_ms = CASE WHEN :ok_int = 0 OR excluded.avg_latency_ms IS NULL THEN backend_health.avg_latency_ms WHEN backend_health.avg_latency_ms IS NULL THEN excluded.avg_latency_ms ELSE (backend_health.avg_latency_ms * :ewma_keep) + (excluded.avg_latency_ms * :ewma_alpha) END, p95_latency_ms = backend_health.p95_latency_ms, last_error_category = CASE WHEN :ok_int = 1 THEN backend_health.last_error_category ELSE excluded.last_error_category END, last_error_json = backend_health.last_error_json, updated_at = excluded.updated_at', params)
                self._refresh_breaker_state(connection, backend_id, now=now, reserve_probe_slot=False)
        except Exception as exc:
            print(f'mk-council: failed to record backend health for {backend_id}: {exc}', file=sys.stderr, flush=True)

    def _increment_council_failure(self, message: str) -> tuple[int, dict[str, Any]]:
        with self._lock:
            self._consecutive_council_failures += 1
            count = self._consecutive_council_failures
        category = ErrorCategory.BYPASS_RECOMMENDED if count >= self.bypass_failure_threshold else ErrorCategory.COUNCIL_UNAVAILABLE
        return _envelope_dict(category, message=message, next_action=NextAction.CHOOSE_FALLBACK, retryable=True, details={'consecutive_failures': count})

    def _reset_council_failures(self) -> None:
        with self._lock:
            self._consecutive_council_failures = 0

    def _ensure_council_available(self) -> tuple[int, dict[str, Any]] | None:
        if self.startup_error is not None:
            return self._increment_council_failure(self.startup_error)
        try:
            self.db.fetchone('SELECT 1')
        except sqlite3.DatabaseError as exc:
            return self._increment_council_failure(f'sqlite failure during health check: {exc}')
        self._reset_council_failures()
        return None

    def _route_backend(self, intent: str, preferred_backend: str | None, fallback_policy: str) -> tuple[Backend | None, BreakerDecision | None, tuple[int, dict[str, Any]] | None]:
        if preferred_backend is not None:
            backend = self.backends.get(preferred_backend)
            if backend is None:
                return (None, None, _envelope_dict(ErrorCategory.ROUTING_ERROR, message='preferred_backend is unknown', next_action=NextAction.REVISE_INPUT, details={'preferred_backend': preferred_backend}))
            if intent not in backend.supports_intents:
                return (None, None, _envelope_dict(ErrorCategory.ROUTING_ERROR, message='preferred_backend does not support intent', next_action=NextAction.CHOOSE_FALLBACK, details={'preferred_backend': preferred_backend, 'intent': intent}))
            try:
                decision = self._evaluate_backend_breaker(preferred_backend)
            except Exception as exc:
                return (None, None, self._increment_council_failure(f'breaker evaluation failed for {preferred_backend}: {exc}'))
            if not decision.allow_request:
                if fallback_policy == 'strict':
                    return (None, None, _envelope_dict(ErrorCategory.BACKEND_UNAVAILABLE, message=f'preferred backend breaker {decision.next_state.value}', next_action=NextAction.CHOOSE_FALLBACK, backend=preferred_backend, breaker_state=decision.next_state.value, retryable=True, details={'breaker_state': decision.next_state.value}))
            elif decision.consume_probe_slot and fallback_policy != 'strict':
                self._release_half_open_probe_slot(preferred_backend)
            else:
                return (backend, decision, None)
        skip_backend_id = preferred_backend if preferred_backend is not None else None
        has_supported_backend = False
        try:
            with self.db.session() as connection:
                try:
                    routing_rules = connection.execute('SELECT backend_id, enabled, breaker_state, recent_error_rate, p95_latency_ms FROM backend_routing_view WHERE intent = ? ORDER BY rank ASC, CASE WHEN recent_error_rate IS NULL THEN 1 ELSE 0 END, recent_error_rate ASC, CASE WHEN p95_latency_ms IS NULL THEN 1 ELSE 0 END, p95_latency_ms ASC', (intent,)).fetchall()
                except sqlite3.OperationalError:
                    routing_rules = connection.execute('SELECT rr.backend_id, COALESCE(b.enabled, 1) AS enabled FROM routing_rules AS rr LEFT JOIN backends AS b ON b.backend_id = rr.backend_id WHERE rr.intent = ? ORDER BY rr.rank ASC', (intent,)).fetchall()
        except Exception as exc:
            return (None, None, self._increment_council_failure(f'routing lookup failed for {intent}: {exc}'))
        candidate_rows = routing_rules or [{'backend_id': backend.backend_id, 'enabled': 1} for backend in self.backends.values() if intent in backend.supports_intents]
        for row in candidate_rows:
            backend_id = str(row['backend_id'])
            backend = self.backends.get(backend_id)
            if backend is None:
                continue
            if not bool(row['enabled']):
                continue
            if intent not in backend.supports_intents:
                continue
            has_supported_backend = True
            if backend_id == skip_backend_id:
                continue
            try:
                decision = self._evaluate_backend_breaker(backend_id)
            except Exception as exc:
                return (None, None, self._increment_council_failure(f'breaker evaluation failed for {backend_id}: {exc}'))
            if decision.allow_request:
                return (backend, decision, None)
        if has_supported_backend:
            return (None, None, _envelope_dict(ErrorCategory.BYPASS_RECOMMENDED, message='all backends for this intent are circuit-open', next_action=NextAction.BYPASS_COUNCIL, details={'intent': intent}))
        return (None, None, _envelope_dict(ErrorCategory.ROUTING_ERROR, message='no backend supports intent', next_action=NextAction.CHOOSE_FALLBACK, details={'intent': intent}))

    def _invoke_request(self, request: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
        council_error = self._ensure_council_available()
        if council_error is not None:
            return council_error
        intent = request.get('intent')
        if not isinstance(intent, str):
            return _invalid_argument('intent must be a string')
        payload = request.get('payload', {})
        if not isinstance(payload, Mapping):
            return _invalid_argument('payload must be an object')
        deadline_ms = request.get('deadline_ms', 9000)
        if isinstance(deadline_ms, bool) or not isinstance(deadline_ms, int) or deadline_ms <= 0:
            return _invalid_argument('deadline_ms must be a positive integer')
        preferred_backend = request.get('preferred_backend')
        if preferred_backend is not None and (not isinstance(preferred_backend, str)):
            return _invalid_argument('preferred_backend must be a string or null')
        fallback_policy = request.get('fallback_policy', 'allow_fallback')
        if not isinstance(fallback_policy, str):
            return _invalid_argument('fallback_policy must be a string')
        created_by = request.get('created_by', 'claude_code')
        if not isinstance(created_by, str):
            return _invalid_argument('created_by must be a string')
        backend, decision, routing_error = self._route_backend(intent, preferred_backend, fallback_policy)
        if routing_error is not None:
            return routing_error
        assert backend is not None
        assert decision is not None
        task = TaskPayload(task_id='', intent=intent, payload=dict(payload), created_by=created_by, fallback_policy=fallback_policy, preferred_backend=preferred_backend)
        started_at = time.monotonic()
        try:
            try:
                result = backend.execute(task, deadline_ms)
            except BackendUnavailableError as exc:
                result = BackendResult(outcome=BackendOutcome.UNAVAILABLE, message=str(exc), details={'state': BackendState.OPEN.value}, retryable=True)
            except Exception as exc:
                result = BackendResult(outcome=BackendOutcome.APP_ERROR, message=str(exc))
        finally:
            elapsed_ms = int((time.monotonic() - started_at) * 1000)
            self._record_health_outcome(backend.backend_id, ok='result' in locals() and result.outcome is BackendOutcome.SUCCESS, latency_ms=result.latency_ms if 'result' in locals() and result.latency_ms is not None else elapsed_ms, error_category=None if 'result' in locals() and result.outcome is BackendOutcome.SUCCESS else result.outcome.value if 'result' in locals() else 'app_error')
            if decision.consume_probe_slot:
                self._release_half_open_probe_slot(backend.backend_id)
        self._reset_council_failures()
        if result.outcome is BackendOutcome.SUCCESS:
            return (HTTPStatus.OK, build_success_response(result=result.payload, selected_backend=backend.backend_id))
        if result.outcome is BackendOutcome.TIMEOUT:
            return _envelope_dict(ErrorCategory.BACKEND_TIMEOUT, message=result.message or 'backend timed out', next_action=NextAction.CHOOSE_FALLBACK, backend=backend.backend_id, retryable=True, details=result.details)
        if result.outcome is BackendOutcome.UNAVAILABLE:
            return _envelope_dict(ErrorCategory.BACKEND_UNAVAILABLE, message=result.message or 'backend unavailable', next_action=NextAction.CHOOSE_FALLBACK, backend=backend.backend_id, retryable=True, details=result.details)
        return _envelope_dict(ErrorCategory.BACKEND_ERROR, message=result.message or 'backend error', next_action=NextAction.STOP_AND_SURFACE, backend=backend.backend_id, retryable=result.retryable, details=result.details)

    def _list_backends_request(self, request: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
        intent = request.get('intent')
        if intent is not None and (not isinstance(intent, str)):
            return _invalid_argument('intent must be a string or null')
        backends_view: list[dict[str, Any]] = []
        routing_hints: dict[str, dict[str, Any]] = {}
        try:
            with self.db.session() as connection:
                routing_rows = connection.execute('SELECT rr.intent, rr.backend_id, rr.rank, COALESCE(bs.state, ?) AS breaker_state, bh.recent_error_rate, bh.p95_latency_ms FROM routing_rules AS rr LEFT JOIN breaker_state AS bs ON bs.backend_id = rr.backend_id LEFT JOIN backend_health AS bh ON bh.backend_id = rr.backend_id WHERE (? IS NULL OR rr.intent = ?) ORDER BY rr.intent ASC, rr.rank ASC', (BackendState.CLOSED.value, intent, intent)).fetchall()
                backend_enabled = {str(row['backend_id']): bool(row['enabled']) for row in connection.execute('SELECT backend_id, enabled FROM backends').fetchall()}
                per_backend_routing: dict[str, list[dict[str, Any]]] = {}
                for row in routing_rows:
                    rule = {'intent': row['intent'], 'rank': int(row['rank']), 'breaker_state': row['breaker_state'], 'recent_error_rate': float(row['recent_error_rate']) if row['recent_error_rate'] is not None else None, 'p95_latency_ms': row['p95_latency_ms']}
                    backend_id = str(row['backend_id'])
                    per_backend_routing.setdefault(backend_id, []).append(rule)
                    hint = routing_hints.setdefault(str(row['intent']), {'primary_backend_id': backend_id, 'fallback_backend_ids': []})
                    if hint['primary_backend_id'] != backend_id:
                        hint['fallback_backend_ids'].append(backend_id)
                for backend in self.backends.values():
                    backend_routing = per_backend_routing.get(backend.backend_id, [])
                    if intent is not None and (not backend_routing):
                        continue
                    breaker_row = connection.execute('SELECT state, open_until FROM breaker_state WHERE backend_id = ?', (backend.backend_id,)).fetchone()
                    backends_view.append({'backend_id': backend.backend_id, 'backend_type': backend.backend_type, 'enabled': backend_enabled.get(backend.backend_id, True), 'supports_intents': backend.supports_intents, 'state': breaker_row['state'] if breaker_row is not None else BackendState.CLOSED.value, 'open_until': breaker_row['open_until'] if breaker_row is not None else None, 'routing': backend_routing})
        except Exception as exc:
            return self._increment_council_failure(f'list_backends failed: {exc}')
        return (HTTPStatus.OK, {'ok': True, 'backends': backends_view, 'routing_hints': routing_hints})

    def _record_dissent_request(self, request: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
        source_agent = request.get('source_agent')
        if source_agent is None:
            source_agent = request.get('dissenter')
        if not isinstance(source_agent, str) or not source_agent.strip():
            return _invalid_argument('source_agent is required')
        reason = request.get('reason')
        if not isinstance(reason, str) or not reason.strip():
            return _invalid_argument('reason is required')
        proposed_action = request.get('proposed_action')
        if not isinstance(proposed_action, str) or not proposed_action.strip():
            return _invalid_argument('proposed_action is required')
        target_plan = request.get('target_plan')
        if target_plan is not None:
            if not isinstance(target_plan, str):
                return _invalid_argument('target_plan must be a string or null')
            target_plan = target_plan.strip() or None
        valid_levels = ('low', 'medium', 'high', 'critical')
        severity = request.get('severity', request.get('risk_tier', 'medium'))
        if not isinstance(severity, str) or severity not in valid_levels:
            return _invalid_argument(f'severity must be one of {valid_levels}', details={'severity': severity})
        dissent_id = f'dis_{uuid4().hex}'
        now_text = _now_text()
        try:
            with self.db.session() as connection:
                connection.execute('INSERT INTO dissent_queue ( dissent_id, source_agent, target_plan, severity, reason, proposed_action, status, created_at, updated_at ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)', (dissent_id, source_agent.strip(), target_plan, severity, reason.strip(), proposed_action.strip(), 'open', now_text, now_text))
        except Exception as exc:
            return _internal_error(f'failed to record dissent: {exc}')
        return (HTTPStatus.CREATED, {'ok': True, 'dissent_id': dissent_id, 'status': 'open'})

    def _decision_dict(self, row: sqlite3.Row, reviews: list[sqlite3.Row] | None = None) -> dict[str, Any]:
        body = {
            'decision_id': row['decision_id'],
            'title': row['title'],
            'status': row['status'],
            'risk_level': row['risk_level'],
            'proposer_principal_id': row['proposer_principal_id'],
            'proposer_role_id': row['proposer_role_id'],
            'proposal': _decode_json(row['proposal_json']),
            'ratification': _decode_json(row['ratification_json']),
            'review_deadline': row['review_deadline'],
            'effective_at': row['effective_at'],
            'review_by': row['review_by'],
            'supersedes': row['supersedes'],
            'superseded_by': row['superseded_by'],
            'created_at': row['created_at'],
            'updated_at': row['updated_at'],
        }
        if reviews is not None:
            body['reviews'] = [self._review_dict(review) for review in reviews]
        return body

    def _review_dict(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            'review_id': row['review_id'],
            'decision_id': row['decision_id'],
            'reviewer_principal_id': row['reviewer_principal_id'],
            'reviewer_role_id': row['reviewer_role_id'],
            'position': row['position'],
            'reasoning': row['reasoning'],
            'risk_categories': _decode_json(row['risk_categories']) if row['risk_categories'] is not None else [],
            'evidence_ids': _decode_json(row['evidence_ids']) if row['evidence_ids'] is not None else [],
            'created_at': row['created_at'],
        }

    def _fetch_decision(self, connection: sqlite3.Connection, decision_id: str) -> sqlite3.Row | None:
        return connection.execute('SELECT * FROM decisions WHERE decision_id = ?', (decision_id,)).fetchone()

    def _propose_decision_request(self, request: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
        title = request.get('title')
        if not isinstance(title, str) or not title.strip():
            return _invalid_argument('title is required')
        requested_risk = request.get('risk_level', 'low')
        if not isinstance(requested_risk, str) or requested_risk not in _RISK_LEVELS:
            return _invalid_argument(f'risk_level must be one of {_RISK_LEVELS}', details={'risk_level': requested_risk})
        proposer = request.get('proposer')
        if not isinstance(proposer, str) or not proposer.strip():
            return _invalid_argument('proposer is required')
        proposer_role_id = request.get('proposer_role_id')
        if proposer_role_id is not None and not isinstance(proposer_role_id, str):
            return _invalid_argument('proposer_role_id must be a string or null')
        proposal = request.get('proposal')
        if not isinstance(proposal, Mapping):
            return _invalid_argument('proposal must be an object')
        risk_level = _classify_risk(requested_risk, proposal)
        decision_id = f'dec_{uuid4().hex}'
        now_text = _now_text()
        try:
            with self.db.session() as connection:
                connection.execute(
                    'INSERT INTO decisions ( decision_id, title, status, risk_level, proposer_principal_id, proposer_role_id, proposal_json, created_at, updated_at ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                    (decision_id, title.strip(), 'proposed', risk_level, proposer.strip(), proposer_role_id.strip() if isinstance(proposer_role_id, str) and proposer_role_id.strip() else None, _serialize_json(dict(proposal)), now_text, now_text),
                )
        except Exception as exc:
            return _internal_error(f'failed to propose decision: {exc}')
        return (HTTPStatus.CREATED, {'decision_id': decision_id, 'status': 'proposed', 'risk_level': risk_level})

    def _review_decision_request(self, request: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
        decision_id = request.get('decision_id')
        if not isinstance(decision_id, str) or not decision_id.strip():
            return _invalid_argument('decision_id is required')
        now = _utc_now()
        deadline = _format_timestamp(now + timedelta(hours=48))
        try:
            with self.db.session() as connection:
                row = self._fetch_decision(connection, decision_id.strip())
                if row is None:
                    return _invalid_argument('decision not found', details={'decision_id': decision_id}, http_status=HTTPStatus.NOT_FOUND)
                if row['status'] not in ('proposed', 'under_review'):
                    return _invalid_argument('decision cannot enter review from current status', details={'status': row['status']})
                connection.execute('UPDATE decisions SET status = ?, review_deadline = ?, updated_at = ? WHERE decision_id = ?', ('under_review', deadline, _format_timestamp(now), decision_id.strip()))
        except Exception as exc:
            return _internal_error(f'failed to review decision: {exc}')
        return (HTTPStatus.OK, {'decision_id': decision_id.strip(), 'status': 'under_review', 'review_deadline': deadline})

    def _submit_review_request(self, request: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
        decision_id = request.get('decision_id')
        if not isinstance(decision_id, str) or not decision_id.strip():
            return _invalid_argument('decision_id is required')
        reviewer = request.get('reviewer')
        if not isinstance(reviewer, str) or not reviewer.strip():
            return _invalid_argument('reviewer is required')
        reviewer_role_id = request.get('reviewer_role_id')
        if reviewer_role_id is not None and not isinstance(reviewer_role_id, str):
            return _invalid_argument('reviewer_role_id must be a string or null')
        position = request.get('position')
        if not isinstance(position, str) or position not in _REVIEW_POSITIONS:
            return _invalid_argument(f'position must be one of {_REVIEW_POSITIONS}', details={'position': position})
        reasoning = request.get('reasoning')
        if not isinstance(reasoning, str) or not reasoning.strip():
            return _invalid_argument('reasoning is required')
        risk_categories = request.get('risk_categories', [])
        if not isinstance(risk_categories, list) or any(not isinstance(item, str) for item in risk_categories):
            return _invalid_argument('risk_categories must be an array of strings')
        evidence_ids = request.get('evidence_ids', [])
        if not isinstance(evidence_ids, list) or any(not isinstance(item, str) for item in evidence_ids):
            return _invalid_argument('evidence_ids must be an array of strings')
        review_id = f'rev_{uuid4().hex}'
        now_text = _now_text()
        try:
            with self.db.session() as connection:
                row = self._fetch_decision(connection, decision_id.strip())
                if row is None:
                    return _invalid_argument('decision not found', details={'decision_id': decision_id}, http_status=HTTPStatus.NOT_FOUND)
                if reviewer.strip() == row['proposer_principal_id']:
                    return _invalid_argument('reviewer must be independent from proposer')
                connection.execute(
                    'INSERT INTO decision_reviews ( review_id, decision_id, reviewer_principal_id, reviewer_role_id, position, reasoning, risk_categories, evidence_ids, created_at ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)',
                    (review_id, decision_id.strip(), reviewer.strip(), reviewer_role_id.strip() if isinstance(reviewer_role_id, str) and reviewer_role_id.strip() else None, position, reasoning.strip(), _serialize_json(risk_categories), _serialize_json(evidence_ids), now_text),
                )
        except Exception as exc:
            return _internal_error(f'failed to submit review: {exc}')
        return (HTTPStatus.CREATED, {'review_id': review_id, 'decision_id': decision_id.strip(), 'position': position})

    def _ratify_decision_request(self, request: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
        decision_id = request.get('decision_id')
        if not isinstance(decision_id, str) or not decision_id.strip():
            return _invalid_argument('decision_id is required')
        ratified_by = request.get('ratified_by')
        if not isinstance(ratified_by, str) or not ratified_by.strip():
            return _invalid_argument('ratified_by is required')
        rationale = request.get('rationale')
        if not isinstance(rationale, str) or not rationale.strip():
            return _invalid_argument('rationale is required')
        review_addressal = request.get('review_addressal')
        if review_addressal is not None and not isinstance(review_addressal, str):
            return _invalid_argument('review_addressal must be a string or null')
        now_text = _now_text()
        try:
            with self.db.session() as connection:
                row = self._fetch_decision(connection, decision_id.strip())
                if row is None:
                    return _invalid_argument('decision not found', details={'decision_id': decision_id}, http_status=HTTPStatus.NOT_FOUND)
                risk_level = str(row['risk_level'])
                status = str(row['status'])
                low_self_ratify = risk_level == 'low' and status == 'proposed'
                if status != 'under_review' and not low_self_ratify:
                    return _invalid_argument('decision must be under_review before ratification', details={'status': status, 'risk_level': risk_level})
                if _risk_rank(risk_level) >= _risk_rank('medium') and ratified_by.strip() == row['proposer_principal_id']:
                    return _invalid_argument('medium or higher risk decisions require separation of duties')
                reviews = connection.execute('SELECT * FROM decision_reviews WHERE decision_id = ? ORDER BY created_at ASC', (decision_id.strip(),)).fetchall()
                if _risk_rank(risk_level) >= _risk_rank('high') and not reviews:
                    return _invalid_argument('high or critical risk decisions require at least one independent review')
                if risk_level == 'critical' and not any(len(str(review['reasoning']).strip()) > 50 for review in reviews):
                    return _invalid_argument('critical risk decisions require a substantive review')
                ratification = {
                    'ratified_by': ratified_by.strip(),
                    'rationale': rationale.strip(),
                    'review_addressal': review_addressal.strip() if isinstance(review_addressal, str) else None,
                    'conditions': request.get('conditions', []),
                }
                connection.execute('UPDATE decisions SET status = ?, ratification_json = ?, updated_at = ? WHERE decision_id = ?', ('ratified', _serialize_json(ratification), now_text, decision_id.strip()))
        except Exception as exc:
            return _internal_error(f'failed to ratify decision: {exc}')
        return (HTTPStatus.OK, {'decision_id': decision_id.strip(), 'status': 'ratified'})

    def _veto_decision_request(self, request: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
        decision_id = request.get('decision_id')
        if not isinstance(decision_id, str) or not decision_id.strip():
            return _invalid_argument('decision_id is required')
        vetoed_by = request.get('vetoed_by')
        if not isinstance(vetoed_by, str) or not vetoed_by.strip():
            return _invalid_argument('vetoed_by is required')
        reason = request.get('reason')
        if not isinstance(reason, str) or not reason.strip():
            return _invalid_argument('reason is required')
        now_text = _now_text()
        try:
            with self.db.session() as connection:
                row = self._fetch_decision(connection, decision_id.strip())
                if row is None:
                    return _invalid_argument('decision not found', details={'decision_id': decision_id}, http_status=HTTPStatus.NOT_FOUND)
                ratification = _decode_json(row['ratification_json']) or {}
                ratification['veto'] = {'vetoed_by': vetoed_by.strip(), 'reason': reason.strip(), 'vetoed_at': now_text}
                connection.execute('UPDATE decisions SET status = ?, ratification_json = ?, updated_at = ? WHERE decision_id = ?', ('revoked', _serialize_json(ratification), now_text, decision_id.strip()))
        except Exception as exc:
            return _internal_error(f'failed to veto decision: {exc}')
        return (HTTPStatus.OK, {'decision_id': decision_id.strip(), 'status': 'revoked'})

    def _get_decision_request(self, decision_id: str) -> tuple[int, dict[str, Any]]:
        if not decision_id:
            return _invalid_argument('decision_id is required')
        try:
            with self.db.session() as connection:
                row = self._fetch_decision(connection, decision_id)
                if row is None:
                    return _invalid_argument('decision not found', details={'decision_id': decision_id}, http_status=HTTPStatus.NOT_FOUND)
                reviews = connection.execute('SELECT * FROM decision_reviews WHERE decision_id = ? ORDER BY created_at ASC', (decision_id,)).fetchall()
                return (HTTPStatus.OK, self._decision_dict(row, reviews))
        except Exception as exc:
            return _internal_error(f'failed to fetch decision: {exc}')

    def _list_decisions_request(self, query: Mapping[str, list[str]]) -> tuple[int, dict[str, Any]]:
        status = query.get('status', [None])[0]
        risk_level = query.get('risk_level', [None])[0]
        if status is not None and status not in _DECISION_STATUSES:
            return _invalid_argument(f'status must be one of {_DECISION_STATUSES}', details={'status': status})
        if risk_level is not None and risk_level not in _RISK_LEVELS:
            return _invalid_argument(f'risk_level must be one of {_RISK_LEVELS}', details={'risk_level': risk_level})
        clauses = []
        params: list[str] = []
        if status is not None:
            clauses.append('status = ?')
            params.append(status)
        if risk_level is not None:
            clauses.append('risk_level = ?')
            params.append(risk_level)
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ''
        try:
            with self.db.session() as connection:
                rows = connection.execute(f'SELECT * FROM decisions {where_sql} ORDER BY created_at DESC', params).fetchall()
                return (HTTPStatus.OK, {'decisions': [self._decision_dict(row) for row in rows]})
        except Exception as exc:
            return _internal_error(f'failed to list decisions: {exc}')

    def health_view(self) -> tuple[int, dict[str, Any]]:
        error = self._ensure_council_available()
        if error is not None:
            _, body = error
            category = body.get('error', {}).get('category')
            return (HTTPStatus.SERVICE_UNAVAILABLE, {'ok': False, 'council_status': 'degraded', 'error_category': category, 'bypass_recommended': category == ErrorCategory.BYPASS_RECOMMENDED.value})
        return (HTTPStatus.OK, {'ok': True, 'council_status': 'healthy', 'bypass_recommended': False})

    def handle_tool_request(self, endpoint: str, body: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
        endpoint_map = {
            '/submit_task': self._invoke_request,
            '/list_backends': self._list_backends_request,
            '/record_dissent': self._record_dissent_request,
            '/propose_decision': self._propose_decision_request,
            '/review_decision': self._review_decision_request,
            '/ratify_decision': self._ratify_decision_request,
            '/veto_decision': self._veto_decision_request,
            '/submit_review': self._submit_review_request,
        }
        handler = endpoint_map.get(endpoint)
        if handler is None:
            return _invalid_argument('unknown endpoint', details={'path': endpoint}, http_status=HTTPStatus.NOT_FOUND)
        return handler(body)

    def handle_get_request(self, path: str) -> tuple[int, dict[str, Any]]:
        parsed = urlparse(path)
        if parsed.path == '/health':
            return self.health_view()
        if parsed.path.startswith('/decision/'):
            return self._get_decision_request(parsed.path.removeprefix('/decision/'))
        if parsed.path == '/decisions':
            return self._list_decisions_request(parse_qs(parsed.query))
        return _invalid_argument('unknown endpoint', details={'path': parsed.path}, http_status=HTTPStatus.NOT_FOUND)

def _write_json(handler: BaseHTTPRequestHandler, status_code: int, payload: dict[str, Any]) -> None:
    encoded = _serialize_json(payload).encode('utf-8')
    handler.send_response(status_code)
    handler.send_header('Content-Type', 'application/json; charset=utf-8')
    handler.send_header('Content-Length', str(len(encoded)))
    handler.end_headers()
    handler.wfile.write(encoded)

def _read_json_body(handler: BaseHTTPRequestHandler) -> tuple[dict[str, Any] | None, tuple[int, dict[str, Any]] | None]:
    content_length_header = handler.headers.get('Content-Length', '0')
    try:
        content_length = int(content_length_header)
    except ValueError:
        return (None, _invalid_argument('Content-Length must be an integer'))
    if content_length > MAX_REQUEST_BYTES:
        return (None, _invalid_argument('request body exceeds size limit', details={'max_bytes': MAX_REQUEST_BYTES}))
    raw_body = handler.rfile.read(content_length)
    if len(raw_body) > MAX_REQUEST_BYTES:
        return (None, _invalid_argument('request body exceeds size limit', details={'max_bytes': MAX_REQUEST_BYTES}))
    if not raw_body:
        return ({}, None)
    try:
        decoded = json.loads(raw_body.decode('utf-8'))
    except UnicodeDecodeError:
        return (None, _invalid_argument('request body must be valid UTF-8 JSON'))
    except json.JSONDecodeError as exc:
        return (None, _invalid_argument('request body must be valid JSON', details={'error': str(exc)}))
    if not isinstance(decoded, dict):
        return (None, _invalid_argument('request body must be a JSON object'))
    return (decoded, None)

def make_handler(runtime: CouncilRuntime) -> type[BaseHTTPRequestHandler]:

    class CouncilHandler(BaseHTTPRequestHandler):
        server_version = 'mk-council/0.1'

        def do_GET(self) -> None:
            status_code, payload = runtime.handle_get_request(self.path)
            _write_json(self, status_code, payload)

        def do_POST(self) -> None:
            body, error = _read_json_body(self)
            if error is not None:
                status_code, payload = error
                _write_json(self, status_code, payload)
                return
            try:
                status_code, payload = runtime.handle_tool_request(self.path, body or {})
            except Exception as exc:
                status_code, payload = _internal_error(f'handler raised unexpectedly: {exc}')
            _write_json(self, status_code, payload)

        def log_message(self, format: str, *args: Any) -> None:
            del format, args
    return CouncilHandler

def build_server(db_path: str | Path, *, host: str=DEFAULT_HOST, port: int=DEFAULT_PORT, backends: list[Backend] | None=None, bypass_failure_threshold: int=DEFAULT_BYPASS_THRESHOLD) -> tuple[ThreadingHTTPServer, CouncilRuntime]:
    init_db(db_path)
    runtime = CouncilRuntime(db_path, backends=backends, bypass_failure_threshold=bypass_failure_threshold)
    server = ThreadingHTTPServer((host, port), make_handler(runtime))
    return (server, runtime)

def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Run the mk-council HTTP server.')
    parser.add_argument('--host', default=os.environ.get('COUNCIL_HOST', DEFAULT_HOST))
    parser.add_argument('--port', type=int, default=int(os.environ.get('COUNCIL_PORT', DEFAULT_PORT)))
    parser.add_argument('--db', default=os.environ.get('COUNCIL_DB', '/tmp/council.db'))
    parser.add_argument('--mock-behavior', choices=[behavior.value for behavior in MockBehavior], default=os.environ.get('COUNCIL_MOCK_BEHAVIOR', MockBehavior.SUCCESS.value))
    return parser.parse_args()

def _build_backends(mock_behavior: str) -> list[Backend]:
    from council.backends.mem0 import Mem0Backend
    from council.backends.ollama import OllamaBackend
    backends: list[Backend] = [Mem0Backend(), MockBackend(backend_id=DEFAULT_MOCK_BACKEND_ID, behavior=MockBehavior(mock_behavior)), OllamaBackend()]
    rag_url = os.environ.get('RAG_URL', '')
    if rag_url:
        from council.backends.rag import RagBackend
        backends.append(RagBackend(base_url=rag_url))
    return backends

def main() -> None:
    args = _parse_args()
    backends = _build_backends(args.mock_behavior)
    server, runtime = build_server(args.db, host=args.host, port=args.port, backends=backends)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        runtime.close()
if __name__ == '__main__':
    main()
