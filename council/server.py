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

    def health_view(self) -> tuple[int, dict[str, Any]]:
        error = self._ensure_council_available()
        if error is not None:
            _, body = error
            category = body.get('error', {}).get('category')
            return (HTTPStatus.SERVICE_UNAVAILABLE, {'ok': False, 'council_status': 'degraded', 'error_category': category, 'bypass_recommended': category == ErrorCategory.BYPASS_RECOMMENDED.value})
        return (HTTPStatus.OK, {'ok': True, 'council_status': 'healthy', 'bypass_recommended': False})

    def handle_tool_request(self, endpoint: str, body: Mapping[str, Any]) -> tuple[int, dict[str, Any]]:
        endpoint_map = {'/submit_task': self._invoke_request, '/list_backends': self._list_backends_request, '/record_dissent': self._record_dissent_request}
        handler = endpoint_map.get(endpoint)
        if handler is None:
            return _invalid_argument('unknown endpoint', details={'path': endpoint}, http_status=HTTPStatus.NOT_FOUND)
        return handler(body)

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
            if self.path != '/health':
                status_code, payload = _invalid_argument('unknown endpoint', details={'path': self.path}, http_status=HTTPStatus.NOT_FOUND)
                _write_json(self, status_code, payload)
                return
            status_code, payload = runtime.health_view()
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
