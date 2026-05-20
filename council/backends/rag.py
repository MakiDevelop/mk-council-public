"""Generic RAG backend for mk-council.

Calls a RAG (retrieval-augmented generation) HTTP API.

Expected API:
  GET /health                                    — health check
  GET /api/search?q=&k=&profile=&domain=         — hybrid search
"""

from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from typing import Any
from urllib.parse import quote, urlencode

from council.backends import (
    BackendOutcome,
    BackendResult,
    BackendState,
    HealthResult,
    TaskPayload,
)

RAG_URL = os.environ.get("RAG_URL", "http://127.0.0.1:8780")


class RagBackend:
    """Backend adapter for a RAG HTTP server."""

    def __init__(
        self,
        *,
        backend_id: str = "rag",
        base_url: str | None = None,
    ) -> None:
        self.backend_id = backend_id
        self.backend_type = "http"
        self.supports_intents: list[str] = ["search", "memory_read"]
        self._base_url = (base_url or RAG_URL).rstrip("/")

    def health_check(self) -> HealthResult:
        url = f"{self._base_url}/health"
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=5) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                status = data.get("status", "unknown")
                if status == "ok":
                    stats = data.get("stats", {})
                    return HealthResult(
                        ok=True,
                        state=BackendState.CLOSED,
                        p95_latency_ms=int(stats.get("avg_latency_ms", 0)) or None,
                        message=f"embeddings={data.get('total_embeddings', '?')}",
                    )
                return HealthResult(
                    ok=False,
                    state=BackendState.OPEN,
                    message=f"rag status: {status}",
                )
        except Exception as exc:
            return HealthResult(
                ok=False,
                state=BackendState.OPEN,
                message=str(exc),
            )

    def _build_search_url(self, payload: dict[str, Any]) -> str:
        params: dict[str, str] = {}
        query = payload.get("query", "")
        if not query:
            raise ValueError("payload.query is required for search")
        params["q"] = query
        if "top_k" in payload:
            params["k"] = str(int(payload["top_k"]))
        if "profile" in payload:
            params["profile"] = str(payload["profile"])
        if "domain" in payload:
            params["domain"] = str(payload["domain"])
        return f"{self._base_url}/api/search?{urlencode(params, quote_via=quote)}"

    def execute(self, task: TaskPayload, deadline_ms: int) -> BackendResult:
        t0 = time.monotonic()
        timeout_sec = max(1, deadline_ms // 1000)

        try:
            url = self._build_search_url(task.payload)
        except (ValueError, KeyError) as exc:
            return BackendResult(
                outcome=BackendOutcome.APP_ERROR,
                message=str(exc),
                details={"payload": task.payload},
            )

        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
                data = json.loads(resp.read().decode("utf-8"))
        except urllib.error.URLError as exc:
            if "timed out" in str(exc).lower():
                return BackendResult(
                    outcome=BackendOutcome.TIMEOUT,
                    message=f"rag timed out after {deadline_ms}ms",
                    latency_ms=int((time.monotonic() - t0) * 1000),
                    retryable=True,
                )
            return BackendResult(
                outcome=BackendOutcome.UNAVAILABLE,
                message=str(exc),
                latency_ms=int((time.monotonic() - t0) * 1000),
                retryable=True,
            )
        except (TimeoutError, OSError) as exc:
            return BackendResult(
                outcome=BackendOutcome.TIMEOUT,
                message=str(exc),
                latency_ms=int((time.monotonic() - t0) * 1000),
                retryable=True,
            )

        latency_ms = int((time.monotonic() - t0) * 1000)

        if "error" in data:
            return BackendResult(
                outcome=BackendOutcome.APP_ERROR,
                message=data["error"],
                details=data,
                latency_ms=latency_ms,
            )

        return BackendResult(
            outcome=BackendOutcome.SUCCESS,
            payload=data,
            latency_ms=latency_ms,
        )
