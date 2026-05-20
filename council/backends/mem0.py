"""mem0 MCP backend for mk-council.

Calls the mem0 MCP server via JSON-RPC 2.0 over HTTP POST.
"""

from __future__ import annotations

import json
import os
import threading
import time
import urllib.error
import urllib.request
from typing import Any

from council.backends import (
    BackendOutcome,
    BackendResult,
    BackendState,
    HealthResult,
    TaskPayload,
)

MEM0_URL = os.environ.get("MEM0_URL", "http://127.0.0.1:8791")


class Mem0Backend:
    """Backend adapter for the local mem0 MCP server."""

    def __init__(
        self,
        *,
        backend_id: str = "mem0",
        base_url: str | None = None,
    ) -> None:
        self.backend_id = backend_id
        self.backend_type = "http"
        self.supports_intents: list[str] = ["memory_read", "memory_write", "search"]
        self._base_url = (base_url or MEM0_URL).rstrip("/")
        self._rpc_url = f"{self._base_url}/mcp"
        self._call_id = 0
        self._lock = threading.Lock()

    def _next_call_id(self) -> int:
        with self._lock:
            self._call_id += 1
            return self._call_id

    def _call_tool(
        self,
        tool_name: str,
        arguments: dict[str, Any],
        *,
        timeout_sec: float,
    ) -> dict[str, Any]:
        request_body = {
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {
                "name": tool_name,
                "arguments": arguments,
            },
            "id": self._next_call_id(),
        }
        request_data = json.dumps(request_body).encode("utf-8")
        request = urllib.request.Request(
            self._rpc_url,
            data=request_data,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            method="POST",
        )
        with urllib.request.urlopen(request, timeout=timeout_sec) as response:
            return json.loads(response.read().decode("utf-8"))

    def _decode_rpc_result(self, response: dict[str, Any]) -> tuple[bool, Any]:
        result = response["result"]
        content = result.get("content", [])
        if not isinstance(content, list):
            raise ValueError("mem0 response content must be a list")

        text_payload: str | None = None
        for item in content:
            if isinstance(item, dict) and item.get("type") == "text":
                candidate = item.get("text")
                if isinstance(candidate, str):
                    text_payload = candidate
                    break
        if text_payload is None:
            raise ValueError("mem0 response missing text content")

        return bool(result.get("isError", False)), json.loads(text_payload)

    def _build_execute_request(self, task: TaskPayload) -> tuple[str, dict[str, Any]]:
        if task.intent in {"memory_read", "search"}:
            query = task.payload.get("query", "")
            if not query:
                raise ValueError("payload.query is required")
            return "search_memory", {
                "query": str(query),
                "limit": int(task.payload.get("top_k", 5)),
                "namespace": str(task.payload.get("namespace", "")),
            }

        if task.intent == "memory_write":
            text = task.payload.get("text")
            if not text:
                raise ValueError("payload.text is required")
            return "add_memory", {
                "text": str(text),
                "metadata": json.dumps(task.payload.get("metadata", {})),
            }

        raise ValueError(f"unsupported intent: {task.intent}")

    def _error_message(self, payload: Any, default: str) -> str:
        if isinstance(payload, dict):
            for key in ("message", "error", "detail", "status"):
                value = payload.get(key)
                if isinstance(value, str) and value:
                    return value
        return default

    def _normalize_payload(self, payload: Any) -> dict[str, Any]:
        if isinstance(payload, dict):
            return payload
        return {"result": payload}

    def health_check(self) -> HealthResult:
        try:
            response = self._call_tool("memory_health", {}, timeout_sec=5.0)
            is_error, payload = self._decode_rpc_result(response)
            if is_error:
                return HealthResult(
                    ok=False,
                    state=BackendState.OPEN,
                    message=self._error_message(payload, "mem0 memory_health returned an error"),
                )

            status = payload.get("status", "unknown") if isinstance(payload, dict) else "unknown"
            if status == "healthy":
                return HealthResult(ok=True, state=BackendState.CLOSED)
            return HealthResult(
                ok=False,
                state=BackendState.OPEN,
                message=self._error_message(payload, f"mem0 status: {status}"),
            )
        except Exception as exc:
            return HealthResult(
                ok=False,
                state=BackendState.OPEN,
                message=str(exc),
            )

    def execute(self, task: TaskPayload, deadline_ms: int) -> BackendResult:
        started_at = time.monotonic()
        timeout_sec = max(deadline_ms / 1000.0, 0.001)

        try:
            tool_name, arguments = self._build_execute_request(task)
        except (ValueError, KeyError) as exc:
            return BackendResult(
                outcome=BackendOutcome.APP_ERROR,
                message=str(exc),
                details={"payload": task.payload},
            )

        try:
            response = self._call_tool(tool_name, arguments, timeout_sec=timeout_sec)
        except urllib.error.URLError as exc:
            latency_ms = int((time.monotonic() - started_at) * 1000)
            if "timed out" in str(exc).lower():
                return BackendResult(
                    outcome=BackendOutcome.TIMEOUT,
                    message=f"mem0 timed out after {deadline_ms}ms",
                    latency_ms=latency_ms,
                    retryable=True,
                )
            return BackendResult(
                outcome=BackendOutcome.UNAVAILABLE,
                message=str(exc),
                latency_ms=latency_ms,
                retryable=True,
            )
        except (TimeoutError, OSError) as exc:
            return BackendResult(
                outcome=BackendOutcome.TIMEOUT,
                message=str(exc),
                latency_ms=int((time.monotonic() - started_at) * 1000),
                retryable=True,
            )

        latency_ms = int((time.monotonic() - started_at) * 1000)

        try:
            is_error, payload = self._decode_rpc_result(response)
        except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
            return BackendResult(
                outcome=BackendOutcome.APP_ERROR,
                message=str(exc),
                details={"response": response},
                latency_ms=latency_ms,
            )

        if is_error:
            return BackendResult(
                outcome=BackendOutcome.APP_ERROR,
                message=self._error_message(payload, "mem0 RPC call failed"),
                details=self._normalize_payload(payload),
                latency_ms=latency_ms,
            )

        return BackendResult(
            outcome=BackendOutcome.SUCCESS,
            payload=self._normalize_payload(payload),
            latency_ms=latency_ms,
        )
