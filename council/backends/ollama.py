"""Ollama HTTP backend for mk-council.

Calls Ollama's REST API over HTTP GET/POST.
"""

from __future__ import annotations

import json
import os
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

OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://localhost:11434")
OLLAMA_MODEL = os.environ.get("OLLAMA_MODEL", "llama3:8b")


class OllamaBackend:
    """Backend adapter for an Ollama REST endpoint."""

    def __init__(
        self,
        *,
        backend_id: str = "ollama",
        base_url: str | None = None,
        model: str | None = None,
    ) -> None:
        self.backend_id = backend_id
        self.backend_type = "http"
        self.supports_intents: list[str] = ["llm_delegate"]
        self._base_url = (base_url or OLLAMA_URL).rstrip("/")
        self._model = model or OLLAMA_MODEL

    def _request_json(
        self,
        path: str,
        *,
        method: str,
        timeout_sec: float,
        body: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        request_data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            request_data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"

        request = urllib.request.Request(
            f"{self._base_url}{path}",
            data=request_data,
            headers=headers,
            method=method,
        )
        with urllib.request.urlopen(request, timeout=timeout_sec) as response:
            return json.loads(response.read().decode("utf-8"))

    def _http_error_message(self, exc: urllib.error.HTTPError) -> str:
        try:
            payload = json.loads(exc.read().decode("utf-8"))
        except (OSError, json.JSONDecodeError, UnicodeDecodeError):
            return str(exc)
        if isinstance(payload, dict):
            for key in ("error", "message", "detail"):
                value = payload.get(key)
                if isinstance(value, str) and value:
                    return value
        return str(exc)

    def _build_request(self, task: TaskPayload) -> tuple[str, dict[str, Any], str]:
        if task.intent != "llm_delegate":
            raise ValueError(f"unsupported intent: {task.intent}")

        payload = task.payload
        model = str(payload.get("model") or self._model)
        system = payload.get("system")

        messages = payload.get("messages")
        if messages is not None:
            if not isinstance(messages, list):
                raise ValueError("payload.messages must be a list")
            normalized_messages: list[dict[str, str]] = []
            if system is not None:
                normalized_messages.append({"role": "system", "content": str(system)})
            for message in messages:
                if not isinstance(message, dict):
                    raise ValueError("payload.messages must contain objects")
                content = message.get("content")
                if not isinstance(content, str):
                    raise ValueError("payload.messages items must have string content")
                normalized_messages.append(
                    {
                        "role": str(message.get("role", "user")),
                        "content": content,
                    }
                )
            return "/api/chat", {
                "model": model,
                "messages": normalized_messages,
                "stream": False,
            }, model

        prompt = payload.get("prompt")
        if prompt is None:
            raise ValueError("payload.prompt or payload.messages is required")
        prompt_text = str(prompt)
        if system is not None:
            prompt_text = f"{system}\n\n{prompt_text}"
        return "/api/generate", {
            "model": model,
            "prompt": prompt_text,
            "stream": False,
        }, model

    def _normalize_success_payload(
        self,
        data: dict[str, Any],
        *,
        endpoint: str,
        model: str,
    ) -> dict[str, Any]:
        if endpoint == "/api/chat":
            message = data.get("message")
            if not isinstance(message, dict):
                raise ValueError("Ollama chat response missing message")
            text = message.get("content")
        else:
            text = data.get("response")

        if not isinstance(text, str):
            raise ValueError("Ollama response missing text output")

        result_payload: dict[str, Any] = {
            "text": text,
            "model": str(data.get("model") or model),
        }

        eval_count = data.get("eval_count")
        if isinstance(eval_count, int):
            result_payload["eval_count"] = eval_count

        total_duration = data.get("total_duration")
        if isinstance(total_duration, (int, float)):
            result_payload["total_duration_ms"] = int(total_duration / 1_000_000)

        return result_payload

    def health_check(self) -> HealthResult:
        try:
            data = self._request_json("/api/tags", method="GET", timeout_sec=5.0)
            models = data.get("models")
            if not isinstance(models, list):
                raise ValueError("Ollama health check response missing models")
            return HealthResult(
                ok=True,
                state=BackendState.CLOSED,
                message=f"{len(models)} models available",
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
            endpoint, request_body, model = self._build_request(task)
        except (ValueError, KeyError) as exc:
            return BackendResult(
                outcome=BackendOutcome.APP_ERROR,
                message=str(exc),
                details={"payload": task.payload},
            )

        try:
            data = self._request_json(
                endpoint,
                method="POST",
                timeout_sec=timeout_sec,
                body=request_body,
            )
        except urllib.error.HTTPError as exc:
            latency_ms = int((time.monotonic() - started_at) * 1000)
            message = self._http_error_message(exc)
            if exc.code == 404:
                return BackendResult(
                    outcome=BackendOutcome.APP_ERROR,
                    message=message,
                    details={"status_code": exc.code},
                    latency_ms=latency_ms,
                )
            if "timed out" in str(exc).lower():
                return BackendResult(
                    outcome=BackendOutcome.TIMEOUT,
                    message=f"Ollama timed out after {deadline_ms}ms",
                    latency_ms=latency_ms,
                    retryable=True,
                )
            return BackendResult(
                outcome=BackendOutcome.UNAVAILABLE,
                message=message,
                details={"status_code": exc.code},
                latency_ms=latency_ms,
                retryable=True,
            )
        except urllib.error.URLError as exc:
            latency_ms = int((time.monotonic() - started_at) * 1000)
            if "timed out" in str(exc).lower():
                return BackendResult(
                    outcome=BackendOutcome.TIMEOUT,
                    message=f"Ollama timed out after {deadline_ms}ms",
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
            payload = self._normalize_success_payload(data, endpoint=endpoint, model=model)
        except (TypeError, ValueError) as exc:
            return BackendResult(
                outcome=BackendOutcome.APP_ERROR,
                message=str(exc),
                details={"response": data},
                latency_ms=latency_ms,
            )

        return BackendResult(
            outcome=BackendOutcome.SUCCESS,
            payload=payload,
            latency_ms=latency_ms,
        )
