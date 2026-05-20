"""Tests for council.backends.mem0 — mem0 MCP backend."""

from __future__ import annotations

import json
import unittest
import urllib.error
from unittest.mock import MagicMock, patch

from council.backends import BackendOutcome, BackendState, TaskPayload
from council.backends.mem0 import Mem0Backend


def _make_task(
    *,
    intent: str = "search",
    payload: dict[str, object] | None = None,
) -> TaskPayload:
    return TaskPayload(
        task_id="tsk_test",
        intent=intent,
        payload=payload or {"query": "test query", "top_k": 5, "namespace": "work"},
        created_by="test",
        fallback_policy="best_effort",
    )


def _make_rpc_response(payload: object, *, is_error: bool = False) -> MagicMock:
    response = MagicMock()
    response.read.return_value = json.dumps(
        {
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "content": [{"type": "text", "text": json.dumps(payload)}],
                "isError": is_error,
            },
        }
    ).encode("utf-8")
    response.__enter__ = lambda s: s
    response.__exit__ = MagicMock(return_value=False)
    return response


def _decode_request(mock_urlopen: MagicMock) -> dict[str, object]:
    request = mock_urlopen.call_args.args[0]
    assert request.data is not None
    return json.loads(request.data.decode("utf-8"))


class TestHealthCheck(unittest.TestCase):
    @patch("council.backends.mem0.urllib.request.urlopen")
    def test_healthy(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.return_value = _make_rpc_response({"status": "healthy"})

        backend = Mem0Backend()
        result = backend.health_check()

        self.assertTrue(result.ok)
        self.assertEqual(result.state, BackendState.CLOSED)
        request_body = _decode_request(mock_urlopen)
        self.assertEqual(request_body["method"], "tools/call")
        self.assertEqual(request_body["params"]["name"], "memory_health")

    @patch("council.backends.mem0.urllib.request.urlopen")
    def test_unhealthy(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.return_value = _make_rpc_response({"status": "degraded", "message": "warming"})

        backend = Mem0Backend()
        result = backend.health_check()

        self.assertFalse(result.ok)
        self.assertEqual(result.state, BackendState.OPEN)
        self.assertIn("warming", result.message or "")

    @patch("council.backends.mem0.urllib.request.urlopen")
    def test_network_error(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.side_effect = OSError("Connection refused")

        backend = Mem0Backend()
        result = backend.health_check()

        self.assertFalse(result.ok)
        self.assertEqual(result.state, BackendState.OPEN)
        self.assertIn("Connection refused", result.message or "")


class TestExecute(unittest.TestCase):
    @patch("council.backends.mem0.urllib.request.urlopen")
    def test_search_memory_success(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.return_value = _make_rpc_response(
            {"results": [{"text": "hello", "score": 0.9}], "total": 1}
        )

        backend = Mem0Backend()
        result = backend.execute(_make_task(), deadline_ms=2500)

        self.assertEqual(result.outcome, BackendOutcome.SUCCESS)
        self.assertEqual(result.payload["total"], 1)
        self.assertEqual(mock_urlopen.call_args.kwargs["timeout"], 2.5)
        request_body = _decode_request(mock_urlopen)
        self.assertEqual(request_body["params"]["name"], "search_memory")
        self.assertEqual(
            request_body["params"]["arguments"],
            {"query": "test query", "limit": 5, "namespace": "work"},
        )

    @patch("council.backends.mem0.urllib.request.urlopen")
    def test_add_memory_success(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.return_value = _make_rpc_response({"id": "mem_123", "status": "added"})

        backend = Mem0Backend()
        result = backend.execute(
            _make_task(
                intent="memory_write",
                payload={
                    "text": "remember this",
                    "metadata": {"namespace": "work", "source": "test"},
                },
            ),
            deadline_ms=9000,
        )

        self.assertEqual(result.outcome, BackendOutcome.SUCCESS)
        self.assertEqual(result.payload["status"], "added")
        request_body = _decode_request(mock_urlopen)
        self.assertEqual(request_body["params"]["name"], "add_memory")
        self.assertEqual(request_body["params"]["arguments"]["text"], "remember this")
        self.assertEqual(
            json.loads(request_body["params"]["arguments"]["metadata"]),
            {"namespace": "work", "source": "test"},
        )

    def test_missing_query_returns_app_error(self) -> None:
        backend = Mem0Backend()

        result = backend.execute(
            _make_task(intent="search", payload={"top_k": 3}),
            deadline_ms=9000,
        )

        self.assertEqual(result.outcome, BackendOutcome.APP_ERROR)
        self.assertEqual(result.message, "payload.query is required")

    @patch("council.backends.mem0.urllib.request.urlopen")
    def test_timeout_returns_timeout_outcome(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.side_effect = urllib.error.URLError("timed out")

        backend = Mem0Backend()
        result = backend.execute(_make_task(), deadline_ms=1000)

        self.assertEqual(result.outcome, BackendOutcome.TIMEOUT)
        self.assertTrue(result.retryable)

    @patch("council.backends.mem0.urllib.request.urlopen")
    def test_connection_refused_returns_unavailable(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.side_effect = urllib.error.URLError("Connection refused")

        backend = Mem0Backend()
        result = backend.execute(_make_task(), deadline_ms=9000)

        self.assertEqual(result.outcome, BackendOutcome.UNAVAILABLE)
        self.assertTrue(result.retryable)

    @patch("council.backends.mem0.urllib.request.urlopen")
    def test_rpc_is_error_returns_app_error(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.return_value = _make_rpc_response(
            {"message": "namespace not found"},
            is_error=True,
        )

        backend = Mem0Backend()
        result = backend.execute(_make_task(), deadline_ms=9000)

        self.assertEqual(result.outcome, BackendOutcome.APP_ERROR)
        self.assertIn("namespace not found", result.message or "")


if __name__ == "__main__":
    unittest.main()
