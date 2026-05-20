"""Tests for council.backends.rag — generic RAG backend."""

from __future__ import annotations

import json
import unittest
from unittest.mock import MagicMock, patch

from council.backends import BackendOutcome, BackendState, TaskPayload
from council.backends.rag import RagBackend


def _make_task(
    query: str = "test query",
    top_k: int = 5,
    profile: str = "research",
    **extra: object,
) -> TaskPayload:
    payload = {"query": query, "top_k": top_k, "profile": profile}
    payload.update(extra)
    return TaskPayload(
        task_id="tsk_test",
        intent="search",
        payload=payload,
        created_by="test",
        fallback_policy="best_effort",
    )


class TestRagBackendInit(unittest.TestCase):
    def test_defaults(self) -> None:
        b = RagBackend()
        self.assertEqual(b.backend_id, "rag")
        self.assertEqual(b.backend_type, "http")
        self.assertIn("search", b.supports_intents)
        self.assertIn("memory_read", b.supports_intents)

    def test_custom_url(self) -> None:
        b = RagBackend(base_url="http://example.com:9999")
        self.assertEqual(b._base_url, "http://example.com:9999")


class TestBuildSearchUrl(unittest.TestCase):
    def test_basic_query(self) -> None:
        b = RagBackend(base_url="http://localhost:8780")
        url = b._build_search_url({"query": "hello world", "top_k": 3, "profile": "research"})
        self.assertIn("q=hello%20world", url)
        self.assertIn("k=3", url)
        self.assertIn("profile=research", url)

    def test_missing_query_raises(self) -> None:
        b = RagBackend()
        with self.assertRaises(ValueError):
            b._build_search_url({})

    def test_empty_query_raises(self) -> None:
        b = RagBackend()
        with self.assertRaises(ValueError):
            b._build_search_url({"query": ""})

    def test_cjk_query(self) -> None:
        b = RagBackend(base_url="http://localhost:8780")
        url = b._build_search_url({"query": "knowledge base"})
        self.assertIn("api/search", url)
        self.assertIn("q=", url)


class TestHealthCheck(unittest.TestCase):
    @patch("council.backends.rag.urllib.request.urlopen")
    def test_healthy(self, mock_urlopen: MagicMock) -> None:
        resp = MagicMock()
        resp.read.return_value = json.dumps({
            "status": "ok",
            "total_embeddings": 1668,
            "stats": {"avg_latency_ms": 42},
        }).encode()
        resp.__enter__ = lambda s: s
        resp.__exit__ = MagicMock(return_value=False)
        mock_urlopen.return_value = resp

        b = RagBackend()
        result = b.health_check()
        self.assertTrue(result.ok)
        self.assertEqual(result.state, BackendState.CLOSED)
        self.assertEqual(result.p95_latency_ms, 42)

    @patch("council.backends.rag.urllib.request.urlopen")
    def test_loading(self, mock_urlopen: MagicMock) -> None:
        resp = MagicMock()
        resp.read.return_value = json.dumps({"status": "loading"}).encode()
        resp.__enter__ = lambda s: s
        resp.__exit__ = MagicMock(return_value=False)
        mock_urlopen.return_value = resp

        b = RagBackend()
        result = b.health_check()
        self.assertFalse(result.ok)

    @patch("council.backends.rag.urllib.request.urlopen")
    def test_connection_refused(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.side_effect = OSError("Connection refused")
        b = RagBackend()
        result = b.health_check()
        self.assertFalse(result.ok)
        self.assertEqual(result.state, BackendState.OPEN)


class TestExecute(unittest.TestCase):
    @patch("council.backends.rag.urllib.request.urlopen")
    def test_success(self, mock_urlopen: MagicMock) -> None:
        search_result = {
            "query": "test",
            "total": 3,
            "items": [{"url": "http://example.com", "title": "Test", "score": 0.9}],
        }
        resp = MagicMock()
        resp.read.return_value = json.dumps(search_result).encode()
        resp.__enter__ = lambda s: s
        resp.__exit__ = MagicMock(return_value=False)
        mock_urlopen.return_value = resp

        b = RagBackend()
        result = b.execute(_make_task(), deadline_ms=9000)
        self.assertEqual(result.outcome, BackendOutcome.SUCCESS)
        self.assertEqual(result.payload["total"], 3)
        self.assertIsNotNone(result.latency_ms)

    @patch("council.backends.rag.urllib.request.urlopen")
    def test_timeout(self, mock_urlopen: MagicMock) -> None:
        import urllib.error
        mock_urlopen.side_effect = urllib.error.URLError("timed out")
        b = RagBackend()
        result = b.execute(_make_task(), deadline_ms=1000)
        self.assertEqual(result.outcome, BackendOutcome.TIMEOUT)
        self.assertTrue(result.retryable)

    @patch("council.backends.rag.urllib.request.urlopen")
    def test_unavailable(self, mock_urlopen: MagicMock) -> None:
        import urllib.error
        mock_urlopen.side_effect = urllib.error.URLError("Connection refused")
        b = RagBackend()
        result = b.execute(_make_task(), deadline_ms=9000)
        self.assertEqual(result.outcome, BackendOutcome.UNAVAILABLE)

    @patch("council.backends.rag.urllib.request.urlopen")
    def test_app_error(self, mock_urlopen: MagicMock) -> None:
        resp = MagicMock()
        resp.read.return_value = json.dumps({"error": "model not loaded yet"}).encode()
        resp.__enter__ = lambda s: s
        resp.__exit__ = MagicMock(return_value=False)
        mock_urlopen.return_value = resp

        b = RagBackend()
        result = b.execute(_make_task(), deadline_ms=9000)
        self.assertEqual(result.outcome, BackendOutcome.APP_ERROR)
        self.assertIn("model not loaded", result.message or "")

    def test_missing_query_returns_app_error(self) -> None:
        b = RagBackend()
        task = TaskPayload(
            task_id="tsk_bad",
            intent="search",
            payload={},
            created_by="test",
            fallback_policy="best_effort",
        )
        result = b.execute(task, deadline_ms=9000)
        self.assertEqual(result.outcome, BackendOutcome.APP_ERROR)


if __name__ == "__main__":
    unittest.main()
