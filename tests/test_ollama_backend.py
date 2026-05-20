"""Tests for council.backends.ollama."""

from __future__ import annotations

import io
import json
import unittest
import urllib.error
from unittest.mock import MagicMock, patch

from council.backends import BackendOutcome, BackendState, TaskPayload
from council.backends.ollama import OllamaBackend


def _make_task(payload: dict[str, object] | None = None) -> TaskPayload:
    return TaskPayload(
        task_id="tsk_ollama",
        intent="llm_delegate",
        payload={"prompt": "hello ollama"} if payload is None else payload,
        created_by="test",
        fallback_policy="best_effort",
    )


def _make_json_response(payload: object) -> MagicMock:
    response = MagicMock()
    response.read.return_value = json.dumps(payload).encode("utf-8")
    response.__enter__ = lambda s: s
    response.__exit__ = MagicMock(return_value=False)
    return response


def _request_body(mock_urlopen: MagicMock) -> dict[str, object]:
    request = mock_urlopen.call_args.args[0]
    assert request.data is not None
    return json.loads(request.data.decode("utf-8"))


class TestHealthCheck(unittest.TestCase):
    @patch("council.backends.ollama.urllib.request.urlopen")
    def test_healthy(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.return_value = _make_json_response(
            {"models": [{"name": "llama3:8b"}, {"name": "qwen2:7b"}]}
        )

        backend = OllamaBackend()
        result = backend.health_check()

        self.assertTrue(result.ok)
        self.assertEqual(result.state, BackendState.CLOSED)
        self.assertEqual(result.message, "2 models available")
        request = mock_urlopen.call_args.args[0]
        self.assertEqual(request.full_url, f"{backend._base_url}/api/tags")
        self.assertEqual(request.get_method(), "GET")

    @patch("council.backends.ollama.urllib.request.urlopen")
    def test_network_error(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.side_effect = OSError("Connection refused")

        backend = OllamaBackend()
        result = backend.health_check()

        self.assertFalse(result.ok)
        self.assertEqual(result.state, BackendState.OPEN)
        self.assertIn("Connection refused", result.message or "")


class TestExecute(unittest.TestCase):
    @patch("council.backends.ollama.urllib.request.urlopen")
    def test_generate_success(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.return_value = _make_json_response(
            {
                "model": "llama3:8b",
                "response": "Hello from Ollama",
                "done": True,
                "done_reason": "stop",
                "total_duration": 1_250_000_000,
                "eval_count": 12,
            }
        )

        backend = OllamaBackend()
        result = backend.execute(
            _make_task({"prompt": "hello ollama", "system": "be concise"}),
            deadline_ms=2500,
        )

        self.assertEqual(result.outcome, BackendOutcome.SUCCESS)
        self.assertEqual(result.payload["text"], "Hello from Ollama")
        self.assertEqual(result.payload["model"], "llama3:8b")
        self.assertEqual(result.payload["eval_count"], 12)
        self.assertEqual(result.payload["total_duration_ms"], 1250)
        self.assertEqual(mock_urlopen.call_args.kwargs["timeout"], 2.5)
        request_body = _request_body(mock_urlopen)
        self.assertEqual(request_body["model"], "llama3:8b")
        self.assertEqual(request_body["stream"], False)
        self.assertEqual(request_body["prompt"], "be concise\n\nhello ollama")

    @patch("council.backends.ollama.urllib.request.urlopen")
    def test_chat_success(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.return_value = _make_json_response(
            {
                "model": "llama3:8b",
                "message": {"role": "assistant", "content": "chat reply"},
                "done": True,
                "total_duration": 800_000_000,
            }
        )

        backend = OllamaBackend()
        result = backend.execute(
            _make_task(
                {
                    "messages": [{"role": "user", "content": "say hi"}],
                    "system": "answer briefly",
                }
            ),
            deadline_ms=1800,
        )

        self.assertEqual(result.outcome, BackendOutcome.SUCCESS)
        self.assertEqual(result.payload["text"], "chat reply")
        self.assertEqual(result.payload["total_duration_ms"], 800)
        request_body = _request_body(mock_urlopen)
        self.assertEqual(request_body["model"], "llama3:8b")
        self.assertEqual(request_body["stream"], False)
        self.assertEqual(
            request_body["messages"],
            [
                {"role": "system", "content": "answer briefly"},
                {"role": "user", "content": "say hi"},
            ],
        )

    def test_missing_prompt_and_messages_returns_app_error(self) -> None:
        backend = OllamaBackend()

        result = backend.execute(_make_task({}), deadline_ms=1000)

        self.assertEqual(result.outcome, BackendOutcome.APP_ERROR)
        self.assertEqual(result.message, "payload.prompt or payload.messages is required")

    @patch("council.backends.ollama.urllib.request.urlopen")
    def test_timeout_returns_timeout_outcome(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.side_effect = urllib.error.URLError("timed out")

        backend = OllamaBackend()
        result = backend.execute(_make_task(), deadline_ms=1000)

        self.assertEqual(result.outcome, BackendOutcome.TIMEOUT)
        self.assertTrue(result.retryable)

    @patch("council.backends.ollama.urllib.request.urlopen")
    def test_connection_refused_returns_unavailable(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.side_effect = urllib.error.URLError("Connection refused")

        backend = OllamaBackend()
        result = backend.execute(_make_task(), deadline_ms=1000)

        self.assertEqual(result.outcome, BackendOutcome.UNAVAILABLE)
        self.assertTrue(result.retryable)

    @patch("council.backends.ollama.urllib.request.urlopen")
    def test_model_override_via_payload(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.return_value = _make_json_response(
            {
                "model": "llama3.3:70b",
                "response": "override works",
                "done": True,
                "total_duration": 900_000_000,
            }
        )

        backend = OllamaBackend()
        result = backend.execute(
            _make_task({"prompt": "hello ollama", "model": "llama3.3:70b"}),
            deadline_ms=1500,
        )

        self.assertEqual(result.outcome, BackendOutcome.SUCCESS)
        self.assertEqual(result.payload["model"], "llama3.3:70b")
        request_body = _request_body(mock_urlopen)
        self.assertEqual(request_body["model"], "llama3.3:70b")

    @patch("council.backends.ollama.urllib.request.urlopen")
    def test_http_404_returns_app_error(self, mock_urlopen: MagicMock) -> None:
        mock_urlopen.side_effect = urllib.error.HTTPError(
            url="http://ollama.local/api/generate",
            code=404,
            msg="Not Found",
            hdrs=None,
            fp=io.BytesIO(b'{"error":"model not found"}'),
        )

        backend = OllamaBackend()
        result = backend.execute(_make_task(), deadline_ms=1500)

        self.assertEqual(result.outcome, BackendOutcome.APP_ERROR)
        self.assertEqual(result.message, "model not found")
        self.assertEqual(result.details["status_code"], 404)


if __name__ == "__main__":
    unittest.main()
