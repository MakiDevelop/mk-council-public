from __future__ import annotations

import io
import json
from unittest.mock import patch

from council.mcp_shim import (
    HIGH_LEVEL_TOOLS,
    TOOLS,
    TOOL_TO_ENDPOINT,
    TRANSPORT_CONTENT_LENGTH,
    TRANSPORT_NDJSON,
    _translate_high_level_tool,
    handle_initialize,
    handle_message,
    handle_tools_call,
    handle_tools_list,
    read_message,
    write_message,
)


def _content_length_frame(obj: dict) -> bytes:
    body = json.dumps(obj).encode("utf-8")
    return f"Content-Length: {len(body)}\r\n\r\n".encode("utf-8") + body


def _ndjson_frame(obj: dict) -> bytes:
    return json.dumps(obj).encode("utf-8") + b"\n"


def test_tool_names() -> None:
    names = {tool["name"] for tool in TOOLS}
    assert names == {
        "submit_task",
        "list_backends",
        "record_dissent",
        "search_memory",
        "add_memory",
        "ask_llm",
    }


def test_removed_task_tools_are_gone() -> None:
    assert "get_task" not in TOOL_TO_ENDPOINT
    assert "cancel_task" not in TOOL_TO_ENDPOINT
    assert "get_task" not in {tool["name"] for tool in TOOLS}
    assert "cancel_task" not in {tool["name"] for tool in TOOLS}


def test_high_level_tools_have_translation_config() -> None:
    tool_names = {tool["name"] for tool in TOOLS}
    for tool_name in HIGH_LEVEL_TOOLS:
        assert tool_name in tool_names


def test_submit_task_requires_intent() -> None:
    submit = next(tool for tool in TOOLS if tool["name"] == "submit_task")
    assert "intent" in submit["inputSchema"]["required"]


def test_read_content_length_message() -> None:
    msg = {"jsonrpc": "2.0", "method": "ping", "id": 1}
    assert read_message(io.BytesIO(_content_length_frame(msg))) == msg


def test_read_ndjson_message() -> None:
    msg = {"jsonrpc": "2.0", "method": "ping", "id": 2}
    assert read_message(io.BytesIO(_ndjson_frame(msg))) == msg


def test_write_content_length_message() -> None:
    stream = io.BytesIO()
    write_message({"jsonrpc": "2.0", "id": 1, "result": {}}, stream, TRANSPORT_CONTENT_LENGTH)
    raw = stream.getvalue()
    assert raw.startswith(b"Content-Length: ")
    assert json.loads(raw.split(b"\r\n\r\n", 1)[1])["id"] == 1


def test_write_ndjson_message() -> None:
    stream = io.BytesIO()
    write_message({"jsonrpc": "2.0", "id": 1, "result": {}}, stream, TRANSPORT_NDJSON)
    raw = stream.getvalue()
    assert raw.endswith(b"\n")
    assert json.loads(raw.decode("utf-8"))["id"] == 1


def test_handle_initialize_returns_capabilities() -> None:
    response = handle_initialize({"jsonrpc": "2.0", "method": "initialize", "id": 1})
    assert response["id"] == 1
    assert response["result"]["serverInfo"]["name"] == "mk-council"


def test_handle_tools_list_returns_all_tools() -> None:
    response = handle_tools_list({"jsonrpc": "2.0", "method": "tools/list", "id": 2})
    assert len(response["result"]["tools"]) == len(TOOLS)


@patch("council.mcp_shim.http_post")
def test_submit_task_calls_correct_endpoint(mock_post) -> None:
    mock_post.return_value = {"ok": True, "result": {"value": "ok"}}
    msg = {
        "jsonrpc": "2.0",
        "method": "tools/call",
        "id": 3,
        "params": {
            "name": "submit_task",
            "arguments": {"intent": "search", "payload": {"query": "test"}},
        },
    }

    response = handle_tools_call(msg)

    mock_post.assert_called_once_with("/submit_task", {"intent": "search", "payload": {"query": "test"}})
    parsed = json.loads(response["result"]["content"][0]["text"])
    assert parsed["ok"] is True
    assert response["result"]["isError"] is False


def test_translate_search_memory() -> None:
    assert _translate_high_level_tool(
        "search_memory",
        {"query": "hello", "limit": 3, "namespace": "work"},
    ) == {
        "intent": "search",
        "payload": {"query": "hello", "top_k": 3, "namespace": "work"},
        "preferred_backend": "mem0",
        "fallback_policy": "strict",
        "deadline_ms": 20000,
        "created_by": "claude_code",
    }


@patch("council.mcp_shim.http_post")
def test_search_memory_translates_to_submit_task(mock_post) -> None:
    mock_post.return_value = {
        "ok": True,
        "result": {
            "results": [{"memory": "hello", "score": 0.9}],
            "namespace_filter": "work",
        },
        "selected_backend": "mem0",
    }
    msg = {
        "jsonrpc": "2.0",
        "method": "tools/call",
        "id": 4,
        "params": {
            "name": "search_memory",
            "arguments": {"query": "hello", "limit": 3, "namespace": "work"},
        },
    }

    response = handle_tools_call(msg)

    mock_post.assert_called_once_with(
        "/submit_task",
        {
            "intent": "search",
            "payload": {"query": "hello", "top_k": 3, "namespace": "work"},
            "preferred_backend": "mem0",
            "fallback_policy": "strict",
            "deadline_ms": 20000,
            "created_by": "claude_code",
        },
        timeout=22,
    )
    parsed = json.loads(response["result"]["content"][0]["text"])
    assert json.loads(parsed["result"]) == {
        "results": [{"memory": "hello", "score": 0.9}],
        "namespace_filter": "work",
    }


@patch("council.mcp_shim.http_post")
def test_add_memory_translates_to_submit_task(mock_post) -> None:
    mock_post.return_value = {
        "ok": True,
        "result": {"status": "added", "id": "mem-1"},
        "selected_backend": "mem0",
    }
    msg = {
        "jsonrpc": "2.0",
        "method": "tools/call",
        "id": 5,
        "params": {
            "name": "add_memory",
            "arguments": {"text": "remember this", "metadata": '{"namespace":"work"}'},
        },
    }

    response = handle_tools_call(msg)

    mock_post.assert_called_once_with(
        "/submit_task",
        {
            "intent": "memory_write",
            "payload": {"text": "remember this", "metadata": {"namespace": "work"}},
            "preferred_backend": "mem0",
            "fallback_policy": "strict",
            "deadline_ms": 60000,
            "created_by": "claude_code",
        },
        timeout=62,
    )
    parsed = json.loads(response["result"]["content"][0]["text"])
    assert json.loads(parsed["result"]) == {"status": "added", "id": "mem-1"}


def test_add_memory_rejects_invalid_metadata_json() -> None:
    msg = {
        "jsonrpc": "2.0",
        "method": "tools/call",
        "id": 6,
        "params": {
            "name": "add_memory",
            "arguments": {"text": "remember this", "metadata": "[]"},
        },
    }

    response = handle_tools_call(msg)

    assert response["result"]["isError"] is True
    parsed = json.loads(response["result"]["content"][0]["text"])
    assert "metadata" in parsed["error"]


@patch("council.mcp_shim.http_post")
def test_ask_llm_translates_to_submit_task(mock_post) -> None:
    mock_post.return_value = {
        "ok": True,
        "result": {"text": "hello", "model": "llama3:8b", "eval_count": 12},
        "selected_backend": "ollama",
    }
    msg = {
        "jsonrpc": "2.0",
        "method": "tools/call",
        "id": 7,
        "params": {
            "name": "ask_llm",
            "arguments": {"prompt": "say hi"},
        },
    }

    response = handle_tools_call(msg)

    mock_post.assert_called_once_with(
        "/submit_task",
        {
            "intent": "llm_delegate",
            "payload": {"prompt": "say hi"},
            "preferred_backend": "ollama",
            "fallback_policy": "strict",
            "deadline_ms": 30000,
            "created_by": "claude_code",
        },
        timeout=32,
    )
    parsed = json.loads(response["result"]["content"][0]["text"])
    assert json.loads(parsed["result"]) == {"text": "hello", "model": "llama3:8b"}


@patch("council.mcp_shim._direct_mem0_bypass")
@patch("council.mcp_shim.http_post")
def test_search_memory_uses_direct_bypass_when_recommended(mock_post, mock_bypass) -> None:
    mock_post.return_value = {
        "ok": False,
        "error": {"category": "BYPASS_RECOMMENDED", "message": "open breaker"},
    }
    mock_bypass.return_value = {"ok": True, "result": {"results": [{"memory": "cached"}]}}
    msg = {
        "jsonrpc": "2.0",
        "method": "tools/call",
        "id": 8,
        "params": {
            "name": "search_memory",
            "arguments": {"query": "hello"},
        },
    }

    response = handle_tools_call(msg)

    parsed = json.loads(response["result"]["content"][0]["text"])
    assert json.loads(parsed["result"]) == {"results": [{"memory": "cached"}]}
    assert response["result"]["isError"] is False


def test_unknown_tool_returns_error() -> None:
    response = handle_tools_call(
        {
            "jsonrpc": "2.0",
            "method": "tools/call",
            "id": 9,
            "params": {"name": "nonexistent", "arguments": {}},
        }
    )
    assert response["result"]["isError"] is True


def test_handle_message_routes_ping() -> None:
    assert handle_message({"jsonrpc": "2.0", "method": "ping", "id": 10}) == {
        "jsonrpc": "2.0",
        "id": 10,
        "result": {},
    }
