"""MCP stdio shim for mk-council.

Translates MCP JSON-RPC 2.0 over stdio into HTTP POST calls against the
mk-council server.

Claude Code currently speaks newline-delimited JSON over stdio, while some
other MCP clients still use HTTP-style ``Content-Length`` framing. This shim
accepts both on stdin and replies using the transport observed from the client
for the current session.

Usage:
    COUNCIL_URL=http://127.0.0.1:18791 python3 -m council.mcp_shim

Env:
    COUNCIL_URL  — base URL of council HTTP server (default http://127.0.0.1:18791)
"""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from typing import Any

COUNCIL_URL = os.environ.get("COUNCIL_URL", "http://127.0.0.1:18791")
COUNCIL_URL_FALLBACK = os.environ.get("COUNCIL_URL_FALLBACK", "")
MEM0_DIRECT_URL = os.environ.get("MEM0_DIRECT_URL", "http://127.0.0.1:8791")
COUNCIL_API_KEY = os.environ.get("COUNCIL_API_KEY", "")
HTTP_TIMEOUT_SEC = 3
FALLBACK_TIMEOUT_SEC = 15
DIRECT_MEM0_TIMEOUT_SEC = 10  # fallback default; overridden by deadline_ms when available
_BYPASS_CATEGORIES = frozenset({"COUNCIL_UNAVAILABLE", "BYPASS_RECOMMENDED"})
TRANSPORT_NDJSON = "ndjson"
TRANSPORT_CONTENT_LENGTH = "content-length"
ACTIVE_STDIO_TRANSPORT = TRANSPORT_NDJSON
DEBUG_STDERR = os.environ.get("MCP_SHIM_DEBUG", "") == "1"


SERVER_INFO = {
    "name": "mk-council",
    "version": "0.1.0",
}

CAPABILITIES = {
    "tools": {},
}

HIGH_LEVEL_TOOLS: dict[str, dict[str, Any]] = {
    "search_memory": {
        "intent": "search",
        "preferred_backend": "mem0",
        "fallback_policy": "strict",
        "deadline_ms": 20000,
    },
    "add_memory": {
        "intent": "memory_write",
        "preferred_backend": "mem0",
        "fallback_policy": "strict",
        "deadline_ms": 60000,
    },
    "ask_llm": {
        "intent": "llm_delegate",
        "preferred_backend": "ollama",
        "fallback_policy": "strict",
        "deadline_ms": 30000,
    },
}

TOOLS: list[dict[str, Any]] = [
    {
        "name": "submit_task",
        "description": (
            "Direct invoke via mk-council. Routes the request, checks breaker state, "
            "executes synchronously, and returns the backend result."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "intent": {
                    "type": "string",
                    "enum": ["memory_read", "memory_write", "llm_delegate", "code_exec", "search", "governance_vote"],
                    "description": "Task intent determining which backend handles it.",
                },
                "payload": {"type": "object", "description": "Task-specific payload (e.g. {query, top_k} for search)."},
                "fallback_policy": {"type": "string", "enum": ["strict", "allow_fallback", "queue_if_degraded", "best_effort"], "default": "allow_fallback"},
                "preferred_backend": {"type": "string", "description": "Preferred backend_id (optional)."},
                "deadline_ms": {"type": "integer", "default": 20000},
                "created_by": {"type": "string", "default": "claude_code"},
            },
            "required": ["intent"],
        },
    },
    {
        "name": "list_backends",
        "description": "List registered backends and their health/routing status.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "intent": {"type": "string", "description": "Filter by intent (optional)."},
            },
        },
    },
    {
        "name": "record_dissent",
        "description": "Record a dissent against a task or plan decision.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "source_agent": {"type": "string", "description": "Who is dissenting (provide this or dissenter)."},
                "dissenter": {
                    "type": "string",
                    "description": "Compatibility alias for source_agent (provide this or source_agent).",
                },
                "reason": {"type": "string", "description": "Why the current plan is risky or wrong."},
                "proposed_action": {
                    "type": "string",
                    "description": "What should be done instead.",
                },
                "task_id": {"type": "string", "description": "Optional task ID to link."},
                "severity": {
                    "type": "string",
                    "enum": ["low", "medium", "high", "critical"],
                    "default": "medium",
                },
                "target_plan": {"type": "string", "description": "Optional plan identifier."},
                "risk_tier": {
                    "type": "string",
                    "enum": ["low", "medium", "high", "critical"],
                },
            },
            "required": ["reason", "proposed_action"],
        },
    },
    {
        "name": "search_memory",
        "description": (
            "Search memories via mk-council using mem0; returns explicit "
            "BACKEND_UNAVAILABLE if the mem0 breaker is open."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Search query."},
                "limit": {
                    "type": "integer",
                    "default": 5,
                    "description": "Max results.",
                },
                "namespace": {
                    "type": "string",
                    "default": "",
                    "description": "Optional namespace filter.",
                },
                "deadline_ms": {
                    "type": "integer",
                    "default": 20000,
                    "description": "Timeout in ms.",
                },
            },
            "required": ["query"],
        },
    },
    {
        "name": "add_memory",
        "description": (
            "Add a memory via mk-council (routes to mem0 backend with circuit "
            "breaker protection)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "text": {"type": "string", "description": "Memory content to store."},
                "metadata": {
                    "type": "string",
                    "default": "{}",
                    "description": (
                        "JSON metadata (namespace, memory_type, source, importance)."
                    ),
                },
                "deadline_ms": {
                    "type": "integer",
                    "default": 60000,
                    "description": "Timeout in ms (default 60s for embedding + fact extraction pipeline).",
                },
            },
            "required": ["text"],
        },
    },
    {
        "name": "ask_llm",
        "description": (
            "Delegate a prompt to a local LLM via mk-council (routes to an Ollama backend)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "prompt": {
                    "type": "string",
                    "description": "The prompt to send.",
                },
                "model": {
                    "type": "string",
                    "default": "llama3:8b",
                    "description": "Ollama model name.",
                },
                "system": {
                    "type": "string",
                    "description": "Optional system prompt.",
                },
                "messages": {
                    "type": "array",
                    "items": {"type": "object"},
                    "description": "Chat messages (alternative to prompt).",
                },
                "deadline_ms": {
                    "type": "integer",
                    "default": 30000,
                    "description": "Timeout in ms (default 30s for LLM).",
                },
            },
            "required": ["prompt"],
        },
    },
]

TOOL_TO_ENDPOINT = {
    "submit_task": "/submit_task",
    "list_backends": "/list_backends",
    "record_dissent": "/record_dissent",
}


# ── MCP framing ──


def _parse_ndjson_line(line: bytes) -> dict[str, Any] | None:
    try:
        return json.loads(line.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None


def _read_content_length_message(stream: Any, first_header: bytes) -> dict[str, Any] | None:
    content_length = -1
    line_str = first_header.decode("utf-8", errors="replace").strip()
    if line_str.lower().startswith("content-length:"):
        try:
            content_length = int(line_str.split(":", 1)[1].strip())
        except ValueError:
            return None

    while True:
        line = stream.readline()
        if not line:
            return None
        line_str = line.decode("utf-8", errors="replace").strip()
        if not line_str:
            break
        if line_str.lower().startswith("content-length:"):
            try:
                content_length = int(line_str.split(":", 1)[1].strip())
            except ValueError:
                continue

    if content_length < 0:
        return None

    body = stream.read(content_length)
    if not body:
        return None
    try:
        return json.loads(body.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None


def read_message(stream: Any = None) -> dict[str, Any] | None:
    """Read one JSON-RPC message from stream.

    Supports both newline-delimited JSON and Content-Length framing.
    """
    if stream is None:
        stream = sys.stdin.buffer

    while True:
        line = stream.readline()
        if not line:
            return None
        line_str = line.decode("utf-8", errors="replace").strip()
        if not line_str:
            continue
        if line_str.startswith("{"):
            global ACTIVE_STDIO_TRANSPORT
            ACTIVE_STDIO_TRANSPORT = TRANSPORT_NDJSON
            return _parse_ndjson_line(line)
        if line_str.lower().startswith("content-length:") or line_str.lower().startswith("content-type:"):
            # Start of HTTP-style headers — delegate to Content-Length parser
            ACTIVE_STDIO_TRANSPORT = TRANSPORT_CONTENT_LENGTH
            return _read_content_length_message(stream, line)
        # Unknown line — skip (don't exit, could be a stray header)


def write_message(msg: dict[str, Any], stream: Any = None, transport: str | None = None) -> None:
    """Write one JSON-RPC message to stream."""
    if stream is None:
        stream = sys.stdout.buffer

    if transport is None:
        transport = ACTIVE_STDIO_TRANSPORT

    encoded = json.dumps(msg, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if transport == TRANSPORT_CONTENT_LENGTH:
        header = f"Content-Length: {len(encoded)}\r\n\r\n".encode("utf-8")
        stream.write(header)
        stream.write(encoded)
        stream.flush()
        return

    stream.write(encoded + b"\n")
    stream.flush()


# ── HTTP proxy ──


def _do_post(base_url: str, endpoint: str, body: dict[str, Any], timeout: int, with_api_key: bool = False) -> dict[str, Any] | None:
    """POST JSON to a council URL. Returns parsed dict on success/business-error, None on transport failure."""
    url = base_url.rstrip("/") + endpoint
    data = json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    headers = {"Content-Type": "application/json; charset=utf-8"}
    if with_api_key and COUNCIL_API_KEY:
        headers["X-Council-Key"] = COUNCIL_API_KEY
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        try:
            return json.loads(exc.read().decode("utf-8"))
        except Exception:
            return None
    except (urllib.error.URLError, OSError, TimeoutError, ValueError):
        return None


def _transport_error_envelope(message: str) -> dict[str, Any]:
    return {"ok": False, "error": {"category": "COUNCIL_UNAVAILABLE", "message": message}}


def http_post(
    endpoint: str,
    body: dict[str, Any],
    *,
    timeout: int | None = None,
) -> dict[str, Any]:
    """POST with automatic fallback: try primary URL, then fallback URL on transport failure only."""
    primary_timeout = timeout or HTTP_TIMEOUT_SEC
    result = _do_post(COUNCIL_URL, endpoint, body, primary_timeout)
    if result is not None:
        return result
    if not COUNCIL_URL_FALLBACK:
        return _transport_error_envelope(f"primary unreachable: {COUNCIL_URL}")
    fallback_timeout = timeout or FALLBACK_TIMEOUT_SEC
    fallback = _do_post(
        COUNCIL_URL_FALLBACK,
        endpoint,
        body,
        fallback_timeout,
        with_api_key=True,
    )
    if fallback is not None:
        return fallback
    return _transport_error_envelope("both primary and fallback unreachable")


def _do_get_health(base_url: str, timeout: int, with_api_key: bool = False) -> dict[str, Any] | None:
    """GET /health. Returns parsed dict or None on transport failure."""
    url = base_url.rstrip("/") + "/health"
    headers = {}
    if with_api_key and COUNCIL_API_KEY:
        headers["X-Council-Key"] = COUNCIL_API_KEY
    req = urllib.request.Request(url, method="GET", headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception:
        return None


def http_get_health() -> dict[str, Any]:
    """Health check with fallback on transport failure only."""
    result = _do_get_health(COUNCIL_URL, 3)
    if result is not None:
        return result
    if not COUNCIL_URL_FALLBACK:
        return {"ok": False, "error": "primary unreachable"}
    fallback = _do_get_health(COUNCIL_URL_FALLBACK, 5, with_api_key=True)
    if fallback is not None:
        return fallback
    return {"ok": False, "error": "both primary and fallback unreachable"}


def _decode_mem0_rpc_response(response: dict[str, Any]) -> tuple[bool, Any]:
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


def _direct_mem0_bypass(
    tool_name: str,
    arguments: dict[str, Any],
    *,
    timeout_sec: int | None = None,
) -> dict[str, Any]:
    # Only search_memory is safe for bypass (read-only, no dedup risk).
    # add_memory bypass is disabled — council idempotency_key cannot be forwarded
    # to mem0, so an ambiguous-commit scenario could write the same memory twice.
    if tool_name != "search_memory":
        return {
            "ok": False,
            "error": {
                "category": "DIRECT_BYPASS_FAILED",
                "message": f"bypass disabled for write tool: {tool_name}",
            },
        }

    tool_arguments = {
        "query": arguments["query"],
        "limit": arguments.get("limit", 5),
        "namespace": arguments.get("namespace", ""),
    }

    request_body = {
        "jsonrpc": "2.0",
        "method": "tools/call",
        "params": {
            "name": tool_name,
            "arguments": tool_arguments,
        },
        "id": 1,
    }

    effective_timeout = timeout_sec if timeout_sec is not None else DIRECT_MEM0_TIMEOUT_SEC

    request = urllib.request.Request(
        MEM0_DIRECT_URL.rstrip("/") + "/mcp",
        data=json.dumps(request_body, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
        method="POST",
    )

    try:
        with urllib.request.urlopen(request, timeout=effective_timeout) as response:
            rpc_response = json.loads(response.read().decode("utf-8"))
        is_error, payload = _decode_mem0_rpc_response(rpc_response)
        if is_error:
            raise ValueError(json.dumps(payload, ensure_ascii=False))
        return {"ok": True, "result": payload}
    except Exception as exc:
        return {
            "ok": False,
            "error": {
                "category": "DIRECT_BYPASS_FAILED",
                "message": str(exc),
            },
        }


# ── JSON-RPC handlers ──


def handle_initialize(msg: dict[str, Any]) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": msg.get("id"),
        "result": {
            "protocolVersion": "2024-11-05",
            "serverInfo": SERVER_INFO,
            "capabilities": CAPABILITIES,
        },
    }


def handle_tools_list(msg: dict[str, Any]) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": msg.get("id"),
        "result": {"tools": TOOLS},
    }


def _translate_high_level_tool(tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    """Convert a high-level tool call into a submit_task body."""
    config = HIGH_LEVEL_TOOLS[tool_name]

    if tool_name == "search_memory":
        payload = {
            "query": arguments.get("query", ""),
            "top_k": arguments.get("limit", 5),
            "namespace": arguments.get("namespace", ""),
        }
    elif tool_name == "add_memory":
        metadata = arguments.get("metadata", "{}")
        if isinstance(metadata, dict):
            parsed_metadata = metadata
        else:
            parsed_metadata = json.loads(metadata)
        if not isinstance(parsed_metadata, dict):
            raise ValueError("metadata must decode to a JSON object")
        payload = {
            "text": arguments.get("text", ""),
            "metadata": parsed_metadata,
        }
    elif tool_name == "ask_llm":
        payload = {}
        if "prompt" in arguments:
            payload["prompt"] = arguments["prompt"]
        if "messages" in arguments:
            payload["messages"] = arguments["messages"]
        if "model" in arguments:
            payload["model"] = arguments["model"]
        if "system" in arguments:
            payload["system"] = arguments["system"]
    else:
        raise ValueError(f"unknown high-level tool: {tool_name}")

    submit_body = {
        "intent": config["intent"],
        "payload": payload,
        "preferred_backend": config["preferred_backend"],
        "fallback_policy": config["fallback_policy"],
        "deadline_ms": arguments.get("deadline_ms", config["deadline_ms"]),
        "created_by": "claude_code",
    }

    return submit_body


def _extract_task_result(tool_name: str, response: dict[str, Any]) -> dict[str, Any]:
    """Extract the backend result from a direct invoke response for cleaner output."""
    if not response.get("ok", False):
        return response

    if response.get("_bypass"):
        return {"result": json.dumps(response.get("result"), ensure_ascii=False)}

    task_result = response.get("result")
    if task_result is None:
        return response

    if tool_name in {"search_memory", "add_memory"}:
        if (
            isinstance(task_result, dict)
            and set(task_result) == {"result"}
            and isinstance(task_result.get("result"), str)
        ):
            return task_result
        return {"result": json.dumps(task_result, ensure_ascii=False)}

    if tool_name == "ask_llm":
        if not isinstance(task_result, dict):
            return {"result": json.dumps(task_result, ensure_ascii=False)}
        return {
            "result": json.dumps(
                {
                    "text": task_result.get("text", ""),
                    "model": task_result.get("model", ""),
                },
                ensure_ascii=False,
            )
        }

    return response


def handle_tools_call(msg: dict[str, Any]) -> dict[str, Any]:
    params = msg.get("params", {})
    tool_name = params.get("name", "")
    arguments = params.get("arguments", {})

    if tool_name in HIGH_LEVEL_TOOLS:
        try:
            submit_body = _translate_high_level_tool(tool_name, arguments)
            deadline_ms = int(
                submit_body.get("deadline_ms", HIGH_LEVEL_TOOLS[tool_name]["deadline_ms"])
            )
        except Exception as exc:
            return {
                "jsonrpc": "2.0",
                "id": msg.get("id"),
                "result": {
                    "content": [{"type": "text", "text": json.dumps({"error": str(exc)})}],
                    "isError": True,
                },
            }

        deadline_s = (deadline_ms // 1000) + 2
        result = http_post("/submit_task", submit_body, timeout=deadline_s)
        error_category = result.get("error", {}).get("category", "")
        if (
            not result.get("ok", False)
            and error_category in _BYPASS_CATEGORIES
            and tool_name in ("search_memory", "add_memory")
        ):
            bypass_timeout = max((deadline_ms // 1000) - 1, 3)
            bypass_result = _direct_mem0_bypass(
                tool_name, arguments, timeout_sec=bypass_timeout,
            )
            if bypass_result.get("ok", False):
                bypass_result["_bypass"] = True
            result = bypass_result
        task_result = _extract_task_result(tool_name, result)
        return {
            "jsonrpc": "2.0",
            "id": msg.get("id"),
            "result": {
                "content": [{"type": "text", "text": json.dumps(task_result, ensure_ascii=False)}],
                "isError": not result.get("ok", False),
            },
        }

    endpoint = TOOL_TO_ENDPOINT.get(tool_name)
    if endpoint is None:
        return {
            "jsonrpc": "2.0",
            "id": msg.get("id"),
            "result": {
                "content": [{"type": "text", "text": json.dumps({"error": f"unknown tool: {tool_name}"})}],
                "isError": True,
            },
        }

    result = http_post(endpoint, arguments)
    return {
        "jsonrpc": "2.0",
        "id": msg.get("id"),
        "result": {
            "content": [{"type": "text", "text": json.dumps(result, ensure_ascii=False)}],
            "isError": not result.get("ok", False),
        },
    }


def handle_message(msg: dict[str, Any]) -> dict[str, Any] | None:
    """Route a JSON-RPC message to the appropriate handler. Returns None for notifications."""
    method = msg.get("method", "")
    msg_id = msg.get("id")

    if method == "initialize":
        return handle_initialize(msg)
    if method == "notifications/initialized":
        return None  # notification, no response
    if method == "tools/list":
        return handle_tools_list(msg)
    if method == "tools/call":
        return handle_tools_call(msg)
    if method == "ping":
        return {"jsonrpc": "2.0", "id": msg_id, "result": {}}

    # Unknown method — ignore notifications, error on requests
    if msg_id is None:
        return None
    return {
        "jsonrpc": "2.0",
        "id": msg_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"},
    }


# ── Main loop ──


def _dbg(text: str) -> None:
    """Write debug line to stderr (visible in Claude Code debug logs, never on stdout)."""
    if not DEBUG_STDERR:
        return
    sys.stderr.write(f"[mcp-shim] {text}\n")
    sys.stderr.flush()


def main() -> None:
    # NOTE: Do NOT block here with health checks or HTTP calls.
    # Claude Code has a startup timeout for MCP servers — if we don't
    # enter the message loop immediately, the process gets killed.
    # Health is checked lazily on first tools/call.

    _dbg(f"started pid={os.getpid()} COUNCIL_URL={COUNCIL_URL}")
    _dbg(f"stdin isatty={sys.stdin.isatty()} stdout isatty={sys.stdout.isatty()}")

    while True:
        _dbg("waiting for message...")
        msg = read_message()
        if msg is None:
            _dbg("read_message returned None — EOF or bad frame, exiting")
            break
        method = msg.get("method", "?")
        msg_id = msg.get("id", "N/A")
        _dbg(f"received method={method} id={msg_id}")
        response = handle_message(msg)
        if response is not None:
            _dbg(f"sending response for method={method} id={msg_id}")
            write_message(response)
            _dbg(f"response sent for method={method}")
        else:
            _dbg(f"no response needed for method={method} (notification)")

    _dbg("main loop ended")


if __name__ == "__main__":
    main()
