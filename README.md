![mk-council banner](docs/hero.png)

# mk-council

**English** | [繁體中文](README.zh-TW.md) | [日本語](README.ja.md)

> A local SQLite-based coordination substrate that adds a resilience layer to MCP-based agent workflows.
>
> **Status**: Maintenance mode — the v2.1 substrate is feature-complete and battle-tested in production. The repo is kept as a reference implementation and a fallback path; new features are not actively developed, but security fixes will land.

When MCP backends (e.g. `mem0`, `codex-cli`, `gemini-cli`, or any other MCP server) become unstable, mk-council absorbs the fallback / retry / circuit-breaker decisions so the orchestrator (e.g. Claude Code) doesn't have to reason about them inline.

## Design principle: default path, not the only legal path

mk-council is the **default coordination path** when healthy, **but never a monopoly**. The contract explicitly guarantees a bypass clause:

- When mk-council itself is degraded, the error envelope returns `COUNCIL_UNAVAILABLE` or `BYPASS_RECOMMENDED`.
- At that point the client is **allowed and encouraged** to call MCP backends directly, no longer treating direct calls as an anti-pattern.

This is the most important philosophical choice in the design: middleware that, when broken, converges multiple independent failure domains into a single point of failure is worse than no middleware at all.

## Architecture

```
MCP client (thin orchestrator)
    │ (single MCP connection, async poll pattern)
    ▼
┌──────────────────────────────────────┐
│  mk-council (Python 3.12+ stdlib)    │
│  ┌────────────────────────────────┐  │
│  │ HTTP JSON API (http.server)    │  │
│  │ submit / get / cancel / list / │  │
│  │ dissent                        │  │
│  └────────┬───────────────────────┘  │
│           │                          │
│  ┌────────▼──────────┐  ┌─────────┐  │
│  │ Writer Worker     │◄─┤ Leases  │  │
│  │ (CAS fencing)     │  │ + Gen   │  │
│  └────────┬──────────┘  └─────────┘  │
│           │                          │
│  ┌────────▼──────────────────────┐   │
│  │ SQLite WAL (5 core tables)    │   │
│  │ backends / tasks /            │   │
│  │ task_events / breaker_state / │   │
│  │ singleton_leases              │   │
│  └───────────────────────────────┘   │
└──────────────────────────────────────┘
    │
    ▼ (per-backend routing + fallback + bypass)
mem0 / ollama / RAG backends / etc.
```

## Tech stack (hard constraints)

- **Python 3.12+, stdlib-first**: `http.server` + `sqlite3` + `threading` + `subprocess`
- **SQLite WAL** + **single writer worker** + **SQL-level CAS fencing** (`WHERE generation = :writer_generation`)
- **No third-party heavy dependencies**: no FastAPI, SQLAlchemy, Pydantic, Redis, Celery, LangChain, LlamaIndex
- Rationale: minimize lock-in, maximize long-term portability, keep ops surface tiny

## Repo layout

```
council/                # implementation
├── server.py           # HTTP JSON API
├── tasks.py            # task lifecycle
├── writer.py           # single-writer worker
├── breaker.py          # circuit breaker
├── idempotency.py      # idempotency key resolution
├── envelope.py         # error envelope format
├── db.py               # SQLite WAL setup
├── mcp_shim.py         # MCP-side adapter
└── backends/           # backend adapters (mock / ollama / mem0 / rag)

tests/                  # 97 tests covering schema / breaker / lifecycle / chaos / MCP shim
spec/                   # MCP contract + SQL schema
scripts/                # init-db.sh + run-local.sh
```

## Quickstart

```bash
# Initialize SQLite DB
bash scripts/init-db.sh

# Run local server (default port 18791)
bash scripts/run-local.sh
# or
python3 -m council.server

# Run tests
python3 -m pytest tests/ -v
```

### Using mk-council as an MCP server

`council/mcp_shim.py` is the MCP stdio adapter. It translates MCP `tools/call` requests into council's HTTP JSON API.

To wire it up with Claude Code (or any other MCP client), point the client at the shim and set `COUNCIL_URL` so the shim knows where the council HTTP server lives:

```json
{
  "mcpServers": {
    "mk-council": {
      "command": "python3",
      "args": ["-m", "council.mcp_shim"],
      "env": {
        "COUNCIL_URL": "http://127.0.0.1:18791"
      }
    }
  }
}
```

The shim exposes MCP tools (`search_memory`, `add_memory`, `ask_llm`, plus the council primitives). When the council returns `COUNCIL_UNAVAILABLE` or `BYPASS_RECOMMENDED`, the shim falls back to the appropriate direct backend (for read-only intents) automatically — see the bypass clause above.

### Environment variables

- `COUNCIL_URL` — primary council URL the shim talks to (default: `http://127.0.0.1:18791`)
- `COUNCIL_URL_FALLBACK` — optional fallback URL for transport-level failover
- `COUNCIL_API_KEY` — optional shared secret added as `X-Council-Key` on outbound calls
- `OLLAMA_URL` — Ollama backend the server routes `llm_delegate` intents to (default: `http://localhost:11434`)
- `MEM0_URL` — mem0 backend (default: `http://127.0.0.1:8791`)
- `RAG_URL` — RAG backend (default: `http://127.0.0.1:8780`)

## Contract

See [`spec/contract-v2.md`](spec/contract-v2.md) for the full MCP contract:

- Intent / mode enums
- Fallback policies
- Deadlines & timeouts (default `deadline_ms=9000`, SQLite `busy_timeout=7000`)
- Idempotency semantics
- Task lifecycle states
- Error category taxonomy (exhaustive enum, including `COUNCIL_UNAVAILABLE` / `BYPASS_RECOMMENDED`)
- Single-writer + lease + fencing model

Schema: [`spec/schema-v2.sql`](spec/schema-v2.sql) (authoritative DDL), [`spec/schema-slim.sql`](spec/schema-slim.sql) (slimmed runtime variant).

## Why this exists

This project was built in response to repeated MCP-layer instability — same-day triple timeouts on a delegate tool that ate hours of debugging context. The conclusion: an MCP orchestrator that has no resilience substrate underneath it is effectively betting the entire reasoning chain on every backend being healthy at every step.

mk-council exists to make that bet survivable, while explicitly refusing to become a new single point of failure (see the bypass clause above).

## License

MIT — see [LICENSE](LICENSE).
