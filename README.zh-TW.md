![mk-council banner](docs/hero.png)

# mk-council

[English](README.md) | **繁體中文** | [日本語](README.ja.md)

> 本地 SQLite-based coordination substrate，為 MCP-based agent workflow 補上一層 resilience。
>
> **狀態**：維護模式 — v2.1 substrate 功能完整、已在 production 實戰驗證。本 repo 作為 reference implementation 與 fallback 路徑保留；不再主動開發新功能，但會繼續修補安全問題。

當 MCP backend（例如 `mem0` / `codex-cli` / `gemini-cli` 或其他 MCP server）變得不穩定時，mk-council 會吸收 fallback / retry / circuit-breaker 的決策，讓 orchestrator（例如 Claude Code）不需要在推理鏈內處理這些事。

## 設計原則：default path，不是唯一合法 path

mk-council 在健康時是**預設協調路徑**，但**永遠不是 monopoly**。合約明文保證 bypass clause：

- 當 mk-council 自身 degraded，error envelope 會回 `COUNCIL_UNAVAILABLE` 或 `BYPASS_RECOMMENDED`。
- 此時 client **被允許且被鼓勵**直接呼叫 MCP backend，不再視為 anti-pattern。

這是本設計最重要的哲學選擇：一個壞掉時會把多個獨立故障域收斂成單一故障點的中介層，**比沒有中介層更糟**。

## 架構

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

## 技術棧（硬約束）

- **Python 3.12+，stdlib 優先**：`http.server` + `sqlite3` + `threading` + `subprocess`
- **SQLite WAL** + **單一 writer worker** + **SQL 層級 CAS fencing**（`WHERE generation = :writer_generation`）
- **不依賴重型第三方套件**：不用 FastAPI / SQLAlchemy / Pydantic / Redis / Celery / LangChain / LlamaIndex
- 理由：最小化 vendor lock-in、最大化長期可攜性、運維面積極簡

## Repo 結構

```
council/                # 實作
├── server.py           # HTTP JSON API
├── tasks.py            # task lifecycle
├── writer.py           # 單一 writer worker
├── breaker.py          # circuit breaker
├── idempotency.py      # idempotency key 解析
├── envelope.py         # error envelope 格式
├── db.py               # SQLite WAL 設定
├── mcp_shim.py         # MCP 端 adapter
└── backends/           # backend 適配器（mock / ollama / mem0 / rag）

tests/                  # 97 個測試，覆蓋 schema / breaker / lifecycle / chaos / MCP shim
spec/                   # MCP contract + SQL schema
scripts/                # init-db.sh + run-local.sh
```

## 快速開始

```bash
# 初始化 SQLite DB
bash scripts/init-db.sh

# 啟動本地 server（預設 port 18791）
bash scripts/run-local.sh
# 或
python3 -m council.server

# 跑測試
python3 -m pytest tests/ -v
```

### 把 mk-council 當 MCP server 使用

`council/mcp_shim.py` 是 MCP stdio adapter。它把 MCP 的 `tools/call` 請求翻譯成 council 的 HTTP JSON API。

要接到 Claude Code（或任何其他 MCP client）時，把 client 指向 shim，並設定 `COUNCIL_URL` 告訴 shim council HTTP server 在哪裡：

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

Shim 對外提供 MCP tools（`search_memory` / `add_memory` / `ask_llm`，外加 council 的原生 tool）。當 council 回 `COUNCIL_UNAVAILABLE` 或 `BYPASS_RECOMMENDED`，shim 會自動 fallback 到對應的直連 backend（僅限 read-only intent）——詳見上方 bypass clause。

### 環境變數

- `COUNCIL_URL` — shim 連的主要 council URL（預設：`http://127.0.0.1:18791`）
- `COUNCIL_URL_FALLBACK` — 選用，當主 URL transport 失敗時的 fallback URL
- `COUNCIL_API_KEY` — 選用 shared secret，會以 `X-Council-Key` header 帶在 outbound call
- `OLLAMA_URL` — `llm_delegate` intent 路由到的 Ollama backend（預設：`http://localhost:11434`）
- `MEM0_URL` — mem0 backend（預設：`http://127.0.0.1:8791`）
- `RAG_URL` — RAG backend（預設：`http://127.0.0.1:8780`）

## 合約

完整 MCP 合約見 [`spec/contract-v2.md`](spec/contract-v2.md)：

- Intent / mode enums
- Fallback policy
- Deadline 與 timeout（預設 `deadline_ms=9000`、SQLite `busy_timeout=7000`）
- Idempotency 語意
- Task lifecycle 狀態
- 完整的 error category enum（含 `COUNCIL_UNAVAILABLE` / `BYPASS_RECOMMENDED`）
- Single-writer + lease + fencing 模型

Schema：[`spec/schema-v2.sql`](spec/schema-v2.sql)（權威 DDL）、[`spec/schema-slim.sql`](spec/schema-slim.sql)（精簡 runtime 變體）。

## 為什麼有這個專案

本專案是因應反覆出現的 MCP 層不穩定而生——例如同一天內某個 delegate tool 接連三次 timeout，吃掉好幾小時的 debug 上下文。結論：一個底下沒有 resilience substrate 的 MCP orchestrator，等於是賭整條推理鏈每一步每個 backend 都健康。

mk-council 的存在是讓這個賭注變得可承受，同時明確拒絕成為新的單點故障（見上方 bypass clause）。

## License

MIT — 見 [LICENSE](LICENSE)。
