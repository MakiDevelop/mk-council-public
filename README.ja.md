![mk-council banner](docs/hero.png)

# mk-council

[English](README.md) | [繁體中文](README.zh-TW.md) | **日本語**

> MCP ベースのエージェントワークフローに耐障害性レイヤーを追加する、ローカル SQLite ベースの coordination substrate。
>
> **ステータス**: メンテナンスモード — v2.1 substrate は機能完成済み、本番環境で実証済み。本リポジトリはリファレンス実装およびフォールバック経路として保持されます。新機能は積極的に開発しませんが、セキュリティ修正は継続して取り込みます。

`mem0` / `codex-cli` / `gemini-cli` などの MCP バックエンドが不安定になったとき、mk-council が fallback / retry / circuit-breaker の判断を吸収します。これによりオーケストレーター（例: Claude Code）は推論ループ内でこれらを考慮する必要がなくなります。

## 設計原則: デフォルト経路であって、唯一の正規経路ではない

mk-council は健全な状態では**デフォルトの coordination 経路**ですが、**決して monopoly ではありません**。コントラクトには明示的に bypass 条項があります:

- mk-council 自体が degraded になると、error envelope は `COUNCIL_UNAVAILABLE` または `BYPASS_RECOMMENDED` を返します。
- そのときクライアントは MCP バックエンドを直接呼ぶことを**許可され、推奨されます**。直接呼び出しはもはやアンチパターンではありません。

これは本設計で最も重要な哲学的選択です: 壊れたときに複数の独立した故障領域を単一の故障点へと収束させてしまうミドルウェアは、**ミドルウェアが無い状態より悪い**。

## アーキテクチャ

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

## 技術スタック (ハード制約)

- **Python 3.12+、stdlib ファースト**: `http.server` + `sqlite3` + `threading` + `subprocess`
- **SQLite WAL** + **single writer worker** + **SQL レベル CAS fencing**（`WHERE generation = :writer_generation`）
- **重い第三者依存を避ける**: FastAPI / SQLAlchemy / Pydantic / Redis / Celery / LangChain / LlamaIndex は使用しません
- 理由: ベンダーロックインの最小化、長期可搬性の最大化、運用面積の最小化

## リポジトリ構成

```
council/                # 実装
├── server.py           # HTTP JSON API
├── tasks.py            # タスクライフサイクル
├── writer.py           # single-writer worker
├── breaker.py          # circuit breaker
├── idempotency.py      # idempotency key の解決
├── envelope.py         # error envelope フォーマット
├── db.py               # SQLite WAL セットアップ
├── mcp_shim.py         # MCP 側アダプタ
└── backends/           # バックエンドアダプタ (mock / ollama / mem0 / rag)

tests/                  # 97 テスト (schema / breaker / lifecycle / chaos / MCP shim)
spec/                   # MCP コントラクト + SQL スキーマ
scripts/                # init-db.sh + run-local.sh
```

## クイックスタート

```bash
# SQLite DB を初期化
bash scripts/init-db.sh

# ローカルサーバーを起動 (デフォルトポート 18791)
bash scripts/run-local.sh
# あるいは
python3 -m council.server

# テストを実行
python3 -m pytest tests/ -v
```

### MCP サーバーとして mk-council を利用する

`council/mcp_shim.py` は MCP stdio アダプタです。MCP の `tools/call` リクエストを council の HTTP JSON API に翻訳します。

Claude Code（あるいは他の MCP クライアント）と接続するには、クライアントを shim に向け、`COUNCIL_URL` を設定して shim に council HTTP サーバーの場所を伝えます:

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

Shim は MCP ツール（`search_memory` / `add_memory` / `ask_llm` および council の各種プリミティブ）を公開します。council が `COUNCIL_UNAVAILABLE` または `BYPASS_RECOMMENDED` を返した場合、shim は読み取り専用 intent に対して該当する直接バックエンドへ自動的にフォールバックします（上記 bypass 条項を参照）。

### 環境変数

- `COUNCIL_URL` — shim が通信する主要な council URL（デフォルト: `http://127.0.0.1:18791`）
- `COUNCIL_URL_FALLBACK` — transport レベル障害時のオプションフォールバック URL
- `COUNCIL_API_KEY` — オプションの shared secret。outbound 呼び出しの `X-Council-Key` ヘッダに追加
- `OLLAMA_URL` — サーバーが `llm_delegate` intent をルーティングする Ollama バックエンド（デフォルト: `http://localhost:11434`）
- `MEM0_URL` — mem0 バックエンド（デフォルト: `http://127.0.0.1:8791`）
- `RAG_URL` — RAG バックエンド（デフォルト: `http://127.0.0.1:8780`）

## コントラクト

完全な MCP コントラクトは [`spec/contract-v2.md`](spec/contract-v2.md) を参照:

- Intent / mode の enum
- フォールバックポリシー
- デッドラインとタイムアウト（デフォルト `deadline_ms=9000`、SQLite `busy_timeout=7000`）
- Idempotency セマンティクス
- タスクライフサイクル状態
- エラーカテゴリの enum（`COUNCIL_UNAVAILABLE` / `BYPASS_RECOMMENDED` を含む網羅的列挙）
- Single-writer + lease + fencing モデル

スキーマ: [`spec/schema-v2.sql`](spec/schema-v2.sql)（権威 DDL）、[`spec/schema-slim.sql`](spec/schema-slim.sql)（スリム化されたランタイム版）。

## なぜ存在するか

本プロジェクトは MCP 層の繰り返される不安定さへの応答として作られました — 例えば同一日に delegate ツールが三度連続でタイムアウトし、デバッグ文脈を何時間も消費した、というようなことです。結論: 下に耐障害性 substrate を持たない MCP オーケストレーターは、推論チェイン全体を「全てのバックエンドが毎ステップ健全であること」に賭けていることになります。

mk-council はその賭けを生き延びられるものにします。同時に、自身が新たな単一故障点になることを明示的に拒否します（上記の bypass 条項を参照）。

## License

MIT — [LICENSE](LICENSE) を参照してください。
