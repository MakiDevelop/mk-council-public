-- mk-council schema-slim (slimdown revision)
-- Keeps: backends, breaker_state, routing_rules, backend_health, dissent_queue
-- Archived: tasks, task_events, singleton_leases, memories, memory_links,
--           task_tombstones, settings, governance_proposals, governance_votes
-- Full schema preserved in: archive/schema-v2-full.sql

PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 7000;
PRAGMA foreign_keys = ON;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -20000;

BEGIN;

CREATE TABLE IF NOT EXISTS backends (
    backend_id TEXT PRIMARY KEY,
    backend_type TEXT NOT NULL CHECK (backend_type IN ('mcp','http','cli','local')),
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0,1)),
    priority INTEGER NOT NULL DEFAULT 100,
    supports_intents TEXT NOT NULL,
    config_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS breaker_state (
    backend_id TEXT PRIMARY KEY,
    state TEXT NOT NULL CHECK (state IN ('closed','open','half_open')),
    opened_at TEXT,
    open_until TEXT,
    half_open_probe_limit INTEGER NOT NULL DEFAULT 1 CHECK (half_open_probe_limit >= 0),
    half_open_probe_inflight INTEGER NOT NULL DEFAULT 0 CHECK (half_open_probe_inflight >= 0),
    failure_threshold INTEGER NOT NULL DEFAULT 3 CHECK (failure_threshold >= 1),
    success_threshold INTEGER NOT NULL DEFAULT 2 CHECK (success_threshold >= 1),
    cooldown_seconds INTEGER NOT NULL DEFAULT 60 CHECK (cooldown_seconds >= 1),
    latency_threshold_ms INTEGER DEFAULT NULL CHECK (latency_threshold_ms IS NULL OR latency_threshold_ms >= 0),
    error_rate_threshold REAL DEFAULT NULL
        CHECK (error_rate_threshold IS NULL OR (error_rate_threshold >= 0.0 AND error_rate_threshold <= 1.0)),
    min_error_samples INTEGER NOT NULL DEFAULT 5 CHECK (min_error_samples >= 0),
    ewma_alpha REAL NOT NULL DEFAULT 0.2 CHECK (ewma_alpha > 0.0 AND ewma_alpha <= 1.0),
    reason_json TEXT,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (backend_id) REFERENCES backends(backend_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS routing_rules (
    rule_id INTEGER PRIMARY KEY AUTOINCREMENT,
    intent TEXT NOT NULL,
    backend_id TEXT NOT NULL,
    rank INTEGER NOT NULL,
    when_json TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (backend_id) REFERENCES backends(backend_id) ON DELETE CASCADE,
    UNIQUE(intent, rank)
);

-- backend_health: kept for breaker input but written in-memory first,
-- flushed to DB on state transitions only (slimdown rationale: health = in-memory)
CREATE TABLE IF NOT EXISTS backend_health (
    backend_id TEXT PRIMARY KEY,
    last_check_at TEXT,
    last_ok_at TEXT,
    last_error_at TEXT,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    consecutive_successes INTEGER NOT NULL DEFAULT 0,
    sample_count INTEGER NOT NULL DEFAULT 0 CHECK (sample_count >= 0),
    recent_error_rate REAL NOT NULL DEFAULT 0.0 CHECK (recent_error_rate >= 0.0 AND recent_error_rate <= 1.0),
    avg_latency_ms REAL,
    p95_latency_ms REAL,
    last_error_category TEXT,
    last_error_json TEXT,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (backend_id) REFERENCES backends(backend_id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS dissent_queue (
    dissent_id TEXT PRIMARY KEY,
    source_agent TEXT NOT NULL,
    target_plan TEXT,
    severity TEXT NOT NULL CHECK (severity IN ('low','medium','high','critical')),
    reason TEXT NOT NULL,
    proposed_action TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open','accepted','rejected','deferred')),
    resolution_note TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

-- Triggers for breaker_state consistency

CREATE TRIGGER IF NOT EXISTS trg_breaker_state_insert_limit
BEFORE INSERT ON breaker_state
FOR EACH ROW
BEGIN
    SELECT
        CASE
            WHEN NEW.half_open_probe_inflight > NEW.half_open_probe_limit THEN
                RAISE(ABORT, 'half_open_probe_inflight exceeds half_open_probe_limit')
        END;
END;

CREATE TRIGGER IF NOT EXISTS trg_breaker_state_update_limit
BEFORE UPDATE ON breaker_state
FOR EACH ROW
BEGIN
    SELECT
        CASE
            WHEN NEW.half_open_probe_inflight > NEW.half_open_probe_limit THEN
                RAISE(ABORT, 'half_open_probe_inflight exceeds half_open_probe_limit')
        END;
END;

-- Indexes

CREATE INDEX IF NOT EXISTS idx_backends_enabled_priority
    ON backends(enabled, priority);

CREATE INDEX IF NOT EXISTS idx_routing_rules_intent_rank
    ON routing_rules(intent, rank);

CREATE INDEX IF NOT EXISTS idx_dissent_queue_status_severity
    ON dissent_queue(status, severity, created_at);

-- Routing view (breaker-aware)

CREATE VIEW IF NOT EXISTS backend_routing_view AS
SELECT
    rr.intent,
    rr.backend_id,
    rr.rank,
    b.enabled,
    bs.state AS breaker_state,
    bh.recent_error_rate,
    bh.p95_latency_ms
FROM routing_rules rr
JOIN backends b ON b.backend_id = rr.backend_id
LEFT JOIN breaker_state bs ON bs.backend_id = rr.backend_id
LEFT JOIN backend_health bh ON bh.backend_id = rr.backend_id;

COMMIT;
