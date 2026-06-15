PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA busy_timeout = 7000;
PRAGMA foreign_keys = ON;
PRAGMA temp_store = MEMORY;
PRAGMA cache_size = -20000;
PRAGMA wal_autocheckpoint = 1000;
PRAGMA journal_size_limit = 67108864;

BEGIN;

-- === Phase 1 Core (5 tables) ===
-- backends / tasks / task_events / breaker_state / singleton_leases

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

CREATE TABLE IF NOT EXISTS tasks (
    task_id TEXT PRIMARY KEY,
    parent_task_id TEXT,
    intent TEXT NOT NULL CHECK (intent IN ('memory_read','memory_write','llm_delegate','code_exec','search','governance_vote')),
    status TEXT NOT NULL CHECK (status IN ('queued','running','succeeded','failed','cancelled','partial','deadletter')),
    mode TEXT NOT NULL CHECK (mode IN ('sync','async','auto')),
    fallback_policy TEXT NOT NULL CHECK (fallback_policy IN ('strict','allow_fallback','queue_if_degraded','best_effort')),
    preferred_backend TEXT,
    selected_backend TEXT,
    current_attempt INTEGER NOT NULL DEFAULT 0 CHECK (current_attempt >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts >= 1),
    priority INTEGER NOT NULL DEFAULT 100,
    idempotency_key TEXT,
    payload_fingerprint TEXT,
    payload_json TEXT NOT NULL,
    result_json TEXT,
    error_json TEXT,
    created_by TEXT NOT NULL DEFAULT 'claude_code',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    started_at TEXT,
    finished_at TEXT,
    deadline_at TEXT,
    lease_until TEXT,
    expired_at TEXT,
    retention_until TEXT,
    cancel_requested_at TEXT,
    FOREIGN KEY (parent_task_id) REFERENCES tasks(task_id) ON DELETE SET NULL,
    FOREIGN KEY (preferred_backend) REFERENCES backends(backend_id) ON DELETE SET NULL,
    FOREIGN KEY (selected_backend) REFERENCES backends(backend_id) ON DELETE SET NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_idem_scope
    ON tasks(created_by, intent, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS task_events (
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    event_type TEXT NOT NULL,
    backend_id TEXT,
    payload_json TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (task_id) REFERENCES tasks(task_id) ON DELETE CASCADE,
    FOREIGN KEY (backend_id) REFERENCES backends(backend_id) ON DELETE SET NULL,
    UNIQUE(task_id, seq)
);

CREATE TABLE IF NOT EXISTS singleton_leases (
    role TEXT PRIMARY KEY, -- 'writer','dispatcher','poller',...
    worker_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    leased_at TEXT NOT NULL,
    lease_until TEXT NOT NULL,
    meta_json TEXT NOT NULL
);

-- Core indexes

CREATE INDEX IF NOT EXISTS idx_tasks_status_priority_created
    ON tasks(status, priority, created_at);

CREATE INDEX IF NOT EXISTS idx_tasks_deadline
    ON tasks(deadline_at);

CREATE INDEX IF NOT EXISTS idx_tasks_retention_until
    ON tasks(retention_until);

CREATE INDEX IF NOT EXISTS idx_task_events_task
    ON task_events(task_id, seq);

CREATE INDEX IF NOT EXISTS idx_backends_enabled_priority
    ON backends(enabled, priority);

-- Triggers for breaker_state consistency: half_open_probe_inflight <= half_open_probe_limit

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

-- Triggers to maintain tasks.expired_at

CREATE TRIGGER IF NOT EXISTS trg_tasks_set_expired_at
AFTER UPDATE OF status ON tasks
FOR EACH ROW
WHEN NEW.status = 'deadletter' AND NEW.deadline_at IS NOT NULL AND NEW.expired_at IS NULL
BEGIN
    UPDATE tasks
    SET expired_at = CURRENT_TIMESTAMP
    WHERE task_id = NEW.task_id;
END;

-- === Phase 2 Extension (future) ===
-- memories / memory_links / dissent_queue / backend_health / routing_rules / settings / task_tombstones / governance*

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

CREATE TABLE IF NOT EXISTS memories (
    memory_id TEXT PRIMARY KEY,
    namespace TEXT NOT NULL,
    subject TEXT,
    content TEXT NOT NULL,
    content_hash TEXT NOT NULL,
    source TEXT NOT NULL,
    confidence REAL NOT NULL DEFAULT 0.5 CHECK (confidence >= 0.0 AND confidence <= 1.0),
    freshness_score REAL NOT NULL DEFAULT 0.5 CHECK (freshness_score >= 0.0 AND freshness_score <= 1.0),
    metadata_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS memory_links (
    link_id INTEGER PRIMARY KEY AUTOINCREMENT,
    from_memory_id TEXT NOT NULL,
    to_memory_id TEXT NOT NULL,
    relation TEXT NOT NULL,
    weight REAL NOT NULL DEFAULT 1.0,
    created_at TEXT NOT NULL,
    FOREIGN KEY (from_memory_id) REFERENCES memories(memory_id) ON DELETE CASCADE,
    FOREIGN KEY (to_memory_id) REFERENCES memories(memory_id) ON DELETE CASCADE,
    UNIQUE(from_memory_id, to_memory_id, relation)
);

CREATE TABLE IF NOT EXISTS dissent_queue (
    dissent_id TEXT PRIMARY KEY,
    task_id TEXT,
    source_agent TEXT NOT NULL,
    target_plan TEXT,
    severity TEXT NOT NULL CHECK (severity IN ('low','medium','high','critical')),
    reason TEXT NOT NULL,
    proposed_action TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open','accepted','rejected','deferred')),
    resolution_note TEXT,
    risk_tier TEXT CHECK (risk_tier IN ('low','medium','high','critical')),
    governance_state TEXT CHECK (governance_state IN ('open','provisional','ratified','rejected','expired')),
    dissent_ttl_until TEXT,
    frozen_until TEXT,
    side_effect_state TEXT CHECK (side_effect_state IN ('allowed','frozen','blocked')),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (task_id) REFERENCES tasks(task_id) ON DELETE SET NULL
);

CREATE TABLE IF NOT EXISTS task_tombstones (
    task_id TEXT PRIMARY KEY,
    final_status TEXT NOT NULL,
    expired_at TEXT,
    retention_until TEXT,
    meta_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS settings (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS governance_proposals (
    proposal_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    description TEXT,
    target_plan TEXT,
    risk_tier TEXT CHECK (risk_tier IN ('low','medium','high','critical')),
    created_by TEXT NOT NULL,
    created_at TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('open','provisional','ratified','rejected','expired')),
    meta_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS governance_votes (
    vote_id TEXT PRIMARY KEY,
    proposal_id TEXT NOT NULL,
    voter TEXT NOT NULL,
    vote TEXT NOT NULL CHECK (vote IN ('approve','reject','abstain')),
    reason TEXT,
    created_at TEXT NOT NULL,
    meta_json TEXT NOT NULL,
    FOREIGN KEY (proposal_id) REFERENCES governance_proposals(proposal_id) ON DELETE CASCADE
);

-- === ACA L5 Decision lifecycle ===

CREATE TABLE IF NOT EXISTS decisions (
    decision_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'proposed'
        CHECK (status IN ('proposed','under_review','ratified','in_effect','superseded','revoked')),
    risk_level TEXT NOT NULL DEFAULT 'low'
        CHECK (risk_level IN ('low','medium','high','critical')),
    proposer_principal_id TEXT NOT NULL,
    proposer_role_id TEXT,
    proposal_json TEXT NOT NULL,
    ratification_json TEXT,
    review_deadline TEXT,
    effective_at TEXT,
    review_by TEXT,
    supersedes TEXT,
    superseded_by TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (supersedes) REFERENCES decisions(decision_id) ON DELETE SET NULL,
    FOREIGN KEY (superseded_by) REFERENCES decisions(decision_id) ON DELETE SET NULL
);

CREATE TABLE IF NOT EXISTS decision_reviews (
    review_id TEXT PRIMARY KEY,
    decision_id TEXT NOT NULL,
    reviewer_principal_id TEXT NOT NULL,
    reviewer_role_id TEXT,
    position TEXT NOT NULL CHECK (position IN ('approve','oppose','conditional_approve')),
    reasoning TEXT NOT NULL,
    risk_categories TEXT,
    evidence_ids TEXT,
    created_at TEXT NOT NULL,
    FOREIGN KEY (decision_id) REFERENCES decisions(decision_id) ON DELETE CASCADE
);

-- Indexes & views for extensions

CREATE INDEX IF NOT EXISTS idx_routing_rules_intent_rank
    ON routing_rules(intent, rank);

CREATE INDEX IF NOT EXISTS idx_memories_namespace_subject
    ON memories(namespace, subject);

CREATE INDEX IF NOT EXISTS idx_dissent_queue_status_severity
    ON dissent_queue(status, severity, created_at);

CREATE INDEX IF NOT EXISTS idx_decisions_status_risk
    ON decisions(status, risk_level, created_at);

CREATE INDEX IF NOT EXISTS idx_decision_reviews_decision
    ON decision_reviews(decision_id, created_at);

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
