-- mk-council ACA L5 Decision migration
-- Idempotent: safe to run against an existing v2 database.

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

CREATE INDEX IF NOT EXISTS idx_decisions_status_risk
    ON decisions(status, risk_level, created_at);

CREATE INDEX IF NOT EXISTS idx_decision_reviews_decision
    ON decision_reviews(decision_id, created_at);
