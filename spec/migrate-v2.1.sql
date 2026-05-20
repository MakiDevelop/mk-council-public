-- HISTORICAL: mk-council schema migration v2.0 → v2.1
-- All columns below are now included in schema-v2.sql.
-- This file is kept for audit trail only. DO NOT run against a fresh DB.
-- Adds sustained degradation support to circuit breaker

ALTER TABLE breaker_state ADD COLUMN error_rate_threshold REAL DEFAULT NULL;
ALTER TABLE breaker_state ADD COLUMN min_error_samples INTEGER NOT NULL DEFAULT 5;
ALTER TABLE breaker_state ADD COLUMN ewma_alpha REAL NOT NULL DEFAULT 0.2;
ALTER TABLE backend_health ADD COLUMN sample_count INTEGER NOT NULL DEFAULT 0;

-- Apply per-backend policies
UPDATE breaker_state
SET error_rate_threshold = 0.4,
    min_error_samples = 5,
    ewma_alpha = 0.35
WHERE backend_id IN ('mem0', 'ollama');
