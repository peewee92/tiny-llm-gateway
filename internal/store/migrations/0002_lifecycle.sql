-- +goose Up
SELECT pg_advisory_xact_lock(hashtext('tiny-llm-gateway:init'));

-- A policy must explicitly authorize a second dispatch.
ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS max_attempts INT NOT NULL DEFAULT 1
    CHECK (max_attempts IN (1, 2));

ALTER TABLE credit_ledger ADD COLUMN IF NOT EXISTS uncollected BIGINT NOT NULL DEFAULT 0
    CHECK (uncollected >= 0 AND (entry_type = 'settle' OR uncollected = 0));
CREATE UNIQUE INDEX IF NOT EXISTS credit_ledger_one_hold
    ON credit_ledger (api_key_id, request_id) WHERE entry_type = 'hold';

-- Existing terminal rows derive their state from the original HTTP status.
ALTER TABLE request_logs
    ALTER COLUMN status_code DROP NOT NULL,
    ALTER COLUMN latency_ms DROP NOT NULL,
    ADD COLUMN IF NOT EXISTS state TEXT GENERATED ALWAYS AS (
        CASE WHEN status_code IS NULL THEN 'processing'
             WHEN status_code = 499 THEN 'cancelled'
             WHEN status_code BETWEEN 200 AND 299 THEN 'succeeded'
             ELSE 'failed' END
    ) STORED,
    ADD COLUMN IF NOT EXISTS fingerprint CHAR(64),
    ADD COLUMN IF NOT EXISTS replay_expires_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS first_sent_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS second_sent_at TIMESTAMPTZ;

-- +goose StatementBegin
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='request_logs'::regclass
                   AND conname='request_lifecycle') THEN
        UPDATE api_keys SET max_attempts=2 WHERE name='joblens-public-demo';
        ALTER TABLE request_logs ADD CONSTRAINT request_lifecycle CHECK (
            (status_code IS NULL AND latency_ms IS NULL AND usage_status='unknown'
             AND response_body IS NULL) OR
            (status_code IS NOT NULL AND latency_ms IS NOT NULL));
        UPDATE request_logs SET first_sent_at=created_at,
            second_sent_at=CASE WHEN attempts=2 THEN created_at END WHERE attempts>0;
        UPDATE request_logs SET replay_expires_at=created_at + interval '24 hours'
            WHERE response_body IS NOT NULL;
    END IF;
END $$;
-- +goose StatementEnd

CREATE INDEX IF NOT EXISTS request_logs_pending ON request_logs (id) WHERE status_code IS NULL;
CREATE INDEX IF NOT EXISTS request_logs_expiry ON request_logs (replay_expires_at)
    WHERE response_body IS NOT NULL;
