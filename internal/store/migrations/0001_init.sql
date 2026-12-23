-- +goose Up
-- No migration table: this transaction runs on every startup.
SELECT pg_advisory_xact_lock(hashtext('tiny-llm-gateway:init'));

CREATE TABLE IF NOT EXISTS api_keys (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    key_hash CHAR(64) NOT NULL UNIQUE CHECK (key_hash ~ '^[0-9a-f]{64}$'),
    enabled BOOLEAN NOT NULL DEFAULT true,
    rpm_limit INT NOT NULL CHECK (rpm_limit > 0),
    daily_quota_limit INT CHECK (daily_quota_limit >= 0),
    on_quota_exceeded TEXT NOT NULL DEFAULT 'reject'
        CHECK (on_quota_exceeded IN ('reject', 'fallback_mock')),
    credit_balance BIGINT NOT NULL DEFAULT 1000 CHECK (credit_balance >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS credit_ledger (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    api_key_id BIGINT NOT NULL REFERENCES api_keys(id),
    request_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL UNIQUE,
    entry_type TEXT NOT NULL,
    delta BIGINT NOT NULL,
    balance_after BIGINT NOT NULL CHECK (balance_after >= 0),
    status TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((entry_type = 'hold' AND status = 'held' AND delta < 0)
        OR (entry_type = 'settle' AND status = 'settled')
        OR (entry_type = 'refund' AND status = 'refunded' AND delta > 0))
);
CREATE INDEX IF NOT EXISTS credit_ledger_key_time
    ON credit_ledger (api_key_id, created_at DESC, id DESC);
CREATE UNIQUE INDEX IF NOT EXISTS credit_ledger_one_terminal
    ON credit_ledger (api_key_id, request_id) WHERE entry_type IN ('settle', 'refund');

CREATE TABLE IF NOT EXISTS request_logs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    api_key_id BIGINT NOT NULL REFERENCES api_keys(id),
    idempotency_key TEXT,
    model TEXT NOT NULL,
    upstream_used TEXT NOT NULL DEFAULT 'none',
    attempts INT NOT NULL DEFAULT 0 CHECK (attempts BETWEEN 0 AND 2),
    stream BOOLEAN NOT NULL DEFAULT false,
    status_code INT NOT NULL CHECK (status_code BETWEEN 100 AND 599),
    usage_status TEXT NOT NULL DEFAULT 'unknown',
    prompt_tokens BIGINT CHECK (prompt_tokens >= 0),
    completion_tokens BIGINT CHECK (completion_tokens >= 0),
    latency_ms BIGINT NOT NULL CHECK (latency_ms >= 0),
    error_code TEXT,
    response_body JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((usage_status = 'unknown' AND prompt_tokens IS NULL AND completion_tokens IS NULL)
        OR (usage_status = 'known' AND status_code <> 499
            AND prompt_tokens IS NOT NULL AND completion_tokens IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS request_logs_key_time
    ON request_logs (api_key_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS request_logs_time ON request_logs (created_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS request_logs_key_idempotency
    ON request_logs (api_key_id, idempotency_key) WHERE idempotency_key IS NOT NULL;

-- Fail startup if a pre-existing table lacks required columns.
SELECT id, name, key_hash, enabled, rpm_limit, daily_quota_limit, on_quota_exceeded,
       credit_balance, created_at FROM api_keys LIMIT 0;
SELECT id, api_key_id, request_id, idempotency_key, entry_type, delta, balance_after,
       status, created_at FROM credit_ledger LIMIT 0;
SELECT id, request_id, api_key_id, idempotency_key, model, upstream_used, attempts,
       stream, status_code, usage_status, prompt_tokens, completion_tokens, latency_ms,
       error_code, response_body, created_at FROM request_logs LIMIT 0;
