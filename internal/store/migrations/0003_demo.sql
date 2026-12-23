-- +goose Up
SELECT pg_advisory_xact_lock(hashtext('tiny-llm-gateway:init'));

ALTER TABLE api_keys ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ;
CREATE INDEX IF NOT EXISTS api_keys_demo_expiry ON api_keys(expires_at) WHERE expires_at IS NOT NULL;
