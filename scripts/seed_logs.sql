-- Only run against a disposable benchmark database after migration.
INSERT INTO api_keys (name, key_hash, rpm_limit)
VALUES ('benchmark-only', repeat('f', 64), 1)
RETURNING id AS bench_id \gset

INSERT INTO request_logs (api_key_id, request_id, model, upstream_used, attempts, status_code,
    usage_status, prompt_tokens, completion_tokens, latency_ms, created_at)
SELECT :bench_id, 'benchmark-' || g, 'mock-model', 'mock-primary', 1, 200,
    'known', 24, 32, g % 150, '2026-01-01T00:00:00Z'::timestamptz + (g / 36) * interval '1 second'
FROM generate_series(1, 100000) AS series(g);
ANALYZE request_logs;
