-- Only run against the disposable benchmark database.
SELECT id AS bench_id FROM api_keys WHERE name='benchmark-only' \gset
SELECT id AS cursor_id, created_at AS cursor_at
FROM request_logs WHERE api_key_id=:bench_id AND status_code IS NOT NULL
ORDER BY created_at DESC, id DESC OFFSET 89999 LIMIT 1 \gset

BEGIN;
DROP INDEX request_logs_key_time;
\echo 'A. Keyset without composite index'
EXPLAIN (ANALYZE, BUFFERS)
SELECT id, state, request_id, model, upstream_used, attempts, stream, status_code,
    usage_status, prompt_tokens, completion_tokens, latency_ms, error_code, created_at
FROM request_logs WHERE api_key_id=:bench_id AND status_code IS NOT NULL
    AND (created_at, id) < (:'cursor_at'::timestamptz, :cursor_id::bigint)
ORDER BY created_at DESC, id DESC LIMIT 21;
\echo 'A2. Diagnostic without either time-ordered index'
DROP INDEX request_logs_time;
EXPLAIN (ANALYZE, BUFFERS)
SELECT id, state, request_id, model, upstream_used, attempts, stream, status_code,
    usage_status, prompt_tokens, completion_tokens, latency_ms, error_code, created_at
FROM request_logs WHERE api_key_id=:bench_id AND status_code IS NOT NULL
    AND (created_at, id) < (:'cursor_at'::timestamptz, :cursor_id::bigint)
ORDER BY created_at DESC, id DESC LIMIT 21;
ROLLBACK;

\echo 'B. Same keyset after restoring composite index'
EXPLAIN (ANALYZE, BUFFERS)
SELECT id, state, request_id, model, upstream_used, attempts, stream, status_code,
    usage_status, prompt_tokens, completion_tokens, latency_ms, error_code, created_at
FROM request_logs WHERE api_key_id=:bench_id AND status_code IS NOT NULL
    AND (created_at, id) < (:'cursor_at'::timestamptz, :cursor_id::bigint)
ORDER BY created_at DESC, id DESC LIMIT 21;

\echo 'C. OFFSET at the same position'
EXPLAIN (ANALYZE, BUFFERS)
SELECT id, state, request_id, model, upstream_used, attempts, stream, status_code,
    usage_status, prompt_tokens, completion_tokens, latency_ms, error_code, created_at
FROM request_logs WHERE api_key_id=:bench_id AND status_code IS NOT NULL
ORDER BY created_at DESC, id DESC OFFSET 90000 LIMIT 21;

BEGIN;
DROP INDEX request_logs_time;
\echo 'D. Diagnostic with only the composite ordered index'
EXPLAIN (ANALYZE, BUFFERS)
SELECT id, state, request_id, model, upstream_used, attempts, stream, status_code,
    usage_status, prompt_tokens, completion_tokens, latency_ms, error_code, created_at
FROM request_logs WHERE api_key_id=:bench_id AND status_code IS NOT NULL
    AND (created_at, id) < (:'cursor_at'::timestamptz, :cursor_id::bigint)
ORDER BY created_at DESC, id DESC LIMIT 21;

ROLLBACK;
