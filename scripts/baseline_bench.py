#!/usr/bin/env python3
"""Repeatable Slice 5A/5A-R local baseline benchmark using loopback mock upstream.

Runs strictly against disposable PostgreSQL databases and isolated Redis logical DBs.
Never prints credentials, connection strings, or prompt contents.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import math
import os
from pathlib import Path
import secrets
import shlex
import socket
import subprocess
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse


METRIC_FIELDS = [
    "dispatch_mock_primary",
    "skipped_dispatch_total",
    "reject_global",
    "reject_ip",
    "reject_rpm",
    "reject_concurrency",
    "read_reject_global",
    "read_reject_rpm",
    "read_reject_concurrency",
    "reject_cancelled",
    "reject_service_unavailable",
    "settle_ok_total",
    "refund_ok_total",
    "settle_failed_total",
    "refund_failed_total",
    "complete_unknown_total",
    "cancel_complete_count",
    "cancel_complete_sum_us",
    "cancel_complete_no_start",
    "cancel_complete_unknown",
    "cancel_complete_le_1ms",
    "cancel_complete_le_5ms",
    "cancel_complete_le_20ms",
    "cancel_complete_le_100ms",
    "cancel_complete_gt_100ms",
    "db_wait_count_total",
    "db_wait_ms_total",
]

# Cumulative process peaks must NEVER be subtracted to infer an interval max (GAP-03).
PROCESS_PEAK_FIELDS = [
    "cancel_complete_max_us",
]


class LogBuffer:
    """Thread-safe log ring supporting snapshot-outside-lock parsing and safe clearing."""

    def __init__(self):
        self._lock = threading.Lock()
        self._lines = []

    def append(self, line):
        with self._lock:
            self._lines.append(line)

    def snapshot(self):
        with self._lock:
            return list(self._lines)

    def clear(self):
        with self._lock:
            self._lines.clear()


def parse_metrics_lines(lines):
    parsed = []
    for line in lines:
        try:
            obj = json.loads(line)
        except ValueError:
            continue
        if isinstance(obj, dict) and obj.get("msg") == "gateway_metrics_summary":
            parsed.append(obj)
    return parsed


def compute_metrics_delta(m_start, m_end, fields=METRIC_FIELDS):
    """Return None for missing metrics or counter resets; never fabricate 0 or negatives."""
    out = {}
    for field in fields:
        if (
            isinstance(m_start, dict)
            and isinstance(m_end, dict)
            and field in m_start
            and field in m_end
            and isinstance(m_start[field], (int, float))
            and not isinstance(m_start[field], bool)
            and isinstance(m_end[field], (int, float))
            and not isinstance(m_end[field], bool)
        ):
            diff = m_end[field] - m_start[field]
            out[field] = diff if diff >= 0 else None
        else:
            out[field] = None
    return out


def extract_process_peaks(m_start, m_end, peak_fields=PROCESS_PEAK_FIELDS):
    """Report cumulative process peaks without subtracting them (GAP-03)."""
    def num(obj, field):
        if isinstance(obj, dict) and field in obj:
            val = obj[field]
            if isinstance(val, (int, float)) and not isinstance(val, bool):
                return val
        return None

    cnt_start = num(m_start, "cancel_complete_count")
    cnt_end = num(m_end, "cancel_complete_count")
    zero_samples = (
        cnt_start is not None and cnt_end is not None and cnt_end == cnt_start
    )
    out = {}
    for field in peak_fields:
        s = num(m_start, field)
        e = num(m_end, field)
        if s is None or e is None:
            status = "missing"
        elif e < s:
            status = "restarted"
        elif zero_samples:
            status = "zero_samples"
        elif e == s:
            status = "unchanged"
        else:
            status = "increased"
        out[field] = {
            "start_process_peak": s,
            "end_process_peak": e,
            "interval_max": "N/A",
            "status": status,
            "note": "process-lifetime cumulative peak; cannot derive interval max by subtraction",
        }
    return out


def percentile(values, p):
    if not values:
        return None
    s = sorted(values)
    idx = min(len(s) - 1, max(0, math.ceil(len(s) * p) - 1))
    return round(s[idx], 2)


def make_mock_handler(counter, lock, chat_delay_ms, stream_tail_delay_ms):
    class MockUpstream(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            with lock:
                counter["posts"] += 1
            try:
                payload = json.loads(raw)
            except ValueError:
                self.send_response(400)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            if payload.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                chunk = b'data: {"id":"cmpl-b","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"part1"},"finish_reason":null}]}\n\n'
                try:
                    self.wfile.write(f"{len(chunk):x}\r\n".encode() + chunk + b"\r\n")
                    self.wfile.flush()
                    time.sleep(stream_tail_delay_ms / 1000.0)
                    tail = b'data: {"object":"chat.completion.chunk","choices":[],"usage":{"prompt_tokens":24,"completion_tokens":32,"total_tokens":56}}\n\ndata: [DONE]\n\n'
                    self.wfile.write(f"{len(tail):x}\r\n".encode() + tail + b"\r\n0\r\n\r\n")
                    self.wfile.flush()
                except (BrokenPipeError, ConnectionResetError, OSError):
                    with lock:
                        counter["aborted"] += 1
                return
            time.sleep(chat_delay_ms / 1000.0)
            body = json.dumps({
                "id": "cmpl-bench",
                "object": "chat.completion",
                "model": "mock-model",
                "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": "ok"}}],
                "usage": {"prompt_tokens": 24, "completion_tokens": 32, "total_tokens": 56},
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError, OSError):
                with lock:
                    counter["aborted"] += 1

    return MockUpstream


def run_psql(pg_cmd, db, sql, env=None):
    cmd = pg_cmd + ["-v", "ON_ERROR_STOP=1", "-At", "-d", db]
    res = subprocess.run(cmd, input=sql, text=True, capture_output=True, env=env, check=True)
    return res.stdout.strip()


def wait_ready(port):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
            conn.request("GET", "/readyz")
            resp = conn.getresponse()
            resp.read()
            conn.close()
            if resp.status == 200:
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise RuntimeError("gateway did not become ready")


def stop_gateway(proc, reader, join_timeout=5.0):
    if proc is None:
        return
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    if reader is not None:
        reader.join(timeout=join_timeout)
        if reader.is_alive():
            raise RuntimeError("gateway log reader thread did not exit")


def wait_for_next_summary(log_buf, timeout=2.5):
    seen = len(parse_metrics_lines(log_buf.snapshot()))
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        summaries = parse_metrics_lines(log_buf.snapshot())
        if len(summaries) > seen:
            return summaries[-1]
        time.sleep(0.05)
    return None


def http_json(port, method, path, token, body=None, extra_headers=None, timeout=10.0):
    t0 = time.perf_counter()
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    headers = {"Authorization": "Bearer " + token}
    if extra_headers:
        headers.update(extra_headers)
    data = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(body).encode()
    try:
        conn.request(method, path, body=data, headers=headers)
        resp = conn.getresponse()
        resp.read()
        code = resp.status
    except (OSError, http.client.HTTPException):
        code = -1
    finally:
        conn.close()
    return code, (time.perf_counter() - t0) * 1000.0


def http_stream_cancel(port, token, ext_request_id=None, timeout=10.0):
    t0 = time.perf_counter()
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
    if ext_request_id:
        headers["X-Request-Id"] = ext_request_id
    payload = json.dumps({
        "model": "mock-model",
        "stream": True,
        "messages": [{"role": "user", "content": "bench-cancel"}],
    }).encode()
    code = -1
    disconnect_mono = None
    try:
        conn.request("POST", "/v1/chat/completions", body=payload, headers=headers)
        resp = conn.getresponse()
        code = resp.status
        if resp.status == 200:
            buf = b""
            while b"\n\n" not in buf:
                piece = resp.read1(1024)
                if not piece:
                    break
                buf += piece
        else:
            resp.read()
    except (OSError, http.client.HTTPException):
        code = -1
    finally:
        disconnect_mono = time.monotonic()
        conn.close()
    return code, (time.perf_counter() - t0) * 1000.0, disconnect_mono


def ledger_snapshot(pg_cmd, db, env):
    sql = """
    SELECT json_build_object(
      'total_rows', (SELECT count(*) FROM request_logs),
      'pending_rows', (SELECT count(*) FROM request_logs WHERE status_code IS NULL),
      'ok_200', (SELECT count(*) FROM request_logs WHERE status_code = 200),
      'cancelled_499', (SELECT count(*) FROM request_logs WHERE status_code = 499),
      'other_status', (SELECT count(*) FROM request_logs WHERE status_code IS NOT NULL AND status_code NOT IN (200, 499)),
      'sum_attempts', (SELECT coalesce(sum(attempts), 0) FROM request_logs),
      'bad_cancel_usage', (SELECT count(*) FROM request_logs WHERE status_code = 499 AND (usage_status <> 'unknown' OR prompt_tokens IS NOT NULL OR completion_tokens IS NOT NULL)),
      'hold_count', (SELECT count(*) FROM credit_ledger WHERE entry_type = 'hold'),
      'settle_count', (SELECT count(*) FROM credit_ledger WHERE entry_type = 'settle'),
      'refund_count', (SELECT count(*) FROM credit_ledger WHERE entry_type = 'refund'),
      'ledger_sum', (SELECT coalesce(sum(delta), 0) FROM credit_ledger),
      'eval_balances', (SELECT coalesce(sum(credit_balance), 0) FROM api_keys WHERE name IN ('joblens-eval-v1', 'joblens-eval-v2'))
    )::text;
    """
    return json.loads(run_psql(pg_cmd, db, sql, env=env))


def ledger_diff(before, after):
    keys = [
        "total_rows", "pending_rows", "ok_200", "cancelled_499", "other_status",
        "sum_attempts", "bad_cancel_usage", "hold_count", "settle_count",
        "refund_count", "ledger_sum", "eval_balances",
    ]
    out = {k: after[k] - before[k] for k in keys}
    out["pending_after"] = after["pending_rows"]
    out["ledger_balanced"] = (
        after["pending_rows"] == 0
        and after["bad_cancel_usage"] == 0
        and out["hold_count"] == out["settle_count"] + out["refund_count"]
        and out["eval_balances"] == out["ledger_sum"]
    )
    return out


def wait_pending_zero(pg_cmd, db, env, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        pending = int(run_psql(pg_cmd, db, "SELECT count(*) FROM request_logs WHERE status_code IS NULL;", env=env))
        if pending == 0:
            return True
        time.sleep(0.05)
    return False


def run_reconcile_smoke(port, hot_token, counter, lock, pg_cmd, db, env):
    before = ledger_snapshot(pg_cmd, db, env)
    with lock:
        posts_before = counter["posts"]
    c_ok, _ = http_json(port, "POST", "/v1/chat/completions", hot_token,
                        {"model": "mock-model", "messages": [{"role": "user", "content": "bench-ok"}]})
    c_blk, _ = http_json(port, "POST", "/v1/chat/completions", hot_token,
                         {"model": "mock-model", "messages": [{"role": "user", "content": "forbidden_secret"}]})
    ext_id = "ext-cancel-" + secrets.token_hex(6)
    c_can, _, _ = http_stream_cancel(port, hot_token, ext_request_id=ext_id)
    settled = wait_pending_zero(pg_cmd, db, env, timeout=5.0)
    internal_cancel_id = run_psql(
        pg_cmd, db,
        "SELECT request_id FROM request_logs WHERE status_code=499 ORDER BY id DESC LIMIT 1;",
        env=env,
    )
    after = ledger_snapshot(pg_cmd, db, env)
    with lock:
        posts_delta = counter["posts"] - posts_before
    diff = ledger_diff(before, after)
    return {
        "statuses": {"success": c_ok, "blocked": c_blk, "cancel_client_status": c_can},
        "external_id_differs_from_internal": bool(internal_cancel_id) and internal_cancel_id != ext_id,
        "mock_posts": posts_delta,
        "pending_drained": settled,
        "ledger": diff,
        "ok": (
            settled and c_ok == 200 and c_blk == 400 and posts_delta == 2
            and bool(internal_cancel_id) and internal_cancel_id != ext_id
            and diff["total_rows"] == 3 and diff["ok_200"] == 1
            and diff["cancelled_499"] == 1 and diff["other_status"] == 1
            and diff["sum_attempts"] == 2 and diff["hold_count"] == 2
            and diff["settle_count"] == 1 and diff["refund_count"] == 1
            and diff["ledger_balanced"]
        ),
    }


def run_single_cancel_probes(port, hot_token, pg_cmd, db, env, count=5, poll_interval_ms=5.0, timeout_sec=3.0):
    """Single-in-flight cancel visibility probes correlated via request_logs.id > max_id_before."""
    latencies = []
    poll_counts = []
    timed_out = 0
    unmatched = 0
    ext_differs = True
    for i in range(count):
        max_id = int(run_psql(pg_cmd, db, "SELECT coalesce(max(id), 0) FROM request_logs;", env=env))
        ext_id = f"probe-ext-{i}-{secrets.token_hex(4)}"
        http_stream_cancel(port, hot_token, ext_request_id=ext_id)
        t_close = time.monotonic()
        deadline = t_close + timeout_sec
        polls = 0
        matched = False
        while time.monotonic() < deadline:
            polls += 1
            sql = f"""
            SELECT json_build_object(
              'cnt', (SELECT count(*) FROM request_logs WHERE id > {max_id}),
              'req_id', (SELECT request_id FROM request_logs WHERE id > {max_id} ORDER BY id DESC LIMIT 1),
              'ready', (
                SELECT count(*) FROM request_logs r
                JOIN credit_ledger l ON l.api_key_id = r.api_key_id AND l.request_id = r.request_id
                WHERE r.id > {max_id}
                  AND r.status_code = 499
                  AND r.usage_status = 'unknown'
                  AND r.prompt_tokens IS NULL
                  AND r.completion_tokens IS NULL
                  AND l.entry_type = 'refund'
                  AND l.delta = 5
              )
            )::text;
            """
            row = json.loads(run_psql(pg_cmd, db, sql, env=env))
            if row["cnt"] > 1:
                unmatched += 1
                break
            if row["ready"] == 1:
                latencies.append((time.monotonic() - t_close) * 1000.0)
                if row["req_id"] == ext_id:
                    ext_differs = False
                matched = True
                break
            time.sleep(poll_interval_ms / 1000.0)
        poll_counts.append(polls)
        if not matched and unmatched == 0:
            timed_out += 1
    return {
        "mode": "single_in_flight_db_visibility_probe",
        "note": "external DB visibility latency from socket close to visible 499+refund; not exact server-side Complete duration",
        "unit": "ms",
        "percentile_algorithm": "nearest_rank",
        "poll_overhead_note": "each poll executes psql externally; overhead is included in raw_latencies_ms and is not subtracted",
        "probes": count,
        "matched": len(latencies),
        "timed_out": timed_out,
        "unmatched": unmatched,
        "external_id_differs_from_internal": ext_differs,
        "poll_interval_ms": poll_interval_ms,
        "poll_queries_avg": round(sum(poll_counts) / len(poll_counts), 2) if poll_counts else None,
        "raw_latencies_ms": [round(v, 2) for v in latencies],
        "p50_ms": percentile(latencies, 0.50),
        "p95_ms": percentile(latencies, 0.95),
        "max_ms": round(max(latencies), 2) if latencies else None,
    }


def reset_disposable_db(pg_cmd, admin_db, bench_db, seed_rows, pg_env):
    run_psql(
        pg_cmd, admin_db,
        f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='{bench_db}' AND pid <> pg_backend_pid();"
        f"DROP DATABASE IF EXISTS {bench_db};",
        env=pg_env,
    )
    run_psql(pg_cmd, admin_db, f"CREATE DATABASE {bench_db};", env=pg_env)


def seed_disposable_db(pg_cmd, bench_db, seed_rows, pg_env):
    # Place seeded rows inside the last 25 days so default 30-day windows (5B+)
    # and all-history windows (5A-R) scan the exact same 100k dataset.
    sql = f"""
    UPDATE api_keys SET rpm_limit=100000, credit_balance=10000000
    WHERE name IN ('joblens-eval-v1', 'joblens-eval-v2');
    INSERT INTO request_logs (api_key_id, request_id, model, upstream_used, attempts, status_code,
        usage_status, prompt_tokens, completion_tokens, latency_ms, created_at)
    SELECT k.id, 'seed-' || g, 'mock-model', 'mock-primary', 1, 200,
        'known', 24, 32, g % 150, (date_trunc('minute', now() AT TIME ZONE 'UTC') - interval '25 days')::timestamptz + (g / 36) * interval '1 second'
    FROM generate_series(1, {seed_rows}) AS series(g)
    CROSS JOIN (SELECT id FROM api_keys WHERE name='joblens-eval-v1') k;
    ANALYZE request_logs;
    """
    run_psql(pg_cmd, bench_db, sql, env=pg_env)
    return int(run_psql(pg_cmd, bench_db, "SELECT count(*) FROM request_logs;", env=pg_env))


def http_json_body(port, method, path, token, timeout=10.0):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, headers={"Authorization": "Bearer " + token})
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, json.loads(raw.decode("utf-8")) if raw else None
    finally:
        conn.close()


def run_one_round(
    scenario, gateway, database_url, redis_url, pg_admin_db, pg_cmd, seed_rows,
    warmup_sec, duration_sec, concurrency, chat_delay_ms, stream_tail_delay_ms,
    no_metrics, single_cancel_probes, poll_interval_ms, commit, extra_env=None,
):
    bench_db = f"bench_5ar_{int(time.time())}_{secrets.token_hex(4)}"
    pg_env = dict(os.environ)
    parsed_dsn = urlparse(database_url)
    bench_dsn = parsed_dsn._replace(path="/" + bench_db).geturl()

    hot_token = secrets.token_hex(32)
    fresh_token = secrets.token_hex(32)
    demo_token = secrets.token_hex(32)
    counter = {"posts": 0, "aborted": 0}
    lock = threading.Lock()
    log_buf = LogBuffer()
    handler = make_mock_handler(counter, lock, chat_delay_ms, stream_tail_delay_ms)

    def start_gw(port, temp_dir, env):
        p = subprocess.Popen(
            [str(gateway.resolve())], cwd=temp_dir, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )

        def drain():
            for line in p.stdout:
                log_buf.append(line.rstrip("\n"))

        t = threading.Thread(target=drain, daemon=True)
        t.start()
        wait_ready(port)
        return p, t

    try:
        run_psql(pg_cmd, pg_admin_db, f"CREATE DATABASE {bench_db};", env=pg_env)
        with ThreadingHTTPServer(("127.0.0.1", 0), handler) as mock_srv:
            threading.Thread(target=mock_srv.serve_forever, daemon=True).start()
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                gw_port = sock.getsockname()[1]

            gw_env = {k: v for k, v in os.environ.items() if not (
                k.startswith(("REAL_UPSTREAM_", "REAL_FALLBACK_", "MOCK_")) or k.upper().endswith("_PROXY"))}
            gw_env.update({
                "DATABASE_URL": bench_dsn,
                "REDIS_URL": redis_url,
                "PORT": str(gw_port),
                "UPSTREAM_MODE": "mock",
                "METRICS_SUMMARY_INTERVAL": "1s",
                "SEED_DEMO_KEY": demo_token,
                "SEED_EVAL_V1_KEY": hot_token,
                "SEED_EVAL_V2_KEY": fresh_token,
                "MOCK_UPSTREAM_BASE_URL": f"http://127.0.0.1:{mock_srv.server_port}/v1",
            })
            if extra_env:
                gw_env.update(extra_env)

            with tempfile.TemporaryDirectory(prefix="gw-bench-5ar-") as temp:
                proc, reader = start_gw(gw_port, temp, gw_env)
                try:
                    seeded_count = seed_disposable_db(pg_cmd, bench_db, seed_rows, pg_env)
                    stop_gateway(proc, reader)
                    log_buf.clear()
                    proc, reader = start_gw(gw_port, temp, gw_env)

                    smoke = run_reconcile_smoke(gw_port, hot_token, counter, lock, pg_cmd, bench_db, pg_env)
                    sum_st, sum_body = http_json_body(gw_port, "GET", "/v1/usage/summary", hot_token)
                    summary_hot_total_requests = sum_body.get("total_requests") if sum_st == 200 and isinstance(sum_body, dict) else None

                    def worker_fn(idx, deadline, record):
                        lat = {"chat_hot": [], "chat_fresh": [], "requests": [], "ledger": [], "summary_hot": [], "summary_fresh": [], "cancel": []}
                        codes = {}
                        step = idx
                        while time.perf_counter() < deadline:
                            if scenario == "pure_chat":
                                bucket, tok = ("chat_fresh", fresh_token) if step % 2 == 0 else ("chat_hot", hot_token)
                                code, ms = http_json(gw_port, "POST", "/v1/chat/completions", tok,
                                                     {"model": "mock-model", "messages": [{"role": "user", "content": "bench-chat"}]})
                            elif scenario == "mixed_read_write":
                                slot = step % 20
                                if slot < 10:
                                    bucket, tok = ("chat_fresh", fresh_token) if slot % 2 == 0 else ("chat_hot", hot_token)
                                    code, ms = http_json(gw_port, "POST", "/v1/chat/completions", tok,
                                                         {"model": "mock-model", "messages": [{"role": "user", "content": "bench-mix"}]})
                                elif slot < 14:
                                    bucket, tok = "requests", hot_token if slot % 2 == 0 else fresh_token
                                    code, ms = http_json(gw_port, "GET", "/v1/requests?limit=20", tok)
                                elif slot < 17:
                                    bucket, tok = "ledger", hot_token if slot % 2 == 0 else fresh_token
                                    code, ms = http_json(gw_port, "GET", "/v1/credits/ledger?limit=20", tok)
                                else:
                                    is_hot = (slot % 2 == 0)
                                    bucket, tok = ("summary_hot", hot_token) if is_hot else ("summary_fresh", fresh_token)
                                    code, ms = http_json(gw_port, "GET", "/v1/usage/summary", tok)
                            else:
                                if idx < 4:
                                    bucket = "summary_hot"
                                    code, ms = http_json(gw_port, "GET", "/v1/usage/summary", hot_token)
                                elif idx < 8:
                                    bucket = "chat_fresh"
                                    code, ms = http_json(gw_port, "POST", "/v1/chat/completions", fresh_token,
                                                         {"model": "mock-model", "messages": [{"role": "user", "content": "bench-chat"}]})
                                else:
                                    bucket = "cancel"
                                    code, ms, _ = http_stream_cancel(gw_port, hot_token)
                            step += concurrency
                            if record:
                                lat[bucket].append(ms)
                                codes[str(code)] = codes.get(str(code), 0) + 1
                        return lat, codes

                    # Warmup isolated from measurement
                    warm_end = time.perf_counter() + warmup_sec
                    with ThreadPoolExecutor(max_workers=concurrency) as pool:
                        for f in [pool.submit(worker_fn, i, warm_end, False) for i in range(concurrency)]:
                            f.result()
                    if not wait_pending_zero(pg_cmd, bench_db, pg_env, timeout=5.0):
                        raise RuntimeError("warmup pending rows did not drain")
                    m_start = None if no_metrics else wait_for_next_summary(log_buf, timeout=2.5)
                    before_db = ledger_snapshot(pg_cmd, bench_db, pg_env)
                    with lock:
                        posts_before = counter["posts"]
                        aborted_before = counter["aborted"]

                    # Sample
                    sample_end = time.perf_counter() + duration_sec
                    merged_lat = {"chat_hot": [], "chat_fresh": [], "requests": [], "ledger": [], "summary_hot": [], "summary_fresh": [], "cancel": []}
                    merged_codes = {}
                    with ThreadPoolExecutor(max_workers=concurrency) as pool:
                        for f in [pool.submit(worker_fn, i, sample_end, True) for i in range(concurrency)]:
                            lat, codes = f.result()
                            for k, v in lat.items():
                                merged_lat[k].extend(v)
                            for k, v in codes.items():
                                merged_codes[k] = merged_codes.get(k, 0) + v

                    drained = wait_pending_zero(pg_cmd, bench_db, pg_env, timeout=5.0)
                    m_end = None if no_metrics else wait_for_next_summary(log_buf, timeout=2.5)
                    after_db = ledger_snapshot(pg_cmd, bench_db, pg_env)
                    with lock:
                        posts_delta = counter["posts"] - posts_before
                        aborted_delta = counter["aborted"] - aborted_before

                    cancel_probes = None
                    if scenario == "slow_summary_and_cancel" and single_cancel_probes > 0:
                        cancel_probes = run_single_cancel_probes(
                            gw_port, hot_token, pg_cmd, bench_db, pg_env,
                            count=single_cancel_probes, poll_interval_ms=poll_interval_ms,
                        )

                    latency_summary = {
                        k: {"count": len(vals), "p50_ms": percentile(vals, 0.50), "p95_ms": percentile(vals, 0.95)}
                        for k, vals in merged_lat.items() if vals
                    }
                    samples = sum(merged_codes.values())
                    rejected_429 = merged_codes.get("429", 0)
                    return {
                        "commit": commit,
                        "scenario": scenario,
                        "no_metrics": no_metrics,
                        "concurrency": concurrency,
                        "seeded_rows": seeded_count,
                        "summary_hot_total_requests": summary_hot_total_requests,
                        "warmup_sec": warmup_sec,
                        "duration_sec": duration_sec,
                        "samples": samples,
                        "admitted_non_429": samples - rejected_429,
                        "rejected_429": rejected_429,
                        "rejection_rate": round(rejected_429 / samples, 4) if samples else 0.0,
                        "throughput_rps": round(samples / duration_sec, 2),
                        "status_codes": merged_codes,
                        "latency": latency_summary,
                        "mock_posts": posts_delta,
                        "mock_aborted": aborted_delta,
                        "pending_drained": drained,
                        "metrics_delta": compute_metrics_delta(m_start, m_end),
                        "process_peaks": extract_process_peaks(m_start, m_end),
                        "ledger": ledger_diff(before_db, after_db),
                        "reconcile_smoke": smoke,
                        "cancel_visibility_probes": cancel_probes,
                    }
                finally:
                    stop_gateway(proc, reader)
            mock_srv.shutdown()
    finally:
        run_psql(
            pg_cmd, pg_admin_db,
            f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='{bench_db}' AND pid <> pg_backend_pid();"
            f"DROP DATABASE IF EXISTS {bench_db};",
            env=pg_env,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gateway", type=Path, required=True)
    parser.add_argument("--database-url", required=True)
    parser.add_argument("--redis-url", required=True)
    parser.add_argument("--pg-admin-db", default="gateway")
    parser.add_argument("--pg-cmd-str", default="psql", help="shell-split psql command, avoids argparse flag clashes")
    parser.add_argument("--commit", default="unknown")
    parser.add_argument("--scenario", choices=["pure_chat", "mixed_read_write", "slow_summary_and_cancel", "all"], default="all")
    parser.add_argument("--seed-rows", type=int, default=100000)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--warmup-sec", type=float, default=1.0)
    parser.add_argument("--duration-sec", type=float, default=4.0)
    parser.add_argument("--chat-delay-ms", type=int, default=20)
    parser.add_argument("--stream-tail-delay-ms", type=int, default=250)
    parser.add_argument("--single-cancel-probes", type=int, default=5)
    parser.add_argument("--poll-interval-ms", type=float, default=5.0)
    parser.add_argument("--no-metrics", action="store_true", help="baseline mode: do not wait for or fabricate 5A metrics")
    parser.add_argument("--limit-env", action="append", default=[], help="non-secret KEY=VALUE limit override for gateway process")
    parser.add_argument("--json-out", type=Path)
    args = parser.parse_args()

    allowed_limit_prefixes = ("GLOBAL_", "KEY_", "DEMO_ISSUE_", "AUTH_MAX_", "READ_MAX_", "SUMMARY_MAX_")
    extra_env = {}
    for item in args.limit_env:
        if "=" not in item:
            raise ValueError("--limit-env requires KEY=VALUE")
        k, v = item.split("=", 1)
        if not k.startswith(allowed_limit_prefixes):
            raise ValueError(f"disallowed --limit-env key: {k}")
        extra_env[k] = v

    pg_cmd = shlex.split(args.pg_cmd_str)
    specs = [("pure_chat", 12), ("mixed_read_write", 12), ("slow_summary_and_cancel", 10)]
    if args.scenario != "all":
        specs = [(name, conc) for name, conc in specs if name == args.scenario]

    report = {
        "commit": args.commit,
        "no_metrics": args.no_metrics,
        "params": {
            "seed_rows": args.seed_rows,
            "rounds": args.rounds,
            "warmup_sec": args.warmup_sec,
            "duration_sec": args.duration_sec,
            "chat_delay_ms": args.chat_delay_ms,
            "stream_tail_delay_ms": args.stream_tail_delay_ms,
            "single_cancel_probes": args.single_cancel_probes,
            "poll_interval_ms": args.poll_interval_ms,
        },
        "scenarios": {},
    }
    for name, conc in specs:
        rounds = []
        for r in range(1, args.rounds + 1):
            res = run_one_round(
                name, args.gateway, args.database_url, args.redis_url,
                args.pg_admin_db, pg_cmd, args.seed_rows,
                args.warmup_sec, args.duration_sec, conc,
                args.chat_delay_ms, args.stream_tail_delay_ms,
                args.no_metrics, args.single_cancel_probes, args.poll_interval_ms, args.commit,
                extra_env=extra_env,
            )
            res["round"] = r
            rounds.append(res)
            print(
                f"[{args.commit} {name} r{r}] samples={res['samples']} rps={res['throughput_rps']} "
                f"mock_posts={res['mock_posts']} sum_attempts={res['ledger']['sum_attempts']} "
                f"balanced={res['ledger']['ledger_balanced']} db_wait_cnt={res['metrics_delta']['db_wait_count_total']}",
                flush=True,
            )
        report["scenarios"][name] = rounds

    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    else:
        print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
