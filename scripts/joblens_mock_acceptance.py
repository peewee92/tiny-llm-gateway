"""Run real JobLens backend routes against a loopback gateway and HTTP fixture."""
import argparse
from contextlib import contextmanager
import json
import os
from pathlib import Path
import re
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx

DEFAULT_EVIDENCE = "必须熟悉 Python，并能独立编写自动化测试。"
MODEL = "joblens-local-mock"


def job_description(evidence):
    return (
        "我们正在招聘后端软件工程师，负责维护内部服务和提升研发效率。\n"
        "岗位要求：\n" + evidence +
        "\n岗位职责：与团队共同维护服务质量并持续改进交付流程。"
    )


def load_evidence(path):
    line = path.read_text(encoding="utf-8").strip()
    if not 8 <= len(line) <= 80 or re.search(
            r"[\r\n@<>]|https?://|[0-9]{7,}|地址|微信|电话|联系人", line, re.I):
        raise ValueError("provide one short, manually de-identified job requirement")
    return line


class Fixture(BaseHTTPRequestHandler):
    calls = 0
    evidence = DEFAULT_EVIDENCE
    capability = "Python 自动化测试"

    def log_message(self, *_):
        pass

    def do_POST(self):
        type(self).calls += 1
        try:
            assert self.path == "/v1/chat/completions"
            assert not self.headers.get("Authorization")
            assert not self.headers.get("Idempotency-Key")
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert payload["model"] == MODEL and payload["stream"] is False
            schema = payload["response_format"]
            assert schema["type"] == "json_schema" and schema["json_schema"]["strict"]
            assert "requirements" in schema["json_schema"]["schema"]["properties"]
            assert payload["max_completion_tokens"] > 0
            message = next(m["content"] for m in payload["messages"] if m["role"] == "user")
            source = re.search(r"^\[(S\d{4})\] " + re.escape(self.evidence) + "$", message, re.M)
            assert source
            content = {"requirements": [{
                "type": "skill", "sourceCandidateId": source[1], "originalText": self.evidence,
                "normalizedCapability": self.capability, "importance": "must_have", "confidence": 1,
            }]}
            out = {"id": "chatcmpl-fixture", "object": "chat.completion", "model": MODEL,
                   "choices": [{"index": 0, "finish_reason": "stop",
                                "message": {"role": "assistant", "content": json.dumps(content)}}],
                   "usage": {"prompt_tokens": 900, "completion_tokens": 101, "total_tokens": 1001}}
            wire = json.dumps(out).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(wire)))
            self.end_headers()
            self.wfile.write(wire)
        except (AssertionError, ValueError, KeyError, StopIteration):
            self.send_error(400, "fixture input mismatch")


def ready(client, process):
    for _ in range(100):
        if process.poll() is not None:
            raise RuntimeError("gateway exited before readiness")
        try:
            if client.get("/readyz").is_success:
                return
        except httpx.TransportError:
            pass
        time.sleep(.1)
    raise RuntimeError("gateway did not become ready")


@contextmanager
def joblens_http(application):
    from uvicorn import Config, Server

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        base = f"http://127.0.0.1:{listener.getsockname()[1]}"
        server = Server(Config(application, log_level="warning", access_log=False))
        worker = threading.Thread(target=server.run, kwargs={"sockets": [listener]}, daemon=True)
        worker.start()
        try:
            deadline = time.monotonic() + 10
            while not server.started:
                if not worker.is_alive() or time.monotonic() >= deadline:
                    raise RuntimeError("JobLens HTTP server did not start")
                time.sleep(0.05)
            with httpx.Client(base_url=base, trust_env=False) as client:
                yield client
        finally:
            server.should_exit = True
            worker.join(timeout=8)
            if worker.is_alive():
                raise RuntimeError("JobLens HTTP server did not stop")


def verify_joblens(backend, directory, url, token, evidence, report):
    env_prefixes = ("OPENAI_", "REQUIREMENT_", "PROFILE_", "SEMANTIC_", "BYOK_", "CAREER_", "JOBLENS_")
    for key in tuple(os.environ):
        if key.startswith(env_prefixes) or key.upper().endswith("_PROXY"):
            os.environ.pop(key)
    os.chdir(directory)
    sys.path.insert(0, str(backend))
    os.environ.update(APP_ENV="local", DATABASE_URL=f"sqlite:///{directory / 'joblens.db'}",
        JOBLENS_LOCAL_PRODUCT="1", OPENAI_BASE_URL=url, OPENAI_API_KEY=token,
        REQUIREMENT_EXTRACTOR_PROVIDER="openai", REQUIREMENT_EXTRACTOR_MODEL=MODEL,
        REQUIREMENT_EXTRACTOR_API_STYLE="chat_completions",
        REQUIREMENT_EXTRACTOR_FALLBACK_PROVIDER="disabled",
        CAREER_AGENT_CHECKPOINT_PATH=str(directory / "checkpoint.db"),
        REQUIREMENT_ACCEPTANCE_PRIVATE_ROOT=str(directory / "acceptance"))
    from alembic import command
    from alembic.config import Config
    cfg = Config(str(backend / "alembic.ini"))
    cfg.set_main_option("script_location", str(backend / "alembic"))
    command.upgrade(cfg, "head")

    from app.main import create_app
    with joblens_http(create_app(enable_local_capture=False)) as app:
        def api(method, path, **kwargs):
            resp = app.request(method, "/api/v1" + path, **kwargs)
            if not resp.is_success:
                raise AssertionError(f"{method} {path}: {resp.status_code} {resp.json().get('error', {}).get('code')}")
            return resp.json()
        job = api("POST", "/job-imports/manual",
                  json={"title": "后端软件工程师", "company": "已脱敏", "description": job_description(evidence)})
        report("JobLens HTTP：岗位导入成功（公司已脱敏）")
        path = "/jobs/" + job["jobId"]
        plan = api("GET", path + "/requirement-call-plan")
        assert plan["available"], plan["blockerCode"]
        report("JobLens HTTP：按授权计划提交解析，最多 1 次模型调用")
        receipt = api("POST", path + "/requirement-calls", json={
            "actionId": "gateway-local-mock", "planDigest": plan["planDigest"],
            "confirmed": True, "maxProviderCalls": 1,
        })
        assert receipt["status"] == "completed", receipt["errorCode"]
        assert (receipt["attempts"], receipt["inputTokens"], receipt["outputTokens"]) == (1, 900, 101)
        result = api("GET", path + "/requirements")
        requirement = next((r for r in result["requirements"]
                            if r["originalText"] == evidence and r["evidenceSpan"] == evidence), None)
        assert requirement is not None, "returned evidence differs from the submitted source"
        report(f"岗位原文：{evidence}")
        report(f"返回证据：{requirement['evidenceSpan']}")
        assert result["extractionId"] == receipt["extractionId"]


def main():
    if not __debug__:
        raise RuntimeError("acceptance assertions require Python without -O")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--joblens", type=Path, required=True)
    parser.add_argument("--gateway", type=Path, required=True)
    parser.add_argument("--evidence-file", type=Path, help="one manually de-identified UTF-8 requirement")
    parser.add_argument("--show-evidence", action="store_true", help="show the submitted excerpt and verified result")
    args = parser.parse_args()
    evidence = load_evidence(args.evidence_file) if args.evidence_file else DEFAULT_EVIDENCE
    Fixture.calls = 0
    Fixture.evidence = evidence
    Fixture.capability = evidence if args.evidence_file else "Python 自动化测试"

    def report(text):
        if args.show_evidence:
            print(text, flush=True)

    backend = args.joblens.resolve() / "services/backend"
    gateway = args.gateway.resolve()
    database = os.environ["ACCEPT_DATABASE_URL"]
    redis = os.environ["ACCEPT_REDIS_URL"]
    token = secrets.token_hex(32)
    with tempfile.TemporaryDirectory(prefix="gateway-joblens-") as temp, \
         ThreadingHTTPServer(("127.0.0.1", 0), Fixture) as fixture:
        directory = Path(temp)
        threading.Thread(target=fixture.serve_forever, daemon=True).start()
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
        env = {k: v for k, v in os.environ.items() if not (
            k.startswith(("REAL_UPSTREAM_", "REAL_FALLBACK_", "MOCK_")) or k.upper().endswith("_PROXY"))}
        env.update({"DATABASE_URL": database, "REDIS_URL": redis, "PORT": str(port), "UPSTREAM_MODE": "mock",
               "SEED_DEMO_KEY": secrets.token_hex(32), "SEED_EVAL_V1_KEY": token,
               "SEED_EVAL_V2_KEY": secrets.token_hex(32),
               "MOCK_UPSTREAM_BASE_URL": f"http://127.0.0.1:{fixture.server_port}/v1"})
        with subprocess.Popen([gateway], cwd=directory, env=env) as server:
            try:
                with httpx.Client(base_url=f"http://127.0.0.1:{port}", trust_env=False,
                                  headers={"Authorization": "Bearer " + token}) as client:
                    ready(client, server)
                    verify_joblens(backend, directory, str(client.base_url).rstrip("/") + "/v1", token, evidence, report)
                    rows = client.get("/v1/requests").raise_for_status().json()["items"]
                    ledger = client.get("/v1/credits/ledger").raise_for_status().json()["items"]
                    summary = client.get("/v1/usage/summary").raise_for_status().json()
                    assert Fixture.calls == len(rows) == 1
                    row = rows[0]
                    assert (row["attempts"], row["upstream_used"], row["prompt_tokens"],
                            row["completion_tokens"]) == (1, "mock-primary", 900, 101)
                    assert len(ledger) == 2 and all(x["request_id"] == row["request_id"] for x in ledger)
                    assert [(x["entry_type"], x["delta"]) for x in ledger] == [("settle", 3), ("hold", -5)]
                    assert summary["credit_balance"] == 9998 and summary["known_prompt_tokens"] == 0
                    report(f"网关：{row['upstream_used']} · 上游调用 {Fixture.calls} 次")
                    report(f"流水：预扣 {ledger[1]['delta']} 分，结算返还 +{ledger[0]['delta']} 分；余额 {summary['credit_balance']:,} 分")
                    print("PASS evidence=exact joblens_transport=loopback_http joblens_attempts=1 upstream_http_calls=1 hold=-5 settle=+3 balance=9998")
            finally:
                server.terminate()
                try:
                    server.wait(timeout=8)
                except subprocess.TimeoutExpired:
                    server.kill()
        fixture.shutdown()


if __name__ == "__main__":
    main()
