#!/usr/bin/env python3
"""agent-deadman-watch 端到端自动化验收测试."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


class MockWebhookCollector:
    """本地接收飞书/企微/通用 Webhook 告警的轻量收集器."""

    def __init__(self) -> None:
        self.events: list[dict] = []
        self._lock = threading.Lock()
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, fmt: str, *args) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0") or 0)
                body = json.loads(self.rfile.read(length).decode("utf-8"))
                with parent._lock:
                    parent.events.append({"path": self.path, "body": body})
                resp = b'{"code":0,"msg":"ok"}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def url(self, path: str = "/hook") -> str:
        return f"http://127.0.0.1:{self.port}{path}"

    def snapshot(self) -> list[dict]:
        with self._lock:
            return list(self.events)

    def clear(self) -> None:
        with self._lock:
            self.events.clear()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2.0)


def http_json(method: str, url: str, payload: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"} if data is not None else {},
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def http_text(url: str) -> tuple[int, str]:
    with urllib.request.urlopen(url, timeout=5.0) as resp:
        return resp.status, resp.read().decode("utf-8")


class TestDeadmanWatchE2E(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.tmpdir = tempfile.TemporaryDirectory(prefix="deadman_e2e_")
        cls.db_path = os.path.join(cls.tmpdir.name, "test.sqlite3")
        cls.collector = MockWebhookCollector()
        cls.port = 18793
        # 若固定端口冲突则选空闲端口
        import socket
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            cls.port = s.getsockname()[1]

        script_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "deadman_watch.py")
        env = os.environ.copy()
        env["DEADMAN_QUIET"] = "1"
        cls.proc = subprocess.Popen(
            [
                sys.executable,
                script_path,
                "--host",
                "127.0.0.1",
                "--port",
                str(cls.port),
                "--db",
                cls.db_path,
                "--sweep-interval",
                "0.3",
            ],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        cls.base = f"http://127.0.0.1:{cls.port}"
        deadline = time.time() + 5.0
        while time.time() < deadline:
            try:
                code, data = http_json("GET", f"{cls.base}/api/health")
                if code == 200 and data.get("status") == "ok":
                    break
            except Exception:
                time.sleep(0.1)
        else:
            raise RuntimeError("deadman_watch 未在 5 秒内启动成功")

    @classmethod
    def tearDownClass(cls) -> None:
        if cls.proc.poll() is None:
            cls.proc.terminate()
            try:
                cls.proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                cls.proc.kill()
                cls.proc.wait(timeout=2.0)
        cls.collector.close()
        cls.tmpdir.cleanup()

    def setUp(self) -> None:
        self.collector.clear()

    def test_01_health_wal_memory_and_dashboard(self) -> None:
        code, health = http_json("GET", f"{self.base}/api/health")
        self.assertEqual(code, 200)
        self.assertEqual(health["journal_mode"], "wal")
        self.assertLess(health["rss_mb"], 50.0, f"内存超 50MB 预算: {health['rss_mb']}")

        dash_code, dash_html = http_text(f"{self.base}/")
        self.assertEqual(dash_code, 200)
        self.assertIn("Agent 死人开关", dash_html)
        self.assertNotIn("https://cdn.", dash_html)

    def test_02_normal_ping_ok(self) -> None:
        code, created = http_json(
            "POST",
            f"{self.base}/api/tasks",
            {
                "task_id": "quote-normal",
                "name": "报价日报正常任务",
                "expected_interval_min": 5,
                "max_silence_min": 10,
                "min_payload_bytes": 12,
                "required_fields": ["status", "report.total"],
                "daily_cost_limit_usd": 1.0,
                "webhook_url": self.collector.url("/feishu"),
                "webhook_type": "feishu",
            },
        )
        self.assertEqual(code, 201)
        self.assertEqual(created["task"]["task_id"], "quote-normal")

        pcode, pres = http_json(
            "POST",
            f"{self.base}/ping/quote-normal",
            {
                "exit_code": 0,
                "payload": {"status": "ok", "report": {"total": 18}},
                "tokens_used": 300,
                "cost_usd": 0.02,
                "latency_ms": 420,
                "summary": "生成 18 份报价",
            },
        )
        self.assertEqual(pcode, 200)
        self.assertTrue(pres["contract_ok"])
        self.assertFalse(pres["alert_triggered"])
        self.assertEqual(len(self.collector.snapshot()), 0)

    def test_03_empty_output_and_missing_fields_and_nonzero_exit(self) -> None:
        http_json(
            "POST",
            f"{self.base}/api/tasks",
            {
                "task_id": "contract-bot",
                "name": "契约检验任务",
                "max_silence_min": 10,
                "min_payload_bytes": 20,
                "required_fields": ["status", "rows"],
                "daily_cost_limit_usd": 2.0,
                "webhook_url": self.collector.url("/feishu-contract"),
                "webhook_type": "feishu",
            },
        )

        # 空输出契约触发
        pcode, pres = http_json(
            "POST",
            f"{self.base}/ping/contract-bot",
            {"exit_code": 0, "payload": {}, "tokens_used": 50, "cost_usd": 0.001},
        )
        self.assertEqual(pcode, 202)
        self.assertFalse(pres["contract_ok"])
        codes = {v["code"] for v in pres["violations"]}
        self.assertIn("empty_or_short_output", codes)
        self.assertIn("missing_required_fields", codes)
        self.assertTrue(pres["alert_triggered"])
        self.assertTrue(pres["alert"]["webhook_sent"])

        hooks = self.collector.snapshot()
        self.assertEqual(len(hooks), 1)
        self.assertEqual(hooks[0]["body"]["msg_type"], "interactive")
        self.assertIn("契约检验任务", hooks[0]["body"]["card"]["header"]["title"]["content"])

        # 非 exit 0 报错
        pcode2, pres2 = http_json(
            "POST",
            f"{self.base}/ping/contract-bot",
            {"exit_code": 1, "payload": {"status": "err", "rows": [1, 2, 3]}},
        )
        self.assertEqual(pcode2, 202)
        self.assertIn("non_zero_exit", {v["code"] for v in pres2["violations"]})

    def test_04_duplicate_output_loop_detection(self) -> None:
        http_json(
            "POST",
            f"{self.base}/api/tasks",
            {
                "task_id": "loop-bot",
                "name": "死循环检测任务",
                "max_silence_min": 10,
                "min_payload_bytes": 5,
                "repeat_hash_window": 3,
                "webhook_url": self.collector.url("/wecom"),
                "webhook_type": "wecom",
            },
        )
        same_payload = {"text": "抱歉我暂时无法处理该请求"}
        for i in range(2):
            c, r = http_json("POST", f"{self.base}/ping/loop-bot", {"exit_code": 0, "payload": same_payload})
            self.assertEqual(c, 200, f"第 {i+1} 次应正常")
            self.assertTrue(r["contract_ok"])

        c3, r3 = http_json("POST", f"{self.base}/ping/loop-bot", {"exit_code": 0, "payload": same_payload})
        self.assertEqual(c3, 202)
        self.assertIn("duplicate_output_loop", {v["code"] for v in r3["violations"]})
        hooks = self.collector.snapshot()
        self.assertEqual(len(hooks), 1)
        self.assertEqual(hooks[0]["body"]["msgtype"], "markdown")

    def test_05_cost_limit_exceeded_trigger(self) -> None:
        http_json(
            "POST",
            f"{self.base}/api/tasks",
            {
                "task_id": "cost-bot",
                "name": "费用限额任务",
                "max_silence_min": 10,
                "min_payload_bytes": 5,
                "daily_cost_limit_usd": 0.5,
                "webhook_url": self.collector.url("/cost"),
                "webhook_type": "generic",
            },
        )
        c1, r1 = http_json(
            "POST",
            f"{self.base}/ping/cost-bot",
            {"exit_code": 0, "payload": {"run": 1}, "tokens_used": 1000, "cost_usd": 0.30},
        )
        self.assertEqual(c1, 200)
        self.assertFalse(r1["alert_triggered"])

        c2, r2 = http_json(
            "POST",
            f"{self.base}/ping/cost-bot",
            {"exit_code": 0, "payload": {"run": 2}, "tokens_used": 1500, "cost_usd": 0.25},
        )
        self.assertEqual(c2, 202)
        self.assertIn("cost_limit_exceeded", {v["code"] for v in r2["violations"]})
        self.assertEqual(r2["alert"]["alert_type"], "cost_limit")
        self.assertAlmostEqual(r2["daily_cost_usd"], 0.55, places=4)
        hooks = self.collector.snapshot()
        self.assertEqual(len(hooks), 1)
        self.assertEqual(hooks[0]["body"]["alert_type"], "cost_limit")

    def test_06_zombie_timeout_background_sweep(self) -> None:
        # max_silence_min = 0.01 分钟 = 0.6 秒
        http_json(
            "POST",
            f"{self.base}/api/tasks",
            {
                "task_id": "zombie-bot",
                "name": "僵尸断联任务",
                "expected_interval_min": 0.01,
                "max_silence_min": 0.01,
                "min_payload_bytes": 2,
                "alert_cooldown_sec": 60,
                "webhook_url": self.collector.url("/zombie"),
                "webhook_type": "feishu",
            },
        )
        deadline = time.time() + 4.0
        while time.time() < deadline:
            if len(self.collector.snapshot()) >= 1:
                break
            time.sleep(0.15)
        hooks = self.collector.snapshot()
        self.assertEqual(len(hooks), 1, "后台巡检线程未触发僵尸断联告警")
        self.assertIn("僵尸断联", hooks[0]["body"]["card"]["header"]["title"]["content"])

        _, tasks_res = http_json("GET", f"{self.base}/api/tasks")
        zombie = next(t for t in tasks_res["tasks"] if t["task_id"] == "zombie-bot")
        self.assertEqual(zombie["status"], "dead")

        # 确认月度健康报告 HTML 正常渲染
        rep_code, rep_html = http_text(f"{self.base}/api/report")
        self.assertEqual(rep_code, 200)
        self.assertIn("月度健康与零遗漏证明", rep_html)


if __name__ == "__main__":
    unittest.main(verbosity=2)
