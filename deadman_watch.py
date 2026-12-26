#!/usr/bin/env python3
"""<50MB 零外部依赖 SQLite AI Agent 静默断联死人开关.

仅依赖 Python 标准库（http.server + sqlite3 WAL + threading + urllib），
聚焦 5 项确定性零 LLM 成本结果契约校验 + 漏跑超时后台巡检 +
飞书/企微/通用 Webhook 告警 + 极简中文暗黑状态看板与月度健康报告。
"""

from __future__ import annotations

import argparse
import hashlib
import hmac
import html
import json
import os
import resource
import signal
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any


def utc_now_ts() -> float:
    return time.time()


def iso_utc(ts: float | None) -> str:
    if ts is None:
        return ""
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def today_utc_str(ts: float | None = None) -> str:
    ref = ts if ts is not None else utc_now_ts()
    return datetime.fromtimestamp(ref, tz=timezone.utc).strftime("%Y-%m-%d")


def get_rss_mb() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS ru_maxrss 为 bytes；Linux 为 KB
    if sys.platform == "darwin":
        return round(usage / (1024 * 1024), 2)
    return round(usage / 1024, 2)


def extract_nested_value(obj: Any, path: str) -> tuple[bool, Any]:
    """按点路径（如 report.total）读取 JSON 字段."""
    cur = obj
    for part in path.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            return False, None
    return True, cur


def canonical_hash(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, (dict, list)):
        raw = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    else:
        raw = str(value).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def is_safe_webhook_url(url: str) -> bool:
    if not url:
        return False
    parsed = urllib.parse.urlparse(url)
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


class DeadmanStore:
    """SQLite WAL 轻量持久化存储."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        db_dir = os.path.dirname(os.path.abspath(db_path))
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(db_path, check_same_thread=False, timeout=15.0)
        self.conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            cur = self.conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute("PRAGMA synchronous=NORMAL;")
            cur.execute("PRAGMA foreign_keys=ON;")
            cur.execute("PRAGMA busy_timeout=5000;")
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS tasks (
                    task_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    expected_interval_min REAL NOT NULL DEFAULT 60,
                    max_silence_min REAL NOT NULL DEFAULT 90,
                    min_payload_bytes INTEGER NOT NULL DEFAULT 1,
                    min_items_count INTEGER NOT NULL DEFAULT 0,
                    required_fields_json TEXT NOT NULL DEFAULT '[]',
                    daily_cost_limit_usd REAL NOT NULL DEFAULT 5.0,
                    repeat_hash_window INTEGER NOT NULL DEFAULT 3,
                    webhook_url TEXT NOT NULL DEFAULT '',
                    webhook_type TEXT NOT NULL DEFAULT 'generic',
                    alert_cooldown_sec INTEGER NOT NULL DEFAULT 1800,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    status TEXT NOT NULL DEFAULT 'pending',
                    last_reason TEXT NOT NULL DEFAULT '',
                    last_ping_at REAL,
                    last_alert_at REAL,
                    last_alert_type TEXT NOT NULL DEFAULT '',
                    last_latency_ms REAL,
                    created_at REAL NOT NULL
                )
                """
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS pings (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    received_at REAL NOT NULL,
                    day_utc TEXT NOT NULL,
                    exit_code INTEGER NOT NULL DEFAULT 0,
                    payload_bytes INTEGER NOT NULL DEFAULT 0,
                    items_count INTEGER,
                    output_hash TEXT NOT NULL DEFAULT '',
                    tokens_used INTEGER NOT NULL DEFAULT 0,
                    cost_usd REAL NOT NULL DEFAULT 0,
                    latency_ms REAL,
                    contract_ok INTEGER NOT NULL DEFAULT 1,
                    violations_json TEXT NOT NULL DEFAULT '[]',
                    summary TEXT NOT NULL DEFAULT '',
                    FOREIGN KEY (task_id) REFERENCES tasks(task_id) ON DELETE CASCADE
                )
                """
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_pings_task_time ON pings(task_id, received_at DESC)"
            )
            cur.execute(
                "CREATE INDEX IF NOT EXISTS idx_pings_task_day ON pings(task_id, day_utc)"
            )
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS alerts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    task_id TEXT NOT NULL,
                    task_name TEXT NOT NULL,
                    alert_type TEXT NOT NULL,
                    severity TEXT NOT NULL,
                    message TEXT NOT NULL,
                    details_json TEXT NOT NULL DEFAULT '{}',
                    webhook_sent INTEGER NOT NULL DEFAULT 0,
                    webhook_status TEXT NOT NULL DEFAULT '',
                    created_at REAL NOT NULL
                )
                """
            )
            cur.execute("CREATE INDEX IF NOT EXISTS idx_alerts_time ON alerts(created_at DESC)")
            self.conn.commit()

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    def get_journal_mode(self) -> str:
        with self._lock:
            row = self.conn.execute("PRAGMA journal_mode;").fetchone()
            return str(row[0]).lower() if row else "unknown"

    def upsert_task(self, payload: dict[str, Any]) -> dict[str, Any]:
        task_id = str(payload.get("task_id", "")).strip()
        if not task_id or not all(c.isalnum() or c in "-_." for c in task_id) or len(task_id) > 80:
            raise ValueError("task_id 仅允许字母、数字、-、_、. 且长度 1~80")
        name = str(payload.get("name", task_id)).strip()[:120] or task_id
        expected_interval_min = max(0.01, float(payload.get("expected_interval_min", 60)))
        max_silence_min = max(0.01, float(payload.get("max_silence_min", max(expected_interval_min * 1.5, 1))))
        min_payload_bytes = max(0, int(payload.get("min_payload_bytes", 1)))
        min_items_count = max(0, int(payload.get("min_items_count", 0)))
        req_fields_raw = payload.get("required_fields", [])
        if isinstance(req_fields_raw, str):
            req_fields = [x.strip() for x in req_fields_raw.split(",") if x.strip()]
        elif isinstance(req_fields_raw, list):
            req_fields = [str(x).strip() for x in req_fields_raw if str(x).strip()]
        else:
            raise ValueError("required_fields 须为数组或逗号分隔字符串")
        daily_cost_limit_usd = max(0.0, float(payload.get("daily_cost_limit_usd", 5.0)))
        repeat_hash_window = max(0, int(payload.get("repeat_hash_window", 3)))
        webhook_url = str(payload.get("webhook_url", "")).strip()
        if webhook_url and not is_safe_webhook_url(webhook_url):
            raise ValueError("webhook_url 仅支持 http:// 或 https://")
        webhook_type = str(payload.get("webhook_type", "generic")).strip().lower()
        if webhook_type not in ("generic", "feishu", "wecom"):
            raise ValueError("webhook_type 仅支持 generic / feishu / wecom")
        default_cooldown = int(min(max(max_silence_min * 60, 10), 1800))
        alert_cooldown_sec = max(0, int(payload.get("alert_cooldown_sec", default_cooldown)))
        enabled = 1 if payload.get("enabled", True) else 0
        now = utc_now_ts()

        with self._lock:
            existing = self.conn.execute(
                "SELECT task_id FROM tasks WHERE task_id = ?", (task_id,)
            ).fetchone()
            if existing:
                self.conn.execute(
                    """
                    UPDATE tasks
                    SET name = ?, expected_interval_min = ?, max_silence_min = ?,
                        min_payload_bytes = ?, min_items_count = ?, required_fields_json = ?,
                        daily_cost_limit_usd = ?, repeat_hash_window = ?,
                        webhook_url = ?, webhook_type = ?, alert_cooldown_sec = ?, enabled = ?
                    WHERE task_id = ?
                    """,
                    (
                        name,
                        expected_interval_min,
                        max_silence_min,
                        min_payload_bytes,
                        min_items_count,
                        json.dumps(req_fields, ensure_ascii=False),
                        daily_cost_limit_usd,
                        repeat_hash_window,
                        webhook_url,
                        webhook_type,
                        alert_cooldown_sec,
                        enabled,
                        task_id,
                    ),
                )
            else:
                self.conn.execute(
                    """
                    INSERT INTO tasks (
                        task_id, name, expected_interval_min, max_silence_min,
                        min_payload_bytes, min_items_count, required_fields_json,
                        daily_cost_limit_usd, repeat_hash_window,
                        webhook_url, webhook_type, alert_cooldown_sec, enabled,
                        status, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?)
                    """,
                    (
                        task_id,
                        name,
                        expected_interval_min,
                        max_silence_min,
                        min_payload_bytes,
                        min_items_count,
                        json.dumps(req_fields, ensure_ascii=False),
                        daily_cost_limit_usd,
                        repeat_hash_window,
                        webhook_url,
                        webhook_type,
                        alert_cooldown_sec,
                        enabled,
                        now,
                    ),
                )
            self.conn.commit()
        task = self.get_task(task_id)
        assert task is not None
        return task

    def delete_task(self, task_id: str) -> bool:
        with self._lock:
            cur = self.conn.execute("DELETE FROM tasks WHERE task_id = ?", (task_id,))
            self.conn.commit()
            return cur.rowcount > 0

    def _row_to_task(self, row: sqlite3.Row, today: str | None = None) -> dict[str, Any]:
        day_str = today or today_utc_str()
        cost_row = self.conn.execute(
            """
            SELECT COALESCE(SUM(cost_usd), 0) AS total_cost,
                   COALESCE(SUM(tokens_used), 0) AS total_tokens,
                   COUNT(*) AS ping_count,
                   SUM(CASE WHEN contract_ok = 0 THEN 1 ELSE 0 END) AS failed_count
            FROM pings WHERE task_id = ? AND day_utc = ?
            """,
            (row["task_id"], day_str),
        ).fetchone()
        last_ping_at = row["last_ping_at"]
        ref_ts = last_ping_at if last_ping_at is not None else row["created_at"]
        silence_sec = round(max(0.0, utc_now_ts() - float(ref_ts)), 1)
        return {
            "task_id": row["task_id"],
            "name": row["name"],
            "expected_interval_min": row["expected_interval_min"],
            "max_silence_min": row["max_silence_min"],
            "min_payload_bytes": row["min_payload_bytes"],
            "min_items_count": row["min_items_count"],
            "required_fields": json.loads(row["required_fields_json"] or "[]"),
            "daily_cost_limit_usd": row["daily_cost_limit_usd"],
            "repeat_hash_window": row["repeat_hash_window"],
            "webhook_url": row["webhook_url"],
            "webhook_type": row["webhook_type"],
            "alert_cooldown_sec": row["alert_cooldown_sec"],
            "enabled": bool(row["enabled"]),
            "status": row["status"],
            "last_reason": row["last_reason"],
            "last_ping_at": iso_utc(last_ping_at),
            "last_ping_ts": last_ping_at,
            "last_alert_at": iso_utc(row["last_alert_at"]),
            "last_alert_type": row["last_alert_type"],
            "last_latency_ms": row["last_latency_ms"],
            "silence_sec": silence_sec,
            "created_at": iso_utc(row["created_at"]),
            "today_cost_usd": round(float(cost_row["total_cost"] or 0.0), 6) if cost_row else 0.0,
            "today_tokens": int(cost_row["total_tokens"] or 0) if cost_row else 0,
            "today_pings": int(cost_row["ping_count"] or 0) if cost_row else 0,
            "today_failed_pings": int(cost_row["failed_count"] or 0) if cost_row else 0,
        }

    def get_task(self, task_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if not row:
                return None
            return self._row_to_task(row)

    def list_tasks(self) -> list[dict[str, Any]]:
        today = today_utc_str()
        with self._lock:
            rows = self.conn.execute(
                """
                SELECT * FROM tasks
                ORDER BY
                    CASE status
                        WHEN 'dead' THEN 0
                        WHEN 'violated' THEN 1
                        WHEN 'pending' THEN 2
                        ELSE 3
                    END,
                    task_id ASC
                """
            ).fetchall()
            return [self._row_to_task(r, today) for r in rows]

    def list_alerts(self, task_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        safe_limit = max(1, min(int(limit), 200))
        with self._lock:
            if task_id:
                rows = self.conn.execute(
                    "SELECT * FROM alerts WHERE task_id = ? ORDER BY created_at DESC LIMIT ?",
                    (task_id, safe_limit),
                ).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM alerts ORDER BY created_at DESC LIMIT ?",
                    (safe_limit,),
                ).fetchall()
        return [
            {
                "id": r["id"],
                "task_id": r["task_id"],
                "task_name": r["task_name"],
                "alert_type": r["alert_type"],
                "severity": r["severity"],
                "message": r["message"],
                "details": json.loads(r["details_json"] or "{}"),
                "webhook_sent": bool(r["webhook_sent"]),
                "webhook_status": r["webhook_status"],
                "created_at": iso_utc(r["created_at"]),
            }
            for r in rows
        ]

    def get_monthly_stats(self) -> dict[str, Any]:
        since = utc_now_ts() - 30 * 86400
        with self._lock:
            ping_agg = self.conn.execute(
                """
                SELECT COUNT(*) AS total_pings,
                       SUM(CASE WHEN contract_ok = 1 THEN 1 ELSE 0 END) AS ok_pings,
                       COALESCE(SUM(tokens_used), 0) AS total_tokens,
                       COALESCE(SUM(cost_usd), 0) AS total_cost
                FROM pings WHERE received_at >= ?
                """,
                (since,),
            ).fetchone()
            alert_agg = self.conn.execute(
                """
                SELECT alert_type, COUNT(*) AS cnt
                FROM alerts WHERE created_at >= ?
                GROUP BY alert_type
                """,
                (since,),
            ).fetchall()
        total_pings = int(ping_agg["total_pings"] or 0) if ping_agg else 0
        ok_pings = int(ping_agg["ok_pings"] or 0) if ping_agg else 0
        return {
            "window_days": 30,
            "total_pings": total_pings,
            "ok_pings": ok_pings,
            "pass_rate_pct": round((ok_pings / total_pings) * 100, 2) if total_pings > 0 else 100.0,
            "total_tokens": int(ping_agg["total_tokens"] or 0) if ping_agg else 0,
            "total_cost_usd": round(float(ping_agg["total_cost"] or 0.0), 4) if ping_agg else 0.0,
            "alerts_by_type": {r["alert_type"]: int(r["cnt"]) for r in alert_agg},
        }

    def record_ping_and_evaluate(self, task_id: str, body: dict[str, Any]) -> dict[str, Any]:
        """执行 5 项零 LLM 确定性契约检验并入库."""
        now = utc_now_ts()
        day_str = today_utc_str(now)
        with self._lock:
            row = self.conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
            if not row:
                raise KeyError(f"未注册任务: {task_id}")

            exit_code = int(body.get("exit_code", 0))
            tokens_used = max(0, int(body.get("tokens_used", 0)))
            cost_usd = max(0.0, float(body.get("cost_usd", 0.0)))
            latency_ms = float(body["latency_ms"]) if body.get("latency_ms") is not None else None
            summary = str(body.get("summary", ""))[:240]

            # 支持 payload 或 data 传入业务 JSON（仅用于内存校验与哈希，不落盘敏感正文）
            structured_payload = body.get("payload") if "payload" in body else body.get("data")
            if "payload_bytes" in body and body["payload_bytes"] is not None:
                payload_bytes = max(0, int(body["payload_bytes"]))
            elif structured_payload is not None:
                if isinstance(structured_payload, (dict, list)):
                    payload_bytes = len(
                        json.dumps(structured_payload, ensure_ascii=False).encode("utf-8")
                    )
                else:
                    payload_bytes = len(str(structured_payload).encode("utf-8"))
            elif "output" in body and body["output"] is not None:
                payload_bytes = len(str(body["output"]).encode("utf-8"))
            else:
                payload_bytes = 0

            items_count: int | None = None
            if body.get("items_count") is not None:
                items_count = int(body["items_count"])
            elif isinstance(structured_payload, list):
                items_count = len(structured_payload)

            output_hash = str(body.get("output_hash", "")).strip()
            if not output_hash:
                if structured_payload is not None:
                    output_hash = canonical_hash(structured_payload)
                elif body.get("output") is not None:
                    output_hash = canonical_hash(body["output"])

            violations: list[dict[str, str]] = []

            # 契约 1：非 exit 0 报错
            if exit_code != 0:
                violations.append(
                    {"code": "non_zero_exit", "message": f"退出码异常: exit_code={exit_code}"}
                )

            # 契约 2：空输出 / 字节数低于阈值（含可选 items_count 下限）
            min_bytes = int(row["min_payload_bytes"])
            if payload_bytes < min_bytes:
                violations.append(
                    {
                        "code": "empty_or_short_output",
                        "message": f"输出字节数低于阈值: {payload_bytes}B < {min_bytes}B",
                    }
                )
            min_items = int(row["min_items_count"])
            if min_items > 0 and (items_count is None or items_count < min_items):
                violations.append(
                    {
                        "code": "low_items_count",
                        "message": f"交付条数不足: {items_count} < {min_items}",
                    }
                )

            # 契约 3：必需 JSON 字段缺失
            required_fields = json.loads(row["required_fields_json"] or "[]")
            if required_fields:
                if not isinstance(structured_payload, dict):
                    violations.append(
                        {
                            "code": "missing_required_fields",
                            "message": f"缺少 JSON 对象，无法校验必填字段: {', '.join(required_fields)}",
                        }
                    )
                else:
                    missing = []
                    for field in required_fields:
                        exists, val = extract_nested_value(structured_payload, field)
                        if not exists or val is None or val == "":
                            missing.append(field)
                    if missing:
                        violations.append(
                            {
                                "code": "missing_required_fields",
                                "message": f"缺失必填字段: {', '.join(missing)}",
                            }
                        )

            # 契约 4：重复死循环哈希告警（连续 N 次相同输出哈希）
            repeat_window = int(row["repeat_hash_window"])
            if repeat_window >= 2 and output_hash:
                prev_rows = self.conn.execute(
                    """
                    SELECT output_hash FROM pings
                    WHERE task_id = ? AND output_hash != ''
                    ORDER BY received_at DESC LIMIT ?
                    """,
                    (task_id, repeat_window - 1),
                ).fetchall()
                if len(prev_rows) == repeat_window - 1 and all(
                    r["output_hash"] == output_hash for r in prev_rows
                ):
                    violations.append(
                        {
                            "code": "duplicate_output_loop",
                            "message": f"连续 {repeat_window} 次输出哈希完全一致 ({output_hash[:10]}...)，疑似死循环",
                        }
                    )

            # 契约 5：当日 Token/成本超阈值告警
            prev_cost_row = self.conn.execute(
                "SELECT COALESCE(SUM(cost_usd), 0) AS total_cost FROM pings WHERE task_id = ? AND day_utc = ?",
                (task_id, day_str),
            ).fetchone()
            daily_cost_total = float(prev_cost_row["total_cost"] or 0.0) + cost_usd
            cost_limit = float(row["daily_cost_limit_usd"])
            cost_exceeded = cost_limit > 0 and daily_cost_total > cost_limit
            if cost_exceeded:
                violations.append(
                    {
                        "code": "cost_limit_exceeded",
                        "message": f"当日费用超上限: ${daily_cost_total:.4f} > ${cost_limit:.4f}",
                    }
                )

            contract_ok = 1 if not violations else 0
            new_status = "ok" if contract_ok else "violated"
            last_reason = "; ".join(v["message"] for v in violations)

            self.conn.execute(
                """
                INSERT INTO pings (
                    task_id, received_at, day_utc, exit_code, payload_bytes,
                    items_count, output_hash, tokens_used, cost_usd, latency_ms,
                    contract_ok, violations_json, summary
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    task_id,
                    now,
                    day_str,
                    exit_code,
                    payload_bytes,
                    items_count,
                    output_hash,
                    tokens_used,
                    cost_usd,
                    latency_ms,
                    contract_ok,
                    json.dumps(violations, ensure_ascii=False),
                    summary,
                ),
            )
            self.conn.execute(
                """
                UPDATE tasks
                SET last_ping_at = ?, status = ?, last_reason = ?, last_latency_ms = ?
                WHERE task_id = ?
                """,
                (now, new_status, last_reason, latency_ms, task_id),
            )
            self.conn.commit()

            task_snapshot = dict(row)

        alert_record = None
        if violations:
            alert_type = "cost_limit" if (len(violations) == 1 and cost_exceeded) else "contract_violation"
            severity = "critical" if any(v["code"] in ("non_zero_exit", "cost_limit_exceeded") for v in violations) else "warn"
            alert_record = self._create_and_dispatch_alert(
                task_snapshot=task_snapshot,
                alert_type=alert_type,
                severity=severity,
                message=f"[{task_snapshot['name']}] {last_reason}",
                details={
                    "violations": violations,
                    "daily_cost_usd": round(daily_cost_total, 6),
                    "daily_cost_limit_usd": cost_limit,
                    "payload_bytes": payload_bytes,
                    "tokens_used": tokens_used,
                },
            )

        return {
            "task_id": task_id,
            "status": new_status,
            "contract_ok": bool(contract_ok),
            "violations": violations,
            "payload_bytes": payload_bytes,
            "output_hash": output_hash,
            "daily_cost_usd": round(daily_cost_total, 6),
            "alert_triggered": alert_record is not None,
            "alert": alert_record,
        }

    def sweep_zombies(self) -> list[dict[str, Any]]:
        """扫描超时未打卡的僵尸任务并触发告警."""
        now = utc_now_ts()
        triggered: list[dict[str, Any]] = []
        candidates: list[tuple[dict[str, Any], float]] = []

        with self._lock:
            rows = self.conn.execute("SELECT * FROM tasks WHERE enabled = 1").fetchall()
            for r in rows:
                max_silence_sec = float(r["max_silence_min"]) * 60.0
                ref_ts = r["last_ping_at"] if r["last_ping_at"] is not None else r["created_at"]
                silence_sec = now - float(ref_ts)
                if silence_sec > max_silence_sec:
                    cooldown = int(r["alert_cooldown_sec"])
                    last_alert_at = r["last_alert_at"]
                    already_dead_in_cooldown = (
                        r["status"] == "dead"
                        and r["last_alert_type"] == "zombie_timeout"
                        and last_alert_at is not None
                        and (now - float(last_alert_at)) < cooldown
                    )
                    reason = (
                        f"已静默 {silence_sec / 60:.2f} 分钟，超过上限 {r['max_silence_min']} 分钟"
                        + ("（尚未收到首次打卡）" if r["last_ping_at"] is None else "")
                    )
                    self.conn.execute(
                        "UPDATE tasks SET status = 'dead', last_reason = ? WHERE task_id = ?",
                        (reason, r["task_id"]),
                    )
                    if not already_dead_in_cooldown:
                        candidates.append((dict(r), silence_sec))
            self.conn.commit()

        for task_snapshot, silence_sec in candidates:
            never_pinged = task_snapshot["last_ping_at"] is None
            msg = (
                f"[{task_snapshot['name']}] 僵尸断联：已静默 {silence_sec / 60:.2f} 分钟"
                f"（上限 {task_snapshot['max_silence_min']} 分钟"
                f"{'，尚未收到首次打卡' if never_pinged else ''}）"
            )
            alert = self._create_and_dispatch_alert(
                task_snapshot=task_snapshot,
                alert_type="zombie_timeout",
                severity="critical",
                message=msg,
                details={
                    "silence_sec": round(silence_sec, 1),
                    "max_silence_min": task_snapshot["max_silence_min"],
                    "last_ping_at": iso_utc(task_snapshot["last_ping_at"]),
                    "never_pinged": never_pinged,
                },
            )
            triggered.append(alert)
        return triggered

    def _create_and_dispatch_alert(
        self,
        task_snapshot: dict[str, Any],
        alert_type: str,
        severity: str,
        message: str,
        details: dict[str, Any],
    ) -> dict[str, Any]:
        now = utc_now_ts()
        webhook_url = str(task_snapshot.get("webhook_url") or "")
        webhook_type = str(task_snapshot.get("webhook_type") or "generic")
        sent = False
        status_text = "no_webhook"

        if webhook_url:
            sent, status_text = send_webhook(
                url=webhook_url,
                webhook_type=webhook_type,
                task_id=task_snapshot["task_id"],
                task_name=task_snapshot["name"],
                alert_type=alert_type,
                severity=severity,
                message=message,
                details=details,
                timestamp=iso_utc(now),
            )

        with self._lock:
            cur = self.conn.execute(
                """
                INSERT INTO alerts (
                    task_id, task_name, alert_type, severity, message,
                    details_json, webhook_sent, webhook_status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    task_snapshot["task_id"],
                    task_snapshot["name"],
                    alert_type,
                    severity,
                    message,
                    json.dumps(details, ensure_ascii=False),
                    1 if sent else 0,
                    status_text,
                    now,
                ),
            )
            alert_id = cur.lastrowid
            self.conn.execute(
                "UPDATE tasks SET last_alert_at = ?, last_alert_type = ? WHERE task_id = ?",
                (now, alert_type, task_snapshot["task_id"]),
            )
            self.conn.commit()

        return {
            "id": alert_id,
            "task_id": task_snapshot["task_id"],
            "task_name": task_snapshot["name"],
            "alert_type": alert_type,
            "severity": severity,
            "message": message,
            "details": details,
            "webhook_sent": sent,
            "webhook_status": status_text,
            "created_at": iso_utc(now),
        }


def build_webhook_payload(
    webhook_type: str,
    task_id: str,
    task_name: str,
    alert_type: str,
    severity: str,
    message: str,
    details: dict[str, Any],
    timestamp: str,
) -> dict[str, Any]:
    title_map = {
        "zombie_timeout": "僵尸断联告警",
        "contract_violation": "结果契约违约",
        "cost_limit": "每日费用超限",
    }
    cn_title = title_map.get(alert_type, "Agent 监控告警")
    if webhook_type == "feishu":
        template_color = "red" if severity == "critical" else "orange"
        return {
            "msg_type": "interactive",
            "card": {
                "header": {
                    "title": {"tag": "plain_text", "content": f"【死人开关】{cn_title} · {task_name}"},
                    "template": template_color,
                },
                "elements": [
                    {
                        "tag": "div",
                        "text": {
                            "tag": "lark_md",
                            "content": f"**任务 ID**：`{task_id}`\n**严重级别**：{severity.upper()}\n**详情**：{message}\n**时间 (UTC)**：{timestamp}",
                        },
                    }
                ],
            },
        }
    if webhook_type == "wecom":
        return {
            "msgtype": "markdown",
            "markdown": {
                "content": (
                    f"### 【死人开关】{cn_title}\n"
                    f"> 任务：**{task_name}** (`{task_id}`)\n"
                    f"> 级别：{severity.upper()}\n"
                    f"> 详情：{message}\n"
                    f"> 时间：{timestamp}"
                )
            },
        }
    return {
        "event": "deadman_alert",
        "task_id": task_id,
        "task_name": task_name,
        "alert_type": alert_type,
        "severity": severity,
        "message": message,
        "details": details,
        "timestamp": timestamp,
    }


def send_webhook(
    url: str,
    webhook_type: str,
    task_id: str,
    task_name: str,
    alert_type: str,
    severity: str,
    message: str,
    details: dict[str, Any],
    timestamp: str,
    timeout_sec: float = 4.0,
) -> tuple[bool, str]:
    if not is_safe_webhook_url(url):
        return False, "invalid_url"
    body = build_webhook_payload(
        webhook_type=webhook_type,
        task_id=task_id,
        task_name=task_name,
        alert_type=alert_type,
        severity=severity,
        message=message,
        details=details,
        timestamp=timestamp,
    )
    data = json.dumps(body, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json; charset=utf-8", "User-Agent": "agent-deadman-watch/1.0"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            return 200 <= resp.status < 300, f"HTTP {resp.status}"
    except urllib.error.HTTPError as exc:
        return False, f"HTTP {exc.code}"
    except Exception as exc:
        return False, f"ERR:{type(exc).__name__}"


DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Agent 死人开关 · 静默断联监控看板</title>
<style>
  :root {
    --bg: #0c0f14;
    --panel: #131820;
    --panel-2: #19202a;
    --border: #252f3d;
    --text: #e6ecf2;
    --muted: #8b99ab;
    --ok: #22c55e;
    --warn: #f59e0b;
    --dead: #ef4444;
    --pending: #64748b;
    --accent: #38bdf8;
    font-family: -apple-system, BlinkMacSystemFont, "PingFang SC", "Noto Sans CJK SC", "Microsoft YaHei", sans-serif;
  }
  * { box-sizing: border-box; }
  body { margin: 0; background: var(--bg); color: var(--text); font-size: 14px; line-height: 1.5; }
  .wrap { max-width: 1220px; margin: 0 auto; padding: 24px 20px 56px; }
  header { display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 12px; border-bottom: 1px solid var(--border); padding-bottom: 16px; margin-bottom: 20px; }
  .brand h1 { margin: 0; font-size: 20px; font-weight: 600; letter-spacing: 0.2px; }
  .brand p { margin: 4px 0 0; color: var(--muted); font-size: 12px; }
  .meta-actions { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
  .pill { background: var(--panel); border: 1px solid var(--border); padding: 5px 10px; border-radius: 6px; font-size: 12px; color: var(--muted); font-variant-numeric: tabular-nums; }
  button, a.btn { background: var(--panel-2); color: var(--text); border: 1px solid var(--border); padding: 6px 12px; border-radius: 6px; cursor: pointer; font-size: 12px; text-decoration: none; display: inline-flex; align-items: center; gap: 4px; }
  button:hover, a.btn:hover { border-color: var(--accent); }
  button.primary { background: #0f3a52; border-color: #1f6d96; color: #e0f2fe; }
  .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 12px; margin-bottom: 20px; }
  .stat { background: var(--panel); border: 1px solid var(--border); border-radius: 8px; padding: 14px 16px; }
  .stat .label { color: var(--muted); font-size: 12px; }
  .stat .value { font-size: 26px; font-weight: 600; margin-top: 4px; font-variant-numeric: tabular-nums; }
  .c-ok { color: var(--ok); } .c-warn { color: var(--warn); } .c-dead { color: var(--dead); } .c-pending { color: var(--muted); }
  .grid { display: grid; grid-template-columns: 1fr; gap: 16px; }
  @media (min-width: 980px) { .grid-2 { display: grid; grid-template-columns: 1.55fr 1fr; gap: 16px; } }
  .panel { background: var(--panel); border: 1px solid var(--border); border-radius: 8px; overflow: hidden; }
  .panel-h { display: flex; justify-content: space-between; align-items: center; padding: 12px 16px; border-bottom: 1px solid var(--border); font-weight: 600; font-size: 13px; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid #1c2430; vertical-align: top; }
  th { color: var(--muted); font-weight: 500; font-size: 12px; white-space: nowrap; }
  tr:last-child td { border-bottom: none; }
  .badge { display: inline-block; padding: 2px 8px; border-radius: 999px; font-size: 11px; font-weight: 600; white-space: nowrap; }
  .b-ok { background: rgba(34,197,94,.14); color: #4ade80; border: 1px solid rgba(34,197,94,.3); }
  .b-violated { background: rgba(245,158,11,.14); color: #fbbf24; border: 1px solid rgba(245,158,11,.35); }
  .b-dead { background: rgba(239,68,68,.16); color: #f87171; border: 1px solid rgba(239,68,68,.4); }
  .b-pending { background: rgba(100,116,139,.18); color: #cbd5e1; border: 1px solid rgba(100,116,139,.35); }
  .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 12px; font-variant-numeric: tabular-nums; }
  .reason { color: #fca5a5; font-size: 12px; margin-top: 4px; max-width: 300px; word-break: break-word; }
  .alerts { max-height: 460px; overflow-y: auto; }
  .alert-item { padding: 12px 16px; border-bottom: 1px solid #1c2430; }
  .alert-item:last-child { border-bottom: none; }
  .alert-top { display: flex; justify-content: space-between; gap: 8px; font-size: 12px; }
  .alert-msg { margin-top: 4px; color: var(--text); font-size: 12.5px; word-break: break-word; }
  .alert-meta { margin-top: 4px; color: var(--muted); font-size: 11px; }
  .form-row { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 10px; padding: 14px 16px; }
  label { display: flex; flex-direction: column; gap: 4px; font-size: 12px; color: var(--muted); }
  input, select { background: var(--bg); color: var(--text); border: 1px solid var(--border); border-radius: 5px; padding: 7px 9px; font-size: 12.5px; }
  .empty { padding: 28px 16px; text-align: center; color: var(--muted); font-size: 13px; }
  .tabs { display: flex; gap: 6px; }
  .tab { padding: 3px 9px; font-size: 11px; border-radius: 4px; cursor: pointer; background: transparent; border: 1px solid transparent; color: var(--muted); }
  .tab.active { background: var(--panel-2); border-color: var(--border); color: var(--text); }
</style>
</head>
<body>
<div class="wrap">
  <header>
    <div class="brand">
      <h1>Agent 死人开关 · 静默断联监控台</h1>
      <p>零 LLM 成本 5 项结果契约校验 · 不托管客户 API Key · SQLite WAL 单容器极简版</p>
    </div>
    <div class="meta-actions">
      <span class="pill" id="sysPill">内存 -- MB · WAL --</span>
      <a class="btn" href="/api/report" target="_blank">导出月度健康简报</a>
      <button onclick="refresh()">立即刷新</button>
    </div>
  </header>

  <section class="stats">
    <div class="stat"><div class="label">监控任务总数</div><div class="value" id="stTotal">0</div></div>
    <div class="stat"><div class="label">运行健康</div><div class="value c-ok" id="stOk">0</div></div>
    <div class="stat"><div class="label">契约违约 / 费用超限</div><div class="value c-warn" id="stViolated">0</div></div>
    <div class="stat"><div class="label">静默超时 (僵尸)</div><div class="value c-dead" id="stDead">0</div></div>
    <div class="stat"><div class="label">今日累计成本 (USD)</div><div class="value" id="stCost">$0.00</div></div>
  </section>

  <div class="grid-2">
    <section class="panel">
      <div class="panel-h">
        <span>任务实时健康状态</span>
        <div class="tabs" id="filterTabs">
          <button class="tab active" data-f="all" onclick="setFilter('all')">全部</button>
          <button class="tab" data-f="dead" onclick="setFilter('dead')">超时</button>
          <button class="tab" data-f="violated" onclick="setFilter('violated')">违约</button>
          <button class="tab" data-f="ok" onclick="setFilter('ok')">健康</button>
        </div>
      </div>
      <div style="overflow-x:auto">
        <table>
          <thead>
            <tr>
              <th>任务</th>
              <th>状态</th>
              <th>静默 / 上限</th>
              <th>今日费用 / 限额</th>
              <th>操作</th>
            </tr>
          </thead>
          <tbody id="taskBody"><tr><td colspan="5" class="empty">加载中...</td></tr></tbody>
        </table>
      </div>
    </section>

    <section class="panel">
      <div class="panel-h">
        <span>告警时间线</span>
        <span class="mono" style="color:var(--muted)" id="alertCount">0 条</span>
      </div>
      <div class="alerts" id="alertList"><div class="empty">暂无告警记录</div></div>
    </section>
  </div>

  <section class="panel" style="margin-top:16px">
    <div class="panel-h"><span>快速注册监控任务</span><span style="color:var(--muted);font-weight:400;font-size:12px">上报地址：POST /ping/&lt;task_id&gt;</span></div>
    <form id="addForm" onsubmit="createTask(event)">
      <div class="form-row">
        <label>任务 ID *<input name="task_id" required placeholder="daily-quote-bot"></label>
        <label>任务名称<input name="name" placeholder="每日报价汇总 Agent"></label>
        <label>期望间隔 (分)<input name="expected_interval_min" type="number" step="0.1" value="60"></label>
        <label>最大允许静默 (分)<input name="max_silence_min" type="number" step="0.1" value="90"></label>
        <label>最小字节数<input name="min_payload_bytes" type="number" value="10"></label>
        <label>必填字段 (逗号分隔)<input name="required_fields" placeholder="status,items"></label>
        <label>每日费用软上限 ($)<input name="daily_cost_limit_usd" type="number" step="0.01" value="2.00"></label>
        <label>Webhook 类型<select name="webhook_type"><option value="feishu">飞书群机器人</option><option value="wecom">企业微信机器人</option><option value="generic">通用 JSON</option></select></label>
        <label style="grid-column:span 2">Webhook URL（可选）<input name="webhook_url" placeholder="https://open.feishu.cn/open-apis/bot/v2/hook/..."></label>
      </div>
      <div style="padding:0 16px 14px;display:flex;gap:10px;align-items:center">
        <button type="submit" class="primary">注册 / 更新任务</button>
        <span id="formMsg" style="font-size:12px;color:var(--muted)"></span>
      </div>
    </form>
  </section>
</div>
<script>
const STATUS_LABEL = { ok: '健康', violated: '契约违约', dead: '僵尸超时', pending: '待首次打卡' };
let currentFilter = 'all';
let cachedTasks = [];

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({ '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;' }[c]));
}
function fmtSilence(sec) {
  if (sec < 60) return sec.toFixed(0) + ' 秒';
  if (sec < 3600) return (sec / 60).toFixed(1) + ' 分';
  return (sec / 3600).toFixed(1) + ' 时';
}
function setFilter(f) {
  currentFilter = f;
  document.querySelectorAll('#filterTabs .tab').forEach(b => b.classList.toggle('active', b.dataset.f === f));
  renderTasks();
}
function renderTasks() {
  const rows = cachedTasks.filter(t => currentFilter === 'all' || t.status === currentFilter);
  const tb = document.getElementById('taskBody');
  if (!rows.length) {
    tb.innerHTML = '<tr><td colspan="5" class="empty">当前筛选下无监控任务</td></tr>';
    return;
  }
  tb.innerHTML = rows.map(t => `
    <tr>
      <td>
        <div style="font-weight:600">${esc(t.name)}</div>
        <div class="mono" style="color:var(--muted)">${esc(t.task_id)} · 打卡 ${t.today_pings} 次</div>
        ${t.last_reason ? `<div class="reason">${esc(t.last_reason)}</div>` : ''}
      </td>
      <td><span class="badge b-${esc(t.status)}">${esc(STATUS_LABEL[t.status] || t.status)}</span></td>
      <td class="mono">${fmtSilence(t.silence_sec)} / ${t.max_silence_min} 分</td>
      <td class="mono">$${Number(t.today_cost_usd).toFixed(4)} / $${Number(t.daily_cost_limit_usd).toFixed(2)}</td>
      <td><button onclick="sendTestPing('${esc(t.task_id)}')">模拟健康打卡</button></td>
    </tr>
  `).join('');
}
async function refresh() {
  try {
    const [h, t, a] = await Promise.all([
      fetch('/api/health').then(r => r.json()),
      fetch('/api/tasks').then(r => r.json()),
      fetch('/api/alerts?limit=30').then(r => r.json())
    ]);
    document.getElementById('sysPill').textContent = `内存 ${h.rss_mb} MB · WAL ${h.journal_mode.toUpperCase()}`;
    document.getElementById('stTotal').textContent = h.counts.total;
    document.getElementById('stOk').textContent = h.counts.ok;
    document.getElementById('stViolated').textContent = h.counts.violated;
    document.getElementById('stDead').textContent = h.counts.dead;
    cachedTasks = t.tasks || [];
    const totalCost = cachedTasks.reduce((s, x) => s + Number(x.today_cost_usd || 0), 0);
    document.getElementById('stCost').textContent = '$' + totalCost.toFixed(4);
    renderTasks();
    const alerts = a.alerts || [];
    document.getElementById('alertCount').textContent = alerts.length + ' 条';
    const al = document.getElementById('alertList');
    if (!alerts.length) {
      al.innerHTML = '<div class="empty">暂无告警记录，所有契约运行平稳</div>';
    } else {
      al.innerHTML = alerts.map(x => `
        <div class="alert-item">
          <div class="alert-top">
            <span class="badge ${x.severity === 'critical' ? 'b-dead' : 'b-violated'}">${esc(x.alert_type)}</span>
            <span class="mono" style="color:var(--muted)">${esc(x.created_at.replace('T',' ').replace('Z',''))}</span>
          </div>
          <div class="alert-msg">${esc(x.message)}</div>
          <div class="alert-meta">Webhook: ${x.webhook_sent ? '已送达' : '未发送'} (${esc(x.webhook_status)})</div>
        </div>
      `).join('');
    }
  } catch (err) {
    document.getElementById('sysPill').textContent = '连接中断';
  }
}
async function createTask(ev) {
  ev.preventDefault();
  const fd = new FormData(ev.target);
  const body = Object.fromEntries(fd.entries());
  const msg = document.getElementById('formMsg');
  const res = await fetch('/api/tasks', {
    method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify(body)
  });
  const data = await res.json();
  if (res.ok) {
    msg.textContent = '已保存任务：' + data.task.task_id;
    msg.style.color = '#4ade80';
    ev.target.reset();
    refresh();
  } else {
    msg.textContent = '失败：' + (data.error || res.status);
    msg.style.color = '#f87171';
  }
}
async function sendTestPing(id) {
  await fetch('/ping/' + encodeURIComponent(id), {
    method: 'POST',
    headers: {'Content-Type':'application/json'},
    body: JSON.stringify({ exit_code: 0, payload: { status: 'ok', items: [Date.now()] }, tokens_used: 120, cost_usd: 0.0005, summary: '看板手动模拟健康打卡' })
  });
  refresh();
}
refresh();
setInterval(refresh, 5000);
</script>
</body>
</html>
"""


def render_monthly_report_html(store: DeadmanStore) -> str:
    stats = store.get_monthly_stats()
    tasks = store.list_tasks()
    now_str = iso_utc(utc_now_ts())
    rows_html = "".join(
        f"<tr><td>{html.escape(t['name'])}<br><small style='color:#6b7280'>{html.escape(t['task_id'])}</small></td>"
        f"<td>{html.escape(t['status'])}</td>"
        f"<td>{t['today_pings']}</td>"
        f"<td>${t['today_cost_usd']:.4f} / ${t['daily_cost_limit_usd']:.2f}</td>"
        f"<td>{html.escape(t['last_reason'] or '—')}</td></tr>"
        for t in tasks
    ) or "<tr><td colspan='5'>暂无监控任务</td></tr>"
    alert_items = "".join(
        f"<li><strong>{html.escape(k)}</strong>：{v} 次</li>"
        for k, v in stats["alerts_by_type"].items()
    ) or "<li>本周期零告警事件</li>"
    return f"""<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<title>AI 自动化系统月度健康与零遗漏证明</title>
<style>
  body {{ font-family: "PingFang SC", "Noto Sans CJK SC", sans-serif; color:#1f2937; max-width:820px; margin:28px auto; padding:0 24px; line-height:1.65; }}
  h1 {{ font-size:22px; margin-bottom:4px; border-bottom:2px solid #111827; padding-bottom:10px; }}
  .kpi {{ display:grid; grid-template-columns:repeat(4,1fr); gap:12px; margin:18px 0; }}
  .card {{ border:1px solid #d1d5db; border-radius:6px; padding:12px; }}
  .card .v {{ font-size:20px; font-weight:700; }}
  table {{ width:100%; border-collapse:collapse; margin-top:16px; font-size:13px; }}
  th,td {{ border:1px solid #e5e7eb; padding:8px 10px; text-align:left; }}
  th {{ background:#f9fafb; }}
  @media print {{ .no-print {{ display:none; }} body {{ margin:0; }} }}
</style>
</head>
<body>
  <div class="no-print" style="margin-bottom:12px"><button onclick="window.print()">打印 / 另存为 PDF</button></div>
  <h1>AI 自动化系统月度健康与零遗漏证明</h1>
  <p style="color:#6b7280;font-size:12px">生成时间 (UTC)：{html.escape(now_str)} ｜ 统计窗口：近 30 天 ｜ 运行方式：本地 SQLite WAL（不托管客户 API Key）</p>
  <div class="kpi">
    <div class="card"><div>有效打卡总次数</div><div class="v">{stats['total_pings']}</div></div>
    <div class="card"><div>契约通过率</div><div class="v">{stats['pass_rate_pct']}%</div></div>
    <div class="card"><div>累计 Token</div><div class="v">{stats['total_tokens']}</div></div>
    <div class="card"><div>累计费用 (USD)</div><div class="v">${stats['total_cost_usd']:.4f}</div></div>
  </div>
  <h2>告警事件汇总</h2>
  <ul>{alert_items}</ul>
  <h2>任务当前状态明细</h2>
  <table>
    <thead><tr><th>任务名称 / ID</th><th>状态</th><th>今日打卡</th><th>今日费用 / 上限</th><th>最近异常说明</th></tr></thead>
    <tbody>{rows_html}</tbody>
  </table>
</body>
</html>"""


class DeadmanServer(ThreadingHTTPServer):
    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        store: DeadmanStore,
        admin_token: str = "",
        sweep_interval_sec: float = 15.0,
    ) -> None:
        self.store = store
        self.admin_token = admin_token
        self.sweep_interval_sec = max(0.1, sweep_interval_sec)
        self._stop_event = threading.Event()
        self._reaper_thread = threading.Thread(target=self._reaper_loop, daemon=True, name="zombie-reaper")
        super().__init__(server_address, DeadmanHandler)
        self._reaper_thread.start()

    def _reaper_loop(self) -> None:
        while not self._stop_event.wait(self.sweep_interval_sec):
            try:
                self.store.sweep_zombies()
            except Exception as exc:
                print(f"[deadman-watch] reaper error: {exc}", file=sys.stderr)

    def shutdown_clean(self) -> None:
        self._stop_event.set()
        self.shutdown()
        self.server_close()
        self._reaper_thread.join(timeout=2.0)
        self.store.close()


class DeadmanHandler(BaseHTTPRequestHandler):
    server: DeadmanServer

    def log_message(self, format: str, *args: Any) -> None:
        if os.environ.get("DEADMAN_QUIET") == "1":
            return
        super().log_message(format, *args)

    def _check_admin_auth(self) -> bool:
        token = self.server.admin_token
        if not token:
            return True
        auth = self.headers.get("Authorization", "")
        header_token = self.headers.get("X-Admin-Token", "")
        supplied = auth[7:].strip() if auth.startswith("Bearer ") else header_token.strip()
        return hmac.compare_digest(supplied, token)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or 0)
        if length > 2 * 1024 * 1024:
            raise ValueError("请求体超过 2MB 限制")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        data = json.loads(raw.decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("JSON 顶层须为对象")
        return data

    def _send_json(self, code: int, payload: dict[str, Any]) -> None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def _send_html(self, code: int, body: str) -> None:
        data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path == "/":
            self._send_html(200, DASHBOARD_HTML)
            return
        if path == "/api/health":
            tasks = self.server.store.list_tasks()
            counts = {"total": len(tasks), "ok": 0, "violated": 0, "dead": 0, "pending": 0}
            for t in tasks:
                counts[t["status"]] = counts.get(t["status"], 0) + 1
            self._send_json(
                200,
                {
                    "status": "ok",
                    "rss_mb": get_rss_mb(),
                    "journal_mode": self.server.store.get_journal_mode(),
                    "counts": counts,
                },
            )
            return
        if path == "/api/tasks":
            self._send_json(200, {"tasks": self.server.store.list_tasks()})
            return
        if path == "/api/alerts":
            task_id = qs.get("task_id", [None])[0]
            limit = int(qs.get("limit", ["50"])[0])
            self._send_json(200, {"alerts": self.server.store.list_alerts(task_id=task_id, limit=limit)})
            return
        if path == "/api/report":
            self._send_html(200, render_monthly_report_html(self.server.store))
            return
        self._send_json(404, {"error": "not_found"})

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        if path == "/api/tasks":
            if not self._check_admin_auth():
                self._send_json(401, {"error": "unauthorized"})
                return
            try:
                body = self._read_json()
                task = self.server.store.upsert_task(body)
                self._send_json(201, {"task": task})
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            return

        if path == "/api/sweep":
            if not self._check_admin_auth():
                self._send_json(401, {"error": "unauthorized"})
                return
            alerts = self.server.store.sweep_zombies()
            self._send_json(200, {"triggered": len(alerts), "alerts": alerts})
            return

        if path.startswith("/ping/"):
            task_id = urllib.parse.unquote(path[len("/ping/") :]).strip()
            if not task_id:
                self._send_json(400, {"error": "missing_task_id"})
                return
            try:
                body = self._read_json()
                result = self.server.store.record_ping_and_evaluate(task_id, body)
                code = 200 if result["contract_ok"] else 202
                self._send_json(code, result)
            except KeyError as exc:
                self._send_json(404, {"error": str(exc)})
            except ValueError as exc:
                self._send_json(400, {"error": str(exc)})
            return

        self._send_json(404, {"error": "not_found"})

    def do_DELETE(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        if path.startswith("/api/tasks/"):
            if not self._check_admin_auth():
                self._send_json(401, {"error": "unauthorized"})
                return
            task_id = urllib.parse.unquote(path[len("/api/tasks/") :]).strip()
            deleted = self.server.store.delete_task(task_id)
            self._send_json(200 if deleted else 404, {"deleted": deleted, "task_id": task_id})
            return
        self._send_json(404, {"error": "not_found"})


def main() -> None:
    parser = argparse.ArgumentParser(description="<50MB SQLite AI Agent 死人开关")
    parser.add_argument("--host", default=os.environ.get("DEADMAN_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("DEADMAN_PORT", "8790")))
    parser.add_argument("--db", default=os.environ.get("DEADMAN_DB", "./deadman.sqlite3"))
    parser.add_argument("--sweep-interval", type=float, default=float(os.environ.get("DEADMAN_SWEEP_SEC", "15")))
    parser.add_argument("--admin-token", default=os.environ.get("DEADMAN_ADMIN_TOKEN", ""))
    args = parser.parse_args()

    store = DeadmanStore(args.db)
    server = DeadmanServer(
        (args.host, args.port),
        store=store,
        admin_token=args.admin_token,
        sweep_interval_sec=args.sweep_interval,
    )

    def _handle_sig(_signum: int, _frame: Any) -> None:
        threading.Thread(target=server.shutdown_clean, daemon=True).start()

    signal.signal(signal.SIGTERM, _handle_sig)
    signal.signal(signal.SIGINT, _handle_sig)

    print(
        f"[deadman-watch] listening on http://{args.host}:{args.port} "
        f"(db={args.db}, wal={store.get_journal_mode()}, rss={get_rss_mb()}MB)",
        flush=True,
    )
    try:
        server.serve_forever()
    finally:
        if store.conn:
            try:
                server._stop_event.set()
                store.close()
            except Exception:
                pass


if __name__ == "__main__":
    main()
