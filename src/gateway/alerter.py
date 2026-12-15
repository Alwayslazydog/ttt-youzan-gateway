"""飞书运维群自定义机器人异步告警发送 Worker（兼容签名校验与重试）。"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from .config import Settings
from .db import DatabasePool


def build_feishu_bot_sign(timestamp: int, secret: str) -> str:
    string_to_sign = f"{timestamp}\n{secret}"
    digest = hmac.new(string_to_sign.encode("utf-8"), digestmod=hashlib.sha256).digest()
    return base64.b64encode(digest).decode("utf-8")


async def send_feishu_text_alert(
    *,
    webhook_url: str,
    secret: str,
    title: str,
    lines: list[str],
    http: httpx.AsyncClient | None = None,
    timeout_seconds: float = 3.5,
) -> bool:
    if not webhook_url:
        return False
    ts = int(time.time())
    body: dict[str, Any] = {
        "msg_type": "text",
        "content": {"text": f"{title}\n" + "\n".join(lines)},
    }
    if secret:
        body["timestamp"] = str(ts)
        body["sign"] = build_feishu_bot_sign(ts, secret)

    owns = http is None
    cli = http or httpx.AsyncClient(timeout=timeout_seconds)
    try:
        resp = await cli.post(webhook_url, json=body, timeout=timeout_seconds)
        if resp.status_code != 200:
            raise RuntimeError(f"feishu webhook HTTP {resp.status_code}: {resp.text[:200]}")
        data = resp.json()
        if data.get("code", 0) != 0 and data.get("StatusCode", 0) != 0:
            raise RuntimeError(f"feishu webhook error: {data}")
        return True
    finally:
        if owns:
            await cli.aclose()


class AlertOutboxWorker:
    def __init__(
        self,
        *,
        db: DatabasePool,
        settings: Settings,
        http: httpx.AsyncClient | None = None,
    ) -> None:
        self._db = db
        self._settings = settings
        self._owns_http = http is None
        self._http = http or httpx.AsyncClient(timeout=settings.feishu_alert_timeout_seconds)

    async def aclose(self) -> None:
        if self._owns_http:
            await self._http.aclose()

    async def flush_once(self, *, limit: int = 10) -> int:
        webhook = self._settings.alert_webhook_url
        if not webhook:
            return 0
        async with self._db.transaction() as conn:
            rows = await conn.fetch(
                """
                SELECT id, env, severity, title, payload, attempts, occurrence_count
                FROM gw.alert_outbox
                WHERE status IN ('pending', 'retry') AND next_retry_at <= NOW()
                ORDER BY id ASC
                LIMIT $1
                FOR UPDATE SKIP LOCKED
                """,
                limit,
            )
            claimed = [dict(r) for r in rows]
            for r in claimed:
                await conn.execute(
                    "UPDATE gw.alert_outbox SET status = 'sending', attempts = attempts + 1, updated_at = NOW() WHERE id = $1",
                    r["id"],
                )

        for r in claimed:
            payload = r["payload"]
            if isinstance(payload, str):
                payload = json.loads(payload)
            lines = [
                f"环境: {r['env']} | 级别: {r['severity']} | 聚合次数: {r['occurrence_count']}",
                f"详情: {json.dumps(payload, ensure_ascii=False)[:800]}",
            ]
            try:
                await send_feishu_text_alert(
                    webhook_url=webhook,
                    secret=self._settings.alert_webhook_secret,
                    title=str(r["title"]),
                    lines=lines,
                    http=self._http,
                    timeout_seconds=self._settings.feishu_alert_timeout_seconds,
                )
                async with self._db.connection() as conn:
                    await conn.execute(
                        "UPDATE gw.alert_outbox SET status = 'sent', sent_at = NOW(), last_error = NULL, updated_at = NOW() WHERE id = $1",
                        r["id"],
                    )
            except Exception as exc:
                attempts = int(r["attempts"]) + 1
                next_status = "dead" if attempts >= 6 else "retry"
                next_at = datetime.now(timezone.utc) + timedelta(seconds=min(600, 15 * attempts))
                async with self._db.connection() as conn:
                    await conn.execute(
                        """
                        UPDATE gw.alert_outbox
                        SET status = $2, next_retry_at = $3, last_error = $4, updated_at = NOW()
                        WHERE id = $1
                        """,
                        r["id"],
                        next_status,
                        next_at,
                        str(exc)[:500],
                    )
        return len(claimed)

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                n = await self.flush_once()
                if n == 0:
                    await asyncio.wait_for(stop_event.wait(), timeout=5.0)
            except asyncio.TimeoutError:
                continue
            except Exception:
                await asyncio.sleep(5.0)
