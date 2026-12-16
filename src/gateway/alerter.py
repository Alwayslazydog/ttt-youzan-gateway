"""飞书运维群自定义机器人异步告警发送 Worker（兼容签名校验与重试）。"""
from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from .alert_cards import accepted, build_feishu_bot_sign, outbox_card, signed
from .config import Settings
from .db import DatabasePool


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
    body: dict[str, Any] = {
        "msg_type": "text",
        "content": {"text": f"{title}\n" + "\n".join(lines)},
    }
    body = signed(body, secret)

    owns = http is None
    cli = http or httpx.AsyncClient(timeout=timeout_seconds)
    try:
        resp = await cli.post(webhook_url, json=body, timeout=timeout_seconds)
        if resp.status_code != 200:
            raise RuntimeError(f"feishu webhook HTTP {resp.status_code}: {resp.text[:200]}")
        data = resp.json()
        if not accepted(data):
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
                SELECT id, env, severity, delivery_id, payload, attempts, occurrence_count, first_seen_at, last_seen_at
                FROM gw.alert_outbox
                WHERE (status IN ('pending', 'retry') AND next_retry_at <= NOW())
                   OR (status = 'sending' AND updated_at < NOW() - INTERVAL '2 minutes')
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
            try:
                payload = r["payload"]
                if isinstance(payload, str):
                    payload = json.loads(payload)
                body = signed(outbox_card(r, payload), self._settings.alert_webhook_secret)
                resp = await self._http.post(webhook, json=body, timeout=self._settings.feishu_alert_timeout_seconds)
                if resp.status_code != 200:
                    raise RuntimeError(f"Feishu HTTP {resp.status_code}")
                result = resp.json()
                if not accepted(result):
                    code = result.get("code", result.get("StatusCode"))
                    raise RuntimeError(f"Feishu rejected card: {code}")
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
                        str(exc)[:120] if isinstance(exc, RuntimeError) else type(exc).__name__,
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
