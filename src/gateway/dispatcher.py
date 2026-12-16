"""异步可靠扇出投递引擎（FOR UPDATE SKIP LOCKED + 双投递模式 + 指数退避重试 + 死信入告警队）。"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

import httpx

from .config import Settings
from .db import DatabasePool, enqueue_alert_outbox
from .routing import RouteRegistry

BACKOFF_SECONDS: tuple[int, ...] = (5, 30, 120, 600, 1800, 3600)

PASSTHROUGH_HEADER_ALLOWLIST: tuple[str, ...] = (
    "event-sign",
    "event-type",
    "client-id",
    "x-tt-logid",
    "x-tt-trace-id",
    "x-request-id",
    "content-type",
)


def compute_backoff_seconds(attempts: int) -> int:
    idx = min(max(attempts - 1, 0), len(BACKOFF_SECONDS) - 1)
    return BACKOFF_SECONDS[idx]


class DeliveryDispatcher:
    def __init__(
        self,
        *,
        db: DatabasePool,
        settings: Settings,
        routes: RouteRegistry,
        http: httpx.AsyncClient | None = None,
    ) -> None:
        self._db = db
        self._settings = settings
        self._routes = routes
        self._owns_http = http is None
        self._http = http or httpx.AsyncClient(timeout=httpx.Timeout(10.0, connect=3.0))

    async def aclose(self) -> None:
        if self._owns_http:
            await self._http.aclose()

    def _build_outbound_request(self, row: dict[str, Any]) -> tuple[bytes, dict[str, str], float]:
        mode = str(row["delivery_mode"])
        rule = self._routes.get(str(row["target_name"]))
        timeout_sec = rule.timeout_seconds if rule else 6.0

        if mode == "raw_passthrough":
            raw_headers = row["headers"]
            if isinstance(raw_headers, str):
                raw_headers = json.loads(raw_headers)
            headers: dict[str, str] = {"Content-Type": "application/json; charset=utf-8"}
            if isinstance(raw_headers, dict):
                for k, v in raw_headers.items():
                    if k.lower() in PASSTHROUGH_HEADER_ALLOWLIST and v:
                        headers[k] = str(v)
            headers["X-Gateway-Forwarded"] = "ttt-youzan-gateway"
            headers["X-Gateway-Event-Key"] = str(row["event_key"])
            body = str(row["raw_body_text"]).encode("utf-8")
            return body, headers, timeout_sec

        # normalized_envelope 模式
        decoded = row["decoded_msg"]
        if isinstance(decoded, str):
            decoded = json.loads(decoded)
        envelope = {
            "event_key": row["event_key"],
            "event_type": row["event_type"],
            "msg_id": row["msg_id"],
            "kdt_id": row["kdt_id"],
            "status": row["status"],
            "version": row["version"],
            "test": bool(row["is_test"]),
            "decoded_msg": decoded if isinstance(decoded, dict) else {},
            "received_at": row["received_at"].isoformat() if isinstance(row["received_at"], datetime) else str(row["received_at"]),
        }
        headers = {
            "Content-Type": "application/json; charset=utf-8",
            "X-Request-Id": str(row["trace_id"] or row["event_key"]),
        }
        if rule and rule.auth_header and rule.token_setting:
            tok = getattr(self._settings, rule.token_setting, "")
            if tok:
                headers[rule.auth_header] = str(tok)
        return json.dumps(envelope, ensure_ascii=False).encode("utf-8"), headers, timeout_sec

    async def process_batch(
        self, *, limit: int | None = None, lane: Literal["reservation", "other"] | None = None,
    ) -> int:
        # 线上两条独立消费循环。单次调用（运维和测试）仍可处理所有目标。
        filters = {
            None: "TRUE",
            "reservation": "d.target_name = 'reservation-service'",
            "other": """d.target_name <> 'reservation-service'
                AND NOT EXISTS (
                    SELECT 1 FROM gw.deliveries r WHERE r.event_id = d.event_id
                    AND r.target_name = 'reservation-service'
                    AND (r.status = 'PENDING' OR (r.status = 'DELIVERING' AND r.attempts = 1))
                )""",
        }
        batch_size = limit or self._settings.dispatch_batch_size
        claimed: list[dict[str, Any]] = []

        async with self._db.transaction() as conn:
            rows = await conn.fetch(
                f"""
                SELECT d.delivery_id, d.event_id, d.event_key, d.event_type, d.msg_id,
                       d.target_name, d.delivery_mode, d.target_url, d.attempts, d.max_attempts, d.is_backfill,
                       e.kdt_id, e.status, e.version, e.is_test, e.trace_id,
                       e.raw_body_text, e.decoded_msg, e.headers, e.received_at
                FROM gw.deliveries d
                JOIN gw.events e ON e.event_id = d.event_id
                WHERE {filters[lane]}
                  AND d.status IN ('PENDING','RETRY_WAIT','DELIVERING')
                  AND ((d.status IN ('PENDING', 'RETRY_WAIT') AND d.next_retry_at <= NOW())
                   OR (d.status = 'DELIVERING' AND d.lease_until IS NOT NULL AND d.lease_until < NOW()))
                ORDER BY d.is_backfill ASC, d.next_retry_at ASC, d.delivery_id ASC
                LIMIT $1
                FOR UPDATE OF d SKIP LOCKED
                """,
                batch_size,
            )
            for r in rows:
                await conn.execute(
                    """
                    UPDATE gw.deliveries
                    SET status = 'DELIVERING',
                        attempts = attempts + 1,
                        lease_until = NOW() + INTERVAL '30 seconds',
                        updated_at = NOW()
                    WHERE delivery_id = $1
                    """,
                    r["delivery_id"],
                )
                d = dict(r)
                d["attempts"] = int(r["attempts"]) + 1
                claimed.append(d)

        for item in claimed:
            await self._deliver_one(item)
        return len(claimed)

    async def _deliver_one(self, item: dict[str, Any]) -> None:
        started = time.perf_counter()
        http_status: int | None = None
        err_code: str | None = None
        err_msg: str | None = None
        ok = False

        try:
            body, headers, timeout_sec = self._build_outbound_request(item)
            resp = await self._http.post(
                str(item["target_url"]),
                content=body,
                headers=headers,
                timeout=timeout_sec,
            )
            http_status = resp.status_code
            if 200 <= resp.status_code < 300:
                ok = True
            else:
                err_code = f"HTTP_{resp.status_code}"
                err_msg = (resp.text or f"HTTP {resp.status_code}")[:1000]
        except Exception as exc:
            err_code = type(exc).__name__
            err_msg = str(exc)[:1000]

        dur_ms = max(1, int((time.perf_counter() - started) * 1000))
        attempts = int(item["attempts"])
        max_attempts = int(item["max_attempts"])

        async with self._db.transaction() as conn:
            if ok:
                await conn.execute(
                    """
                    UPDATE gw.deliveries
                    SET status = 'DELIVERED',
                        lease_until = NULL,
                        last_http_status = $2,
                        last_error_code = NULL,
                        last_error_message = NULL,
                        last_duration_ms = $3,
                        delivered_at = NOW(),
                        updated_at = NOW()
                    WHERE delivery_id = $1
                    """,
                    item["delivery_id"],
                    http_status,
                    dur_ms,
                )
            elif attempts >= max_attempts:
                await conn.execute(
                    """
                    UPDATE gw.deliveries
                    SET status = 'DEAD_LETTER',
                        lease_until = NULL,
                        last_http_status = $2,
                        last_error_code = $3,
                        last_error_message = $4,
                        last_duration_ms = $5,
                        updated_at = NOW()
                    WHERE delivery_id = $1
                    """,
                    item["delivery_id"],
                    http_status,
                    err_code,
                    err_msg,
                    dur_ms,
                )
            else:
                delay = compute_backoff_seconds(attempts)
                next_at = datetime.now(timezone.utc) + timedelta(seconds=delay)
                await conn.execute(
                    """
                    UPDATE gw.deliveries
                    SET status = 'RETRY_WAIT',
                        lease_until = NULL,
                        next_retry_at = $2,
                        last_http_status = $3,
                        last_error_code = $4,
                        last_error_message = $5,
                        last_duration_ms = $6,
                        updated_at = NOW()
                    WHERE delivery_id = $1
                    """,
                    item["delivery_id"],
                    next_at,
                    http_status,
                    err_code,
                    err_msg,
                    dur_ms,
                )

            if not ok:
                dead = attempts >= max_attempts
                kind = "dlq" if dead else "forward"
                scope = "backfill" if item["is_backfill"] else "live"
                await enqueue_alert_outbox(
                    conn,
                    env=self._settings.gateway_env,
                    delivery_id=int(item["delivery_id"]),
                    dedupe_key=f"{kind}:{scope}:{item['target_name']}:{item['event_type']}:{err_code}",
                    severity="CRITICAL" if dead else "WARN",
                    title=f"有赞网关转发{'进入死信' if dead else '失败'} · {item['target_name']}",
                    payload={
                        "event_id": item["event_id"], "event_type": item["event_type"],
                        "status": item["status"], "target": item["target_name"],
                        "is_backfill": item["is_backfill"], "http_status": http_status,
                        "error_code": err_code, "duration_ms": dur_ms, "attempts": attempts,
                        "received_at": item["received_at"].timestamp(),
                        "next_retry_at": None if dead else next_at.timestamp(),
                    },
                    dedupe_window_seconds=self._settings.alert_dedupe_window_seconds,
                )
            await self._refresh_event_overall_status(conn, int(item["event_id"]))

    async def _refresh_event_overall_status(self, conn: Any, event_id: int) -> None:
        # 两路同时完成时按事件串行汇总，避免双方都读到对方未提交的 DELIVERING。
        await conn.execute("SELECT 1 FROM gw.events WHERE event_id = $1 FOR NO KEY UPDATE", event_id)
        rows = await conn.fetch(
            "SELECT status FROM gw.deliveries WHERE event_id = $1", event_id
        )
        statuses = [str(r["status"]) for r in rows]
        if not statuses:
            overall = "UNROUTED"
            done = True
        elif all(s in ("DELIVERED", "SKIPPED") for s in statuses):
            overall = "DELIVERED"
            done = True
        elif all(s == "DEAD_LETTER" for s in statuses):
            overall = "DEAD_LETTER"
            done = True
        elif any(s == "DEAD_LETTER" for s in statuses):
            overall = "PARTIAL_FAILED"
            done = False
        else:
            overall = "DISPATCHING"
            done = False

        await conn.execute(
            """
            UPDATE gw.events
            SET overall_status = $2,
                completed_at = CASE WHEN $3 THEN COALESCE(completed_at, NOW()) ELSE NULL END
            WHERE event_id = $1
            """,
            event_id,
            overall,
            done,
        )

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        await asyncio.gather(
            self._run_lane(stop_event, "reservation"),
            self._run_lane(stop_event, "other"),
        )

    async def _run_lane(self, stop_event: asyncio.Event, lane: Literal["reservation", "other"]) -> None:
        # 每次投递后重新挑选，历史任务最多占用一次请求，避免整批预租约过期。
        while not stop_event.is_set():
            try:
                processed = await self.process_batch(limit=1, lane=lane)
                if processed == 0:
                    await asyncio.wait_for(
                        stop_event.wait(), timeout=self._settings.dispatch_poll_interval_seconds
                    )
            except asyncio.TimeoutError:
                continue
            except Exception:
                logging.getLogger(__name__).exception("gateway dispatcher failed lane=%s", lane)
                await asyncio.sleep(1.0)
