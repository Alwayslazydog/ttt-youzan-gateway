"""PostgreSQL asyncpg 连接池、网关操作审计与去重飞书告警 Outbox 助手。"""
from __future__ import annotations

import json
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator

import asyncpg


def normalize_pg_dsn(database_url: str) -> str:
    return database_url.replace("postgresql+asyncpg://", "postgresql://", 1)


class DatabasePool:
    def __init__(
        self,
        database_url: str,
        *,
        min_size: int = 2,
        max_size: int = 8,
        ssl: bool = False,
    ) -> None:
        self._dsn = normalize_pg_dsn(database_url)
        self._min_size = min_size
        self._max_size = max_size
        self._ssl = ssl
        self._pool: asyncpg.Pool | None = None

    @property
    def is_connected(self) -> bool:
        return self._pool is not None

    async def connect(self) -> None:
        if self._pool is None:
            self._pool = await asyncpg.create_pool(
                dsn=self._dsn,
                min_size=self._min_size,
                max_size=self._max_size,
                ssl=self._ssl or None,
                command_timeout=15.0,
            )

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    def require_pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise RuntimeError("网关数据库连接池尚未初始化")
        return self._pool

    async def ping(self) -> bool:
        if self._pool is None:
            return False
        try:
            return (await self._pool.fetchval("SELECT 1")) == 1
        except Exception:
            return False

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[asyncpg.Connection]:
        pool = self.require_pool()
        async with pool.acquire() as conn:
            yield conn

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[asyncpg.Connection]:
        pool = self.require_pool()
        async with pool.acquire() as conn:
            async with conn.transaction():
                yield conn


async def write_ops_audit(
    conn: Any,
    *,
    action: str,
    operator_id: str | None = None,
    operator_ip: str | None = None,
    target_event_id: int | None = None,
    target_name: str | None = None,
    result: str = "OK",
    detail: dict[str, Any] | None = None,
    trace_id: str | None = None,
) -> None:
    await conn.execute(
        """
        INSERT INTO gw.ops_audit_logs (
            action, operator_id, operator_ip, target_event_id, target_name, result, detail, trace_id
        ) VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8)
        """,
        action,
        operator_id,
        operator_ip,
        target_event_id,
        target_name,
        result,
        json.dumps(detail or {}, ensure_ascii=False, default=str),
        trace_id,
    )


async def enqueue_alert_outbox(
    conn: Any,
    *,
    env: str,
    dedupe_key: str,
    severity: str,
    title: str,
    payload: dict[str, Any],
    delivery_id: int | None = None,
    dedupe_window_seconds: int = 600,
) -> int:
    """10 分钟窗口内按 dedupe_key 聚合去重防飞书群告警风暴。"""
    existing = await conn.fetchrow(
        """
        SELECT id FROM gw.alert_outbox
        WHERE dedupe_key = $1
          AND env = $3 AND status <> 'dead'
          AND first_seen_at >= NOW() - make_interval(secs => $2)
        ORDER BY id DESC
        LIMIT 1
        """,
        dedupe_key,
        int(dedupe_window_seconds),
        env,
    )
    if existing:
        await conn.execute(
            """
            UPDATE gw.alert_outbox
            SET occurrence_count = occurrence_count + 1,
                last_seen_at = NOW(),
                payload = $2::jsonb,
                delivery_id = $3,
                updated_at = NOW()
            WHERE id = $1
            """,
            existing["id"],
            json.dumps(payload, ensure_ascii=False, default=str),
            delivery_id,
        )
        return int(existing["id"])

    aid = await conn.fetchval(
        """
        INSERT INTO gw.alert_outbox (
            env, delivery_id, dedupe_key, severity, title, payload, status, next_retry_at
        ) VALUES ($1,$2,$3,$4,$5,$6::jsonb,'pending',NOW())
        RETURNING id
        """,
        env,
        delivery_id,
        dedupe_key,
        severity,
        title[:300],
        json.dumps(payload, ensure_ascii=False, default=str),
    )
    return int(aid)
