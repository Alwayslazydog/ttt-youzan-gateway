"""交付服务上线后一键补发历史攒存事件（backfill_delivery.py）。

适用场景：
  - 网关先于 ttt-delivery-service 上线（期间 delivery_route_enabled=false），所有 6 类有赞事件已完整沉淀在 gw.events；
  - 待 ttt-delivery-service 上线并将 delivery_route_enabled 改为 true 后，运行本脚本将期间未投递给 delivery-service
    的非测试事件按幂等键 (event_id, 'delivery-service') 批量入队 gw.deliveries，由 gateway-worker 异步补发！

用法：
  GATEWAY_BRANCH=main PYTHONPATH=src python scripts/backfill_delivery.py --since "2026-12-16T00:00:00+08:00" --dry-run
  GATEWAY_BRANCH=main PYTHONPATH=src python scripts/backfill_delivery.py --since "2026-12-16T00:00:00+08:00"
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from gateway.config import Settings, get_settings  # noqa: E402
from gateway.db import normalize_pg_dsn, write_ops_audit  # noqa: E402
from gateway.routing import RouteRegistry  # noqa: E402


async def run_backfill_delivery(
    settings: Settings,
    *,
    since: datetime | None = None,
    limit: int = 50000,
    dry_run: bool = False,
    batch_size: int = 100,
    conn: Any | None = None,
) -> dict[str, Any]:
    if not 1 <= batch_size <= 500:
        raise ValueError("batch_size 必须在 1 到 500 之间")
    settings.validate_for_startup()
    routes = RouteRegistry.from_yaml(settings)
    rule = routes.get("delivery-service")
    if rule is None or not rule.target_url:
        raise ValueError("未在 config/routes.yaml 中找到有效的 delivery-service 路由配置")
    if not rule.enabled and not dry_run:
        raise ValueError("delivery_route_enabled 当前为 false，请先开启后再执行正式补发（或加 --dry-run 预览）")

    owns_conn = conn is None
    if owns_conn:
        import asyncpg

        conn = await asyncpg.connect(normalize_pg_dsn(settings.database_url), ssl=settings.database_ssl or None)

    try:
        conds = [
            "e.is_test = FALSE",
            "e.event_type = ANY($1::text[])",
            "NOT EXISTS (SELECT 1 FROM gw.deliveries d WHERE d.event_id = e.event_id AND d.target_name = 'delivery-service')",
        ]
        params: list[Any] = [list(rule.event_types)]
        if since is not None:
            params.append(since)
            conds.append(f"e.received_at >= ${len(params)}")
        params.append(limit)

        rows = await conn.fetch(
            f"""
            SELECT e.event_id, e.event_key, e.event_type, e.msg_id
            FROM gw.events e
            WHERE {' AND '.join(conds)}
            ORDER BY e.event_id ASC
            LIMIT ${len(params)}
            """,
            *params,
        )
        enqueued = 0
        for offset in range(0, len(rows) if not dry_run else 0, batch_size):
            batch = rows[offset:offset + batch_size]
            before = enqueued
            async with conn.transaction():
                for r in batch:
                    res = await conn.execute(
                        """
                        INSERT INTO gw.deliveries (
                            event_id, event_key, event_type, msg_id,
                            target_name, delivery_mode, target_url,
                            status, max_attempts, next_retry_at, is_backfill
                        ) VALUES ($1,$2,$3,$4,'delivery-service',$5,$6,'PENDING',$7,NOW(),TRUE)
                        ON CONFLICT (event_id, target_name) DO NOTHING
                        """,
                        r["event_id"],
                        r["event_key"],
                        r["event_type"],
                        r["msg_id"],
                        rule.mode,
                        rule.target_url,
                        settings.dispatch_max_attempts,
                    )
                    if not res.endswith("1"):
                        continue
                    enqueued += 1
                    await conn.execute(
                        """
                        UPDATE gw.events
                        SET route_result = 'ROUTED',
                            overall_status = CASE WHEN overall_status = 'UNROUTED' THEN 'RECEIVED' ELSE overall_status END,
                            matched_targets = CASE
                                WHEN NOT ('delivery-service' = ANY(matched_targets)) THEN array_append(matched_targets, 'delivery-service')
                                ELSE matched_targets
                            END
                        WHERE event_id = $1
                        """,
                        r["event_id"],
                    )
                await write_ops_audit(
                    conn,
                    action="BACKFILL_DELIVERY_EVENTS",
                    operator_id="backfill_delivery",
                    result="OK",
                    detail={"candidate_count": len(batch), "enqueued": enqueued - before, "since": since.isoformat() if since else None},
                )
            if offset + batch_size < len(rows):
                await asyncio.sleep(0.2)
        return {
            "candidate_count": len(rows),
            "enqueued": enqueued,
            "dry_run": dry_run,
            "delivery_route_enabled": rule.enabled,
            "target_url": rule.target_url,
        }
    finally:
        if owns_conn and conn is not None:
            await conn.close()


def _parse_since(val: str) -> datetime | None:
    if not val.strip():
        return None
    s = val.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    return dt if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)


def main() -> None:
    parser = argparse.ArgumentParser(description="将网关已沉淀的有赞事件幂等补发至交付服务")
    parser.add_argument("--since", default="", help="起始时间 ISO-8601（例如 2026-12-16T00:00:00+08:00）")
    parser.add_argument("--limit", type=int, default=50000)
    parser.add_argument("--batch-size", type=int, default=100, help="每事务补发条数 (1-500)")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    rep = asyncio.run(
        run_backfill_delivery(
            get_settings(),
            since=_parse_since(args.since),
            limit=args.limit,
            batch_size=args.batch_size,
            dry_run=args.dry_run,
        )
    )
    print(json.dumps(rep, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
