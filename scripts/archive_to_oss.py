"""有赞网关 60 天冷事件 / 180 天冷审计河源 OSS 归档 + 24h 日报脚本（对标预约服务 archive_to_oss.py）。

安全红线：
  - 仅归档终态事件（DELIVERED / UNROUTED），未处理的 DEAD_LETTER 永不自动删除！
  - 仅在河源 OSS 上传确认成功且显式传入 --prune 时，才分批 DELETE 清理 RDS 冷数据！
  - 可选将每日 24h 吞吐与异常简报推送到飞书运维群机器人。

建议 crontab（每日 03:30 执行）：
  GATEWAY_BRANCH=main PYTHONPATH=src .venv/bin/python scripts/archive_to_oss.py --prune --notify-feishu
"""
from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from gateway.alerter import send_feishu_text_alert  # noqa: E402
from gateway.config import Settings, get_settings  # noqa: E402
from gateway.db import normalize_pg_dsn, write_ops_audit  # noqa: E402
from gateway.oss_client import GatewayOSSClient  # noqa: E402


async def run_archive(
    settings: Settings,
    *,
    prune: bool = False,
    notify_feishu: bool = False,
    output_dir: Path = Path("/tmp/ttt-youzan-gateway-reports"),
    batch_limit: int = 5000,
    conn: Any | None = None,
    oss_client: GatewayOSSClient | None = None,
) -> dict[str, Any]:
    settings.validate_for_startup()
    oss = oss_client or GatewayOSSClient.from_settings(settings)
    now = datetime.now(timezone.utc)
    day_str = now.strftime("%Y-%m-%d")
    month_str = now.strftime("%Y-%m")
    since_24h = now - timedelta(hours=24)
    ev_cutoff = now - timedelta(days=settings.rds_hot_retention_days)
    audit_cutoff = now - timedelta(days=settings.audit_hot_retention_days)

    owns_conn = conn is None
    if owns_conn:
        import asyncpg

        conn = await asyncpg.connect(normalize_pg_dsn(settings.database_url), ssl=settings.database_ssl or None)

    def _safe_upload(key: str, data: bytes, content_type: str) -> bool:
        if not oss.configured:
            return False
        oss.put_bytes(key, data, content_type=content_type)
        return True

    try:
        ev_24h = await conn.fetch(
            "SELECT event_type, overall_status, COUNT(*)::int AS n FROM gw.events WHERE received_at >= $1 GROUP BY 1, 2",
            since_24h,
        )
        open_dlq = int(await conn.fetchval("SELECT COUNT(*) FROM gw.deliveries WHERE status = 'DEAD_LETTER'") or 0)
        pending_backlog = int(
            await conn.fetchval("SELECT COUNT(*) FROM gw.deliveries WHERE status IN ('PENDING', 'RETRY_WAIT')") or 0
        )
        events_total = int(await conn.fetchval("SELECT COUNT(*) FROM gw.events") or 0)

        # 1. 归档超过 rds_hot_retention_days（默认 60 天）且处于终态的冷事件（绝不删 DEAD_LETTER！）
        cold_events = await conn.fetch(
            """
            SELECT event_id, event_key, event_type, msg_id, biz_id, reserve_no, status,
                   source, route_result, overall_status, raw_body, decoded_msg, headers,
                   received_at, completed_at
            FROM gw.events
            WHERE overall_status IN ('DELIVERED', 'UNROUTED')
              AND received_at < $1
            ORDER BY event_id ASC
            LIMIT $2
            """,
            ev_cutoff,
            batch_limit,
        )
        archived_events = 0
        pruned_events = 0
        if cold_events:
            lines = [json.dumps(dict(r), ensure_ascii=False, default=str) for r in cold_events]
            gz = gzip.compress(("\n".join(lines) + "\n").encode("utf-8"))
            key = oss.build_key("cold_events", month_str, f"{day_str}_{cold_events[0]['event_id']}_{cold_events[-1]['event_id']}.jsonl.gz")
            if _safe_upload(key, gz, "application/gzip"):
                archived_events = len(cold_events)
                if prune:
                    ids = [int(r["event_id"]) for r in cold_events]
                    await conn.execute("DELETE FROM gw.events WHERE event_id = ANY($1::bigint[])", ids)
                    pruned_events = len(ids)

        # 2. 归档超过 audit_hot_retention_days（默认 180 天）的冷操作审计日志
        cold_audits = await conn.fetch(
            """
            SELECT audit_id, action, operator_id, operator_ip, target_event_id, target_name, result, detail, trace_id, created_at
            FROM gw.ops_audit_logs
            WHERE created_at < $1
            ORDER BY audit_id ASC
            LIMIT $2
            """,
            audit_cutoff,
            batch_limit,
        )
        archived_audits = 0
        pruned_audits = 0
        if cold_audits:
            lines = [json.dumps(dict(r), ensure_ascii=False, default=str) for r in cold_audits]
            gz = gzip.compress(("\n".join(lines) + "\n").encode("utf-8"))
            key = oss.build_key("cold_audits", month_str, f"{day_str}_{cold_audits[0]['audit_id']}_{cold_audits[-1]['audit_id']}.jsonl.gz")
            if _safe_upload(key, gz, "application/gzip"):
                archived_audits = len(cold_audits)
                if prune:
                    aids = [int(r["audit_id"]) for r in cold_audits]
                    await conn.execute("DELETE FROM gw.ops_audit_logs WHERE audit_id = ANY($1::bigint[])", aids)
                    pruned_audits = len(aids)

        report = {
            "generated_at": now.isoformat(),
            "env": settings.gateway_env,
            "branch": settings.gateway_branch,
            "events_total_hot": events_total,
            "events_24h": [dict(r) for r in ev_24h],
            "open_dead_letters": open_dlq,
            "pending_backlog": pending_backlog,
            "archived_events": archived_events,
            "pruned_events": pruned_events,
            "archived_audits": archived_audits,
            "pruned_audits": pruned_audits,
            "oss_configured": oss.configured,
        }

        output_dir.mkdir(parents=True, exist_ok=True)
        rep_bytes = json.dumps(report, ensure_ascii=False, indent=2).encode("utf-8")
        (output_dir / f"gateway_daily_{day_str}.json").write_bytes(rep_bytes)
        _safe_upload(oss.build_key("reports", f"{day_str}.json"), rep_bytes, "application/json")

        await write_ops_audit(
            conn,
            action="ARCHIVE_TO_OSS",
            operator_id="archive_to_oss",
            result="OK",
            detail=report,
        )

        if notify_feishu and settings.alert_webhook_url:
            await send_feishu_text_alert(
                webhook_url=settings.alert_webhook_url,
                secret=settings.alert_webhook_secret,
                title=f"[有赞网关日报 {day_str}] ({settings.gateway_env})",
                lines=[
                    f"热库总事件: {events_total} | 未处理死信: {open_dlq} | 积压: {pending_backlog}",
                    f"本次归档冷事件: {archived_events} (清理 {pruned_events}) | 归档审计: {archived_audits} (清理 {pruned_audits})",
                ],
            )
        return report
    finally:
        if owns_conn:
            await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="有赞网关河源 OSS 冷数据归档与日报脚本")
    parser.add_argument("--prune", action="store_true", help="仅在 OSS 上传成功后清理 RDS 超期冷数据")
    parser.add_argument("--notify-feishu", action="store_true", help="将 24h 健康日报推送至飞书群机器人")
    args = parser.parse_args()
    rep = asyncio.run(run_archive(get_settings(), prune=args.prune, notify_feishu=args.notify_feishu))
    print(json.dumps(rep, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
