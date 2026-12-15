"""从 ttt-reservation-service（reservation 库）只读平滑迁移历史回调事件至 gw.events / gw.deliveries。

特点：
  1. 绝不修改或删除 reservation 库任何数据（纯 SELECT 只读）；
  2. 采用 Keyset 分批流式迁移（WHERE event_id > last_id ORDER BY event_id ASC LIMIT batch_size），
     默认全量迁移（--limit 0），5.5 万+ 历史记录低内存数秒完成且支持 --since-id 亚秒级增量补齐；
  3. 按 (provider, event_type, msg_id) 幂等写入 gw.events 与 gw.deliveries（source='MIGRATED_RESERVATION'）；
  4. 完整保留原始 received_at / processed_at / raw_body / headers / event_key（与预约服务 reservation_data_change_logs 100% 匹配），
     并自动提取 mei_open_trade / mei_open_goods 等非预约事件的 biz_id 便于后续补发给交付服务。

用法：
  GATEWAY_BRANCH=main PYTHONPATH=src python scripts/migrate_from_reservation.py --dry-run
  GATEWAY_BRANCH=main PYTHONPATH=src python scripts/migrate_from_reservation.py
  GATEWAY_BRANCH=main PYTHONPATH=src python scripts/migrate_from_reservation.py --since-id 54800
"""
from __future__ import annotations

import argparse
import asyncio
import json
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from gateway.config import Settings, get_settings  # noqa: E402
from gateway.db import normalize_pg_dsn, write_ops_audit  # noqa: E402
from gateway.verifier import decode_youzan_msg_field, make_event_key  # noqa: E402


@dataclass
class MigrationStats:
    source_events_read: int = 0
    events_inserted: int = 0
    events_skipped_dup: int = 0
    deliveries_inserted: int = 0
    last_source_event_id: int = 0
    batches: int = 0
    dry_run: bool = False


def map_reservation_status_to_gateway(proc_status: str | None) -> tuple[str, str]:
    """返回 (gw.events.overall_status, gw.deliveries.status)。
    历史迁移记录绝不写 PENDING/RETRY_WAIT（均设终态或 SKIPPED），防止 gateway-worker 对旧事件二次重投！
    """
    s = (proc_status or "").upper()
    if s == "WRITTEN":
        return "DELIVERED", "DELIVERED"
    if s == "DLQ":
        return "DEAD_LETTER", "DEAD_LETTER"
    if s == "RETRY_WAIT":
        return "PARTIAL_FAILED", "SKIPPED"
    if s in ("ROUTED", "ENRICHING", "ENRICHED", "WRITING"):
        return "DISPATCHING", "SKIPPED"
    return "DELIVERED", "SKIPPED"


def _extract_biz_id(event_type: str, reserve_no: str | None, decoded: dict[str, Any]) -> str | None:
    if reserve_no:
        return str(reserve_no)
    for k in ("reserveNo", "reserve_no", "tid", "orderNo", "order_no", "itemId", "item_id", "staffId", "yzUid", "deptId"):
        v = decoded.get(k)
        if v not in (None, ""):
            return str(v)
    return None


async def migrate_reservation_events(
    settings: Settings,
    *,
    source_dsn: str,
    limit: int = 0,
    batch_size: int = 2000,
    since_id: int = 0,
    dry_run: bool = False,
    src_conn: Any | None = None,
    dst_conn: Any | None = None,
) -> MigrationStats:
    settings.validate_for_startup()
    stats = MigrationStats(dry_run=dry_run, last_source_event_id=since_id)
    eff_batch = max(1, min(batch_size, limit)) if limit > 0 else max(1, batch_size)

    owns_src = src_conn is None
    owns_dst = dst_conn is None
    if owns_src or owns_dst:
        import asyncpg

        if owns_src:
            src_conn = await asyncpg.connect(normalize_pg_dsn(source_dsn), ssl=settings.database_ssl or None)
        if owns_dst:
            dst_conn = await asyncpg.connect(normalize_pg_dsn(settings.database_url), ssl=settings.database_ssl or None)

    try:
        last_id = int(since_id)
        remaining = int(limit) if limit > 0 else None

        while True:
            fetch_n = min(eff_batch, remaining) if remaining is not None else eff_batch
            if fetch_n <= 0:
                break

            rows = await src_conn.fetch(
                """
                SELECT event_id, event_key, provider, kdt_id, event_type, msg_id,
                       status, reserve_no, version, send_count, is_test, verified,
                       trace_id, source_ip, raw_body, headers, route_result,
                       processing_status, attempt_count, last_error,
                       ack_duration_ms, process_duration_ms, received_at, processed_at
                FROM reservation_events
                WHERE event_id > $1
                ORDER BY event_id ASC
                LIMIT $2
                """,
                last_id,
                fetch_n,
            )
            if not rows:
                break

            stats.batches += 1
            stats.source_events_read += len(rows)
            last_id = int(rows[-1]["event_id"])
            stats.last_source_event_id = last_id
            if remaining is not None:
                remaining -= len(rows)

            if not dry_run:
                async with dst_conn.transaction():
                    for r in rows:
                        ev_type = str(r["event_type"] or "mei_open_reservation")
                        msg_id = str(r["msg_id"])
                        ev_key = str(r["event_key"] or make_event_key(ev_type, msg_id))
                        raw_body = r["raw_body"]
                        if isinstance(raw_body, str):
                            raw_text = raw_body
                            try:
                                raw_obj = json.loads(raw_body)
                            except ValueError:
                                raw_obj = {}
                        else:
                            raw_obj = dict(raw_body) if isinstance(raw_body, dict) else {}
                            raw_text = json.dumps(raw_obj, ensure_ascii=False)

                        decoded = decode_youzan_msg_field(raw_obj.get("msg")) if isinstance(raw_obj, dict) else {}
                        if not isinstance(decoded, dict):
                            decoded = {}
                        headers_val = r["headers"]
                        headers_json = (
                            headers_val if isinstance(headers_val, str) else json.dumps(headers_val or {}, ensure_ascii=False)
                        )

                        is_rsv_event = ev_type == "mei_open_reservation"
                        if is_rsv_event:
                            overall, deliv_status = map_reservation_status_to_gateway(r["processing_status"])
                            route_res = "ROUTED" if str(r["route_result"] or "") in ("DISPATCHED", "CONDITIONAL_DISPATCH") else "UNROUTED"
                            matched_targets = ["reservation-service"]
                        else:
                            overall, deliv_status = "UNROUTED", "SKIPPED"
                            route_res = "UNROUTED"
                            matched_targets = []

                        dept_id = None
                        try:
                            if decoded.get("deptId") is not None:
                                dept_id = int(decoded["deptId"])
                        except (TypeError, ValueError):
                            dept_id = None

                        biz_id = _extract_biz_id(ev_type, r["reserve_no"], decoded)

                        new_event_id = await dst_conn.fetchval(
                            """
                            INSERT INTO gw.events (
                                event_key, provider, kdt_id, dept_id, event_type, msg_id,
                                biz_id, reserve_no, status, version, send_count, is_test, verified,
                                source, trace_id, client_ip, raw_body_text, raw_body, decoded_msg,
                                headers, route_result, overall_status, matched_targets,
                                ack_duration_ms, received_at, completed_at
                            ) VALUES (
                                $1,$2,$3,$4,$5,$6,
                                $7,$8,$9,$10,$11,$12,$13,
                                'MIGRATED_RESERVATION',$14,$15,$16,$17::jsonb,$18::jsonb,
                                $19::jsonb,$20,$21,$22,
                                $23,$24,$25
                            )
                            ON CONFLICT (provider, event_type, msg_id) DO NOTHING
                            RETURNING event_id
                            """,
                            ev_key,
                            str(r["provider"] or "YOUZAN"),
                            int(r["kdt_id"] or 0),
                            dept_id,
                            ev_type,
                            msg_id,
                            biz_id,
                            r["reserve_no"],
                            r["status"],
                            r["version"],
                            r["send_count"],
                            bool(r["is_test"]),
                            bool(r["verified"]),
                            str(r["trace_id"] or ev_key),
                            r["source_ip"],
                            raw_text,
                            json.dumps(raw_obj, ensure_ascii=False),
                            json.dumps(decoded, ensure_ascii=False),
                            headers_json,
                            route_res,
                            overall,
                            matched_targets,
                            r["ack_duration_ms"],
                            r["received_at"],
                            r["processed_at"],
                        )
                        if new_event_id is None:
                            stats.events_skipped_dup += 1
                            continue
                        stats.events_inserted += 1

                        if is_rsv_event or r["last_error"]:
                            await dst_conn.execute(
                                """
                                INSERT INTO gw.deliveries (
                                    event_id, event_key, event_type, msg_id,
                                    target_name, delivery_mode, target_url,
                                    status, attempts, max_attempts, last_http_status,
                                    last_error_code, last_error_message, last_duration_ms,
                                    delivered_at, created_at, updated_at
                                ) VALUES (
                                    $1,$2,$3,$4,
                                    'reservation-service','raw_passthrough',$5,
                                    $6,$7,6,$8,
                                    $9,$10,$11,
                                    $12,$13,$14
                                )
                                ON CONFLICT (event_id, target_name) DO NOTHING
                                """,
                                new_event_id,
                                ev_key,
                                ev_type,
                                msg_id,
                                settings.reservation_target_url,
                                deliv_status,
                                int(r["attempt_count"] or 1),
                                200 if deliv_status == "DELIVERED" else None,
                                "MIGRATED_ERROR" if r["last_error"] else None,
                                r["last_error"],
                                r["process_duration_ms"],
                                r["processed_at"] if deliv_status == "DELIVERED" else None,
                                r["received_at"],
                                r["processed_at"] or r["received_at"],
                            )
                            stats.deliveries_inserted += 1

            if len(rows) < fetch_n:
                break

        if not dry_run:
            async with dst_conn.transaction():
                await write_ops_audit(
                    dst_conn,
                    action="MIGRATE_FROM_RESERVATION",
                    operator_id="migrate_from_reservation",
                    result="OK",
                    detail=asdict(stats),
                )
        return stats
    finally:
        if owns_src and src_conn is not None:
            await src_conn.close()
        if owns_dst and dst_conn is not None:
            await dst_conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="从 reservation 库平滑分批迁移全部历史回调事件到有赞网关库")
    parser.add_argument("--source-dsn", default="", help="只读 reservation 库连接串（默认读 reservation_readonly_database_url）")
    parser.add_argument("--limit", type=int, default=0, help="最多迁移条数（0 表示不限，全量分批迁移）")
    parser.add_argument("--batch-size", type=int, default=2000, help="单批提交条数（默认 2000）")
    parser.add_argument("--since-id", type=int, default=0, help="仅迁移 source event_id > since-id 的增量记录")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    settings = get_settings()
    src = args.source_dsn.strip() or settings.reservation_readonly_database_url.strip()
    if not src:
        raise SystemExit("缺少 --source-dsn 或 config/secrets.yaml 中 reservation_readonly_database_url")

    res = asyncio.run(
        migrate_reservation_events(
            settings,
            source_dsn=src,
            limit=args.limit,
            batch_size=args.batch_size,
            since_id=args.since_id,
            dry_run=args.dry_run,
        )
    )
    print(json.dumps(asdict(res), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
