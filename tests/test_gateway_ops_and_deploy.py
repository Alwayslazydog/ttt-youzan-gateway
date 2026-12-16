"""有赞网关迁移脚本、OSS 冷归档安全红线、preflight 与 ECS 部署配置单测。"""
from __future__ import annotations

import asyncio
import sys
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import archive_to_oss  # noqa: E402
import backfill_delivery  # noqa: E402
import migrate_from_reservation  # noqa: E402
import preflight  # noqa: E402
from gateway.config import Settings  # noqa: E402
from gateway.oss_client import GatewayOSSClient  # noqa: E402


def test_preflight_offline_and_deploy_assets():
    bad = preflight.check_offline(Settings(gateway_branch="ci_test", gateway_env="staging"))
    assert bad.ok is False and any("youzan_client_id" in e for e in bad.errors)

    good = preflight.check_offline(
        Settings(
            gateway_branch="main",
            gateway_env="prod",
            database_url="postgresql+asyncpg://u:p@127.0.0.1:5432/youzan_gateway",
            youzan_client_id="cid",
            youzan_client_secret="csec",
            gateway_internal_token="gtok",
        )
    )
    assert good.ok is True

    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    ecs_compose = (ROOT / "docker-compose.ecs.yml").read_text(encoding="utf-8")
    deploy_test = (ROOT / "scripts/deploy_test.sh").read_text(encoding="utf-8")
    deploy_prod = (ROOT / "scripts/deploy_prod.sh").read_text(encoding="utf-8")
    cutover = (ROOT / "deploy/nginx/ttt-youzan-cutover.conf.example").read_text(encoding="utf-8")

    assert 'max-size: "50m"' in compose and 'max-file: "10"' in compose
    assert "network_mode: host" in ecs_compose
    assert 'GATEWAY_BRANCH="ci_test"' in deploy_test and 'GATEWAY_PORT="${GATEWAY_PORT:-8071}"' in deploy_test
    assert 'GATEWAY_BRANCH="main"' in deploy_prod and 'GATEWAY_PORT="${GATEWAY_PORT:-8070}"' in deploy_prod
    assert "http://127.0.0.1:8070" in cutover


def test_migrate_from_reservation_idempotent_and_readonly():
    class _SrcConn:
        async def fetch(self, sql: str, *args: Any):
            return [
                {
                    "event_id": 10,
                    "event_key": "evt_1234567890abcdef12345678",
                    "provider": "YOUZAN",
                    "kdt_id": 41740917,
                    "event_type": "mei_open_reservation",
                    "msg_id": "msg-hist-1",
                    "status": "GUEST_ARRIVED",
                    "reserve_no": "R202612140001",
                    "version": 1,
                    "send_count": 1,
                    "is_test": False,
                    "verified": True,
                    "trace_id": "tr-1",
                    "source_ip": "1.2.3.4",
                    "raw_body": {"type": "mei_open_reservation", "msg": '{"deptId":99951087,"reserveNo":"R202612140001"}'},
                    "headers": {"Event-Sign": "abc"},
                    "route_result": "DISPATCHED",
                    "processing_status": "WRITTEN",
                    "attempt_count": 1,
                    "last_error": None,
                    "ack_duration_ms": 12,
                    "process_duration_ms": 230,
                    "received_at": datetime(2026, 12, 14, 10, 0, tzinfo=timezone.utc),
                    "processed_at": datetime(2026, 12, 14, 10, 0, 1, tzinfo=timezone.utc),
                }
            ]

    class _DstConn:
        def __init__(self) -> None:
            self.deliveries = 0
            self.audits = 0

        @asynccontextmanager
        async def transaction(self):
            yield

        async def fetchval(self, sql: str, *args: Any):
            return 101

        async def execute(self, sql: str, *args: Any):
            if "INSERT INTO gw.deliveries" in sql:
                self.deliveries += 1
            if "INSERT INTO gw.ops_audit_logs" in sql:
                self.audits += 1

    dst = _DstConn()
    settings = Settings(gateway_branch="ci_test", gateway_env="staging")
    res = asyncio.run(
        migrate_from_reservation.migrate_reservation_events(
            settings, source_dsn="postgresql://unused", src_conn=_SrcConn(), dst_conn=dst
        )
    )
    assert res.source_events_read == 1
    assert res.events_inserted == 1
    assert res.deliveries_inserted == 1
    assert dst.deliveries == 1 and dst.audits == 1


def test_archive_to_oss_never_prunes_when_oss_unconfigured(tmp_path: Path):
    class _Conn:
        def __init__(self) -> None:
            self.deletes = 0

        async def fetch(self, sql: str, *args: Any):
            if "FROM gw.events" in sql and "received_at < $1" in sql:
                return [{"event_id": 1, "event_key": "evt_1", "event_type": "mei_open_goods", "msg_id": "m1"}]
            return []

        async def fetchval(self, sql: str, *args: Any):
            return 1

        async def execute(self, sql: str, *args: Any):
            if "DELETE FROM" in sql:
                self.deletes += 1

    conn = _Conn()
    settings = Settings(gateway_branch="ci_test", gateway_env="staging")
    assert settings.rds_hot_retention_days == 60
    assert settings.audit_hot_retention_days == 180
    oss = GatewayOSSClient.from_settings(settings)
    assert oss.configured is False

    rep = asyncio.run(
        archive_to_oss.run_archive(settings, prune=True, output_dir=tmp_path, conn=conn, oss_client=oss)
    )
    assert rep["pruned_events"] == 0
    assert rep["batch_limit"] == 5000 and rep["max_batches"] == 20 and rep["daily_cap"] == 100000
    assert conn.deletes == 0  # 未配置 OSS 时绝不删 RDS 热数据


def test_archive_to_oss_multi_batch_respects_daily_cap(tmp_path: Path):
    class _Conn:
        def __init__(self) -> None:
            self.rows = [
                {"event_id": i, "event_key": f"evt_{i}", "event_type": "mei_open_goods", "msg_id": f"m{i}"}
                for i in range(1, 13)
            ]
            self.deleted_ids: list[int] = []

        async def fetch(self, sql: str, *args: Any):
            if "FROM gw.events" in sql and "event_id > $2" in sql:
                last_id, lim = int(args[1]), int(args[2])
                return [r for r in self.rows if r["event_id"] > last_id][:lim]
            return []

        async def fetchval(self, sql: str, *args: Any):
            return len(self.rows)

        async def execute(self, sql: str, *args: Any):
            if "DELETE FROM gw.events" in sql:
                ids = set(args[0])
                self.deleted_ids.extend(args[0])
                self.rows = [r for r in self.rows if r["event_id"] not in ids]

    class _FakeOSS:
        configured = True

        def __init__(self) -> None:
            self.keys: list[str] = []

        def build_key(self, *parts: str) -> str:
            return "/".join(parts)

        def put_bytes(self, key: str, data: bytes, *, content_type: str = "application/octet-stream") -> str:
            self.keys.append(key)
            return f"oss://ttt-youzan-gateway-logs/{key}"

    conn = _Conn()
    oss = _FakeOSS()
    settings = Settings(gateway_branch="ci_test", gateway_env="staging")
    # 每批 4 条、最多 2 批 -> 单日上限 8 条（从 12 条中精确归档并清理 8 条，留 4 条次日处理）
    rep = asyncio.run(
        archive_to_oss.run_archive(
            settings, prune=True, output_dir=tmp_path, batch_limit=4, max_batches=2, conn=conn, oss_client=oss
        )
    )
    assert rep["event_batches"] == 2
    assert rep["archived_events"] == 8 and rep["pruned_events"] == 8
    assert rep["daily_cap"] == 8
    assert len(conn.deleted_ids) == 8 and len(conn.rows) == 4
    assert len([k for k in oss.keys if k.startswith("cold_events/")]) == 2


def test_backfill_delivery_dry_run_and_enqueue():
    class _Tx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

    class _Conn:
        def __init__(self) -> None:
            self.inserted = 0
            self.updated = 0
            self.audited = 0

        def transaction(self):
            return _Tx()

        async def fetch(self, sql: str, *args: Any):
            return [{"event_id": 101, "event_key": "evt_trd_1", "event_type": "mei_open_trade", "msg_id": "m_trd_1"}]

        async def execute(self, sql: str, *args: Any):
            if "INSERT INTO gw.deliveries" in sql:
                self.inserted += 1
                return "INSERT 0 1"
            if "UPDATE gw.events" in sql:
                self.updated += 1
                return "UPDATE 1"
            if "INSERT INTO gw.ops_audit_logs" in sql:
                self.audited += 1
                return "INSERT 0 1"
            return "OK"

    conn = _Conn()
    paused = Settings(gateway_branch="ci_test", gateway_env="staging", delivery_route_enabled=False)
    dry = asyncio.run(backfill_delivery.run_backfill_delivery(paused, dry_run=True, conn=conn))
    assert dry["candidate_count"] == 1 and dry["enqueued"] == 0

    enabled = Settings(gateway_branch="ci_test", gateway_env="staging", delivery_route_enabled=True)
    real = asyncio.run(backfill_delivery.run_backfill_delivery(enabled, dry_run=False, conn=conn))
    assert real["enqueued"] == 1 and conn.inserted == 1 and conn.updated == 1 and conn.audited == 1

    class _BatchConn(_Conn):
        async def fetch(self, sql, *args):
            return [{"event_id": n, "event_key": f"evt_{n}", "event_type": "mei_open_trade", "msg_id": str(n)}
                    for n in range(3)]

        async def execute(self, sql, *args):
            if "INSERT INTO gw.deliveries" in sql and args[0] == 1:
                return "INSERT 0 0"  # 其他进程已入队
            return await super().execute(sql, *args)

    batches = _BatchConn()
    report = asyncio.run(backfill_delivery.run_backfill_delivery(enabled, batch_size=2, conn=batches))
    assert report["enqueued"] == batches.updated == 2
    assert batches.audited == 2
