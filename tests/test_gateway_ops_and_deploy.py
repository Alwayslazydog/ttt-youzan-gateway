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
    assert conn.deletes == 0  # 未配置 OSS 时绝不删 RDS 热数据
