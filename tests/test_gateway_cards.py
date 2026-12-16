import asyncio
import json
import os
from datetime import datetime, timezone
from unittest.mock import patch

from pathlib import Path
import subprocess
import uuid
import httpx
import pytest

from gateway.alert_cards import accepted, backlog_card, clock, outbox_card, signed
from gateway.alerter import AlertOutboxWorker
from gateway.config import Settings
from gateway.db import DatabasePool
from gateway.dispatcher import DeliveryDispatcher
from gateway.routing import RouteRegistry
from scripts.monitor_services import health_card, notifications, post
from scripts.queue_snapshot import snapshot


def test_signed_card_business_labels_and_time():
    now = datetime(2026, 12, 16, 10, 5, 1, tzinfo=timezone.utc)
    ts = int(now.timestamp())
    assert clock(ts) == "2026-12-16 18:05:01"
    health = health_card(8070, "连接被拒绝", ts)
    assert health["msg_type"] == "interactive"
    assert "生产】有赞网关探活失败" in health["card"]["header"]["title"]["content"]
    assert "18:05:01" in str(health)
    assert "sign" in signed(health, "key")
    row = dict(first_seen_at=now, last_seen_at=now, occurrence_count=2, env="staging", id=1)
    rejected = outbox_card(row, {"trace_id": "secret", "client_ip": "secret"})
    assert "测试】有赞回调验签失败" in str(rejected)
    assert "secret" not in str(rejected)


def test_monitor_cooldown_and_observability():
    state = {"queue-reservation-service": {"sent": 100, "first": 100, "title": "积压"}}
    active = {"queue-reservation-service": {}}
    assert not list(notifications(active, state, 150))
    assert list(notifications(active, state, 700))
    assert list(notifications({"snapshot": {}}, state, 200)) == [("snapshot", {})]
    recovery = list(notifications({}, state, 200))[0][1]
    assert recovery["card"]["header"]["template"] == "green"


def test_reject_api_errors_even_on_http_success(monkeypatch):
    assert accepted({"code": 0}) and accepted({"StatusCode": 0})
    assert not any(accepted(x) for x in [{}, {"code": 19024}, {"StatusCode": 1}, {"code": 0, "StatusCode": 4}])
    monkeypatch.setenv("FEISHU_MONITOR_WEBHOOK", "https://example.invalid/")
    monkeypatch.setenv("FEISHU_MONITOR_SECRET", "key")
    with patch("scripts.monitor_services.urllib.request.urlopen") as mock:
        response = mock.return_value.__enter__.return_value
        response.status = 200
        response.read.return_value = b'{"code":19024}'
        assert not post(health_card(8070, "HTTP 503", 1))
        assert json.loads(mock.call_args.args[0].data)["sign"]


@pytest.mark.skipif(not os.getenv("GW_TEST_DSN"), reason="requires local PostgreSQL")
def test_backlog_first_failure_dead_letter_and_retries_pg():
    original = os.environ["GW_TEST_DSN"]
    assert original.startswith("postgresql:///gw_priority_test")
    name = "gw_cards_test_" + uuid.uuid4().hex
    dsn = "postgresql:///" + name

    async def run():
        pool = DatabasePool(dsn)
        await pool.connect()
        sent = []

        def receive(req):
            if req.url.path == "/bot":
                sent.append(json.loads(req.content))
                return httpx.Response(200, json={"code": 19024 if len(sent) == 1 else 0})
            return httpx.Response(503, text="sensitive body")

        cfg = Settings(gateway_branch="main", gateway_env="prod", feishu_alert_webhook_prod="https://example.invalid/bot",
                       feishu_alert_secret_prod="key")
        async with pool.connection() as conn, httpx.AsyncClient(transport=httpx.MockTransport(receive)) as http:
            for sql in sorted((Path(__file__).resolve().parents[1] / "migrations").glob("*.sql")):
                await conn.execute(sql.read_text())
            disp = DeliveryDispatcher(db=pool, settings=cfg, routes=RouteRegistry.from_yaml(cfg), http=http)
            worker = AlertOutboxWorker(db=pool, settings=cfg, http=http)
            await conn.execute("""
                INSERT INTO gw.events(event_key,event_type,msg_id,trace_id,raw_body_text,status)
                VALUES ('evt_10','mei_open_reservation','m10','t','{}','GUEST_ARRIVED');
                INSERT INTO gw.deliveries(event_id,event_key,event_type,msg_id,target_name,delivery_mode,target_url,created_at,max_attempts)
                SELECT event_id,event_key,event_type,msg_id,'reservation-service','raw_passthrough',
                  'https://example.invalid/bad',NOW()-interval '90 seconds',2 FROM gw.events WHERE event_key='evt_10';
                INSERT INTO gw.deliveries(event_id,event_key,event_type,msg_id,target_name,delivery_mode,target_url,created_at,is_backfill)
                SELECT event_id,event_key,event_type,msg_id,'delivery-service','normalized_envelope',
                  'https://example.invalid/history', NOW()-interval '1 hour', TRUE FROM gw.events WHERE event_key='evt_10'
            """)
            report = await snapshot(conn, 60)
            assert len(report["queues"]) == 1
            sample = report["queues"][0]
            assert sample["arrived"] == sample["waiting"] == sample["total"] == 1
            assert sample["history"] == 1
            assert "实时投递积压" in str(backlog_card(sample, 60, 1))
            assert await disp.process_batch(limit=1, lane="reservation") == 1
            assert await worker.flush_once() == 1
            assert await conn.fetchval("SELECT status FROM gw.alert_outbox ORDER BY id DESC LIMIT 1") == "retry"
            await conn.execute("UPDATE gw.alert_outbox SET next_retry_at=NOW() WHERE status='retry'")
            assert await worker.flush_once() == 1
            assert "HTTP 503" in str(sent[-1]) and "计划重试" in str(sent[-1])
            assert "sensitive body" not in str(sent)
            await conn.execute("UPDATE gw.deliveries SET next_retry_at=NOW() WHERE status='RETRY_WAIT'")
            assert await disp.process_batch(limit=1, lane="reservation") == 1
            assert await worker.flush_once() == 1
            assert "死信" in str(sent[-1]) and sent[-1]["card"]["header"]["template"] == "red"
            assert not (await snapshot(conn, 60))["queues"]
        await pool.close()

    subprocess.run(["createdb", name], check=True)
    try:
        asyncio.run(run())
    finally:
        subprocess.run(["dropdb", name], check=True)
