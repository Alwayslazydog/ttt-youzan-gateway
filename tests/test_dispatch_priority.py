"""Use a disposable local database, e.g. GW_TEST_DSN=postgresql:///gw_priority_test."""
import asyncio
import os
from pathlib import Path

import asyncpg
import httpx
import pytest

from gateway.config import Settings
from gateway.db import DatabasePool
from gateway.dispatcher import DeliveryDispatcher
from gateway.routing import RouteRegistry

ROOT = Path(__file__).resolve().parents[1]


def test_reservation_progresses_while_delivery_is_busy(monkeypatch):
    async def run():
        stop = asyncio.Event()
        busy = asyncio.Event()
        reservation_done = asyncio.Event()
        dispatcher = DeliveryDispatcher(db=None, settings=Settings(), routes=None, http=object())

        async def process_batch(*, lane, limit):
            assert limit == 1
            if lane == "other":
                busy.set()
                await reservation_done.wait()
            else:
                await busy.wait()
                reservation_done.set()
                stop.set()
            return 1

        monkeypatch.setattr(dispatcher, "process_batch", process_batch)
        await asyncio.wait_for(dispatcher.run_forever(stop), timeout=2)
        assert reservation_done.is_set()

    asyncio.run(run())


@pytest.mark.skipif(not os.getenv("GW_TEST_DSN"), reason="requires empty local PostgreSQL database")
def test_backfill_live_priority_pg():
    async def run():
        dsn = os.environ["GW_TEST_DSN"]
        assert dsn.startswith("postgresql:///gw_priority_test")
        conn = await asyncpg.connect(dsn)
        assert not await conn.fetchval("SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname='gw')")
        pool = DatabasePool(dsn)
        sent = []

        def capture(req):
            sent.append(req.url.path)
            return httpx.Response(200)

        async def enqueue(event_id, target, path):
            await conn.execute("""
                INSERT INTO gw.deliveries(event_id,event_key,event_type,msg_id,target_name,delivery_mode,target_url)
                SELECT event_id,event_key,event_type,msg_id,$2,'normalized_envelope',$3
                FROM gw.events WHERE event_id=$1
            """, event_id, target, "https://example.invalid/" + path)

        try:
            await conn.execute((ROOT / "migrations/001_gateway_init.sql").read_text())
            await conn.execute("""
                INSERT INTO gw.events(event_key,event_type,msg_id,trace_id,raw_body_text)
                SELECT 'evt_'||id,'mei_open_reservation','m'||id,'t','{}' FROM generate_series(1,4) id
            """)
            async with conn.transaction():
                await enqueue(1, "delivery-service", "old")
                await conn.execute("INSERT INTO gw.ops_audit_logs(action) VALUES ('BACKFILL_DELIVERY_EVENTS')")
            await enqueue(2, "reservation-service", "reservation")
            await enqueue(2, "delivery-service", "live")
            await enqueue(3, "delivery-service", "expired")
            await conn.execute("""UPDATE gw.deliveries SET status='DELIVERING',
                lease_until=NOW()-interval '1 second' WHERE event_id=3""")
            for _ in range(2):
                await conn.execute((ROOT / "migrations/002_backfill_priority.sql").read_text())
            assert await conn.fetchval("SELECT count(*) FROM gw.deliveries WHERE is_backfill") == 1
            cfg = Settings(delivery_route_enabled=True, gateway_branch="ci_test", gateway_env="staging")
            await pool.connect()
            async with httpx.AsyncClient(transport=httpx.MockTransport(capture)) as http:
                disp = DeliveryDispatcher(db=pool, settings=cfg, routes=RouteRegistry.from_yaml(cfg), http=http)
                for lane in ("other", "reservation", "other", "other"):
                    assert await disp.process_batch(lane=lane, limit=1) == 1
                assert sent == ["/expired", "/reservation", "/live", "/old"]
                assert await conn.fetchval("SELECT overall_status FROM gw.events WHERE event_id=2") == "DELIVERED"
                assert await disp.process_batch(lane="other", limit=1) == 0
            from scripts.backfill_delivery import run_backfill_delivery
            assert (await run_backfill_delivery(cfg, conn=conn))["enqueued"] == 1
            assert (await run_backfill_delivery(cfg, conn=conn))["enqueued"] == 0
            assert await conn.fetchval("SELECT is_backfill FROM gw.deliveries WHERE event_id=4")
        finally:
            await pool.close()
            await conn.close()

    asyncio.run(run())
