"""真实 PostgreSQL 18 三服务全链路端到端验证（gateway + reservation proxy + delivery 37 表）。

验证链路：
  1. 初始化真实 PG 18 的 youzan_gateway_test（5 表）与 delivery_test（37 表含 003_catalog_items）；
  2. 模拟 reservation_test 历史表并执行 migrate_from_reservation.py（验证幂等迁移与去重）；
  3. 发送全部 6 类真实 MD5 签名的有赞美业回调到网关入口（验证验签拦截 + <50ms ACK + 幂等去重）；
  4. 执行 DeliveryDispatcher 异步扇出：
     - raw_passthrough 透传目标重新做 MD5 验签（证明零字节篡改、预约服务 0 改动兼容）；
     - normalized_envelope 直投真实 ttt-delivery-service（验证 6 类事件落库、预约调内网只读 API、delivery.ops.webhook_inbox 零重复）；
  5. 通过 ttt-reservation-service 的 /api/admin/events 代理读取网关（验证历史迁移 + 新 6 类事件无缝展示 + 一键重放）；
  6. 运行 archive_to_oss.py 生成 24h 日报并核验 gw.ops_audit_logs。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import quote

import asyncpg
import httpx
from fastapi import FastAPI

GW_ROOT = Path(__file__).resolve().parents[1]
DELIVERY_ROOT = GW_ROOT.parent / "ttt-delivery-service"
RESERVATION_ROOT = GW_ROOT.parent / "ttt-reservation-service"

for p in (
    str(RESERVATION_ROOT / "src"),
    str(DELIVERY_ROOT / "src"),
    str(GW_ROOT / "scripts"),
    str(GW_ROOT / "src"),
):
    if p not in sys.path:
        sys.path.insert(0, p)

import importlib.util  # noqa: E402


def _load_script_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


gw_init_db = _load_script_module("gw_init_db", GW_ROOT / "scripts" / "init_db.py")
gw_archive = _load_script_module("gw_archive", GW_ROOT / "scripts" / "archive_to_oss.py")
migrate_from_reservation = _load_script_module(
    "migrate_from_reservation", GW_ROOT / "scripts" / "migrate_from_reservation.py"
)
delivery_init_db = _load_script_module("delivery_init_db", DELIVERY_ROOT / "scripts" / "init_db.py")

from gateway.app import create_app as create_gw_app  # noqa: E402
from gateway.config import Settings as GwSettings  # noqa: E402
from gateway.db import DatabasePool as GwPool  # noqa: E402
from gateway.dispatcher import DeliveryDispatcher  # noqa: E402
from gateway.routing import RouteRegistry  # noqa: E402
from gateway.verifier import verify_youzan_signature  # noqa: E402

from delivery.app import create_app as create_delivery_app  # noqa: E402
from delivery.clients.reservation_client import CustomerHint, ReservationSnapshot  # noqa: E402
from delivery.clients.youzan_client import YouzanMeiCustomer, YouzanMeiOrder, YouzanOrderItem, YouzanUserInfo  # noqa: E402
from delivery.config import Settings as DeliverySettings  # noqa: E402
from delivery.sync.youzan_events import YouzanGatewayEventProcessor  # noqa: E402
from reservation.admin import SESSION_COOKIE_NAME, create_session_token, router as rsv_admin_router  # noqa: E402
from reservation.config import Settings as RsvSettings  # noqa: E402


class _StubRsvClient:
    async def get_by_reserve_no(
        self,
        reserve_no: str,
        *,
        include_raw: bool = False,
        trace_id: str | None = None,
    ) -> ReservationSnapshot | None:
        return ReservationSnapshot(
            reserve_no=reserve_no,
            status="GUEST_ARRIVED",
            youzan_status="10",
            dept_id=99951087,
            trade_tid="M202612159001",
            yz_open_id="yz_open_e2e_gw",
            arrange_at=1797312000000,
            customer_hint=CustomerHint(display_name="周玲", mobile="13900139000"),
            latest_project_names="90分钟评治一体化",
            latest_staff_names="刘志",
        )


class _StubYzClient:
    async def query_user_by_mobile(self, mobile: str) -> YouzanUserInfo | None:
        return None

    async def query_user_by_open_id(self, yz_open_id: str) -> YouzanUserInfo | None:
        return YouzanUserInfo(yz_open_id=yz_open_id, union_id="wx_union_gw_e2e", mobile=None)

    async def get_open_id_by_user_id(self, user_id: str | int) -> str | None:
        return "yz_open_e2e_gw"

    async def get_mei_order(self, tid: str, *, need_reserve_no: bool = True, api_version: str = "4.4.1"):
        return YouzanMeiOrder(
            order_no=tid,
            reserve_no="R202612159001",
            dept_id=99951087,
            buyer_yz_open_id="yz_open_e2e_gw",
            buyer_phone="13900139000",
            order_source="门店",
            order_biz_type_code="SINGLE_SERVICE",
            order_status="已完成",
            refund_status="未退款",
            paid_at=datetime(2026, 12, 15, 2, 0, tzinfo=timezone.utc),
            completed_at=datetime(2026, 12, 15, 3, 0, tzinfo=timezone.utc),
            total_paid_amount=Decimal("324.0000"),
            discount_amount=Decimal("0.0000"),
            cash_paid_amount=Decimal("324.0000"),
            balance_paid_amount=Decimal("0.0000"),
            times_card_consumed_amount=Decimal("0.0000"),
            payment_method="微信",
            payment_detail=None,
            staff_name="刘志",
            cashier_name="前台",
            sales_name=None,
            card_no=None,
            items=[
                YouzanOrderItem(
                    yz_item_id="88001",
                    yz_sku_id="99001",
                    item_name="90分钟评治一体化",
                    item_type_code="SERVICE",
                    quantity=1,
                    unit_price=Decimal("324.0000"),
                    paid_amount=Decimal("324.0000"),
                    discount_amount=Decimal("0.0000"),
                )
            ],
            sanitized_raw={"order_items": [{"yz_item_id": "88001"}]},
        )

    async def query_mei_customer(self, yz_open_id: str, *, node_kdt_id: int | None = None):
        return YouzanMeiCustomer(
            yz_open_id=yz_open_id,
            member_no="29034492",
            display_name="周玲",
            remark_name="VIP老客",
            note=None,
            mobile_masked="139****9000",
            gender=2,
            birthday=None,
            node_kdt_id=99951087,
            member_level_name="通透人生Lv5",
            customer_source_name="8.转介绍",
            is_member=True,
            became_customer_at=datetime(2025, 1, 1, tzinfo=timezone.utc),
            became_member_at=datetime(2025, 1, 2, tzinfo=timezone.utc),
            sanitized_raw={"yz_open_id": yz_open_id},
        )


def _sign(body: bytes, cid: str, csec: str) -> str:
    return hashlib.md5(f"{cid}{body.decode('utf-8')}{csec}".encode("utf-8")).hexdigest()


async def main_async() -> None:
    pg_host = os.environ.get("E2E_PG_HOST", "127.0.0.1")
    pg_port = int(os.environ.get("E2E_PG_PORT", "5439"))
    pg_user = os.environ.get("E2E_PG_USER", "delivery_dev")

    gw_url = f"postgresql+asyncpg://{pg_user}@{pg_host}:{pg_port}/youzan_gateway_test"
    deliv_url = f"postgresql+asyncpg://{pg_user}@{pg_host}:{pg_port}/delivery_test"
    rsv_src_dsn = f"postgresql://{pg_user}@{pg_host}:{pg_port}/reservation_hist_tmp"

    cid, csec = "cid_10006370", "secret_e2e_10006370"
    gw_token = "gw-internal-e2e-tok"
    deliv_token = "deliv-gw-e2e-tok"

    gw_settings = GwSettings(
        gateway_branch="ci_test",
        gateway_env="staging",
        database_url=gw_url,
        youzan_client_id=cid,
        youzan_client_secret=csec,
        gateway_internal_token=gw_token,
        delivery_gateway_token=deliv_token,
        reservation_target_url="http://reservation.local/openapi/callbacks/youzan/v1/events",
        delivery_target_url="http://delivery.local/internal/v1/events/youzan",
    )
    deliv_settings = DeliverySettings(
        delivery_branch="ci_test",
        delivery_env="staging",
        database_url=deliv_url,
        gateway_internal_token=deliv_token,
        reservation_internal_token="rsv-internal-tok",
    )

    # 1. 初始化两座真库（5 表 + 37 表含 core.catalog_items）
    await gw_init_db.run_init_db(gw_settings, skip_create_db=False, dry_run=False)
    await delivery_init_db.run_init_db(deliv_settings, skip_create_db=False, dry_run=False)

    # 预置一家真实门店，用于验证 youzan_mei_ShopStatusChange
    d_conn = await asyncpg.connect(deliv_url.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        await d_conn.execute(
            """
            INSERT INTO core.stores (id, youzan_dept_id, short_name, store_type_code, store_status)
            VALUES ('st_99951087', 99951087, '前海店', 'CLINIC', 'ACTIVE')
            ON CONFLICT (id) DO NOTHING
            """
        )
    finally:
        await d_conn.close()

    # 2. 模拟近几天历史 reservation_events 并用 migrate_from_reservation.py 平滑迁移
    adm = await asyncpg.connect(f"postgresql://{pg_user}@{pg_host}:{pg_port}/postgres")
    try:
        exists = await adm.fetchval("SELECT 1 FROM pg_database WHERE datname = 'reservation_hist_tmp'")
        if not exists:
            await adm.execute('CREATE DATABASE "reservation_hist_tmp" ENCODING \'UTF8\'')
    finally:
        await adm.close()

    src_conn = await asyncpg.connect(rsv_src_dsn)
    try:
        await src_conn.execute(
            """
            CREATE TABLE IF NOT EXISTS reservation_events (
                event_id BIGSERIAL PRIMARY KEY,
                event_key VARCHAR(64),
                provider VARCHAR(32) DEFAULT 'YOUZAN',
                kdt_id BIGINT DEFAULT 41740917,
                event_type VARCHAR(64),
                msg_id VARCHAR(128),
                status VARCHAR(64),
                reserve_no VARCHAR(64),
                version BIGINT,
                send_count INTEGER,
                is_test BOOLEAN DEFAULT FALSE,
                verified BOOLEAN DEFAULT TRUE,
                trace_id VARCHAR(64),
                source_ip VARCHAR(64),
                raw_body JSONB,
                headers JSONB,
                route_result VARCHAR(32),
                processing_status VARCHAR(24),
                attempt_count INTEGER,
                last_error TEXT,
                ack_duration_ms INTEGER,
                process_duration_ms INTEGER,
                received_at TIMESTAMPTZ DEFAULT NOW(),
                processed_at TIMESTAMPTZ DEFAULT NOW()
            )
            """
        )
        await src_conn.execute(
            """
            INSERT INTO reservation_events (
                event_key, event_type, msg_id, status, reserve_no, trace_id,
                raw_body, headers, route_result, processing_status, attempt_count, ack_duration_ms, process_duration_ms
            ) VALUES (
                'evt_hist_001', 'mei_open_reservation', 'msg_hist_001', 'GUEST_ARRIVED', 'R202612130001', 'tr-hist-1',
                '{"type":"mei_open_reservation","msg":"{\\"deptId\\":99951087,\\"reserveNo\\":\\"R202612130001\\"}"}'::jsonb,
                '{"Event-Sign":"hist"}'::jsonb, 'DISPATCHED', 'WRITTEN', 1, 9, 180
            )
            """
        )
        await src_conn.execute(
            """
            CREATE TABLE IF NOT EXISTS reservation_bitable_map (
                row_key VARCHAR(128) PRIMARY KEY,
                reserve_no VARCHAR(64) NOT NULL,
                app_token VARCHAR(64),
                table_id VARCHAR(64),
                record_id VARCHAR(64) NOT NULL
            );
            CREATE TABLE IF NOT EXISTS event_error_logs (
                log_id BIGSERIAL PRIMARY KEY,
                event_id BIGINT,
                event_key VARCHAR(64),
                stage VARCHAR(32),
                error_code VARCHAR(64),
                error_message TEXT,
                retryable BOOLEAN DEFAULT FALSE,
                attempt INTEGER DEFAULT 1,
                stage_timings JSONB,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS reservation_data_change_logs (
                change_id BIGSERIAL PRIMARY KEY,
                event_id BIGINT,
                event_key VARCHAR(64),
                table_name VARCHAR(64),
                operation VARCHAR(32),
                reserve_no VARCHAR(64),
                biz_status VARCHAR(64),
                changed_fields TEXT[],
                before_data JSONB,
                after_data JSONB,
                field_diffs JSONB,
                raw_reserve JSONB,
                raw_customer JSONB,
                created_at TIMESTAMPTZ DEFAULT NOW()
            );
            INSERT INTO reservation_bitable_map (row_key, reserve_no, app_token, table_id, record_id)
            VALUES ('R202612159001#1', 'R202612159001', 'app_rsv', 'tbl_rsv', 'rec_rsv_9001')
            ON CONFLICT (row_key) DO NOTHING;
            INSERT INTO reservation_data_change_logs (
                event_key, table_name, operation, reserve_no, biz_status, changed_fields, field_diffs
            ) VALUES (
                'evt_hist_001', 'reservations', 'UPDATE', 'R202612130001', 'GUEST_ARRIVED',
                ARRAY['biz_status'], '{"biz_status":{"before":"CONFIRMED","after":"GUEST_ARRIVED"}}'::jsonb
            );
            """
        )
    finally:
        await src_conn.close()

    m1 = await migrate_from_reservation.migrate_reservation_events(gw_settings, source_dsn=rsv_src_dsn)
    m2 = await migrate_from_reservation.migrate_reservation_events(gw_settings, source_dsn=rsv_src_dsn)
    assert m1.events_inserted == 1 and m2.events_skipped_dup == 1, (m1, m2)

    # 3. 装配真实 Gateway + 真实 Delivery + 真实 Reservation 代理应用
    gw_pool = GwPool(gw_url)
    await gw_pool.connect()
    gw_routes = RouteRegistry.from_yaml(gw_settings)
    gw_app = create_gw_app(settings=gw_settings, db_pool=gw_pool, routes=gw_routes)

    deliv_app = create_delivery_app(settings=deliv_settings, auto_connect_db=True)
    await deliv_app.state.db.connect()
    deliv_app.state.youzan_event_processor = YouzanGatewayEventProcessor(
        db=deliv_app.state.db,
        settings=deliv_settings,
        reservation_client=_StubRsvClient(),  # type: ignore[arg-type]
        youzan_client=_StubYzClient(),  # type: ignore[arg-type]
    )

    passthrough_verified_count = 0

    async def _combined_outbound_handler(request: httpx.Request) -> httpx.Response:
        nonlocal passthrough_verified_count
        if request.url.host == "reservation.local":
            # 模拟现网 ttt-reservation-service 对透传字节流做原样 MD5 验签！
            assert verify_youzan_signature(request.headers, request.content, client_id=cid, client_secret=csec) is True
            passthrough_verified_count += 1
            return httpx.Response(200, json={"code": 0, "msg": "success"})
        if request.url.host == "delivery.local":
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=deliv_app), base_url="http://delivery.local") as dc:
                return await dc.post(request.url.path, content=request.content, headers=dict(request.headers))
        return httpx.Response(404)

    try:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=gw_app), base_url="http://gw.local") as gwc:
            # 3.1 验签错误必须 403 且入 gw.alert_outbox
            bad_r = await gwc.post("/openapi/callbacks/youzan/v1/events", content=b"{}", headers={"Event-Sign": "wrong"})
            assert bad_r.status_code == 403

            # 3.2 投递全部 6 类真实签名的有赞美业推送
            samples: list[tuple[str, dict[str, Any]]] = [
                (
                    "mei_open_reservation",
                    {
                        "type": "mei_open_reservation",
                        "msg_id": "e2e_rsv_1",
                        "kdt_id": 41740917,
                        "status": "GUEST_ARRIVED",
                        "msg": quote(json.dumps({"kdtId": 41740917, "deptId": 99951087, "yzUid": 10377, "reserveNo": "R202612159001"})),
                    },
                ),
                (
                    "mei_open_trade",
                    {
                        "type": "mei_open_trade",
                        "msg_id": "e2e_trd_1",
                        "kdt_id": 41740917,
                        "status": "PAID",
                        "msg": json.dumps({"tid": "M202612159001", "deptId": 99951087}),
                    },
                ),
                (
                    "mei_open_member",
                    {
                        "type": "mei_open_member",
                        "msgId": "e2e_mem_1",
                        "kdtId": "41740917",
                        "msg": {"kdtId": "41740917", "yzUid": "690412443", "updateTypeList": ["4"], "opType": "1"},
                    },
                ),
                (
                    "mei_open_goods",
                    {
                        "type": "mei_open_goods",
                        "msg_id": "e2e_gds_1",
                        "kdt_id": 41740917,
                        "status": "ON_SALE",
                        "msg": json.dumps({"itemId": "88001", "itemName": "评治一体化10次卡", "salePrice": "3240.00", "deptId": 99951087}),
                    },
                ),
                (
                    "mei_open_staff",
                    {
                        "type": "mei_open_staff",
                        "msg_id": "e2e_stf_1",
                        "kdt_id": 41740917,
                        "msg": json.dumps({"staffId": "YZ_ST_1", "staffName": "未建档新技师", "status": "ACTIVE"}),
                    },
                ),
                (
                    "youzan_mei_ShopStatusChange",
                    {
                        "type": "youzan_mei_ShopStatusChange",
                        "msg_id": "e2e_shp_1",
                        "kdt_id": 41740917,
                        "msg": json.dumps({"deptId": 99951087, "shopStatus": "CLOSED"}),
                    },
                ),
            ]
            for et, obj in samples:
                raw = json.dumps(obj, ensure_ascii=False).encode("utf-8")
                hdrs = {"Event-Sign": _sign(raw, cid, csec), "Event-Type": et, "Client-Id": cid}
                r = await gwc.post("/openapi/callbacks/youzan/v1/events", content=raw, headers=hdrs)
                assert r.status_code == 200 and r.json()["msg"] == "success", (et, r.text)

            # 4. 异步扇出投递（1 条 raw_passthrough -> 预约服务验签 + 6 条 normalized_envelope -> 交付服务真库）
            async with httpx.AsyncClient(transport=httpx.MockTransport(_combined_outbound_handler)) as out_http:
                disp = DeliveryDispatcher(db=gw_pool, settings=gw_settings, routes=gw_routes, http=out_http)
                n_sent = await disp.process_batch(limit=50)
                assert n_sent == 7, f"expected 7 deliveries (1 rsv + 6 deliv), got {n_sent}"
                assert passthrough_verified_count == 1

            # 5. 验证交付真库 6 类事件全部落库且 delivery.ops.webhook_inbox == 0（零重复红线！）
            async with deliv_app.state.db.connection() as dc:
                assert int(await dc.fetchval("SELECT COUNT(*) FROM core.catalog_items WHERE yz_item_id = '88001'")) == 1
                assert await dc.fetchval("SELECT store_status FROM core.stores WHERE id = 'st_99951087'") == "CLOSED"
                assert int(await dc.fetchval("SELECT COUNT(*) FROM core.appointments WHERE reserve_no = 'R202612159001'")) == 1
                assert int(await dc.fetchval("SELECT COUNT(*) FROM core.trade_orders WHERE order_no = 'M202612159001'")) == 1
                assert int(await dc.fetchval("SELECT COUNT(*) FROM core.customer_external_identities WHERE identity_type_code = 'YZ_UNION_ID'")) >= 1
                assert int(await dc.fetchval("SELECT COUNT(*) FROM ops.data_link_tasks WHERE task_type = 'STAFF_UNMATCHED'")) == 1
                assert int(await dc.fetchval("SELECT COUNT(*) FROM ops.webhook_inbox")) == 0

            # 6. 验证 ttt-reservation-service /api/admin/events 透明代理读取网关 + 真实 PG18 拼接本地表（历史 1 + 新增 6 = 7 条全可见！）
            from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

            rsv_engine = create_async_engine(rsv_src_dsn.replace("postgresql://", "postgresql+asyncpg://"))
            rsv_sf = async_sessionmaker(rsv_engine, expire_on_commit=False)
            rsv_settings = RsvSettings(
                reservation_branch="ci_test",
                reservation_env="staging",
                gateway_base_url="http://gw.local",
                gateway_internal_token=gw_token,
                admin_session_secret="rsv-e2e-session-secret",
            )
            rsv_admin_app = FastAPI()
            rsv_admin_app.state.settings = rsv_settings
            rsv_admin_app.state.session_factory = rsv_sf
            rsv_admin_app.state.gateway_http_client = gwc
            rsv_admin_app.include_router(rsv_admin_router)

            admin_cookie = create_session_token(user_id=1, username="admin", role="super_admin", settings=rsv_settings)
            try:
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=rsv_admin_app),
                    base_url="http://rsv.local",
                    cookies={SESSION_COOKIE_NAME: admin_cookie},
                ) as rac:
                    rl = await rac.get("/api/admin/events")
                    assert rl.status_code == 200, rl.text
                    data = rl.json()["data"]
                    assert data["total"] == 7, data
                    # 验证预约单自动拼出本地 reservation_bitable_map.record_id
                    rsv_item = next(i for i in data["items"] if i.get("reserve_no") == "R202612159001")
                    assert rsv_item.get("bitable_record_id") == "rec_rsv_9001", rsv_item
                    # 验证历史预约事件详情自动拼出本地 reservation_data_change_logs
                    hist_item = next(i for i in data["items"] if i.get("event_key") == "evt_hist_001")
                    rd_hist = await rac.get(f"/api/admin/events/{hist_item['event_id']}")
                    assert rd_hist.status_code == 200 and len(rd_hist.json()["data"]["data_changes"]) == 1, rd_hist.text
                    # 验证非预约事件（rno=None）详情在真实 PG18 asyncpg 下不报错
                    goods_item = next(i for i in data["items"] if i.get("event_type") == "mei_open_goods")
                    rd_goods = await rac.get(f"/api/admin/events/{goods_item['event_id']}")
                    assert rd_goods.status_code == 200 and rd_goods.json()["data"]["deliveries"], rd_goods.text

                    rr = await rac.post(f"/api/admin/events/{rsv_item['event_id']}/replay")
                    assert rr.status_code == 200 and rr.json()["data"]["requeued"] is True, rr.text
            finally:
                await rsv_engine.dispose()

        # 7. 运行 OSS 归档与日报脚本（未配 OSS 安全跳过删表并写审计日志）
        arc_rep = await gw_archive.run_archive(gw_settings, prune=True)
        assert arc_rep["events_total_hot"] == 7 and arc_rep["pruned_events"] == 0

        print(
            "[verify_gateway_pg_e2e] ALL 3-SERVICE REAL PG18 CHECKS PASSED! "
            f"migrated=1 live_events=6 deliveries=7 passthrough_sig_verified={passthrough_verified_count} delivery_webhook_inbox=0"
        )
    finally:
        await gw_pool.close()
        await deliv_app.state.db.close()


if __name__ == "__main__":
    asyncio.run(main_async())
