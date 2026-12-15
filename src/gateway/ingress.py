"""有赞统一回调同步入口（<50ms ACK 防熔断，原子幂等落 gw.events + gw.deliveries）。

支持路径（完全兼容现网 Nginx 与有赞云回调地址，切流零改有赞配置）：
  - POST /openapi/callbacks/youzan/v1/events
  - POST /webhook/youzan/reservation
"""
from __future__ import annotations

import json
import time
import uuid
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from .config import Settings
from .db import DatabasePool, enqueue_alert_outbox
from .routing import RouteRegistry
from .verifier import parse_youzan_push, scrub_headers, verify_youzan_signature

router = APIRouter(tags=["youzan-ingress"])

ENTRY_ALIAS = "/openapi/callbacks/youzan/v1/events"
ENTRY_LEGACY = "/webhook/youzan/reservation"


def _source_ip(request: Request) -> str | None:
    fwd = request.headers.get("x-forwarded-for")
    if fwd:
        return fwd.split(",")[0].strip()
    return request.client.host if request.client else None


async def _handle_youzan_callback(request: Request) -> JSONResponse:
    started = time.perf_counter()
    settings: Settings = request.app.state.settings
    db: DatabasePool = request.app.state.db
    routes: RouteRegistry = request.app.state.routes
    trace_id = request.headers.get("x-request-id", "").strip()[:64] or uuid.uuid4().hex
    raw_bytes = await request.body()
    client_ip = _source_ip(request)

    if not verify_youzan_signature(
        request.headers,
        raw_bytes,
        client_id=settings.youzan_client_id,
        client_secret=settings.youzan_client_secret,
        mode=settings.youzan_sign_mode,
    ):
        # 验签失败记录告警（10 分钟去重防刷屏）
        if db.is_connected:
            try:
                async with db.connection() as conn:
                    await enqueue_alert_outbox(
                        conn,
                        env=settings.gateway_env,
                        dedupe_key=f"sig_reject:{client_ip or 'unknown'}",
                        severity="WARN",
                        title="[有赞网关] 回调验签失败（Event-Sign 校验未通过）",
                        payload={
                            "path": request.url.path,
                            "client_ip": client_ip,
                            "event_type": request.headers.get("event-type"),
                            "trace_id": trace_id,
                        },
                        dedupe_window_seconds=settings.alert_dedupe_window_seconds,
                    )
            except Exception:
                pass
        return JSONResponse({"code": 403, "msg": "bad sign"}, status_code=403)

    try:
        push = parse_youzan_push(raw_bytes, header_event_type=request.headers.get("event-type"))
    except ValueError as exc:
        return JSONResponse({"code": 400, "msg": f"invalid json: {exc}"}, status_code=400)

    matched = routes.match(event_type=push.event_type, status=push.status, is_test=push.is_test)
    matched_names = [r.name for r in matched]
    route_result = "ROUTED" if matched else "UNROUTED"
    overall_status = "RECEIVED" if matched else "UNROUTED"
    clean_headers = scrub_headers(dict(request.headers))
    raw_text = raw_bytes.decode("utf-8", errors="replace")
    ack_ms = max(1, int((time.perf_counter() - started) * 1000))

    async with db.transaction() as conn:
        event_id = await conn.fetchval(
            """
            INSERT INTO gw.events (
                event_key, provider, kdt_id, dept_id, event_type, msg_id,
                biz_id, reserve_no, status, version, send_count, is_test, verified,
                source, trace_id, client_ip, raw_body_text, raw_body, decoded_msg,
                headers, route_result, overall_status, matched_targets, ack_duration_ms
            ) VALUES (
                $1,'YOUZAN',$2,$3,$4,$5,
                $6,$7,$8,$9,$10,$11,TRUE,
                'YOUZAN_DIRECT',$12,$13,$14,$15::jsonb,$16::jsonb,
                $17::jsonb,$18,$19,$20,$21
            )
            ON CONFLICT (provider, event_type, msg_id) DO NOTHING
            RETURNING event_id
            """,
            push.event_key,
            push.kdt_id,
            push.dept_id,
            push.event_type,
            push.msg_id,
            push.biz_id,
            push.reserve_no,
            push.status,
            push.version,
            push.send_count,
            push.is_test,
            trace_id,
            client_ip,
            raw_text,
            json.dumps(push.raw_obj, ensure_ascii=False),
            json.dumps(push.decoded_msg, ensure_ascii=False),
            json.dumps(clean_headers, ensure_ascii=False),
            route_result,
            overall_status,
            matched_names,
            ack_ms,
        )

        # 仅在首次落账时生成各下游投递任务（重复推送天然幂等短路）
        if event_id is not None and matched:
            for rule in matched:
                await conn.execute(
                    """
                    INSERT INTO gw.deliveries (
                        event_id, event_key, event_type, msg_id,
                        target_name, delivery_mode, target_url,
                        status, max_attempts, next_retry_at
                    ) VALUES ($1,$2,$3,$4,$5,$6,$7,'PENDING',$8,NOW())
                    ON CONFLICT (event_id, target_name) DO NOTHING
                    """,
                    event_id,
                    push.event_key,
                    push.event_type,
                    push.msg_id,
                    rule.name,
                    rule.mode,
                    rule.target_url,
                    settings.dispatch_max_attempts,
                )

    return JSONResponse({"code": 0, "msg": "success"})


@router.post(ENTRY_ALIAS)
@router.post(ENTRY_LEGACY)
async def youzan_callback(request: Request) -> JSONResponse:
    return await _handle_youzan_callback(request)
