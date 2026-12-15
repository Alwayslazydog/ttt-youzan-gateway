"""网关内部运维查询与一键重放 API（100% 对齐 ttt-reservation-service /admin/events 前端契约）。

安全约定：仅允许内网调用，强制校验 Header X-Internal-Token == gateway_internal_token。
"""
from __future__ import annotations

import hmac
import json
import uuid
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Header, Query, Request
from fastapi.responses import JSONResponse

from .config import Settings
from .db import DatabasePool, write_ops_audit
from .routing import RouteRegistry

router = APIRouter(prefix="/internal/v1", tags=["gateway-internal-ops"])

KNOWN_EVENT_TYPES: tuple[str, ...] = (
    "mei_open_reservation",
    "mei_open_trade",
    "mei_open_member",
    "mei_open_goods",
    "mei_open_staff",
    "youzan_mei_ShopStatusChange",
)


def _iso(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.astimezone(timezone.utc).isoformat()
    return str(val)


def _parse_json(val: Any) -> Any:
    if isinstance(val, str):
        try:
            return json.loads(val)
        except ValueError:
            return val
    return val


def _parse_dt(raw: str | None) -> datetime | None:
    if not raw or not raw.strip():
        return None
    s = raw.strip().replace("Z", "+00:00")
    try:
        dt = datetime.fromisoformat(s)
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


def _check_internal_token(request: Request, token: str | None) -> JSONResponse | None:
    cfg: Settings = request.app.state.settings
    expected = cfg.gateway_internal_token
    if not expected:
        return JSONResponse({"code": 503, "msg": "gateway_internal_token 未配置"}, status_code=503)
    if not token or not hmac.compare_digest(token, expected):
        return JSONResponse({"code": 401, "msg": "内部令牌校验失败"}, status_code=401)
    return None


def _map_overall_to_compat_status(overall: str) -> str:
    """兼容原有 /admin/events 状态展示（WRITTEN/DLQ/RETRY_WAIT/RECEIVED）。"""
    mapping = {
        "DELIVERED": "WRITTEN",
        "DEAD_LETTER": "DLQ",
        "PARTIAL_FAILED": "RETRY_WAIT",
        "DISPATCHING": "ROUTED",
        "RECEIVED": "RECEIVED",
        "UNROUTED": "RECEIVED",
    }
    return mapping.get(overall, overall)


@router.get("/events")
async def internal_list_events(
    request: Request,
    start_time: str | None = Query(default=None),
    end_time: str | None = Query(default=None),
    event_type: str | None = Query(default=None),
    processing_status: str | None = Query(default=None),
    route_result: str | None = Query(default=None),
    status: str | None = Query(default=None),
    reserve_no: str | None = Query(default=None),
    msg_id: str | None = Query(default=None),
    keyword: str | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=200),
    x_internal_token: str | None = Header(default=None, alias="X-Internal-Token"),
) -> JSONResponse:
    err = _check_internal_token(request, x_internal_token)
    if err is not None:
        return err

    db: DatabasePool = request.app.state.db
    clauses: list[str] = []
    args: list[Any] = []

    def _add(cond_tpl: str, val: Any) -> None:
        args.append(val)
        clauses.append(cond_tpl.format(idx=len(args)))

    st_dt = _parse_dt(start_time)
    if st_dt:
        _add("e.received_at >= ${idx}", st_dt)
    et_dt = _parse_dt(end_time)
    if et_dt:
        _add("e.received_at <= ${idx}", et_dt)
    if event_type and event_type.strip():
        _add("e.event_type = ${idx}", event_type.strip())
    if status and status.strip():
        _add("e.status = ${idx}", status.strip())
    if processing_status and processing_status.strip():
        ps = processing_status.strip().upper()
        reverse_map = {
            "WRITTEN": ("DELIVERED",),
            "DLQ": ("DEAD_LETTER",),
            "RETRY_WAIT": ("PARTIAL_FAILED", "DISPATCHING"),
            "ROUTED": ("DISPATCHING",),
            "RECEIVED": ("RECEIVED", "UNROUTED"),
        }
        mapped = reverse_map.get(ps, (ps,))
        _add("e.overall_status = ANY(${idx}::text[])", list(mapped))
    if route_result and route_result.strip():
        rr = route_result.strip().upper()
        if rr in ("DISPATCHED", "CONDITIONAL_DISPATCH", "ROUTED"):
            _add("e.route_result = ${idx}", "ROUTED")
        elif rr in ("PASSTHROUGH_LOGGED", "UNROUTED"):
            _add("e.route_result = ${idx}", "UNROUTED")
        else:
            _add("e.route_result = ${idx}", rr)
    if reserve_no and reserve_no.strip():
        like = f"%{reserve_no.strip()}%"
        args.append(like)
        idx = len(args)
        clauses.append(f"(e.reserve_no ILIKE ${idx} OR e.biz_id ILIKE ${idx})")
    if msg_id and msg_id.strip():
        _add("e.msg_id ILIKE ${idx}", f"%{msg_id.strip()}%")
    if keyword and keyword.strip():
        like = f"%{keyword.strip()}%"
        args.append(like)
        idx = len(args)
        clauses.append(f"(e.reserve_no ILIKE ${idx} OR e.biz_id ILIKE ${idx} OR e.msg_id ILIKE ${idx} OR e.event_key ILIKE ${idx})")

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    offset = (page - 1) * page_size

    async with db.connection() as conn:
        total = int(await conn.fetchval(f"SELECT COUNT(*) FROM gw.events e {where_sql}", *args) or 0)
        stat_rows = await conn.fetch(
            f"SELECT e.overall_status, COUNT(*)::int AS cnt FROM gw.events e {where_sql} GROUP BY e.overall_status",
            *args,
        )
        summary: dict[str, int] = {"total": total}
        for sr in stat_rows:
            compat = _map_overall_to_compat_status(str(sr["overall_status"]))
            summary[compat] = summary.get(compat, 0) + int(sr["cnt"])

        et_rows = await conn.fetch("SELECT DISTINCT event_type FROM gw.events ORDER BY event_type ASC LIMIT 50")
        event_types = list(KNOWN_EVENT_TYPES)
        for r in et_rows:
            et = str(r["event_type"])
            if et not in event_types:
                event_types.append(et)

        rows = await conn.fetch(
            f"""
            SELECT e.event_id, e.event_key, e.msg_id, e.reserve_no, e.biz_id,
                   e.event_type, e.status, e.kdt_id, e.source, e.route_result,
                   e.overall_status, e.matched_targets, e.verified, e.is_test,
                   e.ack_duration_ms, e.trace_id, e.received_at, e.completed_at,
                   (SELECT COALESCE(MAX(d.attempts), 0) FROM gw.deliveries d WHERE d.event_id = e.event_id) AS attempt_count,
                   (SELECT d.last_error_message FROM gw.deliveries d WHERE d.event_id = e.event_id AND d.last_error_message IS NOT NULL ORDER BY d.updated_at DESC LIMIT 1) AS last_error,
                   (SELECT MAX(d.last_duration_ms) FROM gw.deliveries d WHERE d.event_id = e.event_id) AS process_duration_ms
            FROM gw.events e
            {where_sql}
            ORDER BY e.event_id DESC
            LIMIT ${len(args) + 1} OFFSET ${len(args) + 2}
            """,
            *args,
            page_size,
            offset,
        )

    items = []
    for r in rows:
        e2e_ms = None
        if r["received_at"] and r["completed_at"]:
            e2e_ms = max(0, round((r["completed_at"] - r["received_at"]).total_seconds() * 1000))
        items.append(
            {
                "event_id": r["event_id"],
                "event_key": r["event_key"],
                "msg_id": r["msg_id"],
                "reserve_no": r["reserve_no"] or r["biz_id"],
                "biz_id": r["biz_id"],
                "event_type": r["event_type"],
                "status": r["status"],
                "kdt_id": r["kdt_id"],
                "ingress": "GATEWAY",
                "source": r["source"],
                "route_result": "DISPATCHED" if r["route_result"] == "ROUTED" else "PASSTHROUGH_LOGGED",
                "processing_status": _map_overall_to_compat_status(str(r["overall_status"])),
                "overall_status": r["overall_status"],
                "matched_targets": list(r["matched_targets"] or []),
                "attempt_count": int(r["attempt_count"] or 0),
                "verified": bool(r["verified"]),
                "is_test": bool(r["is_test"]),
                "ack_duration_ms": r["ack_duration_ms"],
                "process_duration_ms": r["process_duration_ms"],
                "e2e_duration_ms": e2e_ms,
                "stage_timings": None,
                "last_error": r["last_error"],
                "trace_id": r["trace_id"],
                "bitable_record_id": None,
                "received_at": _iso(r["received_at"]),
                "processed_at": _iso(r["completed_at"]),
            }
        )

    return JSONResponse(
        {
            "code": 0,
            "data": {
                "items": items,
                "total": total,
                "page": page,
                "page_size": page_size,
                "summary": summary,
                "event_types": event_types,
            },
        }
    )


@router.get("/events/{event_id}")
async def internal_event_detail(
    request: Request,
    event_id: int,
    x_internal_token: str | None = Header(default=None, alias="X-Internal-Token"),
) -> JSONResponse:
    err = _check_internal_token(request, x_internal_token)
    if err is not None:
        return err

    db: DatabasePool = request.app.state.db
    async with db.connection() as conn:
        row = await conn.fetchrow("SELECT * FROM gw.events WHERE event_id = $1", event_id)
        if row is None:
            return JSONResponse({"code": 404, "msg": "事件不存在"}, status_code=404)
        deliveries = await conn.fetch(
            "SELECT * FROM gw.deliveries WHERE event_id = $1 ORDER BY delivery_id ASC", event_id
        )

    e2e_ms = None
    if row["received_at"] and row["completed_at"]:
        e2e_ms = max(0, round((row["completed_at"] - row["received_at"]).total_seconds() * 1000))

    err_logs = [
        {
            "log_id": d["delivery_id"],
            "stage": f"gateway->{d['target_name']}",
            "error_code": d["last_error_code"],
            "error_message": d["last_error_message"],
            "retryable": d["status"] != "DEAD_LETTER",
            "attempt": d["attempts"],
            "stage_timings": None,
            "created_at": _iso(d["updated_at"]),
        }
        for d in deliveries
        if d["last_error_message"]
    ]
    deliv_list = [
        {
            "delivery_id": d["delivery_id"],
            "target_name": d["target_name"],
            "delivery_mode": d["delivery_mode"],
            "status": d["status"],
            "attempts": d["attempts"],
            "max_attempts": d["max_attempts"],
            "last_http_status": d["last_http_status"],
            "last_error_code": d["last_error_code"],
            "last_error_message": d["last_error_message"],
            "last_duration_ms": d["last_duration_ms"],
            "delivered_at": _iso(d["delivered_at"]),
            "next_retry_at": _iso(d["next_retry_at"]),
        }
        for d in deliveries
    ]
    max_attempts = max((int(d["attempts"]) for d in deliveries), default=0)
    last_err = next((d["last_error_message"] for d in deliveries if d["last_error_message"]), None)

    return JSONResponse(
        {
            "code": 0,
            "data": {
                "event_id": row["event_id"],
                "event_key": row["event_key"],
                "provider": row["provider"],
                "kdt_id": row["kdt_id"],
                "event_type": row["event_type"],
                "msg_id": row["msg_id"],
                "reserve_no": row["reserve_no"] or row["biz_id"],
                "biz_id": row["biz_id"],
                "status": row["status"],
                "version": row["version"],
                "send_count": row["send_count"],
                "source": row["source"],
                "ingress": "GATEWAY",
                "client_id": (_parse_json(row["raw_body"]) or {}).get("client_id"),
                "source_ip": row["client_ip"],
                "verified": bool(row["verified"]),
                "verify_mode": request.app.state.settings.youzan_sign_mode,
                "is_test": bool(row["is_test"]),
                "route_result": "DISPATCHED" if row["route_result"] == "ROUTED" else "PASSTHROUGH_LOGGED",
                "processing_status": _map_overall_to_compat_status(str(row["overall_status"])),
                "overall_status": row["overall_status"],
                "attempt_count": max_attempts,
                "ack_duration_ms": row["ack_duration_ms"],
                "process_duration_ms": max((int(d["last_duration_ms"] or 0) for d in deliveries), default=None),
                "e2e_duration_ms": e2e_ms,
                "stage_timings": None,
                "last_error": last_err,
                "trace_id": row["trace_id"],
                "bitable_record_id": None,
                "app_token": None,
                "table_id": None,
                "received_at": _iso(row["received_at"]),
                "processed_at": _iso(row["completed_at"]),
                "next_retry_at": next((_iso(d["next_retry_at"]) for d in deliveries if d["status"] == "RETRY_WAIT"), None),
                "raw_body": _parse_json(row["raw_body"]),
                "decoded_msg": _parse_json(row["decoded_msg"]),
                "headers": _parse_json(row["headers"]),
                "deliveries": deliv_list,
                "error_logs": err_logs,
                "data_changes": [],
            },
        }
    )


@router.post("/events/{event_id}/replay")
async def internal_replay_event(
    request: Request,
    event_id: int,
    target_name: str | None = Query(default=None),
    operator: str | None = Query(default=None),
    x_internal_token: str | None = Header(default=None, alias="X-Internal-Token"),
) -> JSONResponse:
    err = _check_internal_token(request, x_internal_token)
    if err is not None:
        return err

    db: DatabasePool = request.app.state.db
    routes: RouteRegistry = request.app.state.routes
    settings: Settings = request.app.state.settings
    trace_id = request.headers.get("x-request-id") or uuid.uuid4().hex

    async with db.transaction() as conn:
        ev = await conn.fetchrow("SELECT * FROM gw.events WHERE event_id = $1", event_id)
        if ev is None:
            return JSONResponse({"code": 404, "msg": "事件不存在"}, status_code=404)

        matched = routes.match(event_type=str(ev["event_type"]), status=ev["status"], is_test=bool(ev["is_test"]))
        if target_name:
            matched = [r for r in matched if r.name == target_name]

        requeued = 0
        for rule in matched:
            await conn.execute(
                """
                INSERT INTO gw.deliveries (
                    event_id, event_key, event_type, msg_id,
                    target_name, delivery_mode, target_url,
                    status, attempts, max_attempts, next_retry_at
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,'PENDING',0,$8,NOW())
                ON CONFLICT (event_id, target_name) DO UPDATE SET
                    target_url = EXCLUDED.target_url,
                    delivery_mode = EXCLUDED.delivery_mode,
                    status = 'PENDING',
                    attempts = 0,
                    next_retry_at = NOW(),
                    lease_until = NULL,
                    last_error_code = NULL,
                    last_error_message = NULL,
                    updated_at = NOW()
                """,
                event_id,
                ev["event_key"],
                ev["event_type"],
                ev["msg_id"],
                rule.name,
                rule.mode,
                rule.target_url,
                settings.dispatch_max_attempts,
            )
            requeued += 1

        if requeued > 0:
            await conn.execute(
                """
                UPDATE gw.events
                SET route_result = 'ROUTED', overall_status = 'RECEIVED', completed_at = NULL
                WHERE event_id = $1
                """,
                event_id,
            )

        await write_ops_audit(
            conn,
            action="REPLAY_EVENT",
            operator_id=operator or "admin_proxy",
            operator_ip=request.client.host if request.client else None,
            target_event_id=event_id,
            target_name=target_name,
            result="OK" if requeued > 0 else "NO_MATCHED_ROUTE",
            detail={"requeued_deliveries": requeued},
            trace_id=trace_id,
        )

    if requeued == 0:
        return JSONResponse({"code": 404, "msg": "无匹配可重放的下游路由"}, status_code=404)
    return JSONResponse({"code": 0, "msg": "已重新入队", "data": {"event_id": event_id, "requeued": requeued}})


@router.get("/errors")
async def internal_list_errors(
    request: Request,
    start_time: str | None = Query(default=None),
    end_time: str | None = Query(default=None),
    stage: str | None = Query(default=None),
    reserve_no: str | None = Query(default=None),
    keyword: str | None = Query(default=None),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=200),
    x_internal_token: str | None = Header(default=None, alias="X-Internal-Token"),
) -> JSONResponse:
    err = _check_internal_token(request, x_internal_token)
    if err is not None:
        return err

    db: DatabasePool = request.app.state.db
    clauses = ["d.last_error_message IS NOT NULL"]
    args: list[Any] = []

    st_dt = _parse_dt(start_time)
    if st_dt:
        args.append(st_dt)
        clauses.append(f"d.updated_at >= ${len(args)}")
    et_dt = _parse_dt(end_time)
    if et_dt:
        args.append(et_dt)
        clauses.append(f"d.updated_at <= ${len(args)}")
    if stage and stage.strip():
        args.append(stage.strip().removeprefix("gateway->"))
        clauses.append(f"d.target_name = ${len(args)}")
    if reserve_no and reserve_no.strip():
        args.append(f"%{reserve_no.strip()}%")
        idx = len(args)
        clauses.append(f"(e.reserve_no ILIKE ${idx} OR e.biz_id ILIKE ${idx})")
    if keyword and keyword.strip():
        args.append(f"%{keyword.strip()}%")
        idx = len(args)
        clauses.append(f"(d.last_error_message ILIKE ${idx} OR d.msg_id ILIKE ${idx} OR e.biz_id ILIKE ${idx})")

    where_sql = "WHERE " + " AND ".join(clauses)
    offset = (page - 1) * page_size

    async with db.connection() as conn:
        total = int(
            await conn.fetchval(
                f"SELECT COUNT(*) FROM gw.deliveries d JOIN gw.events e ON e.event_id = d.event_id {where_sql}",
                *args,
            )
            or 0
        )
        st_rows = await conn.fetch(
            f"""
            SELECT d.target_name, COUNT(*)::int AS cnt
            FROM gw.deliveries d JOIN gw.events e ON e.event_id = d.event_id
            {where_sql}
            GROUP BY d.target_name
            """,
            *args,
        )
        summary = {f"gateway->{r['target_name']}": int(r["cnt"]) for r in st_rows}
        summary["total"] = total

        rows = await conn.fetch(
            f"""
            SELECT d.delivery_id, d.event_id, d.event_key, d.msg_id, d.target_name,
                   d.status, d.attempts, d.last_error_code, d.last_error_message,
                   d.updated_at, e.reserve_no, e.biz_id, e.trace_id
            FROM gw.deliveries d
            JOIN gw.events e ON e.event_id = d.event_id
            {where_sql}
            ORDER BY d.delivery_id DESC
            LIMIT ${len(args) + 1} OFFSET ${len(args) + 2}
            """,
            *args,
            page_size,
            offset,
        )

    items = [
        {
            "log_id": r["delivery_id"],
            "event_id": r["event_id"],
            "event_key": r["event_key"],
            "msg_id": r["msg_id"],
            "reserve_no": r["reserve_no"] or r["biz_id"],
            "ingress": "GATEWAY",
            "stage": f"gateway->{r['target_name']}",
            "error_code": r["last_error_code"],
            "error_message": r["last_error_message"],
            "retryable": r["status"] != "DEAD_LETTER",
            "attempt": r["attempts"],
            "stage_timings": None,
            "trace_id": r["trace_id"],
            "created_at": _iso(r["updated_at"]),
        }
        for r in rows
    ]
    return JSONResponse(
        {
            "code": 0,
            "data": {"items": items, "total": total, "page": page, "page_size": page_size, "summary": summary},
        }
    )


@router.get("/errors/{log_id}")
async def internal_error_detail(
    request: Request,
    log_id: int,
    x_internal_token: str | None = Header(default=None, alias="X-Internal-Token"),
) -> JSONResponse:
    err = _check_internal_token(request, x_internal_token)
    if err is not None:
        return err

    db: DatabasePool = request.app.state.db
    async with db.connection() as conn:
        row = await conn.fetchrow(
            """
            SELECT d.*, e.reserve_no, e.biz_id, e.trace_id, e.raw_body, e.decoded_msg, e.headers
            FROM gw.deliveries d
            JOIN gw.events e ON e.event_id = d.event_id
            WHERE d.delivery_id = $1
            """,
            log_id,
        )
        if row is None:
            return JSONResponse({"code": 404, "msg": "错误日志不存在"}, status_code=404)

    return JSONResponse(
        {
            "code": 0,
            "data": {
                "log_id": row["delivery_id"],
                "event_id": row["event_id"],
                "event_key": row["event_key"],
                "msg_id": row["msg_id"],
                "reserve_no": row["reserve_no"] or row["biz_id"],
                "ingress": "GATEWAY",
                "stage": f"gateway->{row['target_name']}",
                "error_code": row["last_error_code"],
                "error_message": row["last_error_message"],
                "retryable": row["status"] != "DEAD_LETTER",
                "attempt": row["attempts"],
                "trace_id": row["trace_id"],
                "created_at": _iso(row["updated_at"]),
                "stage_timings": None,
                "raw_body": _parse_json(row["raw_body"]),
                "decoded_msg": _parse_json(row["decoded_msg"]),
                "headers": _parse_json(row["headers"]),
            },
        }
    )
