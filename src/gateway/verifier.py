"""有赞回调 MD5 验签、三形态 msg 兼容解码与确定性 event_key 生成。

完全兼容 ttt-reservation-service 约定：
- 验签主线：Event-Sign == MD5(client_id + raw_request_body + client_secret)（常量时间比较）；
- event_key == 'evt_' + sha256(f'{event_type}:{msg_id}')[:24]（与预约服务 reservation_data_change_logs 100% 一致）；
- 兼容有赞 6 类美业消息的不同 msg 形态（UrlEncoded 字符串 / 原始 JSON 字符串 / 直接 JSON 对象）及蛇形/驼峰外层键名。
"""
from __future__ import annotations

import hashlib
import hmac
import json
from dataclasses import dataclass
from typing import Any, Mapping
from urllib.parse import unquote

SCRUB_HEADER_EXACT: frozenset[str] = frozenset(
    {
        "authorization",
        "cookie",
        "x-internal-token",
        "x-gateway-token",
        "x-feishu-validate-token",
        "x-feishu-recovery-token",
    }
)


def make_event_key(event_type: str, msg_id: str) -> str:
    digest = hashlib.sha256(f"{event_type}:{msg_id}".encode("utf-8")).hexdigest()
    return f"evt_{digest[:24]}"


def scrub_headers(headers: Mapping[str, str]) -> dict[str, str]:
    out: dict[str, str] = {}
    for k, v in headers.items():
        kl = k.lower()
        if kl in SCRUB_HEADER_EXACT or "secret" in kl:
            continue
        out[k] = v
    return out


def verify_youzan_signature(
    headers: Mapping[str, str],
    raw_body: bytes,
    *,
    client_id: str,
    client_secret: str,
    mode: str = "raw",
) -> bool:
    if not client_id or not client_secret:
        return False
    provided = ""
    for k, v in headers.items():
        if k.lower() == "event-sign":
            provided = v.strip().lower()
            break
    if not provided:
        return False

    body_text = raw_body.decode("utf-8", errors="replace")
    candidates = [body_text]
    if mode == "decode_then_raw":
        candidates.append(unquote(body_text))

    for entity in candidates:
        expected = hashlib.md5(f"{client_id}{entity}{client_secret}".encode("utf-8")).hexdigest().lower()
        if hmac.compare_digest(expected, provided):
            return True
    return False


def decode_youzan_msg_field(msg_val: Any) -> dict[str, Any]:
    """兼容 UrlEncode 字符串、普通 JSON 字符串与直接 JSON dict 三种有赞美业 msg 形态。"""
    if isinstance(msg_val, dict):
        return dict(msg_val)
    if not isinstance(msg_val, str) or not msg_val.strip():
        return {}

    text = msg_val.strip()
    for candidate in (text, unquote(text)):
        try:
            parsed = json.loads(candidate)
            if isinstance(parsed, dict):
                return parsed
            return {"value": parsed}
        except ValueError:
            continue
    return {"raw": text}


def _to_int(val: Any) -> int | None:
    if val in (None, "", "-"):
        return None
    try:
        return int(str(val).strip())
    except ValueError:
        return None


def _to_bool(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    return str(val or "").strip().lower() in ("true", "1", "yes")


@dataclass(frozen=True)
class ParsedYouzanPush:
    event_key: str
    event_type: str
    msg_id: str
    kdt_id: int
    dept_id: int | None
    biz_id: str | None
    reserve_no: str | None
    status: str | None
    version: int | None
    send_count: int | None
    is_test: bool
    raw_obj: dict[str, Any]
    decoded_msg: dict[str, Any]


def parse_youzan_push(raw_body: bytes, *, header_event_type: str | None = None) -> ParsedYouzanPush:
    raw_obj = json.loads(raw_body.decode("utf-8"))
    if not isinstance(raw_obj, dict):
        raise ValueError("有赞推送正文必须是 JSON 对象")

    event_type = str(raw_obj.get("type") or header_event_type or "").strip()
    if not event_type:
        raise ValueError("缺少事件类型 type")

    msg_id = str(raw_obj.get("msg_id") or raw_obj.get("msgId") or "").strip()
    outer_id = str(raw_obj.get("id") or "").strip() or None
    if not msg_id:
        # 极少数测试消息若缺 msg_id，按原始报文哈希生成稳定去重键
        msg_id = f"hash_{hashlib.sha256(raw_body).hexdigest()[:24]}"

    decoded = decode_youzan_msg_field(raw_obj.get("msg"))
    kdt_id = _to_int(raw_obj.get("kdt_id") or raw_obj.get("kdtId") or decoded.get("kdtId") or decoded.get("kdt_id")) or 0
    dept_id = _to_int(
        decoded.get("deptId")
        or decoded.get("dept_id")
        or decoded.get("node_kdt_id")
        or decoded.get("shopId")
        or decoded.get("shop_id")
    )
    reserve_no = (
        str(decoded.get("reserveNo") or decoded.get("reserve_no") or "").strip()
        or (outer_id if event_type == "mei_open_reservation" else None)
    )
    biz_id = (
        reserve_no
        or str(
            decoded.get("tid")
            or decoded.get("orderNo")
            or decoded.get("order_no")
            or decoded.get("yzUid")
            or decoded.get("yz_uid")
            or decoded.get("yz_open_id")
            or decoded.get("yzOpenId")
            or decoded.get("itemId")
            or decoded.get("item_id")
            or decoded.get("goodsId")
            or decoded.get("staffId")
            or decoded.get("staff_id")
            or outer_id
            or (dept_id if dept_id is not None else "")
        ).strip()
        or None
    )

    status = str(raw_obj.get("status") or decoded.get("status") or "").strip() or None
    return ParsedYouzanPush(
        event_key=make_event_key(event_type, msg_id),
        event_type=event_type,
        msg_id=msg_id,
        kdt_id=kdt_id,
        dept_id=dept_id,
        biz_id=biz_id,
        reserve_no=reserve_no,
        status=status,
        version=_to_int(raw_obj.get("version")),
        send_count=_to_int(raw_obj.get("sendCount") or raw_obj.get("send_count")),
        is_test=_to_bool(raw_obj.get("test")),
        raw_obj=raw_obj,
        decoded_msg=decoded,
    )
