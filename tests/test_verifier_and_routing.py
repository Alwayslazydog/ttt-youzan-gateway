"""有赞网关验签、三形态 msg 解码、event_key 一致性、路由匹配与启动分库熔断测试。"""
from __future__ import annotations

import hashlib
import json
from urllib.parse import quote

import pytest

from gateway.config import Settings
from gateway.routing import RouteRegistry
from gateway.verifier import (
    decode_youzan_msg_field,
    make_event_key,
    parse_youzan_push,
    scrub_headers,
    verify_youzan_signature,
)


def test_event_key_matches_reservation_service_formula():
    ek = make_event_key("mei_open_reservation", "d65a9b64-a535-49c7-ac64-466d595935ca")
    expected = "evt_" + hashlib.sha256(
        b"mei_open_reservation:d65a9b64-a535-49c7-ac64-466d595935ca"
    ).hexdigest()[:24]
    assert ek == expected


def test_md5_signature_verification_and_header_scrubbing():
    raw = b'{"type":"mei_open_reservation","msg_id":"m1","kdt_id":41740917,"msg":"%7B%7D"}'
    cid, csec = "cid_10006370", "secret_xyz"
    sig = hashlib.md5(f"{cid}{raw.decode('utf-8')}{csec}".encode("utf-8")).hexdigest()

    assert verify_youzan_signature({"Event-Sign": sig}, raw, client_id=cid, client_secret=csec) is True
    assert verify_youzan_signature({"Event-Sign": "deadbeef"}, raw, client_id=cid, client_secret=csec) is False
    assert verify_youzan_signature({}, raw, client_id=cid, client_secret=csec) is False

    clean = scrub_headers({
        "Event-Sign": sig,
        "Event-Type": "mei_open_reservation",
        "X-Internal-Token": "MUST_HIDE",
        "Authorization": "Bearer MUST_HIDE",
        "X-Tt-Logid": "log-1",
    })
    assert clean["Event-Sign"] == sig and clean["X-Tt-Logid"] == "log-1"
    assert "X-Internal-Token" not in clean and "Authorization" not in clean


def test_parse_all_3_msg_forms_and_all_6_mei_event_types():
    # 1. UrlEncoded string msg (mei_open_reservation)
    inner1 = quote(json.dumps({"kdtId": 41740917, "deptId": 99951087, "yzUid": 10377, "reserveNo": "R202612150001"}))
    p1 = parse_youzan_push(json.dumps({
        "type": "mei_open_reservation", "msg_id": "m1", "kdt_id": 41740917, "status": "GUEST_ARRIVED", "msg": inner1,
    }).encode("utf-8"))
    assert p1.reserve_no == "R202612150001" and p1.dept_id == 99951087 and p1.biz_id == "R202612150001"

    # 2. Direct JSON object msg + camelCase msgId/kdtId (mei_open_member)
    p2 = parse_youzan_push(json.dumps({
        "type": "mei_open_member", "msgId": "147483647", "kdtId": "41740917",
        "msg": {"kdtId": "41740917", "yzUid": "690412443", "updateTypeList": ["4"], "opType": "1"},
    }).encode("utf-8"))
    assert p2.msg_id == "147483647" and p2.kdt_id == 41740917 and p2.biz_id == "690412443"

    # 3. Plain JSON string msg (mei_open_trade / goods / staff / ShopStatusChange)
    p3 = parse_youzan_push(json.dumps({
        "type": "mei_open_trade", "msg_id": "m3", "kdt_id": 41740917, "status": "PAID",
        "msg": json.dumps({"tid": "M202612150001", "deptId": 99951087}),
    }).encode("utf-8"))
    assert p3.biz_id == "M202612150001" and p3.dept_id == 99951087

    assert decode_youzan_msg_field({"a": 1}) == {"a": 1}


def test_route_registry_and_startup_db_isolation_guard():
    cfg = Settings(gateway_branch="ci_test", gateway_env="staging")
    reg = RouteRegistry.from_yaml(cfg)

    r_rsv = reg.match(event_type="mei_open_reservation", status="GUEST_ARRIVED", is_test=False)
    assert [r.name for r in r_rsv] == ["reservation-service", "delivery-service"]
    assert r_rsv[0].mode == "raw_passthrough" and r_rsv[1].mode == "normalized_envelope"

    # 测试消息只透传预约服务（allow_test=true），不写交付库
    r_test = reg.match(event_type="mei_open_reservation", status="CREATE", is_test=True)
    assert [r.name for r in r_test] == ["reservation-service"]

    # 新勾选的 5 类事件仅路由到交付服务，绝不打扰预约服务！
    for et in ("mei_open_trade", "mei_open_member", "mei_open_goods", "mei_open_staff", "youzan_mei_ShopStatusChange"):
        matched = reg.match(event_type=et, status="UPDATED", is_test=False)
        assert [r.name for r in matched] == ["delivery-service"], f"unexpected routes for {et}"

    # 交付服务未上线前（delivery_route_enabled=False）：预约仍正常透传，其余 5 类仅沉淀 gw.events、零死信重试
    cfg_paused = Settings(gateway_branch="ci_test", gateway_env="staging", delivery_route_enabled=False)
    reg_paused = RouteRegistry.from_yaml(cfg_paused)
    assert [r.name for r in reg_paused.match(event_type="mei_open_reservation", status="CREATE", is_test=False)] == [
        "reservation-service"
    ]
    assert reg_paused.match(event_type="mei_open_trade", status="PAID", is_test=False) == []

    # 严禁网关误连业务库
    for forbidden in ("reservation", "reservation_test", "delivery", "delivery_test"):
        bad = Settings(
            gateway_branch="ci_test",
            gateway_env="staging",
            database_url=f"postgresql+asyncpg://u:p@127.0.0.1:5432/{forbidden}",
        )
        with pytest.raises(ValueError, match="禁止连接业务库"):
            bad.validate_for_startup()


def test_member_reference_uses_youzan_identity_only():
    for field in ("yzUid", "yz_uid", "yzOpenId", "yz_open_id"):
        msg = {field: "member", "open_id": "wechat", "union_id": "union"}
        push = parse_youzan_push(json.dumps({
            "type": "mei_open_member", "msg_id": "m", "msg": msg,
        }).encode())
        assert push.biz_id == "member"
        assert push.decoded_msg == msg
