"""Shared by the ECS host (Python 3.6) and gateway. Only render allowlisted fields."""
import base64
import hashlib
import hmac
import time
from datetime import datetime, timedelta, timezone

CST = timezone(timedelta(hours=8))
TARGETS = {"reservation-service": "预约服务", "delivery-service": "交付服务"}
EVENTS = {
    "mei_open_reservation": "预约", "mei_open_trade": "交易", "mei_open_member": "会员",
    "mei_open_goods": "商品", "mei_open_staff": "员工", "youzan_mei_ShopStatusChange": "店铺",
}


def clock(value):
    if not value:
        return "未知"
    return datetime.fromtimestamp(float(value), CST).strftime("%Y-%m-%d %H:%M:%S")


def build_feishu_bot_sign(timestamp, secret):
    key = "{}\n{}".format(timestamp, secret).encode()
    return base64.b64encode(hmac.new(key, digestmod=hashlib.sha256).digest()).decode()


def signed(body, secret):
    if not secret:
        return body
    ts = int(time.time())
    return dict(body, timestamp=str(ts), sign=build_feishu_bot_sign(ts, secret))


def accepted(response):
    # Both Feishu response variants are used. Unknown or conflicting responses must retry.
    return (isinstance(response, dict) and ("code" in response or "StatusCode" in response)
            and all(str(response.get(k, 0)) == "0" for k in ("code", "StatusCode")))


def card(title, impact, details, action, color="red", env="prod", now=None):
    env_name = "生产" if env == "prod" else "测试"
    def block(text):
        return {"tag": "div", "text": {"tag": "plain_text", "content": text}}
    return {"msg_type": "interactive", "card": {
        "config": {"wide_screen_mode": True},
        "header": {"template": color, "title": {"tag": "plain_text", "content": "【{}】{}".format(env_name, title)}},
        "elements": [
            block(impact), {"tag": "hr"}, block("\n".join(details)), block(action),
            {"tag": "note", "elements": [{"tag": "plain_text", "content":
                "通透堂 · 有赞网关  |  {} 北京时间".format(clock(now or time.time()))}]},
        ],
    }}


def problem(code, http):
    if http:
        reason = {401: "鉴权未通过", 403: "访问被拒绝", 404: "接口不存在", 429: "下游限流"}.get(http)
        return "HTTP {} · {}".format(http, reason or ("下游服务异常" if http >= 500 else "下游未接受请求"))
    return {"ConnectError": "连接失败", "ReadTimeout": "等待响应超时", "ConnectTimeout": "连接超时",
            "WriteTimeout": "发送超时", "PoolTimeout": "等待连接超时",
            "RemoteProtocolError": "下游连接异常中断"}.get(code, "请求异常，未收到有效响应")


def outbox_card(row, payload):
    first, last = clock(row["first_seen_at"].timestamp()), clock(row["last_seen_at"].timestamp())
    details = ["首次异常  " + first, "最近异常  {}  ·  共 {} 次".format(last, row["occurrence_count"])]
    if "target" not in payload:
        return card("有赞回调验签失败", "网关已拒绝该回调，业务服务未收到这条事件。",
                    details + ["错误  HTTP 403 · Event-Sign 校验失败", "告警编号  #{}".format(row["id"])],
                    "检查回调来源、签名配置和原始请求体是否被改写。", "orange", row["env"])
    target = TARGETS.get(payload["target"], "下游服务")
    business = "到店" if payload.get("status") == "GUEST_ARRIVED" else EVENTS.get(payload.get("event_type"), "业务")
    dead = row["severity"] == "CRITICAL"
    scope = "历史补发" if payload.get("is_backfill") else "实时"
    reason = problem(payload.get("error_code"), payload.get("http_status"))
    title = "{}{}事件转发{} · {}".format(scope, business, "已停止重试" if dead else "失败", target)
    impact = "预约同步和飞书写表可能延迟。" if payload["target"] == "reservation-service" else "交付数据同步可能延迟。"
    details += [
        "路径  有赞网关 → " + target,
        "最近样本  事件 #{}  ·  投递 #{}".format(payload["event_id"], row["delivery_id"]),
        "事件接收  " + clock(payload.get("received_at")),
        "失败尝试  第 {} 次  ·  耗时 {} ms".format(payload["attempts"], payload.get("duration_ms", "未知")),
        "已进入死信队列" if dead else "计划重试  " + clock(payload.get("next_retry_at")),
    ]
    action = "按事件 ID 查网关错误日志，修复后核对死信并补投。" if dead else "按事件 ID 查网关错误日志和下游服务状态，自动重试期间无需手工重放。"
    return card(title, reason + "。 " + impact, details, action, "red" if dead else "orange", row["env"])


def backlog_card(row, threshold, now):
    target = TARGETS.get(row["target"], "下游服务")
    impact = ("到店写表可能延迟，队列中有 {} 条到店事件。".format(row["arrived"])
              if row["target"] == "reservation-service" else "交付服务的业务数据同步可能延迟。")
    details = [
        "最早入队  {}  ·  已等 {} 秒".format(clock(row["oldest"]), row["lag"]),
        "队列  未尝试 {}  ·  投递中 {}  ·  等待重试 {}".format(row["waiting"], row["sending"], row["retry"]),
        "最早事件  #{}  ·  {}  ·  已尝试 {} 次".format(row["event_id"], row["status"], row["attempts"]),
        "最近成功投递  " + clock(row["last_success"]),
        "历史补发未完成 {} 条，未计入实时积压".format(row["history"]),
    ]
    if row["error"]:
        details.append("最早事件错误  " + problem(row["error"], row["http"]))
    return card("实时投递积压 · {} · {} 条".format(target, row["total"]),
                "网关向{}投递超出 {} 秒阈值。{}".format(target, threshold, impact),
                details, "检查网关 Worker、下游响应和补发占用情况，按事件 ID 核对投递记录。", now=now)
