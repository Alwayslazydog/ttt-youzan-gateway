"""ECS production watchdog. Keep compatible with the host's Python 3.6."""
import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from gateway.alert_cards import accepted, backlog_card, card, clock, signed, TARGETS

SERVICES = {
    8070: ("有赞网关", "有赞回调接收和转发可能中断，预约与交易同步可能延迟。", "网关 API、数据库连接及发布日志"),
    8080: ("预约服务", "预约回调可能无法处理，到店写表可能延迟。", "预约 API、数据库及 Redis"),
    8090: ("交付服务", "交付侧的订单和预约数据同步可能延迟。", "交付 API 和数据库连接"),
}
STATE = Path("/var/lib/ttt-youzan-gateway/monitor.json")


def probe(port):
    try:
        with urllib.request.urlopen("http://127.0.0.1:{}/health/ready".format(port), timeout=3) as resp:
            return None if resp.status == 200 else "HTTP {}".format(resp.status)
    except urllib.error.HTTPError as exc:
        return "HTTP {}".format(exc.code)
    except (socket.timeout, TimeoutError):
        return "响应超时（3 秒）"
    except OSError as exc:
        reason = getattr(exc, "reason", exc)
        if isinstance(reason, ConnectionRefusedError):
            return "连接被拒绝"
        return "连接超时" if isinstance(reason, socket.timeout) else "连接失败"


def health_card(port, reason, now):
    name, impact, check = SERVICES[port]
    return card(name + "探活失败 · " + reason, impact,
                ["检测时间  " + clock(now), "河源 ECS  ·  127.0.0.1:{}  ·  GET /health/ready".format(port)],
                "检查{}，并核对同一时间的实时队列积压。".format(check), now=now)


def inspect_services(threshold, now):
    alerts = {}
    for port in SERVICES:
        if port == 8090 and os.getenv("CHECK_DELIVERY", "1") != "1":
            continue
        reason = probe(port)
        if reason:
            alerts["health-{}".format(port)] = health_card(port, reason, now)
    try:
        data = subprocess.check_output(
            ["docker", "exec", "-i", "ttt-youzan-gateway-prod-gateway-api-1", "python", "-", str(threshold)],
            input=(ROOT / "scripts/queue_snapshot.py").read_bytes(), timeout=12, stderr=subprocess.DEVNULL)
        report = json.loads(data)
        for row in report["queues"]:
            alerts["queue-" + row["target"]] = backlog_card(row, threshold, now)
        if report["unsent"]:
            alerts["outbox"] = card("网关告警发送异常", "部分转发错误可能未通知到群。",
                ["逾期或发送失败  {} 条".format(report["unsent"])],
                "检查网关告警队列、机器人签名和飞书返回码。", now=now)
    except (OSError, subprocess.SubprocessError, ValueError, KeyError) as exc:
        alerts["snapshot"] = card("实时投递巡检失败", "无法确认预约和交付队列是否正常。",
            ["检测时间  " + clock(now), "错误类型  " + type(exc).__name__],
            "检查网关 API 容器、网关数据库和巡检脚本。", now=now)
    disk = shutil.disk_usage("/")
    usage = {"磁盘": round(100 * disk.used / (disk.used + disk.free))}
    if Path("/proc/meminfo").exists():
        info = {line.split(":")[0]: int(line.split()[1]) for line in Path("/proc/meminfo").read_text().splitlines()}
        usage["内存"] = round(100 * (1 - info["MemAvailable"] / info["MemTotal"]))
    for name, value in usage.items():
        limit = int(os.getenv("DISK_THRESHOLD", "80") if name == "磁盘" else os.getenv("MEM_THRESHOLD", "85"))
        if value >= limit:
            alerts[name] = card("河源 ECS {}使用率过高".format(name), "服务响应和事件转发可能变慢。",
                ["当前使用率 {}%  ·  阈值 {}%".format(value, limit)], "检查容器资源、日志和宿主机容量。", now=now)
    return alerts


def post(body):
    url = os.getenv("FEISHU_MONITOR_WEBHOOK") or os.getenv("FEISHU_ALERT_WEBHOOK")
    secret = os.getenv("FEISHU_MONITOR_SECRET")
    if not url:
        import yaml
        config = yaml.safe_load((ROOT / "config/secrets.yaml").read_text(encoding="utf8"))
        url = config["feishu_alert_webhook_prod"]
        secret = secret or config.get("feishu_alert_secret_prod")
    req = urllib.request.Request(url, data=json.dumps(signed(body, secret)).encode(),
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=4) as resp:
        return resp.status == 200 and accepted(json.loads(resp.read()))


def notifications(alerts, state, now):
    for key, body in alerts.items():
        if key not in state or now - state[key]["sent"] >= 600:
            yield key, body
    for key, previous in list(state.items()):
        if key in alerts:
            continue
        if "snapshot" in alerts and (key.startswith("queue-") or key == "outbox"):
            continue  # 状态不可观测时严禁误报恢复
        if key.startswith("queue-"):
            title = TARGETS.get(key[6:], "下游服务") + "实时积压已低于阈值"
        elif key.startswith("health-"):
            title = SERVICES[int(key[7:])][0] + "探活已恢复"
        else:
            title = previous["title"] + " · 已解除"
        yield key, card(title, "本次巡检未再触发该项告警。",
            ["首次告警  " + clock(previous["first"]), "恢复检测  " + clock(now)],
            "如涉及业务延迟，请核对受影响事件的最终写入结果。", "green", now=now)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="只检查，不推送或修改状态")
    args = parser.parse_args()
    now = int(time.time())
    alerts = inspect_services(int(os.getenv("LIVE_LAG_THRESHOLD", "60")), now)
    if args.dry_run:
        print(json.dumps(alerts, ensure_ascii=False))
        return int(bool(alerts))
    state = json.loads(STATE.read_text()) if STATE.exists() else {}
    failed = False
    for key, body in list(notifications(alerts, state, now)):
        print(clock(now), key, json.dumps(body, ensure_ascii=False), flush=True)
        try:
            if not post(body):
                raise RuntimeError("card rejected")
        except Exception as exc:
            print(clock(now), "Feishu send failed", type(exc).__name__, file=sys.stderr)
            failed = True
            continue
        if key in alerts:
            state[key] = {"first": state.get(key, {}).get("first", now), "sent": now,
                          "title": body["card"]["header"]["title"]["content"].split("】", 1)[-1]}
        else:
            state.pop(key, None)
        STATE.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        tmp = STATE.with_suffix(".tmp")
        tmp.write_text(json.dumps(state))
        tmp.replace(STATE)
    return int(failed or bool(alerts))


if __name__ == "__main__":
    sys.exit(main())
