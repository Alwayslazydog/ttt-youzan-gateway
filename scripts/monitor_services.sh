#!/usr/bin/env bash
# 河源 ECS 三服务（网关 8070 / 预约 8080 / 交付 8090）+ 磁盘/内存 5 分钟巡检脚本
# 异常时直推飞书群机器人告警；建议 crontab：*/5 * * * * /opt/ttt-youzan-gateway/scripts/monitor_services.sh
set -euo pipefail

FEISHU_WEBHOOK="${FEISHU_MONITOR_WEBHOOK:-${FEISHU_ALERT_WEBHOOK:-}}"
FEISHU_SECRET="${FEISHU_MONITOR_SECRET:-}"
DISK_THRESHOLD="${DISK_THRESHOLD:-80}"
MEM_THRESHOLD="${MEM_THRESHOLD:-85}"
CHECK_DELIVERY="${CHECK_DELIVERY:-0}"
SECRETS_FILE="$(cd "$(dirname "$0")/.." && pwd)/config/secrets.yaml"

# 未显式传环境变量时，自动从本机 chmod 600 的 config/secrets.yaml 读取生产告警机器人（避免在 crontab 暴露明文 URL）
if [[ -z "${FEISHU_WEBHOOK}" && -f "${SECRETS_FILE}" ]]; then
  read -r FEISHU_WEBHOOK FEISHU_SECRET < <(python3 - "${SECRETS_FILE}" <<'PY'
import sys, yaml
d = yaml.safe_load(open(sys.argv[1], encoding="utf-8")) or {}
print(d.get("feishu_alert_webhook_prod") or "", d.get("feishu_alert_secret_prod") or "")
PY
  ) || true
fi

ALERTS=()

check_http() {
  local name="$1"
  local url="$2"
  if ! curl -fsS --max-time 3 "$url" >/dev/null 2>&1; then
    ALERTS+=("服务探活失败: ${name} (${url})")
  fi
}

check_http "ttt-youzan-gateway(prod)" "http://127.0.0.1:8070/health/ready"
check_http "ttt-reservation-service(prod)" "http://127.0.0.1:8080/health/ready"
if [[ "${CHECK_DELIVERY}" == "1" ]]; then
  check_http "ttt-delivery-service(prod)" "http://127.0.0.1:8090/health/ready"
fi

# Worker 可能在持续成功地处理补发，HTTP 探活无法发现实时事件积压。
LIVE_LAG_THRESHOLD=${LIVE_LAG_THRESHOLD:-60}
if LIVE_LAG=$(timeout 12 docker exec -i ttt-youzan-gateway-prod-gateway-api-1 python - <<'PYTHON'
import asyncio, asyncpg
from gateway.config import get_settings
from gateway.db import normalize_pg_dsn

async def main():
    s = get_settings()
    conn = await asyncpg.connect(normalize_pg_dsn(s.database_url), ssl=s.database_ssl or None, command_timeout=5)
    try:
        print(await conn.fetchval("""
            SELECT COALESCE(EXTRACT(EPOCH FROM NOW() - MIN(created_at))::int, 0)
            FROM gw.deliveries
            WHERE NOT is_backfill AND status IN ('PENDING', 'DELIVERING', 'RETRY_WAIT')
        """))
    finally:
        await conn.close()

asyncio.run(main())
PYTHON
); then
  if (( LIVE_LAG >= LIVE_LAG_THRESHOLD )); then
    ALERTS+=("网关实时投递积压，最早未完成任务已等待 ${LIVE_LAG} 秒，阈值 ${LIVE_LAG_THRESHOLD} 秒")
  fi
else
  ALERTS+=("网关实时投递积压检查失败")
fi

DISK_PCT="$(df -P / | awk 'NR==2 {gsub("%",""); print $5}')"
if [[ -n "${DISK_PCT}" && "${DISK_PCT}" -ge "${DISK_THRESHOLD}" ]]; then
  ALERTS+=("ECS 根磁盘使用率告警: ${DISK_PCT}% >= ${DISK_THRESHOLD}%")
fi

if command -v free >/dev/null 2>&1; then
  MEM_PCT="$(free | awk '/Mem:/ {printf("%d", ($3/$2)*100)}')"
  if [[ -n "${MEM_PCT}" && "${MEM_PCT}" -ge "${MEM_THRESHOLD}" ]]; then
    ALERTS+=("ECS 内存使用率告警: ${MEM_PCT}% >= ${MEM_THRESHOLD}%")
  fi
fi

if [[ "${#ALERTS[@]}" -eq 0 ]]; then
  exit 0
fi

MSG="[河源 ECS 运维巡检告警] $(date '+%Y-%m-%d %H:%M:%S')\n"
for a in "${ALERTS[@]}"; do
  MSG="${MSG}- ${a}\n"
done
echo -e "${MSG}"

if [[ -n "${FEISHU_WEBHOOK}" ]]; then
  python3 - "${FEISHU_WEBHOOK}" "${FEISHU_SECRET}" "${MSG}" <<'PY'
import base64, hashlib, hmac, json, sys, time, urllib.request
url, secret, text = sys.argv[1], sys.argv[2], sys.argv[3]
payload = {"msg_type": "text", "content": {"text": text}}
if secret:
    ts = str(int(time.time()))
    s = "{}\n{}".format(ts, secret).encode("utf-8")
    payload["timestamp"] = ts
    payload["sign"] = base64.b64encode(hmac.new(s, b"", digestmod=hashlib.sha256).digest()).decode("ascii")
data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
urllib.request.urlopen(req, timeout=4).read()
PY
fi
exit 1
