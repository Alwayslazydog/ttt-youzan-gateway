#!/usr/bin/env bash
# 河源 ECS 三服务（网关 8070 / 预约 8080 / 交付 8090）+ 磁盘/内存 5 分钟巡检脚本
# 异常时直推飞书群机器人告警；建议 crontab：*/5 * * * * /opt/ttt-youzan-gateway/scripts/monitor_services.sh
set -euo pipefail

FEISHU_WEBHOOK="${FEISHU_MONITOR_WEBHOOK:-${FEISHU_ALERT_WEBHOOK:-}}"
DISK_THRESHOLD="${DISK_THRESHOLD:-80}"
MEM_THRESHOLD="${MEM_THRESHOLD:-85}"
CHECK_DELIVERY="${CHECK_DELIVERY:-0}"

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
  python3 - "${FEISHU_WEBHOOK}" "${MSG}" <<'PY'
import json, sys, urllib.request
url, text = sys.argv[1], sys.argv[2]
data = json.dumps({"msg_type": "text", "content": {"text": text}}, ensure_ascii=False).encode("utf-8")
req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"})
urllib.request.urlopen(req, timeout=4).read()
PY
fi
exit 1
