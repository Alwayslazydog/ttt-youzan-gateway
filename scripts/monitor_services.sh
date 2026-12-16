#!/usr/bin/env bash
# 独立于网关 Worker 运行，服务停机时也能从宿主机发卡。
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONIOENCODING=utf-8 PYTHONDONTWRITEBYTECODE=1
exec python3 scripts/monitor_services.py "$@"
