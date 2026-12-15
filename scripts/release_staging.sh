#!/usr/bin/env bash
# 有赞统一事件网关 TEST（staging）本地一键发布脚本（安全打包排除 secrets.yaml，不触碰生产 8070）
# 用法：
#   ./scripts/release_staging.sh [--dry-run] [--skip-tests] [--git-pull]
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT_DIR}"

ECS_HOST="${ECS_HOST:-47.115.212.238}"
ECS_USER="${ECS_USER:-root}"
ECS_DIR="${ECS_DIR:-/opt/ttt-youzan-gateway}"
SSH_OPTS="${SSH_OPTS:--o ConnectTimeout=10}"

DRY_RUN="false"
SKIP_TESTS="false"
USE_GIT_PULL="false"
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN="true" ;;
    --skip-tests) SKIP_TESTS="true" ;;
    --git-pull) USE_GIT_PULL="true" ;;
    *) echo "[ERROR] 未知参数: $arg"; exit 2 ;;
  esac
done

CURRENT_BRANCH="$(git rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"
CURRENT_COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
echo "============================================================"
echo " 发布 TEST（staging）有赞网关 → 127.0.0.1:8071 (youzan_gateway_test)"
echo " local_branch=${CURRENT_BRANCH} commit=${CURRENT_COMMIT} remote=${ECS_USER}@${ECS_HOST}:${ECS_DIR}"
echo "============================================================"

if [[ "${SKIP_TESTS}" == "false" ]]; then
  echo "[1/4] 运行本地单测与脚本语法校验..."
  bash -n scripts/deploy_test.sh scripts/deploy_prod.sh scripts/monitor_services.sh
  PY_BIN="${ROOT_DIR}/../ttt-reservation-service/.venv/bin/python"
  [[ -x "${ROOT_DIR}/.venv/bin/python" ]] && PY_BIN="${ROOT_DIR}/.venv/bin/python"
  [[ ! -x "${PY_BIN}" ]] && PY_BIN="$(command -v python3)"
  PYTHONPATH=src "${PY_BIN}" -m pytest -q
fi

SYNC_ITEMS=(Dockerfile docker-compose.yml docker-compose.ecs.yml pyproject.toml README.md config/app.yaml config/branch_profiles.yaml config/routes.yaml config/secrets.example.yaml deploy migrations scripts src)
if [[ "${DRY_RUN}" == "true" ]]; then
  echo "[DRY-RUN OK] 将同步：${SYNC_ITEMS[*]} 并执行 ./scripts/deploy_test.sh"
  exit 0
fi

# shellcheck disable=SC2086
if [[ "${USE_GIT_PULL}" == "true" ]]; then
  echo "[2/4] 远端拉取最新代码..."
  ssh ${SSH_OPTS} "${ECS_USER}@${ECS_HOST}" "mkdir -p '${ECS_DIR}' && cd '${ECS_DIR}' && git fetch origin && git reset --hard origin/${CURRENT_BRANCH}"
else
  echo "[2/4] 安全打包上传代码至 ${ECS_USER}@${ECS_HOST}:${ECS_DIR}（排除 config/secrets.yaml）..."
  ssh ${SSH_OPTS} "${ECS_USER}@${ECS_HOST}" "mkdir -p '${ECS_DIR}'"
  COPYFILE_DISABLE=1 tar --exclude='config/secrets.yaml' --exclude='__pycache__' --exclude='*.pyc' --exclude='.DS_Store' --exclude='._*' -cf - "${SYNC_ITEMS[@]}" \
    | ssh ${SSH_OPTS} "${ECS_USER}@${ECS_HOST}" "tar xf - -C '${ECS_DIR}' && find '${ECS_DIR}' -name '._*' -delete && chmod +x '${ECS_DIR}'/scripts/*.sh"
fi

echo "[3/4] 远端执行测试网关部署..."
# shellcheck disable=SC2086
ssh ${SSH_OPTS} "${ECS_USER}@${ECS_HOST}" "cd '${ECS_DIR}' && ./scripts/deploy_test.sh"

echo "[4/4] 测试网关验收完成！"
