#!/usr/bin/env bash
# 有赞统一事件网关 PROD（生产）本地一键发布脚本（安全门禁 + 排除 secrets.yaml）
# 用法：
#   ./scripts/release_prod.sh [--dry-run] [--yes] [--skip-tests] [--git-pull]
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT_DIR}"

ECS_HOST="${ECS_HOST:-47.115.212.238}"
ECS_USER="${ECS_USER:-root}"
ECS_DIR="${ECS_DIR:-/opt/ttt-youzan-gateway}"
SSH_OPTS="${SSH_OPTS:--o ConnectTimeout=10}"

DRY_RUN="false"
SKIP_TESTS="false"
AUTO_YES="false"
USE_GIT_PULL="false"
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN="true" ;;
    --skip-tests) SKIP_TESTS="true" ;;
    --yes) AUTO_YES="true" ;;
    --git-pull) USE_GIT_PULL="true" ;;
    *) echo "[ERROR] 未知参数: $arg"; exit 2 ;;
  esac
done

CURRENT_BRANCH="$(git rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"
CURRENT_COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
echo "============================================================"
echo " 发布 PROD（生产）有赞网关 → 127.0.0.1:8070 (youzan_gateway)"
echo " local_branch=${CURRENT_BRANCH} commit=${CURRENT_COMMIT} remote=${ECS_USER}@${ECS_HOST}:${ECS_DIR}"
echo "============================================================"

if [[ "${CURRENT_BRANCH}" != "main" ]]; then
  echo "[ERROR] 生产发布必须在 main 分支执行，当前分支为 '${CURRENT_BRANCH}'。"
  exit 1
fi
if [[ -n "$(git status --porcelain 2>/dev/null || true)" ]]; then
  echo "[ERROR] 检测到未提交改动，请先 commit："
  git status --short
  exit 1
fi

if [[ "${SKIP_TESTS}" == "false" ]]; then
  echo "[1/5] 运行本地单测与脚本语法校验..."
  bash -n scripts/deploy_test.sh scripts/deploy_prod.sh scripts/monitor_services.sh
  PY_BIN="${ROOT_DIR}/../ttt-reservation-service/.venv/bin/python"
  [[ -x "${ROOT_DIR}/.venv/bin/python" ]] && PY_BIN="${ROOT_DIR}/.venv/bin/python"
  [[ ! -x "${PY_BIN}" ]] && PY_BIN="$(command -v python3)"
  PYTHONPATH=src "${PY_BIN}" -m pytest -q
fi

SYNC_ITEMS=(Dockerfile docker-compose.yml docker-compose.ecs.yml pyproject.toml README.md config/app.yaml config/branch_profiles.yaml config/routes.yaml config/secrets.example.yaml deploy migrations scripts src)
if [[ "${DRY_RUN}" == "true" ]]; then
  echo "[DRY-RUN OK] 将同步：${SYNC_ITEMS[*]} 并执行 ./scripts/deploy_prod.sh"
  exit 0
fi

if [[ "${AUTO_YES}" != "true" ]]; then
  read -r -p "即将发布 commit=${CURRENT_COMMIT} 至生产网关（127.0.0.1:8070），输入 RELEASE GATEWAY 确认: " CONFIRM
  if [[ "${CONFIRM}" != "RELEASE GATEWAY" ]]; then
    echo "[ABORT] 已取消发布。"
    exit 1
  fi
fi
echo "[2/5] 生产发布已确认。"

# shellcheck disable=SC2086
if [[ "${USE_GIT_PULL}" == "true" ]]; then
  echo "[3/5] 远端拉取 origin/main..."
  ssh ${SSH_OPTS} "${ECS_USER}@${ECS_HOST}" "cd '${ECS_DIR}' && git fetch origin main && git checkout main && git reset --hard origin/main"
else
  echo "[3/5] 安全打包上传代码至 ${ECS_USER}@${ECS_HOST}:${ECS_DIR}（排除 config/secrets.yaml）..."
  ssh ${SSH_OPTS} "${ECS_USER}@${ECS_HOST}" "mkdir -p '${ECS_DIR}'"
  COPYFILE_DISABLE=1 tar --exclude='config/secrets.yaml' --exclude='__pycache__' --exclude='*.pyc' --exclude='.DS_Store' --exclude='._*' -cf - "${SYNC_ITEMS[@]}" \
    | ssh ${SSH_OPTS} "${ECS_USER}@${ECS_HOST}" "tar xf - -C '${ECS_DIR}' && find '${ECS_DIR}' -name '._*' -delete && chmod +x '${ECS_DIR}'/scripts/*.sh"
fi

echo "[4/5] 远端执行生产网关部署..."
# shellcheck disable=SC2086
ssh ${SSH_OPTS} "${ECS_USER}@${ECS_HOST}" "cd '${ECS_DIR}' && ./scripts/deploy_prod.sh"

echo "[5/5] 生产网关发布与就绪验收完成！"
