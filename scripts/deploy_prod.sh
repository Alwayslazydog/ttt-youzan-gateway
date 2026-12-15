#!/usr/bin/env bash
# 有赞统一事件网关 PROD（生产）一键部署脚本
# 分支：main -> 环境：prod -> 数据库：youzan_gateway -> 端口：127.0.0.1:8070
set -euo pipefail

cd "$(dirname "$0")/.."

export GATEWAY_BRANCH="main"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-ttt-youzan-gateway-prod}"
export GATEWAY_PORT="${GATEWAY_PORT:-8070}"
export GATEWAY_DOCKER_SUBNET="${GATEWAY_DOCKER_SUBNET:-10.88.10.0/24}"
export DOCKER_BRIDGE_IP="${DOCKER_BRIDGE_IP:-$(docker network inspect bridge -f '{{(index .IPAM.Config 0).Gateway}}' 2>/dev/null || echo 172.17.0.1)}"
COMPOSE_FILES=(-f docker-compose.yml -f docker-compose.ecs.yml)

ACTION="deploy"
for arg in "$@"; do
  case "$arg" in
    --status) ACTION="status" ;;
    *) echo "未知参数: $arg（支持 --status）"; exit 2 ;;
  esac
done

if [[ "${ACTION}" == "status" ]]; then
  docker compose "${COMPOSE_FILES[@]}" ps
  curl -sS "http://127.0.0.1:${GATEWAY_PORT}/health/ready" || echo "（生产网关未运行）"
  echo ""
  exit 0
fi

if [[ ! -f config/secrets.yaml ]]; then
  echo "[ERROR] 缺少 config/secrets.yaml（chmod 600）"
  exit 1
fi
chmod 600 config/secrets.yaml

echo "[1/5] 构建生产有赞网关镜像..."
docker compose "${COMPOSE_FILES[@]}" build

echo "[2/5] 初始化生产库 youzan_gateway 与校验..."
docker compose "${COMPOSE_FILES[@]}" run --rm gateway-api python scripts/init_db.py

echo "[3/5] 生产上线前强校验..."
docker compose "${COMPOSE_FILES[@]}" run --rm gateway-api python scripts/preflight.py

echo "[4/5] 启动生产 gateway-api (127.0.0.1:${GATEWAY_PORT}) 与 gateway-worker..."
docker compose "${COMPOSE_FILES[@]}" up -d gateway-api gateway-worker

echo "[5/5] 等待生产网关就绪..."
READY=0
for i in $(seq 1 20); do
  if curl -fsS "http://127.0.0.1:${GATEWAY_PORT}/health/ready" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 1
done
if [[ "${READY}" != "1" ]]; then
  echo "[ERROR] 生产网关 20s 内未就绪："
  docker compose "${COMPOSE_FILES[@]}" logs --tail=40 gateway-api || true
  exit 1
fi
curl -fsS "http://127.0.0.1:${GATEWAY_PORT}/health/ready"
echo ""
echo "[VERIFY] 校验 Docker 网桥地址（供预约容器 host.docker.internal:${GATEWAY_PORT} 透明代理）..."
curl -fsS "http://${DOCKER_BRIDGE_IP}:${GATEWAY_PORT}/health/live"
echo ""
docker compose "${COMPOSE_FILES[@]}" ps
echo "[DONE] PROD（生产）有赞网关部署完成！"
