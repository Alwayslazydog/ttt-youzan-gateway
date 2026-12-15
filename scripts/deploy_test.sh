#!/usr/bin/env bash
# 有赞统一事件网关 TEST（staging）一键部署脚本
# 分支：ci_test -> 环境：staging -> 数据库：youzan_gateway_test -> 端口：127.0.0.1:8071
set -euo pipefail

cd "$(dirname "$0")/.."

export GATEWAY_BRANCH="ci_test"
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-ttt-youzan-gateway-test}"
export GATEWAY_PORT="${GATEWAY_PORT:-8071}"
export GATEWAY_DOCKER_SUBNET="${GATEWAY_DOCKER_SUBNET:-10.88.11.0/24}"
export DOCKER_BRIDGE_IP="${DOCKER_BRIDGE_IP:-$(docker network inspect bridge -f '{{(index .IPAM.Config 0).Gateway}}' 2>/dev/null || echo 172.17.0.1)}"
COMPOSE_FILES=(-f docker-compose.yml -f docker-compose.ecs.yml)

ACTION="deploy"
for arg in "$@"; do
  case "$arg" in
    --stop) ACTION="stop" ;;
    --status) ACTION="status" ;;
    *) echo "未知参数: $arg（支持 --stop / --status）"; exit 2 ;;
  esac
done

if [[ "${ACTION}" == "stop" ]]; then
  docker compose "${COMPOSE_FILES[@]}" down
  echo "[DONE] TEST（staging）有赞网关已停止回收。"
  exit 0
fi

if [[ "${ACTION}" == "status" ]]; then
  docker compose "${COMPOSE_FILES[@]}" ps
  curl -sS "http://127.0.0.1:${GATEWAY_PORT}/health/ready" || echo "（测试网关未运行）"
  echo ""
  exit 0
fi

if [[ ! -f config/secrets.yaml ]]; then
  echo "[ERROR] 缺少 config/secrets.yaml；请复制 config/secrets.example.yaml 并 chmod 600"
  exit 1
fi
chmod 600 config/secrets.yaml

echo "[1/5] 构建有赞网关容器镜像..."
docker compose "${COMPOSE_FILES[@]}" build

echo "[2/5] 初始化 youzan_gateway_test 建表与校验..."
docker compose "${COMPOSE_FILES[@]}" run --rm gateway-api python scripts/init_db.py

echo "[3/5] 上线前强校验（配置 / 密钥 / DB / OSS）..."
docker compose "${COMPOSE_FILES[@]}" run --rm gateway-api python scripts/preflight.py

echo "[4/5] 启动 gateway-api (127.0.0.1:${GATEWAY_PORT}) 与 gateway-worker..."
docker compose "${COMPOSE_FILES[@]}" up -d gateway-api gateway-worker

echo "[5/5] 等待服务就绪..."
READY=0
for i in $(seq 1 20); do
  if curl -fsS "http://127.0.0.1:${GATEWAY_PORT}/health/ready" >/dev/null 2>&1; then
    READY=1
    break
  fi
  sleep 1
done
if [[ "${READY}" != "1" ]]; then
  echo "[ERROR] 测试网关 20s 内未就绪："
  docker compose "${COMPOSE_FILES[@]}" logs --tail=40 gateway-api || true
  exit 1
fi
curl -fsS "http://127.0.0.1:${GATEWAY_PORT}/health/ready"
echo ""
echo "[VERIFY] 校验 Docker 网桥地址（供预约测试容器 host.docker.internal:${GATEWAY_PORT} 透明代理）..."
curl -fsS "http://${DOCKER_BRIDGE_IP}:${GATEWAY_PORT}/health/live"
echo ""
docker compose "${COMPOSE_FILES[@]}" ps
echo "[DONE] TEST（staging）有赞网关部署完成！"
