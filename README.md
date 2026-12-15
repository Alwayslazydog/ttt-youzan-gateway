# 通透堂有赞统一事件接入与分发网关（`ttt-youzan-gateway`）

> **架构定位**：通透堂有赞云无容器应用 `10006370` 的**唯一公网回调总入口**，承接全部 6 类已订阅美业推送（`mei_open_reservation`、`mei_open_trade`、`mei_open_member`、`mei_open_goods`、`mei_open_staff`、`youzan_mei_ShopStatusChange`），50ms 内原子落账秒回防熔断，并按声明式路由异步扇出至 `ttt-reservation-service`（`raw_passthrough` 零改动透传）与 `ttt-delivery-service`（`normalized_envelope` 标准化投递）。

## 1. 河源 ECS / RDS / OSS 资源硬隔离

| 维度 | 配置 |
|---|---|
| **ECS 端口** | Prod `127.0.0.1:8070` / Test `127.0.0.1:8071`（容器 `0.5C / 512M × 2`，日志封顶 `50m × 10 = 500MB/容器`） |
| **RDS PG 18 分库** | `youzan_gateway`（prod）/ `youzan_gateway_test`（staging），独立账号 `ttt_gateway_app`，代码层禁止连接 `reservation*` / `delivery*` |
| **核心 5 表（`gw` Schema）** | `gw.events`（全局事件总账）、`gw.deliveries`（逐下游投递与重试/错日志）、`gw.alert_outbox`（飞书 10 分钟去重告警）、`gw.ops_audit_logs`（运维操作审计）、`gw.schema_migrations` |
| **冷归档与监控** | 事件热留存 **30 天**、审计热留存 **180 天**，每日 03:30 `scripts/archive_to_oss.py --prune --notify-feishu` 压缩 `.jsonl.gz` 传河源 OSS 后再删热库；每 5 分钟 `scripts/monitor_services.sh` 探活 `8070/8080/8090` + 磁盘/内存 |

## 2. 01:00 零停机平滑切流 SOP（5 秒可回滚）

1. **建库与配置**：河源 RDS 建 `youzan_gateway_test` / `youzan_gateway` 与账号 `ttt_gateway_app`；部署机复制 `config/secrets.example.yaml` 为 `config/secrets.yaml`（`chmod 600`）。
2. **启动网关**：先跑 `./scripts/deploy_test.sh` 验证 `8071`，再跑 `./scripts/deploy_prod.sh` 启动 `8070`。
3. **2 秒迁移近几天历史预约回调（不丢 OSS、不删原表）**：
   ```bash
   GATEWAY_BRANCH=main PYTHONPATH=src .venv/bin/python scripts/migrate_from_reservation.py --dry-run
   GATEWAY_BRANCH=main PYTHONPATH=src .venv/bin/python scripts/migrate_from_reservation.py
   ```
4. **Nginx 层切流**（无需改动有赞云后台 URL）：参考 [ttt-youzan-cutover.conf.example](deploy/nginx/ttt-youzan-cutover.conf.example) 将 `/openapi/callbacks/youzan/v1/events` 与 `/webhook/youzan/reservation` 指向 `127.0.0.1:8070` 并 `nginx -t && systemctl reload nginx`。
5. **预约后台开启透明代理**：在 `ttt-reservation-service` 配好 `GATEWAY_BASE_URL=http://127.0.0.1:8070` 与 `GATEWAY_INTERNAL_TOKEN` 重启，打开原有 `/admin/events` 即可直接查看历史预约 + 全部 6 类有赞事件及本地 `reservation_data_change_logs` 字段变更 diff！
6. **应急回滚（5 秒）**：Nginx 改回 `127.0.0.1:8080` 重载，清空 `GATEWAY_BASE_URL` 重启预约服务即可无损复原。
