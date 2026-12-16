# 通透堂有赞统一事件接入与分发网关（`ttt-youzan-gateway`）

> **架构定位**：通透堂有赞云无容器应用 `10006370` 的**唯一公网回调总入口**，承接全部 6 类已订阅美业推送（`mei_open_reservation`、`mei_open_trade`、`mei_open_member`、`mei_open_goods`、`mei_open_staff`、`youzan_mei_ShopStatusChange`），50ms 内原子落账秒回防熔断，并按声明式路由异步扇出至 `ttt-reservation-service`（`raw_passthrough` 零篡改原字节透传）与 `ttt-delivery-service`（`normalized_envelope` 标准化投递）。

---

## 1. 资源隔离与零重复日志边界

| 维度 | 配置与红线 |
|---|---|
| **河源 ECS 端口与容器隔离** | Prod `127.0.0.1:8070` / Test `127.0.0.1:8071`（`gateway-api` 额外绑定本机 `docker0` 网桥供 `ttt-reservation-service` 容器通过 `host.docker.internal:8070` 代理，绝不暴露公网网卡；`gateway-worker` 使用 `host` 模式直连 `127.0.0.1:8080/8090`；容器 `0.5C/512M × 2`，日志封顶 `50m × 10 = 500MB/容器`） |
| **河源 RDS PG 18 物理分库** | `youzan_gateway`（prod）/ `youzan_gateway_test`（staging），独立账号 `ttt_gateway_app`，代码启动守卫硬禁止连接 `reservation*` / `delivery*` |
| **核心 5 表（`gw` Schema）** | `gw.events`（6 类全局事件总账）、`gw.deliveries`（逐下游投递状态/重试/错日志）、`gw.alert_outbox`（飞书 10 分钟去重告警）、`gw.ops_audit_logs`（运维操作审计）、`gw.schema_migrations` |
| **零重复红线** | 网关唯一持有有赞回调原始总账与投递错日志；`ttt-reservation-service` 仅保留预约领域表与 `reservation_data_change_logs`，其 `/admin/events` 通过透明代理查网关；`ttt-delivery-service` 消费网关推送时绝不重复写 `delivery.ops.webhook_inbox` |
| **冷归档与自动监控** | 事件热留存 **60 天**、审计热留存 **180 天**，每日 03:30 `scripts/archive_to_oss.py --prune --notify-feishu` 压缩 `.jsonl.gz` 上传河源 OSS 确认成功后再清理 RDS；宿主机每分钟 `scripts/monitor_services.sh` 探活 `8070/8080/8090` + 磁盘/内存 |
| **交付未上线防误告警** | `config/app.yaml` 默认 `delivery_route_enabled: false`：今晚先上线网关时，全部 6 类有赞事件照常验签、解码并持久化进 `gw.events`，`mei_open_reservation` 实时透传预约服务，其余 5 类不触发无意义重试与死信告警；待 `ttt-delivery-service` 上线后置 `true` 并执行一键补发即可 |

---

## 2. 切流前零风险可提前完成的准备（不影响现网 1 秒流量）

> 以下 5 步**随时可在白班/傍晚提前做完**，全程不改现网 Nginx、不重启现网 `ttt-reservation-service`、不改有赞云后台配置：

### 2.1 在阿里云河源 RDS PG 18 建独立账号与空库
参考 [scripts/rds_bootstrap_gateway.sql](scripts/rds_bootstrap_gateway.sql)：
1. 在河源 RDS（`pgm-f8z8b41436wnuu26.pg.rds.aliyuncs.com:5432`）控制台或 DMS 创建账号 `ttt_gateway_app`（24 位以上随机强密码）。
2. 创建两座 UTF-8 空库：`youzan_gateway`（生产）与 `youzan_gateway_test`（测试），Owner 均设为 `ttt_gateway_app`。
3. 分别切入两座库执行 `CREATE SCHEMA IF NOT EXISTS gw AUTHORIZATION ttt_gateway_app;`（详见 SQL 文件）。
4. （可选，推荐）按 SQL 文件步骤 4 在 `reservation` 库建临时只读账号 `ttt_rsv_migrator_ro`（仅授 `SELECT ON public.reservation_events`），用于 2 秒迁移历史事件，迁完即删。

### 2.2 在河源 ECS 拉取网关代码并配置 `config/secrets.yaml`
```bash
ssh root@47.115.212.238
mkdir -p /opt/ttt-youzan-gateway
cd /opt/ttt-youzan-gateway
git clone https://github.com/Alwayslazydog/ttt-youzan-gateway.git .

cp config/secrets.example.yaml config/secrets.yaml
chmod 600 config/secrets.yaml
```
编辑 `/opt/ttt-youzan-gateway/config/secrets.yaml` 填入：
- `database_user: "ttt_gateway_app"`、`database_password`
- `youzan_client_id`、`youzan_client_secret`（与现网预约服务一致的有赞云应用 `10006370` 凭据）
- `gateway_internal_token_staging`、`gateway_internal_token_prod`（用 `openssl rand -hex 24` 生成，稍后同步给预约服务 `secrets.yaml`）
- `feishu_alert_webhook_test` / `feishu_alert_webhook_prod`（及可选签名密钥）
- `oss_bucket_staging` / `oss_bucket_prod`、`oss_access_key_id`、`oss_access_key_secret`（河源私有 OSS 桶；即使暂未配也不阻断上线，归档脚本会自动跳过删库保护热数据）
- `reservation_readonly_database_url`（历史迁移用只读 `reservation` 库连接串，迁完可清空）

### 2.3 提前构建镜像、初始化建表并拉起测试与生产网关（旁路待命，无线上流量）
```bash
cd /opt/ttt-youzan-gateway

# 1. 先跑测试环境（建 youzan_gateway_test 5 表 + preflight + 拉起 8071）
./scripts/deploy_test.sh
./scripts/deploy_test.sh --status

# 2. 再跑生产环境（建 youzan_gateway 5 表 + preflight + 拉起 8070，此刻 Nginx 尚未切流，零风险！）
./scripts/deploy_prod.sh
./scripts/deploy_prod.sh --status
```
确认输出同时打印 `127.0.0.1:8070/health/ready` 为 `"status":"ok"` 且 Docker 网桥地址（如 `172.17.0.1:8070/health/live`）返回 `{"status":"ok"}`。

### 2.4 提前预演历史事件迁移（纯只读 `--dry-run`，不写库不删原表）
```bash
cd /opt/ttt-youzan-gateway
GATEWAY_BRANCH=main COMPOSE_PROJECT_NAME=ttt-youzan-gateway-prod \
  docker compose -f docker-compose.yml -f docker-compose.ecs.yml \
  run --rm gateway-api python scripts/migrate_from_reservation.py --dry-run
```
看到输出 `source_events_read` 符合近几天真实回调条数即验证通道畅通。

### 2.5 提前核对并备份现网 Nginx 配置
```bash
cp /etc/nginx/conf.d/ttt-reservation.conf /etc/nginx/conf.d/ttt-reservation.conf.bak.20261215
```

---

## 3. `scripts/migrate_from_reservation.py` 历史迁移脚本完整说明

将现有 `reservation.reservation_events` 近几天的历史回调平滑迁移到 `youzan_gateway.gw.events` 与 `gw.deliveries`，**不用丢弃近期数据到 OSS，且 100% 保留原有 `event_key` 以无缝关联预约库的 `reservation_data_change_logs` 字段变更 diff**。

### 核心保障
- **绝对只读源库**：仅对 `reservation.reservation_events` 执行 `SELECT`，不改不删任何记录。
- **天然幂等可反复执行**：按唯一约束 `(provider, event_type, msg_id)` 执行 `ON CONFLICT DO NOTHING`，重跑自动跳过已迁移记录（`events_skipped_dup`）。
- **状态无损映射**：`WRITTEN → DELIVERED`、`DLQ → DEAD_LETTER`、`RETRY_WAIT → PARTIAL_FAILED/RETRY_WAIT`，反查回 `/admin/events` 时原样映射回前端熟悉的状态徽章。

### 常用命令（在 `/opt/ttt-youzan-gateway` 执行）
```bash
# 1. 预演查看源库条数（不写库）
GATEWAY_BRANCH=main COMPOSE_PROJECT_NAME=ttt-youzan-gateway-prod \
  docker compose -f docker-compose.yml -f docker-compose.ecs.yml \
  run --rm gateway-api python scripts/migrate_from_reservation.py --dry-run

# 2. 正式执行全量迁移（几千条约耗时 1~2 秒；若未在 secrets.yaml 填源库串可显式传 --source-dsn）
GATEWAY_BRANCH=main COMPOSE_PROJECT_NAME=ttt-youzan-gateway-prod \
  docker compose -f docker-compose.yml -f docker-compose.ecs.yml \
  run --rm gateway-api python scripts/migrate_from_reservation.py

# 3. （可选）临时通过命令行传只读源库串（不落盘 secrets.yaml）
GATEWAY_BRANCH=main COMPOSE_PROJECT_NAME=ttt-youzan-gateway-prod \
  docker compose -f docker-compose.yml -f docker-compose.ecs.yml \
  run --rm gateway-api python scripts/migrate_from_reservation.py \
  --source-dsn "postgresql://ttt_rsv_migrator_ro:<PASS>@pgm-f8z8b41436wnuu26.pg.rds.aliyuncs.com:5432/reservation"
```
> **零窗口漏单技巧**：切流前跑 1 次正式迁移；Nginx 切流完成 10 秒后再重跑 1 次相同命令，即可把切换瞬间最后 1~2 秒内落入旧表的零星回调全部幂等补齐！

---

## 4. 今晚 01:00 零停机平滑切流 SOP（全程约 5 分钟）

### Step 1：首次正式迁移历史预约回调（约 2 秒）
```bash
cd /opt/ttt-youzan-gateway
GATEWAY_BRANCH=main COMPOSE_PROJECT_NAME=ttt-youzan-gateway-prod \
  docker compose -f docker-compose.yml -f docker-compose.ecs.yml \
  run --rm gateway-api python scripts/migrate_from_reservation.py
```

### Step 2：更新 `ttt-reservation-service` 并开启 `/admin/events` 透明代理开关
1. 在服务器 `/opt/ttt-reservation-service/config/secrets.yaml` 追加（**Docker 容器内必须用 `host.docker.internal`**）：
   ```yaml
   gateway_base_url_prod: "http://host.docker.internal:8070"
   gateway_internal_token_prod: "<与网关 secrets.yaml 的 gateway_internal_token_prod 一致>"
   ```
2. 本地推送 `ttt-reservation-service` 改动并用已有发布脚本热更新（跳过存量预热，约 30 秒）：
   ```bash
   # 在本机 ttt-reservation-service 目录执行：
   ./scripts/release_prod.sh
   ```
3. 浏览器打开 `https://ttt-reservation.tongtoutang.com/admin/events`：
   - 验证能看到刚刚迁移进网关的全部历史预约回调，点开详情能看到本地 `reservation_data_change_logs` 字段 diff 与 `bitable_record_id`！

### Step 3：1 秒 Nginx 切流（无需改动有赞云后台 URL！）
按 [deploy/nginx/ttt-youzan-cutover.conf.example](deploy/nginx/ttt-youzan-cutover.conf.example)，在 `/etc/nginx/conf.d/ttt-reservation.conf` 的 `server { listen 443 ... }` 内、原正则 `location ~ ^/(openapi/callbacks/...)` 上方插入两条 `location =` 精确匹配指向 `http://127.0.0.1:8070`，然后执行：
```bash
nginx -t && systemctl reload nginx
```
切流 10 秒后再跑一次幂等迁移补齐切换瞬间的零星记录：
```bash
cd /opt/ttt-youzan-gateway
GATEWAY_BRANCH=main COMPOSE_PROJECT_NAME=ttt-youzan-gateway-prod \
  docker compose -f docker-compose.yml -f docker-compose.ecs.yml \
  run --rm gateway-api python scripts/migrate_from_reservation.py
```

### Step 4：端到端验收
1. 在有赞美业后台触发一条测试预约 / 修改商品或门店状态（或等待首条自然回调）；
2. 打开 `https://ttt-reservation.tongtoutang.com/admin/events` 确认：
   - 新回调已落入网关且 `mei_open_reservation` 已通过 `raw_passthrough` 原样投递至 `ttt-reservation-service` 并写入飞书多维表；
   - 其他 5 类有赞推送（交易/会员/商品/员工/门店）已完整落账 `gw.events` 且无死信报错。

### Step 5：配置宿主机 Crontab（每分钟探活 + 每日 03:30 60 天 OSS 冷归档）
```bash
crontab -e
```
加入以下两行：
```cron
# 生产巡检默认使用 config/secrets.yaml 的生产机器人和签名密钥
* * * * * CHECK_DELIVERY=1 /opt/ttt-youzan-gateway/scripts/monitor_services.sh >> /var/log/ttt-monitor.log 2>&1

# 每日 03:30 将超过 60 天的冷事件与 180 天冷审计压缩归档至河源 OSS 并推送 24h 日报
30 3 * * * cd /opt/ttt-youzan-gateway && GATEWAY_BRANCH=main COMPOSE_PROJECT_NAME=ttt-youzan-gateway-prod docker compose -f docker-compose.yml -f docker-compose.ecs.yml run --rm gateway-api python scripts/archive_to_oss.py --prune --notify-feishu >> /var/log/ttt-youzan-gateway-archive.log 2>&1
```

---

### 飞书告警与定位

- 宿主机独立巡检三服务探活、磁盘、内存、告警发送和实时投递。每个下游独立统计，历史补发不计入积压。实时任务等待满 60 秒（`LIVE_LAG_THRESHOLD`）后，首次命中的巡检发送红卡，持续异常每 10 分钟提醒，解除后发绿卡。队列查询失败时单独告警，不判定积压恢复。状态保存在 `/var/lib/ttt-youzan-gateway/monitor.json`。
- Worker 将转发失败和重试耗尽分别写入 `gw.alert_outbox`，每 5 秒检查待发卡片。同环境、目标、业务类型、实时或补发、错误码和阶段的告警在 10 分钟内合并。重试耗尽独立发红卡。飞书 HTTP 200 仍须业务码成功，拒收后最多尝试 6 次。
- 按卡片事件 ID 查网关事件日志和错误日志。探活失败表明检查时接口未正常响应，业务影响需结合队列和投递日志确认。飞书机器人的固定简介在群设置中维护，每条消息的标题、影响与北京时间由代码生成。
- 在 ECS 上执行 `scripts/monitor_services.sh --dry-run` 可预览当前活动告警，不会发送消息或修改状态。卡片不包含请求体、请求头、客户联系方式或 Webhook 密钥。

## 5. 后续 `ttt-delivery-service` 上线时：开启扇出与一键补发

待后续 `ttt-delivery-service`（`127.0.0.1:8090`）部署完成并完成客户数据灌入后：
1. 在 `/opt/ttt-youzan-gateway/config/secrets.yaml` 配置：
   ```yaml
   delivery_route_enabled: true
   delivery_gateway_token_prod: "<与 ttt-delivery-service 的 gateway_internal_token_prod 一致>"
   ```
2. 重启网关使路由生效：`cd /opt/ttt-youzan-gateway && ./scripts/deploy_prod.sh`
3. 确认已应用 `002_backfill_priority.sql` 并更新 gateway-worker 后，再向交付服务补发历史事件。补发默认每 100 条提交一次（可用 `--batch-size` 设置 1–500），每批间隔 200 ms。中断后可用相同参数续跑，已入队的目标自动跳过。
   预约服务独立消费。其他目标每次取一条，优先实时，再处理历史。双目标事件等待预约首次尝试结束后才发交付。巡检按实时任务最老未完成时长告警，`LIVE_LAG_THRESHOLD` 默认 60 秒，实际通知频率取决于 cron。
   ```bash
   # 先 dry-run 核对条数
   GATEWAY_BRANCH=main COMPOSE_PROJECT_NAME=ttt-youzan-gateway-prod \
     docker compose -f docker-compose.yml -f docker-compose.ecs.yml \
     run --rm gateway-api python scripts/backfill_delivery.py --since "2026-12-16T00:00:00+08:00" --dry-run

   # 正式入队，由 gateway-worker 异步平稳投递
   GATEWAY_BRANCH=main COMPOSE_PROJECT_NAME=ttt-youzan-gateway-prod \
     docker compose -f docker-compose.yml -f docker-compose.ecs.yml \
     run --rm gateway-api python scripts/backfill_delivery.py --since "2026-12-16T00:00:00+08:00"
   ```

---

## 6. 5 秒应急回滚预案（零数据丢失）

若切流后发现任何异常，立即按序执行（5 秒恢复切流前状态）：

1. **回切 Nginx 流量直连预约服务**：
   ```bash
   cp /etc/nginx/conf.d/ttt-reservation.conf.bak.20261215 /etc/nginx/conf.d/ttt-reservation.conf
   nginx -t && systemctl reload nginx
   ```
2. **关闭预约后台透明代理**（切回直查本地 `reservation_events`）：
   - 将 `/opt/ttt-reservation-service/config/secrets.yaml` 中的 `gateway_base_url_prod` 置空 `""`，执行：
     ```bash
     cd /opt/ttt-reservation-service && RESERVATION_BRANCH=main COMPOSE_PROJECT_NAME=ttt-reservation-prod docker compose restart app-api
     ```
3. **（如需整包代码回退预约服务）使用远端冻结 Tag `v1.0.0-pre-gateway-20261215`**：
   ```bash
   cd /opt/ttt-reservation-service
   git fetch --tags origin
   git checkout v1.0.0-pre-gateway-20261215
   ./scripts/deploy_prod.sh --skip-warmup
   ```
