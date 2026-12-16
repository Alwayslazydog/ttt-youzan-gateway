# 有赞事件网关数据库设计

`ttt-youzan-gateway` · 2026-12-16 · PostgreSQL · [001_gateway_init.sql](../migrations/001_gateway_init.sql) · 5 张表，76 列

网关负责回答「有赞发了什么、转给了谁、哪个目标需要重试」。从预约单排查时先查 `gw.events.reserve_no`，再用本库 `event_id` 查看所有投递。业务结果要到下游按事件键或业务单号核对。

[路由与数据流](#路由与数据流) · [逐表字段与约束](#逐表字段与约束) · [排查与归档](#排查与归档)

## 三个服务如何关联

| 服务与设计文档（按同级仓库相对路径） | 生产库 / 测试库 | 数据归属 |
|---|---|---|
| [ttt-youzan-gateway](./SCHEMA_DESIGN_DRAFT.md) | `youzan_gateway` / `youzan_gateway_test` | `gw` 的 5 张表记录有赞原始回调、各目标投递和网关运维 |
| [ttt-reservation-service](../../ttt-reservation-service/docs/SCHEMA_DESIGN_DRAFT.md) | `reservation` / `reservation_test` | `public` 下 11 张表记录预约处理、快照、飞书行映射、变更与运维，迁移器另建 1 张版本表 |
| [ttt-delivery-service](../../ttt-delivery-service/docs/SCHEMA_DESIGN_DRAFT.md) | `delivery` / `delivery_test` | `sys`、`core`、`report`、`ops` 共 37 张表和 1 个视图，管理客户、预约投影、交易、诊疗与报告 |

```mermaid
flowchart LR
    Y[有赞] --> G["网关 gw.events"]
    G --> D["gw.deliveries 每目标一行"]
    D -->|预约原文| R["预约 reservation_events"]
    R --> S["reservations 当前快照"]
    S --> M["reservation_bitable_map"]
    D -.->|启用交付路由后发送信封| C["交付事件处理器"]
    S -.->|按预约单号查询快照| C
    C --> A["core.appointments 等业务表"]
    F[飞书诊疗流程] --> I["ops.webhook_inbox"]
    I --> V["core.service_visits"]
    A -->|appointment_id 可空| V
    V --> H["report.health_reports"]
```

同一环境的三个库通过 HTTP 传递数据。图中跨库连线均为业务关联，虚线表示有条件的调用。网关按目标独立投递，预约处理与交付消费没有完成顺序保证。仓库默认 `delivery_route_enabled: false`，运行环境可覆盖。

| 要回答的问题 | 从哪里查到哪里 | 关联规则 |
|---|---|---|
| 同一条推送是否到达预约服务？ | `gw.events.event_key` → `public.reservation_events.event_key` → `public.reservation_data_change_logs.event_key` | 两端用 `evt_` 加 `SHA256(event_type + ':' + msg_id)` 十六进制前 24 位。再核对类型和消息号。两库 `event_id` 独立分配 |
| 这张预约单经历了什么？ | `gw.events.reserve_no` → `public.reservations.reserve_no` → `core.appointments.reserve_no` → `core.service_visits.reserve_no` | 一单可多次推送、最多一份当前快照和一份交付投影，可对应多次诊疗。交付库内用 `service_visits.appointment_id → appointments.id` |
| 对应哪笔交易、哪个门店？ | `reservations.trade_tid` → `appointments.trade_order_no` ↔ `trade_orders.order_no`，`reservations.dept_id` → `stores.youzan_dept_id` → `appointments.store_id` | 先按外部编号匹配，再用交付库的本地 ID。`kdt_id` 不能直接当作 `stores.id` |
| 为什么投递成功却没有报告？ | `gw.deliveries.status` → `reservation_events.processing_status` → `core.appointments` → `core.service_visits` → `report.health_reports.visit_id` | 实时投递成功仅说明目标返回 HTTP 2xx。应分别核对预约异步处理、交付投影、飞书诊疗记录和报告生成 |

## 路由与数据流

```mermaid
erDiagram
    events ||--o{ deliveries : "event_id CASCADE"
    deliveries |o--o{ alert_outbox : "delivery_id SET NULL"
    events |o..o{ ops_audit_logs : "target_event_id 逻辑引用"
```

`gw.schema_migrations` 独立登记版本。一个事件可以没有目标，同一目标只有一行任务。任务记录最近一次结果，连续重试会覆盖上次错误，无法从该表复原每次请求。

1. [入口](../src/gateway/ingress.py) 接受 `POST /openapi/callbacks/youzan/v1/events` 和 `/webhook/youzan/reservation`。验签失败返回 403 并尝试按来源 IP 告警，解析失败返回 400。两者都在写事件前退出，不能靠 `REJECTED` 行统计。
2. [解析器](../src/gateway/verifier.py) 读取消息号，缺号时用 `hash_` 加原文 SHA256 前 24 位。该补值不会改写原文，预约端仍要求 `msg_id`。`biz_id` 优先取预约号，再尝试订单、会员、商品、员工、外层 ID、门店等值，没有唯一约束。
3. [路由](../config/routes.yaml) 结合[配置开关](../config/app.yaml)、URL、类型、状态、测试标记选目标。同一事务内先按 `(provider,event_type,msg_id)` 插入事件，再为首次插入的事件创建任务。重复消息不会补建缺失目标。未匹配时两个路由相关状态均为 `UNROUTED`，照常应答。
4. [投递器](../src/gateway/dispatcher.py) 用 `FOR UPDATE SKIP LOCKED` 领取到期的 `PENDING`、`RETRY_WAIT` 或租约过期的 `DELIVERING`。领取时计数加一，租约 30 秒。2xx 转 `DELIVERED`，其余按 5、30、120、600、1800、3600 秒退避，失败达到上限转 `DEAD_LETTER` 并入告警队列。超时和重放均可能重复抵达下游。

### 两种投递协议

| 目标 | 载荷与接口 | 下游如何使用 |
|---|---|---|
| `reservation-service` | `raw_passthrough` → `POST /openapi/callbacks/youzan/v1/events`，仅 `mei_open_reservation`，允许测试消息 | `raw_body_text` 编码为 UTF-8，附白名单请求头和 `X-Gateway-Event-Key`。预约端自行验签、按原文重算键，测试消息只记账 |
| `delivery-service` | `normalized_envelope` → `POST /internal/v1/events/youzan`，排除测试消息，使用 `X-Gateway-Token` | 发送 `event_key,event_type,msg_id,kdt_id,status,version,test,decoded_msg,received_at`，其中 `is_test → test`，`trace_id` 经 `X-Request-Id` 传递。没有顶层 `biz_id`、`reserve_no`、`dept_id` |

下表按[交付消费逻辑](../../ttt-delivery-service/src/delivery/sync/youzan_events.py)列出主要查找键。`decoded_msg` 的内容决定目标，不能把 `biz_id` 统一写入业务表。

| 事件 | 消息内字段举例 | 交付库落点 |
|---|---|---|
| `mei_open_reservation` | `reserveNo / reserve_no / id` | 按 `core.appointments.reserve_no` 更新投影，可查询预约快照 |
| `mei_open_trade` | `tid / orderNo / tradeNo` | `core.trade_orders.order_no`，可补查订单与卡项 |
| `mei_open_member` | `yzOpenId / yzUid` | 查会员资料后关联 `core.customer_external_identities.identity_value` 与 `core.customers` |
| `mei_open_goods` | `itemId / goodsId` | `core.catalog_items.yz_item_id` |
| `mei_open_staff` | `staffName / name`、`staffId` | 按姓名匹配 `core.staff` 并补 `ext_meta`，未命中写 `ops.data_link_tasks` |
| `youzan_mei_ShopStatusChange` | `deptId / shopId / node_kdt_id` | 按 `core.stores.youzan_dept_id` 更新非测试门店的 `store_status` |

**预约号的取值顺序不同。** 网关先读解码消息中的 `reserveNo / reserve_no`，预约事件再回退到外层 `id`。预约服务优先外层 `id`，缺失时读 `msg.reserveNo`。交付只读解码消息。仅外层有单号时，交付可能返回 `MISSING_RESERVE_NO`，即使 HTTP 成功也没有投影。

### 汇总与告警

首次命中为 `ROUTED / RECEIVED`。每次投递结束按全部子任务重算 `overall_status`。全部成功或跳过记 `DELIVERED`，全部死信记 `DEAD_LETTER`，仅部分死信记 `PARTIAL_FAILED`，其余有任务的情况记 `DISPATCHING`。部分失败时 `completed_at` 仍为空，即使其他目标已全部成功。

[告警入队](../src/gateway/db.py)按 `dedupe_key` 与 `last_seen_at` 查找窗口内最新记录。死信键包含目标、类型、错误码。重复时更新载荷和次数，原 `delivery_id` 保留，因此不能按告警行数统计失败任务。[告警发送](../src/gateway/alerter.py)独立重试，达到 6 次失败后为 `dead`。

## 逐表字段与约束

下表按迁移后的列顺序列出全部字段。默认值栏的「—」表示没有显式默认值。自增序列对应 `bigserial`。各表下方列出约束与额外索引，主键及唯一约束自带的索引不重复列出。

### 1. `gw.events` 原始回调与路由结果

| 字段 | 类型 | 可空 | 默认值 | 含义 |
|---|---|---|---|---|
| `event_id` | `bigint` | 否 | `自增序列` | 网关事件主键 |
| `event_key` | `varchar(64)` | 否 | — | 跨服务确定性事件键，普通索引 |
| `provider` | `varchar(32)` | 否 | `'YOUZAN'` | 上游提供方 |
| `kdt_id` | `bigint` | 否 | `0` | 有赞店铺标识，缺失时为 0 |
| `dept_id` | `bigint` | 是 | — | 消息内部门或门店标识 |
| `event_type` | `varchar(64)` | 否 | — | 路由使用的事件类型 |
| `msg_id` | `varchar(128)` | 否 | — | 上游消息号，参与幂等 |
| `biz_id` | `varchar(128)` | 是 | — | 跨类型检索值，需同时看事件类型 |
| `reserve_no` | `varchar(64)` | 是 | — | 预约单号快捷检索值 |
| `status` | `varchar(64)` | 是 | — | 有赞业务状态 |
| `version` | `bigint` | 是 | — | 上游事件版本 |
| `send_count` | `integer` | 是 | — | 上游推送次数 |
| `is_test` | `boolean` | 否 | `false` | 上游测试消息标记 |
| `verified` | `boolean` | 否 | `true` | 入口验签标记 |
| `source` | `varchar(32)` | 否 | `'YOUZAN_DIRECT'` | 来源，如 YOUZAN_DIRECT、MIGRATED_RESERVATION |
| `trace_id` | `varchar(64)` | 否 | — | 本次请求链路标识 |
| `client_ip` | `varchar(64)` | 是 | — | 来源 IP |
| `raw_body_text` | `text` | 否 | — | 回调原文的 UTF-8 文本，用于透传 |
| `raw_body` | `jsonb` | 否 | `'{}'` | 解析后的外层 JSON |
| `decoded_msg` | `jsonb` | 否 | `'{}'` | 解码后的 msg 对象 |
| `headers` | `jsonb` | 否 | `'{}'` | 清理后的请求头 |
| `route_result` | `varchar(32)` | 否 | `'ROUTED'` | 是否命中路由 |
| `overall_status` | `varchar(24)` | 否 | `'RECEIVED'` | 目标投递汇总状态 |
| `matched_targets` | `text[]` | 否 | `'{}'` | 匹配目标名数组，重放后以实际任务为准 |
| `ack_duration_ms` | `integer` | 是 | — | 入口耗时毫秒，实时入口在写库前取值 |
| `received_at` | `timestamptz` | 否 | `now()` | 网关收件时间 |
| `completed_at` | `timestamptz` | 是 | — | 汇总结束时间，可因重放清空 |

- `CHECK ((route_result IN ('ROUTED', 'UNROUTED', 'REJECTED')))`
- `CHECK ((overall_status IN ('RECEIVED', 'DISPATCHING', 'DELIVERED', 'PARTIAL_FAILED', 'DEAD_LETTER', 'UNROUTED')))`
- `PRIMARY KEY (event_id)`
- `UNIQUE (provider, event_type, msg_id)`
- `idx_gw_events_biz_id btree (biz_id, received_at DESC) WHERE (biz_id IS NOT NULL)`
- `idx_gw_events_key btree (event_key)`
- `idx_gw_events_reserve_no btree (reserve_no, received_at DESC) WHERE (reserve_no IS NOT NULL)`
- `idx_gw_events_status_time btree (overall_status, received_at DESC)`
- `idx_gw_events_time btree (received_at DESC)`
- `idx_gw_events_type_time btree (event_type, received_at DESC)`

### 2. `gw.deliveries` 逐目标投递任务

| 字段 | 类型 | 可空 | 默认值 | 含义 |
|---|---|---|---|---|
| `delivery_id` | `bigint` | 否 | `自增序列` | 任务主键 |
| `event_id` | `bigint` | 否 | — | 所属网关事件，随父记录删除 |
| `event_key` | `varchar(64)` | 否 | — | 冗余事件键，用于转发 |
| `event_type` | `varchar(64)` | 否 | — | 冗余事件类型 |
| `msg_id` | `varchar(128)` | 否 | — | 冗余消息号 |
| `target_name` | `varchar(64)` | 否 | — | 路由名，与事件号联合唯一 |
| `delivery_mode` | `varchar(32)` | 否 | — | 原文透传或标准信封 |
| `target_url` | `text` | 否 | — | 投递地址快照 |
| `status` | `varchar(24)` | 否 | `'PENDING'` | 此目标当前投递状态 |
| `attempts` | `integer` | 否 | `0` | 已领取次数，重放可重置 |
| `max_attempts` | `integer` | 否 | `6` | 任务重试上限，入队时由配置写入 |
| `next_retry_at` | `timestamptz` | 否 | `now()` | 下一次可领取时间 |
| `lease_until` | `timestamptz` | 是 | — | 领取租约截止时间 |
| `last_http_status` | `integer` | 是 | — | 最近 HTTP 状态码 |
| `last_error_code` | `varchar(64)` | 是 | — | 最近错误分类 |
| `last_error_message` | `text` | 是 | — | 最近错误摘要，成功后清空 |
| `last_duration_ms` | `integer` | 是 | — | 最近一次请求耗时毫秒 |
| `delivered_at` | `timestamptz` | 是 | — | 成功投递时间 |
| `created_at` | `timestamptz` | 否 | `now()` | 首次建任务时间 |
| `updated_at` | `timestamptz` | 否 | `now()` | 最近状态变更时间 |

- `CHECK ((delivery_mode IN ('raw_passthrough', 'normalized_envelope')))`
- `CHECK ((status IN ('PENDING', 'DELIVERING', 'DELIVERED', 'RETRY_WAIT', 'DEAD_LETTER', 'SKIPPED')))`
- `PRIMARY KEY (delivery_id)`
- `UNIQUE (event_id, target_name)`
- `FOREIGN KEY (event_id) REFERENCES gw.events(event_id) ON DELETE CASCADE`
- `idx_gw_deliveries_errors btree (updated_at DESC) WHERE (last_error_message IS NOT NULL)`
- `idx_gw_deliveries_event btree (event_id)`
- `idx_gw_deliveries_poll btree (status, next_retry_at) WHERE (status IN ('PENDING', 'RETRY_WAIT'))`

### 3. `gw.alert_outbox` 聚合告警队列

| 字段 | 类型 | 可空 | 默认值 | 含义 |
|---|---|---|---|---|
| `id` | `bigint` | 否 | `自增序列` | 告警主键 |
| `env` | `varchar(20)` | 否 | — | 运行环境 |
| `delivery_id` | `bigint` | 是 | — | 关联投递，验签告警可空，父任务删除后置空 |
| `dedupe_key` | `varchar(256)` | 否 | — | 应用层窗口聚合键 |
| `severity` | `varchar(20)` | 否 | `'ERROR'` | 级别 |
| `title` | `varchar(300)` | 否 | — | 通知标题 |
| `payload` | `jsonb` | 否 | `'{}'` | 最近告警上下文 |
| `status` | `varchar(20)` | 否 | `'pending'` | 发送状态 |
| `attempts` | `integer` | 否 | `0` | 发送尝试次数 |
| `occurrence_count` | `integer` | 否 | `1` | 窗口内累计次数 |
| `first_seen_at` | `timestamptz` | 否 | `now()` | 首次触发 |
| `last_seen_at` | `timestamptz` | 否 | `now()` | 最近触发 |
| `next_retry_at` | `timestamptz` | 否 | `now()` | 下次发送时间 |
| `sent_at` | `timestamptz` | 是 | — | 发送成功时间 |
| `last_error` | `text` | 是 | — | 最近发送错误 |
| `created_at` | `timestamptz` | 否 | `now()` | 入队时间 |
| `updated_at` | `timestamptz` | 否 | `now()` | 更新时间 |

- `CHECK ((status IN ('pending', 'sending', 'sent', 'retry', 'dead')))`
- `PRIMARY KEY (id)`
- `FOREIGN KEY (delivery_id) REFERENCES gw.deliveries(delivery_id) ON DELETE SET NULL`
- `idx_gw_alert_dedupe btree (dedupe_key, last_seen_at DESC)`
- `idx_gw_alert_poll btree (status, next_retry_at)`

### 4. `gw.ops_audit_logs` 运维审计

| 字段 | 类型 | 可空 | 默认值 | 含义 |
|---|---|---|---|---|
| `audit_id` | `bigint` | 否 | `自增序列` | 审计主键 |
| `action` | `varchar(64)` | 否 | — | 操作名称，如 REPLAY_EVENT |
| `operator_id` | `varchar(64)` | 是 | — | 操作者标识 |
| `operator_ip` | `varchar(64)` | 是 | — | 操作来源 IP |
| `target_event_id` | `bigint` | 是 | — | 关联的网关事件号，无外键 |
| `target_name` | `varchar(64)` | 是 | — | 目标路由名 |
| `result` | `varchar(32)` | 否 | `'OK'` | 操作结果 |
| `detail` | `jsonb` | 否 | `'{}'` | 操作参数与结果摘要 |
| `trace_id` | `varchar(64)` | 是 | — | 请求链路标识 |
| `created_at` | `timestamptz` | 否 | `now()` | 操作时间 |

- `PRIMARY KEY (audit_id)`
- `idx_gw_audit_time btree (created_at DESC)`

### 5. `gw.schema_migrations` 迁移版本

| 字段 | 类型 | 可空 | 默认值 | 含义 |
|---|---|---|---|---|
| `version` | `varchar(64)` | 否 | — | 已应用脚本版本，例如 001_gateway_init |
| `applied_at` | `timestamptz` | 否 | `now()` | 版本登记时间 |

- `PRIMARY KEY (version)`

## 排查与归档

在网关库绑定 `$1` 为预约单号，保留没有任务的事件，按目标判断故障范围。

```sql
SELECT e.event_key, e.received_at, e.status AS youzan_status, e.overall_status,
       d.target_name, d.status AS delivery_status, d.attempts,
       d.last_http_status, d.last_error_code, d.next_retry_at
FROM gw.events e
LEFT JOIN gw.deliveries d ON d.event_id = e.event_id
WHERE e.reserve_no = $1
ORDER BY e.received_at DESC, d.target_name;
```

- [内部运维接口](../src/gateway/internal_api.py)提供 `/internal/v1/events` 和 `/internal/v1/errors`。预约后台启用代理时，事件详情用网关 `event_id`，错误详情用 `delivery_id`。本地预约错误及变更另按 `event_key` 等补查。
- [历史迁移](../scripts/migrate_from_reservation.py)是一次性只读访问预约库的例外。保留或重建 `event_key`，来源为 `MIGRATED_RESERVATION`，任务映射为成功、死信或跳过，不能据此推断发生过实时 HTTP 请求。
- [交付补发](../scripts/backfill_delivery.py)只补符合类型、非测试且缺交付任务的事件。`POST /internal/v1/events/{event_id}/replay` 按当前路由重置匹配任务，可能再次发送已成功的消息。两者均记录审计。
- [归档脚本](../scripts/archive_to_oss.py)按保留期筛选 `DELIVERED / UNROUTED` 事件，清理会级联删除投递。审计按自身时间处理。排查旧单先确认热库覆盖范围。原文、解码内容、请求头与告警载荷可能含客户信息，日常排查优先使用上面的标识和状态列。
