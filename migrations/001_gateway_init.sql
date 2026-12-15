-- =============================================================================
-- 通透堂有赞统一事件网关（ttt-youzan-gateway）初始化建表 DDL（001_gateway_init.sql）
-- 目标库：youzan_gateway（prod） / youzan_gateway_test（staging），物理隔离，绝不触碰业务库
-- 设计目标：
--   1. 唯一权威记录全部 6 类有赞原始回调事件（gw.events），按 (provider, event_type, msg_id) 原子幂等去重；
--   2. 每下游投递独立状态机与重试队列（gw.deliveries），含 raw_passthrough 与 normalized_envelope 双模式；
--   3. 异步去重飞书告警队（gw.alert_outbox），10 分钟窗口防告警风暴；
--   4. 网关运维操作审计日志（gw.ops_audit_logs），所有表支持 30/180 天河源 OSS 冷归档清理。
-- =============================================================================

BEGIN;

CREATE SCHEMA IF NOT EXISTS gw;

-- 1. 全局有赞回调事件总账本（SSOT）
CREATE TABLE IF NOT EXISTS gw.events (
    event_id            BIGSERIAL    PRIMARY KEY,
    event_key           VARCHAR(64)  NOT NULL,                    -- 确定性 ID：evt_ + sha256(event_type:msg_id)[:24]（与预约服务完全一致）
    provider            VARCHAR(32)  NOT NULL DEFAULT 'YOUZAN',
    kdt_id              BIGINT       NOT NULL DEFAULT 0,
    dept_id             BIGINT,
    event_type          VARCHAR(64)  NOT NULL,
    msg_id              VARCHAR(128) NOT NULL,
    biz_id              VARCHAR(128),                             -- 统一业务检索键（reserve_no / tid / yz_uid / item_id / staff_id / dept_id）
    reserve_no          VARCHAR(64),                              -- 预约单号快捷检索列（兼容 /admin/events）
    status              VARCHAR(64),                              -- 推送外层状态枚举（如 GUEST_ARRIVED / PAID）
    version             BIGINT,
    send_count          INTEGER,
    is_test             BOOLEAN      NOT NULL DEFAULT FALSE,
    verified            BOOLEAN      NOT NULL DEFAULT TRUE,
    source              VARCHAR(32)  NOT NULL DEFAULT 'YOUZAN_DIRECT', -- YOUZAN_DIRECT / MIGRATED_RESERVATION / MANUAL_REPLAY
    trace_id            VARCHAR(64)  NOT NULL,
    client_ip           VARCHAR(64),
    raw_body_text       TEXT         NOT NULL,                    -- 未修改原始字节串（保证 raw_passthrough 透传验签 100% 一致）
    raw_body            JSONB        NOT NULL DEFAULT '{}'::jsonb,
    decoded_msg         JSONB        NOT NULL DEFAULT '{}'::jsonb,
    headers             JSONB        NOT NULL DEFAULT '{}'::jsonb, -- 已剔除敏感内网头，保留 Event-Sign / Event-Type / Client-Id / X-Tt-Logid
    route_result        VARCHAR(32)  NOT NULL DEFAULT 'ROUTED'
        CHECK (route_result IN ('ROUTED', 'UNROUTED', 'REJECTED')),
    overall_status      VARCHAR(24)  NOT NULL DEFAULT 'RECEIVED'
        CHECK (overall_status IN ('RECEIVED', 'DISPATCHING', 'DELIVERED', 'PARTIAL_FAILED', 'DEAD_LETTER', 'UNROUTED')),
    matched_targets     TEXT[]       NOT NULL DEFAULT '{}',
    ack_duration_ms     INTEGER,
    received_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    completed_at        TIMESTAMPTZ,
    UNIQUE (provider, event_type, msg_id)
);

CREATE INDEX IF NOT EXISTS idx_gw_events_time ON gw.events (received_at DESC);
CREATE INDEX IF NOT EXISTS idx_gw_events_type_time ON gw.events (event_type, received_at DESC);
CREATE INDEX IF NOT EXISTS idx_gw_events_status_time ON gw.events (overall_status, received_at DESC);
CREATE INDEX IF NOT EXISTS idx_gw_events_reserve_no ON gw.events (reserve_no, received_at DESC) WHERE reserve_no IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_gw_events_biz_id ON gw.events (biz_id, received_at DESC) WHERE biz_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_gw_events_key ON gw.events (event_key);

-- 2. 逐下游投递任务与错误日志表（每个目标服务独立重试与死信隔离）
CREATE TABLE IF NOT EXISTS gw.deliveries (
    delivery_id         BIGSERIAL    PRIMARY KEY,
    event_id            BIGINT       NOT NULL REFERENCES gw.events(event_id) ON DELETE CASCADE,
    event_key           VARCHAR(64)  NOT NULL,
    event_type          VARCHAR(64)  NOT NULL,
    msg_id              VARCHAR(128) NOT NULL,
    target_name         VARCHAR(64)  NOT NULL,                    -- reservation-service / delivery-service / ...
    delivery_mode       VARCHAR(32)  NOT NULL
        CHECK (delivery_mode IN ('raw_passthrough', 'normalized_envelope')),
    target_url          TEXT         NOT NULL,
    status              VARCHAR(24)  NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING', 'DELIVERING', 'DELIVERED', 'RETRY_WAIT', 'DEAD_LETTER', 'SKIPPED')),
    attempts            INTEGER      NOT NULL DEFAULT 0,
    max_attempts        INTEGER      NOT NULL DEFAULT 6,
    next_retry_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    lease_until         TIMESTAMPTZ,
    last_http_status    INTEGER,
    last_error_code     VARCHAR(64),
    last_error_message  TEXT,
    last_duration_ms    INTEGER,
    delivered_at        TIMESTAMPTZ,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    UNIQUE (event_id, target_name)
);

CREATE INDEX IF NOT EXISTS idx_gw_deliveries_poll
    ON gw.deliveries (status, next_retry_at ASC)
    WHERE status IN ('PENDING', 'RETRY_WAIT');
CREATE INDEX IF NOT EXISTS idx_gw_deliveries_errors
    ON gw.deliveries (updated_at DESC)
    WHERE last_error_message IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_gw_deliveries_event ON gw.deliveries (event_id);

-- 3. 飞书机器人异步去重告警 Outbox（对齐 ttt-reservation-service 005_alert_outbox.sql）
CREATE TABLE IF NOT EXISTS gw.alert_outbox (
    id                  BIGSERIAL    PRIMARY KEY,
    env                 VARCHAR(20)  NOT NULL,
    delivery_id         BIGINT       REFERENCES gw.deliveries(delivery_id) ON DELETE SET NULL,
    dedupe_key          VARCHAR(256) NOT NULL,
    severity            VARCHAR(20)  NOT NULL DEFAULT 'ERROR',
    title               VARCHAR(300) NOT NULL,
    payload             JSONB        NOT NULL DEFAULT '{}'::jsonb,
    status              VARCHAR(20)  NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'sending', 'sent', 'retry', 'dead')),
    attempts            INTEGER      NOT NULL DEFAULT 0,
    occurrence_count    INTEGER      NOT NULL DEFAULT 1,
    first_seen_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    last_seen_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    next_retry_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    sent_at             TIMESTAMPTZ,
    last_error          TEXT,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gw_alert_poll ON gw.alert_outbox (status, next_retry_at);
CREATE INDEX IF NOT EXISTS idx_gw_alert_dedupe ON gw.alert_outbox (dedupe_key, last_seen_at DESC);

-- 4. 网关运维操作审计日志（重放 / 归档 / 迁移 / 配置查询）
CREATE TABLE IF NOT EXISTS gw.ops_audit_logs (
    audit_id            BIGSERIAL    PRIMARY KEY,
    action              VARCHAR(64)  NOT NULL,
    operator_id         VARCHAR(64),
    operator_ip         VARCHAR(64),
    target_event_id     BIGINT,
    target_name         VARCHAR(64),
    result              VARCHAR(32)  NOT NULL DEFAULT 'OK',
    detail              JSONB        NOT NULL DEFAULT '{}'::jsonb,
    trace_id            VARCHAR(64),
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gw_audit_time ON gw.ops_audit_logs (created_at DESC);

-- 5. 迁移版本表
CREATE TABLE IF NOT EXISTS gw.schema_migrations (
    version             VARCHAR(64)  PRIMARY KEY,
    applied_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

INSERT INTO gw.schema_migrations (version)
VALUES ('001_gateway_init')
ON CONFLICT (version) DO NOTHING;

COMMIT;
