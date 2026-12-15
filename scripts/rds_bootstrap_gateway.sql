-- ============================================================================
-- 通透堂有赞统一事件网关（ttt-youzan-gateway）阿里云河源 RDS PG 18 建账号与建库脚本
-- 目标实例：pgm-f8z8b41436wnuu26.pg.rds.aliyuncs.com:5432
--
-- 说明：
--   1. 可直接在阿里云 RDS 控制台创建账号 ttt_gateway_app 及两座空库
--      youzan_gateway（生产）与 youzan_gateway_test（测试），并将 Owner 设为 ttt_gateway_app；
--   2. 或在 DMS / psql 中用高权限管理员账号分步执行以下 SQL（执行前务必替换强密码占位符！）；
--   3. 绝不修改现有 reservation / reservation_test / delivery / delivery_test 任何表或权限。
-- ============================================================================

-- 步骤 1（在 postgres 维护库中执行）：创建网关专属最小权限账号
-- 请将 <STRONG_GATEWAY_PASSWORD> 替换为 24 位以上随机强密码，并同步写入 ECS config/secrets.yaml
CREATE ROLE ttt_gateway_app WITH LOGIN PASSWORD '<STRONG_GATEWAY_PASSWORD>';

-- 步骤 2（在 postgres 维护库中执行，CREATE DATABASE 不可在事务块内执行，需逐条运行）：
CREATE DATABASE youzan_gateway OWNER ttt_gateway_app ENCODING 'UTF8';
CREATE DATABASE youzan_gateway_test OWNER ttt_gateway_app ENCODING 'UTF8';

-- 步骤 3（分别切入 youzan_gateway 与 youzan_gateway_test 执行，确保 pg15+ 建 schema 与表权限）：
-- \c youzan_gateway
GRANT ALL PRIVILEGES ON DATABASE youzan_gateway TO ttt_gateway_app;
CREATE SCHEMA IF NOT EXISTS gw AUTHORIZATION ttt_gateway_app;
GRANT ALL ON SCHEMA gw TO ttt_gateway_app;

-- \c youzan_gateway_test
GRANT ALL PRIVILEGES ON DATABASE youzan_gateway_test TO ttt_gateway_app;
CREATE SCHEMA IF NOT EXISTS gw AUTHORIZATION ttt_gateway_app;
GRANT ALL ON SCHEMA gw TO ttt_gateway_app;

-- ============================================================================
-- 可选步骤 4（用于一次性历史迁移 scripts/migrate_from_reservation.py）：
-- 若不想直接把预约库账号写入迁移命令，可在 reservation 库中创建临时只读账号，迁完直接 DROP ROLE！
-- ============================================================================
-- \c reservation
-- CREATE ROLE ttt_rsv_migrator_ro WITH LOGIN PASSWORD '<TEMP_RO_PASSWORD>';
-- GRANT CONNECT ON DATABASE reservation TO ttt_rsv_migrator_ro;
-- GRANT USAGE ON SCHEMA public TO ttt_rsv_migrator_ro;
-- GRANT SELECT ON TABLE public.reservation_events TO ttt_rsv_migrator_ro;
--
-- （今晚切流迁移验收完毕后随时清理临时只读账号：）
-- REVOKE SELECT ON TABLE public.reservation_events FROM ttt_rsv_migrator_ro;
-- REVOKE USAGE ON SCHEMA public FROM ttt_rsv_migrator_ro;
-- REVOKE CONNECT ON DATABASE reservation FROM ttt_rsv_migrator_ro;
-- DROP ROLE IF EXISTS ttt_rsv_migrator_ro;
