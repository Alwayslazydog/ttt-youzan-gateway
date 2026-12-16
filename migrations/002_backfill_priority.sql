-- 补发与实时任务共用幂等键，但调度优先级不同。旧版补发和审计在同一事务内使用 NOW()。
BEGIN;
SET LOCAL lock_timeout = '2s';
ALTER TABLE gw.deliveries ADD COLUMN IF NOT EXISTS is_backfill BOOLEAN NOT NULL DEFAULT FALSE;
COMMIT;

BEGIN;
UPDATE gw.deliveries d
SET is_backfill = TRUE
WHERE NOT d.is_backfill AND d.target_name = 'delivery-service'
  AND d.status IN ('PENDING', 'DELIVERING', 'RETRY_WAIT')
  AND d.created_at IN (SELECT created_at FROM gw.ops_audit_logs WHERE action = 'BACKFILL_DELIVERY_EVENTS');
SET LOCAL lock_timeout = '2s';
CREATE INDEX IF NOT EXISTS idx_gw_active_priority
    ON gw.deliveries (is_backfill, next_retry_at, delivery_id)
    WHERE status IN ('PENDING','RETRY_WAIT','DELIVERING');
CREATE INDEX IF NOT EXISTS idx_gw_reservation_active
    ON gw.deliveries (is_backfill, next_retry_at, delivery_id)
    WHERE target_name='reservation-service' AND status IN ('PENDING','RETRY_WAIT','DELIVERING');
INSERT INTO gw.schema_migrations(version) VALUES ('002_backfill_priority') ON CONFLICT DO NOTHING;
COMMIT;
