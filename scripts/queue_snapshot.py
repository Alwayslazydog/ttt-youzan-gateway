"""Runs via docker exec ... python - inside the production API container."""
import asyncio
import json

import asyncpg

from gateway.config import get_settings
from gateway.db import normalize_pg_dsn

QUEUE_SQL = """
WITH active AS (
    SELECT target_name, count(*) AS total, min(created_at) AS oldest,
           count(*) FILTER (WHERE d.status='PENDING' AND attempts=0) AS waiting,
           count(*) FILTER (WHERE d.status='DELIVERING') AS sending,
           count(*) FILTER (WHERE d.status='RETRY_WAIT') AS retry,
           count(*) FILTER (WHERE e.status='GUEST_ARRIVED') AS arrived
    FROM gw.deliveries d JOIN gw.events e USING(event_id)
    WHERE NOT d.is_backfill AND d.status IN ('PENDING','DELIVERING','RETRY_WAIT')
    GROUP BY target_name
    HAVING min(created_at) <= NOW() - make_interval(secs => $1)
)
SELECT a.target_name AS target, a.total, a.waiting, a.sending, a.retry, a.arrived,
       floor(extract(epoch FROM a.oldest))::bigint AS oldest,
       floor(extract(epoch FROM NOW()-a.oldest))::int AS lag,
       sample.event_id, sample.status, sample.attempts,
       sample.last_error_code AS error, sample.last_http_status AS http,
       (SELECT floor(extract(epoch FROM max(delivered_at)))::bigint FROM gw.deliveries
        WHERE NOT is_backfill AND target_name=a.target_name AND status='DELIVERED') AS last_success,
       (SELECT count(*) FROM gw.deliveries WHERE is_backfill
          AND status IN ('PENDING','DELIVERING','RETRY_WAIT')) AS history
FROM active a
CROSS JOIN LATERAL (
    SELECT * FROM gw.deliveries WHERE target_name=a.target_name AND created_at=a.oldest
        AND NOT is_backfill AND status IN ('PENDING','DELIVERING','RETRY_WAIT')
    ORDER BY delivery_id LIMIT 1
) sample
"""


async def snapshot(conn, threshold):
    rows = await conn.fetch(QUEUE_SQL, threshold)
    unsent = await conn.fetchval("""
        SELECT count(*) FROM gw.alert_outbox
        WHERE (status IN ('pending','retry','sending') AND first_seen_at < NOW()-interval '2 minutes')
           OR (status='dead' AND updated_at > NOW()-interval '1 hour')
    """)
    return {"queues": [dict(r) for r in rows], "unsent": unsent}


async def main():
    import sys
    settings = get_settings()
    assert settings.is_prod
    conn = await asyncpg.connect(normalize_pg_dsn(settings.database_url),
                                 ssl=settings.database_ssl or None, command_timeout=5)
    try:
        async with conn.transaction(readonly=True):
            print(json.dumps(await snapshot(conn, int(sys.argv[1]))))
    finally:
        await conn.close()


if __name__ == "__main__":
    asyncio.run(main())
