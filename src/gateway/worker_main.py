"""独立投递与飞书告警 Worker 进程入口（由 docker-compose gateway-worker 启动）。"""
from __future__ import annotations

import asyncio
import signal

from .alerter import AlertOutboxWorker
from .config import get_settings
from .db import DatabasePool
from .dispatcher import DeliveryDispatcher
from .routing import RouteRegistry


async def _main() -> None:
    cfg = get_settings()
    cfg.validate_for_startup()
    pool = DatabasePool(
        cfg.database_url,
        min_size=cfg.pg_pool_min_size,
        max_size=cfg.pg_pool_max_size,
        ssl=cfg.database_ssl,
    )
    await pool.connect()
    routes = RouteRegistry.from_yaml(cfg)
    dispatcher = DeliveryDispatcher(db=pool, settings=cfg, routes=routes)
    alerter = AlertOutboxWorker(db=pool, settings=cfg)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    print(
        f"[gw:worker] started env={cfg.gateway_env} branch={cfg.gateway_branch} "
        f"routes={[r.name for r in routes.rules if r.enabled]}"
    )
    try:
        await asyncio.gather(
            dispatcher.run_forever(stop_event),
            alerter.run_forever(stop_event),
        )
    finally:
        await dispatcher.aclose()
        await alerter.aclose()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(_main())
