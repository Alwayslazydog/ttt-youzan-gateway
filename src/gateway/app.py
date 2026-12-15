"""FastAPI 应用装配：同步回调入口 + 内部查询/重放 API + 可选后台投递/告警 Worker。"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse

from .alerter import AlertOutboxWorker
from .config import Settings, get_settings
from .db import DatabasePool
from .dispatcher import DeliveryDispatcher
from .ingress import router as ingress_router
from .internal_api import router as internal_router
from .routing import RouteRegistry


def create_app(
    settings: Settings | None = None,
    *,
    db_pool: DatabasePool | None = None,
    routes: RouteRegistry | None = None,
    auto_connect_db: bool = False,
    start_workers: bool = False,
) -> FastAPI:
    cfg = settings or get_settings()
    pool = db_pool or DatabasePool(
        cfg.database_url,
        min_size=cfg.pg_pool_min_size,
        max_size=cfg.pg_pool_max_size,
        ssl=cfg.database_ssl,
    )
    registry = routes or RouteRegistry.from_yaml(cfg)

    @asynccontextmanager
    async def _lifespan(app_inst: FastAPI):
        if auto_connect_db:
            cfg.validate_for_startup()
            if not pool.is_connected:
                await pool.connect()
        stop_event = asyncio.Event()
        tasks: list[asyncio.Task] = []
        dispatcher = DeliveryDispatcher(db=pool, settings=cfg, routes=registry)
        alerter = AlertOutboxWorker(db=pool, settings=cfg)
        app_inst.state.dispatcher = dispatcher
        app_inst.state.alerter = alerter
        if start_workers and cfg.run_worker and pool.is_connected:
            tasks.append(asyncio.create_task(dispatcher.run_forever(stop_event), name="gw-dispatcher"))
            tasks.append(asyncio.create_task(alerter.run_forever(stop_event), name="gw-alerter"))
        try:
            yield
        finally:
            stop_event.set()
            for t in tasks:
                t.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
            await dispatcher.aclose()
            await alerter.aclose()
            if auto_connect_db and pool.is_connected:
                await pool.close()

    app = FastAPI(title="ttt-youzan-gateway", version="1.0.0", lifespan=_lifespan)
    app.state.settings = cfg
    app.state.db = pool
    app.state.routes = registry

    @app.get("/health/live")
    async def health_live() -> dict[str, str]:
        return {"status": "ok", "service": "ttt-youzan-gateway"}

    @app.get("/health/ready")
    async def health_ready() -> JSONResponse:
        db_ok = await pool.ping() if pool.is_connected else None
        status_code = 200 if (db_ok is True or db_ok is None) else 503
        return JSONResponse(
            {
                "status": "ok" if status_code == 200 else "degraded",
                "service": "ttt-youzan-gateway",
                "env": cfg.gateway_env,
                "branch": cfg.gateway_branch,
                "db_connected": db_ok,
                "routes": [r.name for r in registry.rules if r.enabled],
            },
            status_code=status_code,
        )

    app.include_router(ingress_router)
    app.include_router(internal_router)
    return app


app = create_app(auto_connect_db=True, start_workers=True)
