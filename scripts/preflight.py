"""有赞网关上线前强校验脚本（preflight.py）。"""
from __future__ import annotations

import argparse
import asyncio
import sys
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from gateway.config import Settings, get_settings  # noqa: E402
from gateway.db import normalize_pg_dsn  # noqa: E402
from gateway.oss_client import GatewayOSSClient  # noqa: E402
from gateway.routing import RouteRegistry  # noqa: E402


@dataclass
class PreflightResult:
    passed: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return len(self.errors) == 0


def check_offline(settings: Settings) -> PreflightResult:
    res = PreflightResult()
    try:
        settings.validate_for_startup()
        res.passed.append(f"branch_env_guard({settings.gateway_branch}/{settings.gateway_env}/{settings.effective_database_name})")
    except ValueError as exc:
        res.errors.append(str(exc))

    for key, label in (
        ("youzan_client_id", "有赞应用 10006370 client_id"),
        ("youzan_client_secret", "有赞应用 10006370 client_secret"),
        ("gateway_internal_token", "网关内部查询/代理令牌"),
    ):
        if not getattr(settings, key, ""):
            res.errors.append(f"缺少必填凭据 {key}（{label}）")
        else:
            res.passed.append(f"secret:{key}")

    if settings.delivery_route_enabled:
        if not settings.delivery_gateway_token:
            res.warnings.append("尚未配置 delivery_gateway_token（投递交付服务时需与 delivery.gateway_internal_token 一致）")
        res.passed.append("delivery_route(ENABLED)")
    else:
        res.passed.append("delivery_route(PAUSED - 6类事件仅落总账 gw.events，待交付上线后开启)")
    if not settings.alert_webhook_url:
        res.warnings.append("尚未配置飞书告警群 Webhook，死信告警将仅暂存 gw.alert_outbox")

    routes = RouteRegistry.from_yaml(settings)
    res.passed.append(f"routes_loaded({len(routes.rules)})")
    return res


async def run_preflight(settings: Settings, *, offline: bool = False) -> PreflightResult:
    res = check_offline(settings)
    if offline or not res.ok:
        return res

    import asyncpg

    try:
        conn = await asyncpg.connect(normalize_pg_dsn(settings.database_url), ssl=settings.database_ssl or None)
        try:
            cnt = await conn.fetchval("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'gw'")
            if int(cnt or 0) < 5:
                res.errors.append(f"网关表未初始化完整（当前 {cnt}/5），请先执行 scripts/init_db.py")
            else:
                res.passed.append(f"postgres_gw_tables({cnt})")
        finally:
            await conn.close()
    except Exception as exc:
        res.errors.append(f"RDS 连接失败: {exc}")

    oss = GatewayOSSClient.from_settings(settings)
    if oss.configured:
        try:
            info = oss.probe()
            res.passed.append(f"oss_bucket({info['bucket']})")
        except Exception as exc:
            res.errors.append(f"河源 OSS 探测失败: {exc}")
    else:
        res.warnings.append("河源 OSS 冷归档桶尚未配置（不阻断网关启动，建议上线后尽快补齐）")
    return res


def main() -> None:
    parser = argparse.ArgumentParser(description="有赞统一事件网关部署前强校验")
    parser.add_argument("--offline", action="store_true")
    args = parser.parse_args()
    res = asyncio.run(run_preflight(get_settings(), offline=args.offline))
    for p in res.passed:
        print(f"  [PASS] {p}")
    for w in res.warnings:
        print(f"  [WARN] {w}")
    for e in res.errors:
        print(f"  [FAIL] {e}")
    if not res.ok:
        raise SystemExit(1)
    print(f"[gw:preflight] ALL CHECKS PASSED (passed={len(res.passed)}, warnings={len(res.warnings)})")


if __name__ == "__main__":
    main()
