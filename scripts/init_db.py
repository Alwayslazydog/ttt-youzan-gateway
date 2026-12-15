"""有赞网关数据库一站式初始化、幂等迁移与 5 表完整性校验脚本（init_db.py）。"""
from __future__ import annotations

import argparse
import asyncio
import re
import sys
from pathlib import Path
from urllib.parse import urlparse, urlunparse

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from gateway.config import Settings, get_settings  # noqa: E402
from gateway.db import normalize_pg_dsn  # noqa: E402

EXPECTED_GW_TABLES: tuple[str, ...] = (
    "gw.events",
    "gw.deliveries",
    "gw.alert_outbox",
    "gw.ops_audit_logs",
    "gw.schema_migrations",
)
SAFE_DB_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,62}$")


def extract_db_name(dsn: str) -> str:
    name = urlparse(dsn).path.lstrip("/").strip()
    if not SAFE_DB_RE.match(name):
        raise ValueError(f"非法数据库名: {name!r}")
    return name


def replace_dsn_db(dsn: str, new_db: str) -> str:
    return urlunparse(urlparse(dsn)._replace(path=f"/{new_db}"))


async def ensure_database_exists(dsn: str, *, ssl: bool = False) -> bool:
    import asyncpg

    db_name = extract_db_name(dsn)
    try:
        conn = await asyncpg.connect(dsn, ssl=ssl or None)
        await conn.close()
        return False
    except asyncpg.InvalidCatalogNameError:
        pass

    admin_dsn = replace_dsn_db(dsn, "postgres")
    conn = await asyncpg.connect(admin_dsn, ssl=ssl or None)
    try:
        exists = await conn.fetchval("SELECT 1 FROM pg_database WHERE datname = $1", db_name)
        if not exists:
            await conn.execute(f'CREATE DATABASE "{db_name}" ENCODING \'UTF8\'')
            print(f"[gw:init_db] created database: {db_name} (UTF8)")
            return True
        return False
    finally:
        await conn.close()


async def run_init_db(settings: Settings, *, skip_create_db: bool = False, dry_run: bool = False) -> list[str]:
    settings.validate_for_startup()
    mig_files = sorted((ROOT / "migrations").glob("*.sql"))
    if dry_run:
        print(f"[gw:init_db] DRY-RUN branch={settings.gateway_branch} db={settings.effective_database_name} migrations={[p.name for p in mig_files]}")
        return [p.name for p in mig_files]

    import asyncpg

    dsn = normalize_pg_dsn(settings.database_url)
    if not skip_create_db:
        await ensure_database_exists(dsn, ssl=settings.database_ssl)

    conn = await asyncpg.connect(dsn, ssl=settings.database_ssl or None)
    try:
        for p in mig_files:
            await conn.execute(p.read_text(encoding="utf-8"))
            print(f"[gw:init_db] applied: {p.name}")
        rows = await conn.fetch(
            "SELECT table_schema || '.' || table_name AS full_name FROM information_schema.tables WHERE table_schema = 'gw'"
        )
        present = {str(r["full_name"]) for r in rows}
        missing = [t for t in EXPECTED_GW_TABLES if t not in present]
        if missing:
            raise RuntimeError(f"网关建表校验失败，缺失表: {missing}")
        print(f"[gw:init_db] VERIFIED OK: tables={len(EXPECTED_GW_TABLES)} db={settings.effective_database_name}")
        return [p.name for p in mig_files]
    finally:
        await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="有赞网关数据库初始化与校验")
    parser.add_argument("--skip-create-db", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    asyncio.run(run_init_db(get_settings(), skip_create_db=args.skip_create_db, dry_run=args.dry_run))


if __name__ == "__main__":
    main()
