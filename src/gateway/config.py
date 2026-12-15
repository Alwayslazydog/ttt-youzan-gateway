"""网关配置管理：分支自动分环境、结构化河源 RDS 拼接、物理分库熔断校验。

优先级：环境变量 > config/secrets.yaml > config/branch_profiles.yaml > config/app.yaml > 代码默认值
"""
from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from urllib.parse import quote_plus

from pydantic_settings import BaseSettings, SettingsConfigDict


def _resolve_root() -> Path:
    explicit = os.environ.get("GATEWAY_ROOT", "").strip()
    if explicit:
        return Path(explicit)
    pkg_root = Path(__file__).resolve().parents[2]
    if (pkg_root / "config").is_dir():
        return pkg_root
    cwd = Path.cwd()
    if (cwd / "config").is_dir():
        return cwd
    return pkg_root


PROJECT_ROOT = _resolve_root()
APP_CONFIG_FILE = PROJECT_ROOT / "config" / "app.yaml"
SECRETS_CONFIG_FILE = PROJECT_ROOT / "config" / "secrets.yaml"
BRANCH_PROFILES_FILE = PROJECT_ROOT / "config" / "branch_profiles.yaml"
ROUTES_CONFIG_FILE = PROJECT_ROOT / "config" / "routes.yaml"

BRANCH_ENV: dict[str, str] = {"main": "prod", "ci_test": "staging"}
FORBIDDEN_DBS: frozenset[str] = frozenset({"reservation", "reservation_test", "delivery", "delivery_test"})


def _read_yaml(path: Path) -> dict:
    if not path.exists():
        return {}
    import yaml

    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(data, dict):
        raise ValueError(f"配置文件必须是键值对结构: {path}")
    return {k: v for k, v in data.items() if v not in (None, "")}


def current_branch() -> str:
    explicit = os.environ.get("GATEWAY_BRANCH", "").strip()
    if explicit:
        return explicit
    try:
        head = (PROJECT_ROOT / ".git" / "HEAD").read_text(encoding="utf-8").strip()
        if head.startswith("ref: refs/heads/"):
            name = head.removeprefix("ref: refs/heads/")
            if name:
                return name
    except OSError:
        pass
    return "ci_test"


def _load_branch_profile(branch: str) -> dict:
    data = _read_yaml(BRANCH_PROFILES_FILE)
    profiles = data.get("profiles") or {}
    fallback = str(data.get("default_branch") or "ci_test")
    profile = profiles.get(branch) or profiles.get(fallback) or {}
    return dict(profile) if isinstance(profile, dict) else {}


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    gateway_branch: str = "ci_test"
    gateway_env: str = "staging"
    service_port: int = 8071
    run_worker: bool = True

    # 河源 ECS 元数据
    ecs_region: str = "cn-heyuan"
    ecs_instance_id: str = "i-f8z0md6j1khsvvem9cl9"
    ecs_vpc_id: str = "vpc-f8zf7abrf6qfulb61fb5y"
    ecs_deploy_dir: str = "/opt/ttt-youzan-gateway"

    # 有赞云应用 10006370 验签
    youzan_app_id: str = "10006370"
    youzan_grant_id: str = "41740917"
    youzan_client_id: str = ""
    youzan_client_secret: str = ""
    youzan_sign_mode: str = "raw"  # raw | decode_then_raw

    # 下游路由目标与内网鉴权令牌
    reservation_target_url: str = "http://127.0.0.1:8081/openapi/callbacks/youzan/v1/events"
    delivery_target_url: str = "http://127.0.0.1:8091/internal/v1/events/youzan"
    # 交付服务上线前可在 config/app.yaml 或 config/secrets.yaml 置为 false：
    # 网关仍会验签、解码并持久化全部 6 类有赞事件至 gw.events，但不产生死信告警；交付上线后置 true + 执行 backfill_delivery.py 补发
    delivery_route_enabled: bool = True
    gateway_internal_token: str = ""
    gateway_internal_token_staging: str = ""
    gateway_internal_token_prod: str = ""
    delivery_gateway_token: str = ""
    delivery_gateway_token_staging: str = ""
    delivery_gateway_token_prod: str = ""

    # 独立 RDS 库（youzan_gateway / youzan_gateway_test）
    database_url: str = "postgresql+asyncpg://postgres:postgres@127.0.0.1:5432/youzan_gateway_test"
    database_url_staging: str = ""
    database_url_prod: str = ""
    database_host: str = ""
    database_port: int = 5432
    database_user: str = ""
    database_password: str = ""
    database_name_staging: str = "youzan_gateway_test"
    database_name_prod: str = "youzan_gateway"
    database_ssl: bool = False
    pg_pool_min_size: int = 2
    pg_pool_max_size: int = 8

    # 一次性迁移只读源库（可选）
    reservation_readonly_database_url: str = ""

    # 飞书告警机器人
    feishu_alert_webhook_test: str = ""
    feishu_alert_secret_test: str = ""
    feishu_alert_webhook_prod: str = ""
    feishu_alert_secret_prod: str = ""
    feishu_alert_timeout_seconds: float = 3.5

    # 河源专属 OSS 冷归档
    oss_region: str = "cn-heyuan"
    oss_endpoint: str = "https://oss-cn-heyuan-internal.aliyuncs.com"
    oss_bucket: str = ""
    oss_bucket_staging: str = ""
    oss_bucket_prod: str = ""
    oss_prefix: str = "ttt-youzan-gateway/staging"
    oss_access_key_id: str = ""
    oss_access_key_secret: str = ""
    rds_hot_retention_days: int = 60
    audit_hot_retention_days: int = 180

    # 投递与告警 Worker 参数
    dispatch_batch_size: int = 20
    dispatch_poll_interval_seconds: float = 0.5
    dispatch_max_attempts: int = 6
    alert_dedupe_window_seconds: int = 600
    alert_backlog_threshold: int = 100

    @property
    def is_prod(self) -> bool:
        return self.gateway_env == "prod"

    @property
    def effective_database_name(self) -> str:
        return self.database_name_prod if self.is_prod else self.database_name_staging

    @property
    def alert_webhook_url(self) -> str:
        return self.feishu_alert_webhook_prod if self.is_prod else self.feishu_alert_webhook_test

    @property
    def alert_webhook_secret(self) -> str:
        return self.feishu_alert_secret_prod if self.is_prod else self.feishu_alert_secret_test

    def resolve_env_overrides(self) -> Settings:
        updates: dict[str, str] = {}
        if self.is_prod:
            if self.gateway_internal_token_prod and "GATEWAY_INTERNAL_TOKEN" not in os.environ:
                updates["gateway_internal_token"] = self.gateway_internal_token_prod
            if self.delivery_gateway_token_prod and "DELIVERY_GATEWAY_TOKEN" not in os.environ:
                updates["delivery_gateway_token"] = self.delivery_gateway_token_prod
            if self.database_url_prod and "DATABASE_URL" not in os.environ:
                updates["database_url"] = self.database_url_prod
            if self.oss_bucket_prod and "OSS_BUCKET" not in os.environ:
                updates["oss_bucket"] = self.oss_bucket_prod
        else:
            if self.gateway_internal_token_staging and "GATEWAY_INTERNAL_TOKEN" not in os.environ:
                updates["gateway_internal_token"] = self.gateway_internal_token_staging
            if self.delivery_gateway_token_staging and "DELIVERY_GATEWAY_TOKEN" not in os.environ:
                updates["delivery_gateway_token"] = self.delivery_gateway_token_staging
            if self.database_url_staging and "DATABASE_URL" not in os.environ:
                updates["database_url"] = self.database_url_staging
            if self.oss_bucket_staging and "OSS_BUCKET" not in os.environ:
                updates["oss_bucket"] = self.oss_bucket_staging

        if (
            "database_url" not in updates
            and "DATABASE_URL" not in os.environ
            and self.database_host
            and self.database_user
        ):
            u = quote_plus(self.database_user)
            p = quote_plus(self.database_password)
            auth = f"{u}:{p}" if self.database_password else u
            updates["database_url"] = (
                f"postgresql+asyncpg://{auth}@{self.database_host}:{self.database_port}/{self.effective_database_name}"
            )
        return self.model_copy(update=updates) if updates else self

    def validate_for_startup(self) -> None:
        if self.gateway_env not in {"staging", "prod"}:
            raise ValueError(f"非法 GATEWAY_ENV: {self.gateway_env}")
        expected = BRANCH_ENV.get(self.gateway_branch)
        if expected and self.gateway_env != expected:
            raise ValueError(f"分支 {self.gateway_branch} 必须运行在 {expected}，当前为 {self.gateway_env}")
        db_tail = self.database_url.rsplit("/", 1)[-1].split("?", 1)[0].strip()
        if db_tail in FORBIDDEN_DBS:
            raise ValueError(f"安全阻断：ttt-youzan-gateway 禁止连接业务库 {db_tail}")


def _drop_env_overridden(data: dict) -> dict:
    return {k: v for k, v in data.items() if k.upper() not in os.environ}


@lru_cache
def get_settings() -> Settings:
    branch = current_branch()
    merged = {
        **_read_yaml(APP_CONFIG_FILE),
        **_load_branch_profile(branch),
        **_read_yaml(SECRETS_CONFIG_FILE),
    }
    merged.setdefault("gateway_branch", branch)
    return Settings(**_drop_env_overridden(merged)).resolve_env_overrides()
