"""声明式有赞回调路由注册器（config/routes.yaml，支持通配符与双投递模式）。"""
from __future__ import annotations

from dataclasses import dataclass
from fnmatch import fnmatch
from pathlib import Path
from typing import Any

from .config import ROUTES_CONFIG_FILE, Settings


@dataclass(frozen=True)
class RouteRule:
    name: str
    enabled: bool
    mode: str  # raw_passthrough | normalized_envelope
    event_types: tuple[str, ...]
    statuses: tuple[str, ...]
    allow_test: bool
    target_url: str
    auth_header: str | None = None
    token_setting: str | None = None
    timeout_seconds: float = 5.0

    def matches(self, *, event_type: str, status: str | None, is_test: bool) -> bool:
        if not self.enabled or not self.target_url:
            return False
        if is_test and not self.allow_test:
            return False
        if not any(fnmatch(event_type, pat) for pat in self.event_types):
            return False
        if "*" in self.statuses:
            return True
        st = status or ""
        return any(fnmatch(st, pat) for pat in self.statuses)


class RouteRegistry:
    def __init__(self, rules: list[RouteRule]) -> None:
        self._rules = list(rules)

    @property
    def rules(self) -> list[RouteRule]:
        return list(self._rules)

    def match(self, *, event_type: str, status: str | None, is_test: bool) -> list[RouteRule]:
        return [r for r in self._rules if r.matches(event_type=event_type, status=status, is_test=is_test)]

    def get(self, name: str) -> RouteRule | None:
        for r in self._rules:
            if r.name == name:
                return r
        return None

    @classmethod
    def from_yaml(cls, settings: Settings, path: Path | None = None) -> RouteRegistry:
        import yaml

        cfg_path = path or ROUTES_CONFIG_FILE
        raw = yaml.safe_load(cfg_path.read_text(encoding="utf-8")) if cfg_path.exists() else {}
        items: list[dict[str, Any]] = (raw or {}).get("routes") or []
        subs = {
            "${RESERVATION_TARGET_URL}": settings.reservation_target_url,
            "${DELIVERY_TARGET_URL}": settings.delivery_target_url,
        }
        rules: list[RouteRule] = []
        for item in items:
            url = str(item.get("target_url") or "").strip()
            for placeholder, actual in subs.items():
                url = url.replace(placeholder, actual)
            enabled = bool(item.get("enabled", True))
            enabled_setting = str(item.get("enabled_setting") or "").strip()
            if enabled and enabled_setting:
                enabled = bool(getattr(settings, enabled_setting, True))
            rules.append(
                RouteRule(
                    name=str(item["name"]).strip(),
                    enabled=enabled,
                    mode=str(item.get("mode", "normalized_envelope")).strip(),
                    event_types=tuple(str(x).strip() for x in (item.get("event_types") or [])),
                    statuses=tuple(str(x).strip() for x in (item.get("statuses") or ["*"])),
                    allow_test=bool(item.get("allow_test", False)),
                    target_url=url,
                    auth_header=str(item["auth_header"]).strip() if item.get("auth_header") else None,
                    token_setting=str(item["token_setting"]).strip() if item.get("token_setting") else None,
                    timeout_seconds=float(item.get("timeout_seconds", 5.0)),
                )
            )
        return cls(rules)
