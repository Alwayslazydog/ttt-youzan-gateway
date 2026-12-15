"""阿里云华南2（河源）私有 OSS 冷归档客户端（零密钥泄露安全降级）。"""
from __future__ import annotations

from typing import Any

from .config import Settings


class GatewayOSSClient:
    def __init__(
        self,
        *,
        region: str,
        endpoint: str,
        bucket: str,
        prefix: str,
        access_key_id: str,
        access_key_secret: str,
    ) -> None:
        self.region = region
        self.endpoint = endpoint.rstrip("/")
        self.bucket_name = bucket.strip()
        self.prefix = prefix.strip("/")
        self._ak = access_key_id.strip()
        self._sk = access_key_secret.strip()

    @classmethod
    def from_settings(cls, settings: Settings) -> GatewayOSSClient:
        return cls(
            region=settings.oss_region,
            endpoint=settings.oss_endpoint,
            bucket=settings.oss_bucket,
            prefix=settings.oss_prefix,
            access_key_id=settings.oss_access_key_id,
            access_key_secret=settings.oss_access_key_secret,
        )

    @property
    def configured(self) -> bool:
        return bool(self.bucket_name and self._ak and self._sk and self.endpoint)

    def build_key(self, *parts: str) -> str:
        clean = [p.strip("/") for p in parts if p and p.strip("/")]
        if self.prefix:
            return "/".join([self.prefix, *clean])
        return "/".join(clean)

    def console_url(self, key: str | None = None) -> str | None:
        if not self.bucket_name:
            return None
        base = f"https://oss.console.aliyun.com/bucket/oss-{self.region}/{self.bucket_name}/object"
        return f"{base}?path={key}" if key else base

    def _bucket(self) -> Any:
        import oss2

        auth = oss2.Auth(self._ak, self._sk)
        return oss2.Bucket(auth, self.endpoint, self.bucket_name, connect_timeout=5)

    def put_bytes(self, key: str, data: bytes, *, content_type: str = "application/octet-stream") -> str:
        if not self.configured:
            raise RuntimeError("河源 OSS 尚未配置完整凭据")
        b = self._bucket()
        res = b.put_object(key, data, headers={"Content-Type": content_type})
        if res.status not in (200, 201):
            raise RuntimeError(f"OSS put_object HTTP {res.status}")
        return f"oss://{self.bucket_name}/{key}"

    def probe(self) -> dict[str, Any]:
        if not self.configured:
            return {"status": "skipped", "bucket": self.bucket_name or None}
        info = self._bucket().get_bucket_info()
        return {"status": "ok", "bucket": info.name, "console_url": self.console_url()}
