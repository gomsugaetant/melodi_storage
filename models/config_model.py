from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Optional

from core.orm.model import BaseModel, Boolean, DateTime, Integer, Mapped, String, Text, mapped_column
from modules.melodi_storage_server.config import StorageServerDefaults, StorageServerTables


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class MelodiStorageServerConfigModel(BaseModel):
    """Configuration persistante du connecteur Melodi Storage Server (S3 SigV4)."""

    __tablename__ = StorageServerTables.CONFIG

    id: Mapped[str] = mapped_column(String(32), primary_key=True, default="default")
    endpoint: Mapped[str] = mapped_column(String(255), default=StorageServerDefaults.ENDPOINT, nullable=False)
    public_endpoint: Mapped[Optional[str]] = mapped_column(String(255), nullable=True)
    bucket: Mapped[str] = mapped_column(String(120), default=StorageServerDefaults.BUCKET, nullable=False)
    region: Mapped[str] = mapped_column(String(64), default=StorageServerDefaults.REGION, nullable=False)
    access_key: Mapped[str] = mapped_column(String(255), default="", nullable=False)
    secret_key: Mapped[str] = mapped_column(Text, default="", nullable=False)
    root_prefix: Mapped[str] = mapped_column(String(255), default="", nullable=False)
    upload_mode: Mapped[str] = mapped_column(String(32), default=StorageServerDefaults.UPLOAD_MODE, nullable=False)
    download_mode: Mapped[str] = mapped_column(String(32), default=StorageServerDefaults.DOWNLOAD_MODE, nullable=False)
    presign_expires_seconds: Mapped[int] = mapped_column(
        Integer, default=StorageServerDefaults.PRESIGN_EXPIRES_SECONDS, nullable=False
    )
    verify_ssl: Mapped[bool] = mapped_column(Boolean, default=StorageServerDefaults.VERIFY_SSL, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime, default=_utcnow, onupdate=_utcnow, nullable=False)

    def to_safe_dict(self) -> dict[str, Any]:
        """Retourne la configuration sans jamais exposer `secret_key` en clair."""
        return {
            "id": self.id,
            "endpoint": self.endpoint,
            "public_endpoint": self.public_endpoint or "",
            "bucket": self.bucket,
            "region": self.region,
            "access_key": self.access_key,
            "has_secret_key": bool(self.secret_key),
            "root_prefix": self.root_prefix or "",
            "upload_mode": self.upload_mode or StorageServerDefaults.UPLOAD_MODE,
            "download_mode": self.download_mode or StorageServerDefaults.DOWNLOAD_MODE,
            "presign_expires_seconds": int(self.presign_expires_seconds or StorageServerDefaults.PRESIGN_EXPIRES_SECONDS),
            "verify_ssl": bool(self.verify_ssl),
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }
