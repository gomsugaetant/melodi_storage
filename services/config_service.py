from __future__ import annotations

import logging
from typing import Any, Dict, Optional

from sqlalchemy import select

from modules.melodi_storage_server.config import PROVIDER_ID, StorageServerDefaults
from modules.melodi_storage_server.models.config_model import MelodiStorageServerConfigModel
from .secret_cipher import decrypt_secret, encrypt_secret
from .storage_backend import MelodiStorageServerBackend

logger = logging.getLogger("melodi_storage_server.config")


class StorageServerConfigService:
    """Service de persistance et de synchronisation live de la config Melodi Storage Server."""

    def __init__(self, module: Any):
        self.module = module
        self.app = getattr(module, "app", None)

    async def ensure_schema(self) -> None:
        if not self.app or not getattr(self.app, "db", None):
            return
        await self.app.db.create_all([MelodiStorageServerConfigModel])

    async def get_raw_config(self) -> Dict[str, Any]:
        defaults: Dict[str, Any] = {
            "endpoint": StorageServerDefaults.ENDPOINT,
            "public_endpoint": "",
            "bucket": StorageServerDefaults.BUCKET,
            "region": StorageServerDefaults.REGION,
            "access_key": "",
            "secret_key": "",
            "root_prefix": "",
            "upload_mode": StorageServerDefaults.UPLOAD_MODE,
            "download_mode": StorageServerDefaults.DOWNLOAD_MODE,
            "presign_expires_seconds": StorageServerDefaults.PRESIGN_EXPIRES_SECONDS,
            "verify_ssl": StorageServerDefaults.VERIFY_SSL,
        }
        if not self.app or not getattr(self.app, "db", None):
            return defaults
        try:
            async with self.app.db.get_read_session() as session:
                row = (
                    await session.execute(
                        select(MelodiStorageServerConfigModel).where(MelodiStorageServerConfigModel.id == "default")
                    )
                ).scalar_one_or_none()
                if row is None:
                    return defaults
                try:
                    plain_secret = decrypt_secret(row.secret_key or "", self.app)
                except ValueError as exc:
                    logger.warning("Déchiffrement secret_key melodi_storage_server impossible: %s", exc)
                    plain_secret = ""
                return {
                    "endpoint": row.endpoint,
                    "public_endpoint": row.public_endpoint or "",
                    "bucket": row.bucket,
                    "region": row.region,
                    "access_key": row.access_key,
                    "secret_key": plain_secret,
                    "root_prefix": row.root_prefix or "",
                    "upload_mode": row.upload_mode,
                    "download_mode": row.download_mode,
                    "presign_expires_seconds": int(row.presign_expires_seconds or 900),
                    "verify_ssl": bool(row.verify_ssl),
                }
        except Exception as exc:
            logger.warning("Lecture config melodi_storage_server impossible: %s", exc)
            return defaults

    async def get_safe_config(self) -> Dict[str, Any]:
        raw = await self.get_raw_config()
        return {
            **{k: v for k, v in raw.items() if k != "secret_key"},
            "has_secret_key": bool(raw.get("secret_key")),
        }

    async def save_config(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        await self.ensure_schema()
        endpoint = str(payload.get("endpoint") or StorageServerDefaults.ENDPOINT).strip().rstrip("/")
        if not endpoint.startswith(("http://", "https://")):
            raise ValueError("L'endpoint S3 doit commencer par http:// ou https://.")

        public_ep = str(payload.get("public_endpoint") or "").strip().rstrip("/")
        if public_ep and not public_ep.startswith(("http://", "https://")):
            raise ValueError("L'endpoint public doit commencer par http:// ou https://.")

        bucket = str(payload.get("bucket") or StorageServerDefaults.BUCKET).strip()
        if not bucket:
            raise ValueError("Le nom du bucket est requis.")

        region = str(payload.get("region") or StorageServerDefaults.REGION).strip() or "us-east-1"
        access_key = str(payload.get("access_key") or "").strip()
        new_secret = str(payload.get("secret_key") or "").strip()
        root_prefix = str(payload.get("root_prefix") or "").strip().strip("/")
        upload_mode = str(payload.get("upload_mode") or StorageServerDefaults.UPLOAD_MODE).strip().lower()
        if upload_mode not in ("presigned_put", "proxy_chunked"):
            upload_mode = "presigned_put"
        download_mode = str(payload.get("download_mode") or StorageServerDefaults.DOWNLOAD_MODE).strip().lower()
        if download_mode not in ("presigned_url", "stream"):
            download_mode = "presigned_url"
        try:
            expires = max(60, min(86400, int(payload.get("presign_expires_seconds") or 900)))
        except (TypeError, ValueError):
            expires = 900
        verify_ssl = bool(payload.get("verify_ssl", True))

        async with self.app.db.get_session() as session:
            row = (
                await session.execute(
                    select(MelodiStorageServerConfigModel).where(MelodiStorageServerConfigModel.id == "default")
                )
            ).scalar_one_or_none()
            if row is None:
                row = MelodiStorageServerConfigModel(id="default")
                session.add(row)

            row.endpoint = endpoint
            row.public_endpoint = public_ep or None
            row.bucket = bucket
            row.region = region
            row.access_key = access_key
            if new_secret:
                row.secret_key = encrypt_secret(new_secret, self.app)
            row.root_prefix = root_prefix
            row.upload_mode = upload_mode
            row.download_mode = download_mode
            row.presign_expires_seconds = expires
            row.verify_ssl = verify_ssl
            await session.commit()
            await session.refresh(row)

        # Synchroniser immédiatement le backend enregistré en mémoire
        await self.apply_to_backend()
        return await self.get_safe_config()

    async def apply_to_backend(self) -> Optional[MelodiStorageServerBackend]:
        raw = await self.get_raw_config()
        backend: Optional[MelodiStorageServerBackend] = getattr(self.module, "storage_backend", None)
        if backend is None:
            backend = MelodiStorageServerBackend(raw)
            self.module.storage_backend = backend
        else:
            backend.update_config(raw)

        if self.app and getattr(self.app, "storage", None):
            self.app.storage.register_backend(PROVIDER_ID, backend)
        return backend

    async def test_connection(self, override: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
        raw = await self.get_raw_config()
        if override:
            for k in (
                "endpoint",
                "public_endpoint",
                "bucket",
                "region",
                "access_key",
                "root_prefix",
                "upload_mode",
                "download_mode",
                "verify_ssl",
            ):
                if k in override and override[k] is not None and str(override[k]).strip() != "":
                    raw[k] = override[k]
            if override.get("secret_key"):
                raw["secret_key"] = str(override["secret_key"]).strip()

        temp_backend = MelodiStorageServerBackend(raw)
        create_bucket = bool((override or {}).get("create_bucket_if_missing", False))
        return await temp_backend.test_connection(create_bucket_if_missing=create_bucket)
