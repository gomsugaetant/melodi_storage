"""
Backend `StorageInterface` officiel pour Melodi Storage Server (API S3 SigV4).
Supporte :
- Upload/Download standard + streaming asynchrone (`read_stream`)
- Upload multipart (Direct-to-Storage `presigned_put` ou `proxy_chunked`)
- Download `presigned_url` (302 direct) ou `stream` (206 Range)
- Exploration hiérarchique (`list_objects(..., delimiter="/")`)
- Création de dossiers (`create_folder`)
- Visibilité `public`/`private` (`set_visibility` via `x-amz-meta-visibility`)
"""
from __future__ import annotations

import asyncio
import hashlib
import inspect
import mimetypes
import os
import time
from typing import Any, AsyncIterator, Dict, List, Optional, Union
from urllib.parse import urlencode

from werkzeug.utils import secure_filename

from core.file_management.storage_interface import (
    DownloadTarget,
    IMMUTABLE_SYSTEM_METADATA_KEYS,
    StorageCapabilities,
    StorageFile,
    StorageInterface,
    StorageListResult,
    StorageObjectInfo,
    normalize_storage_metadata,
)
from modules.melodi_storage.config import PROVIDER_ID, StorageServerDefaults
from .s3_client import MelodiS3Client
from .storage_multipart import StorageMultipartMixin


class MelodiStorageServerBackend(StorageMultipartMixin, StorageInterface):
    """Implémentation complète de `StorageInterface` pour Melodi Storage Server."""

    def __init__(self, config: Optional[Dict[str, Any]] = None, transport: Any = None):
        self._transport = transport
        self._config: Dict[str, Any] = {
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
        if config:
            self.update_config(config)

    def update_config(self, config: Dict[str, Any]) -> None:
        for k in list(self._config.keys()):
            if k in config and config[k] is not None:
                self._config[k] = config[k]

    def _client(self) -> MelodiS3Client:
        return MelodiS3Client(
            endpoint=str(self._config.get("endpoint") or StorageServerDefaults.ENDPOINT),
            public_endpoint=str(self._config.get("public_endpoint") or ""),
            access_key=str(self._config.get("access_key") or ""),
            secret_key=str(self._config.get("secret_key") or ""),
            region=str(self._config.get("region") or StorageServerDefaults.REGION),
            verify_ssl=bool(self._config.get("verify_ssl", True)),
            transport=self._transport,
        )

    @property
    def bucket(self) -> str:
        return str(self._config.get("bucket") or StorageServerDefaults.BUCKET).strip()

    @property
    def root_prefix(self) -> str:
        return str(self._config.get("root_prefix") or "").strip().strip("/")

    def _to_s3_key(self, filename: str, path_dir: Union[str, List[str]] = "") -> str:
        rel = self._get_safe_path(filename, path_dir).lstrip("/")
        return f"{self.root_prefix}/{rel}" if self.root_prefix else rel

    def _strip_root_prefix(self, s3_key: str) -> str:
        clean = (s3_key or "").lstrip("/")
        if self.root_prefix and clean.startswith(self.root_prefix + "/"):
            return clean[len(self.root_prefix) + 1 :]
        return clean

    def get_capabilities(self) -> StorageCapabilities:
        up_mode = str(self._config.get("upload_mode") or StorageServerDefaults.UPLOAD_MODE).strip().lower()
        dl_mode = str(self._config.get("download_mode") or StorageServerDefaults.DOWNLOAD_MODE).strip().lower()
        return StorageCapabilities(
            supports_streaming=True,
            supports_multipart=True,
            supports_presigned_upload=(up_mode == "presigned_put"),
            supports_presigned_download=(dl_mode == "presigned_url"),
            supports_x_accel_redirect=False,
            supports_list_objects=True,
            supports_custom_metadata=True,
            supports_folders=True,
            supports_visibility=True,
            min_part_size=5 * 1024 * 1024,          # 5 Mo (standard S3)
            max_part_size=64 * 1024 * 1024,         # 64 Mo
            default_part_size=8 * 1024 * 1024,      # 8 Mo
            default_frontend_transport=up_mode if up_mode in ("presigned_put", "proxy_chunked") else "presigned_put",
        )

    def get_public_url(self, filename: str, path_dir: Union[str, List[str]] = "") -> str:
        dir_str = path_dir if isinstance(path_dir, str) else "/".join([p for p in path_dir if p])
        q = urlencode({"filename": filename, "path_dir": dir_str, "backend": PROVIDER_ID})
        return f"/api/base/storage/files/download?{q}"

    async def save(
        self,
        file: Any,
        filename: str,
        path_dir: Union[str, List[str]] = "",
        access_rights: str = "rw",
        visibility: str = "private",
        metadata: Optional[Dict[str, Any]] = None,
    ) -> StorageFile:
        if isinstance(file, (bytes, bytearray, memoryview)):
            raw = bytes(file)
        elif hasattr(file, "read"):
            if hasattr(file, "seek"):
                s = file.seek(0)
                if inspect.iscoroutine(s):
                    await s
            raw = file.read()
            if inspect.iscoroutine(raw):
                raw = await raw
        else:
            raise TypeError("Type de fichier non supporté pour MelodiStorageServerBackend.save().")

        mime_type = (
            getattr(file, "content_type", None)
            or mimetypes.guess_type(filename)[0]
            or "application/octet-stream"
        )
        s3_key = self._to_s3_key(filename, path_dir)
        sha256 = hashlib.sha256(raw).hexdigest()
        extra_meta = normalize_storage_metadata(metadata)
        s3_meta: Dict[str, str] = {
            **{str(k).strip().lower(): str(v) for k, v in extra_meta.items() if v is not None},
            "visibility": visibility,
            "access_rights": access_rights,
            "sha256": sha256,
        }
        res = await self._client().put_object(
            bucket=self.bucket,
            key=s3_key,
            data=raw,
            content_type=mime_type,
            metadata=s3_meta,
        )
        dir_str = path_dir if isinstance(path_dir, str) else "/".join([p for p in path_dir if p])
        safe_name = secure_filename(filename) or filename
        return StorageFile(
            filename=safe_name,
            path_dir=dir_str,
            file_size=len(raw),
            mime_type=mime_type,
            storage_backend=PROVIDER_ID,
            metadata={
                **s3_meta,
                "filename": safe_name,
                "path": self._get_safe_path(filename, path_dir),
                "size": len(raw),
                "mime_type": mime_type,
                "etag": res.get("etag"),
                "sha256": sha256,
                "visibility": visibility,
                "backend": PROVIDER_ID,
            },
        )

    def read(self, filename: str, path_dir: Union[str, List[str]] = "") -> bytes:
        return self._client().get_object_sync(bucket=self.bucket, key=self._to_s3_key(filename, path_dir))

    async def read_stream(
        self,
        filename: str,
        path_dir: Union[str, List[str]] = "",
        offset: int = 0,
        length: Optional[int] = None,
        chunk_size: int = 1024 * 1024,
    ) -> AsyncIterator[bytes]:
        async for chunk in self._client().stream_object(
            bucket=self.bucket,
            key=self._to_s3_key(filename, path_dir),
            offset=offset,
            length=length,
            chunk_size=chunk_size,
        ):
            yield chunk

    def get_metadata(self, filename: str, path_dir: Union[str, List[str]] = "") -> Dict[str, Any]:
        s3_key = self._to_s3_key(filename, path_dir)
        head = self._client().head_object_sync(bucket=self.bucket, key=s3_key)
        custom = head.get("custom_metadata") or {}
        return {
            "filename": secure_filename(filename) or filename,
            "path": self._get_safe_path(filename, path_dir),
            "size": head["size"],
            "mime_type": head["mime_type"],
            "etag": head["etag"],
            "modified_at": head["modified_at"],
            "visibility": custom.get("visibility", "private"),
            "sha256": custom.get("sha256"),
            "backend": PROVIDER_ID,
            "custom_metadata": dict(custom),
            **custom,
        }

    def set_metadata(
        self,
        filename: str,
        metadata: Dict[str, Any],
        path_dir: Union[str, List[str]] = "",
        merge: bool = True,
    ) -> Dict[str, Any]:
        """Persiste ou met à jour les métadonnées ``x-amz-meta-*`` de l'objet sur Melodi Storage Server."""
        s3_key = self._to_s3_key(filename, path_dir)
        client = self._client()
        head = client.head_object_sync(bucket=self.bucket, key=s3_key)
        cleaned = normalize_storage_metadata(metadata)
        norm_new = {
            str(k).strip().lower(): str(v)
            for k, v in cleaned.items()
            if v is not None and str(k).strip().lower() not in IMMUTABLE_SYSTEM_METADATA_KEYS
        }

        if merge:
            updated_custom = dict(head.get("custom_metadata") or {})
            updated_custom.update(norm_new)
        else:
            updated_custom = dict(norm_new)

        client.copy_object_metadata_sync(
            bucket=self.bucket,
            key=s3_key,
            content_type=head.get("mime_type") or "application/octet-stream",
            metadata=updated_custom,
        )
        return {
            "filename": secure_filename(filename) or filename,
            "path": self._get_safe_path(filename, path_dir),
            "size": head["size"],
            "mime_type": head["mime_type"],
            "etag": head["etag"],
            "modified_at": self._now(),
            "visibility": updated_custom.get("visibility", "private"),
            "sha256": updated_custom.get("sha256"),
            "backend": PROVIDER_ID,
            "custom_metadata": dict(updated_custom),
            **updated_custom,
        }

    def update(self, filename: str, new_file, path_dir: Union[str, List[str]] = "") -> bool:
        if isinstance(new_file, (bytes, bytearray)):
            raw = bytes(new_file)
        elif hasattr(new_file, "read"):
            raw = new_file.read()
        else:
            raise TypeError("Type de fichier non supporté pour update().")
        s3_key = self._to_s3_key(filename, path_dir)
        mime_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"
        client = self._client()
        url = client._build_url(bucket=self.bucket, key=s3_key)
        signed = client._signed_headers("PUT", url, headers={"Content-Type": mime_type}, payload=raw)
        with client._sync_client() as c:
            resp = c.put(url, headers=signed, content=raw)
            client._raise_if_error(resp, "UpdateObject")
        return True

    def delete(self, filename: str, path_dir: Union[str, List[str]] = "") -> bool:
        return self._client().delete_object_sync(bucket=self.bucket, key=self._to_s3_key(filename, path_dir))

    def exists(self, filename: str, path_dir: Union[str, List[str]] = "") -> bool:
        try:
            self._client().head_object_sync(bucket=self.bucket, key=self._to_s3_key(filename, path_dir))
            return True
        except FileNotFoundError:
            return False
        except Exception:
            return False

    # --- Download, Listing, Folders, Visibility ---

    async def get_download_target(
        self,
        filename: str,
        path_dir: Union[str, List[str]] = "",
        expires_in: int = 300,
        as_attachment: bool = True,
    ) -> DownloadTarget:
        s3_key = self._to_s3_key(filename, path_dir)
        head = await asyncio.to_thread(self._client().head_object_sync, bucket=self.bucket, key=s3_key)
        dl_mode = str(self._config.get("download_mode") or StorageServerDefaults.DOWNLOAD_MODE).strip().lower()
        safe_name = secure_filename(filename) or filename

        if dl_mode == "presigned_url":
            exp = int(expires_in or self._config.get("presign_expires_seconds") or 300)
            url = self._client().presign(
                method="GET",
                bucket=self.bucket,
                key=s3_key,
                expires_secs=exp,
            )
            return DownloadTarget(
                mode="presigned_url",
                url=url,
                file_size=int(head.get("size") or 0),
                mime_type=str(head.get("mime_type") or "application/octet-stream"),
                etag=head.get("etag"),
                filename=safe_name,
            )

        return DownloadTarget(
            mode="stream",
            url=None,
            file_size=int(head.get("size") or 0),
            mime_type=str(head.get("mime_type") or "application/octet-stream"),
            etag=head.get("etag"),
            filename=safe_name,
        )

    async def list_objects(
        self,
        prefix: str = "",
        cursor: Optional[str] = None,
        limit: int = 100,
        delimiter: Optional[str] = None,
    ) -> StorageListResult:
        clean_pref = (prefix or "").replace("\\", "/").strip("/")
        if self.root_prefix and clean_pref:
            s3_prefix = f"{self.root_prefix}/{clean_pref}/"
        elif self.root_prefix:
            s3_prefix = f"{self.root_prefix}/"
        elif clean_pref:
            s3_prefix = f"{clean_pref}/"
        else:
            s3_prefix = ""

        res = await self._client().list_objects_v2(
            bucket=self.bucket,
            prefix=s3_prefix,
            delimiter=delimiter,
            continuation_token=cursor,
            max_keys=limit,
        )

        items: List[StorageObjectInfo] = []
        for cp in res.get("common_prefixes", []):
            rel = self._strip_root_prefix(cp).rstrip("/")
            if not rel:
                continue
            name = rel.rsplit("/", 1)[-1]
            p_dir = rel.rsplit("/", 1)[0] if "/" in rel else ""
            items.append(
                StorageObjectInfo(
                    filename=name,
                    path_dir=p_dir,
                    relative_path=rel,
                    file_size=0,
                    mime_type="inode/directory",
                    storage_backend=PROVIDER_ID,
                    is_dir=True,
                )
            )

        for obj in res.get("contents", []):
            raw_key = obj.get("key") or ""
            if raw_key.endswith("/"):
                continue  # Ignorer les objets marqueurs de dossier
            rel = self._strip_root_prefix(raw_key)
            if not rel:
                continue
            name = os.path.basename(rel)
            p_dir = os.path.dirname(rel).replace("\\", "/")
            if p_dir == ".":
                p_dir = ""
            mime = mimetypes.guess_type(name)[0] or "application/octet-stream"
            items.append(
                StorageObjectInfo(
                    filename=name,
                    path_dir=p_dir,
                    relative_path=rel,
                    file_size=int(obj.get("size") or 0),
                    mime_type=mime,
                    modified_at=obj.get("last_modified") or None,
                    etag=obj.get("etag") or None,
                    storage_backend=PROVIDER_ID,
                    is_dir=False,
                )
            )

        return StorageListResult(
            items=items,
            next_cursor=res.get("next_continuation_token"),
            prefix=clean_pref,
            storage_backend=PROVIDER_ID,
        )

    async def create_folder(self, path_dir: str) -> StorageObjectInfo:
        raw_parts = (path_dir or "").replace("\\", "/").split("/")
        safe_parts = [secure_filename(p.strip()) for p in raw_parts if p.strip() and p.strip() not in (".", "..")]
        safe_parts = [p for p in safe_parts if p]
        if not safe_parts:
            raise ValueError("Nom de dossier invalide.")

        rel = "/".join(safe_parts)
        s3_key = f"{self.root_prefix}/{rel}/" if self.root_prefix else f"{rel}/"
        await self._client().put_object(
            bucket=self.bucket,
            key=s3_key,
            data=b"",
            content_type="application/x-directory",
        )
        parent_dir = "/".join(safe_parts[:-1])
        return StorageObjectInfo(
            filename=safe_parts[-1],
            path_dir=parent_dir,
            relative_path=rel,
            file_size=0,
            mime_type="inode/directory",
            modified_at=self._now(),
            storage_backend=PROVIDER_ID,
            is_dir=True,
        )

    async def set_visibility(
        self,
        filename: str,
        visibility: str,
        path_dir: Union[str, List[str]] = "",
    ) -> Dict[str, Any]:
        norm_vis = (visibility or "").strip().lower()
        if norm_vis not in ("public", "private"):
            raise ValueError("La visibilité doit être 'public' ou 'private'.")
        s3_key = self._to_s3_key(filename, path_dir)
        head = await asyncio.to_thread(self._client().head_object_sync, bucket=self.bucket, key=s3_key)
        custom = dict(head.get("custom_metadata") or {})
        custom["visibility"] = norm_vis
        await self._client().copy_object_metadata(
            bucket=self.bucket,
            key=s3_key,
            content_type=head.get("mime_type") or "application/octet-stream",
            metadata=custom,
        )
        return {"visibility": norm_vis, "backend": PROVIDER_ID, **custom}

    async def test_connection(self, create_bucket_if_missing: bool = False, **kwargs) -> Dict[str, Any]:
        start = time.perf_counter()
        try:
            client = self._client()
            exists = await client.head_bucket(self.bucket)
            bucket_created = False
            if not exists and create_bucket_if_missing:
                await client.create_bucket(self.bucket)
                exists = True
                bucket_created = True
            elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
            if not exists:
                return {
                    "success": False,
                    "message": f"Connexion réussie au serveur ({client.endpoint}), mais le bucket '{self.bucket}' n'existe pas encore.",
                    "ping_ms": elapsed_ms,
                    "bucket_exists": False,
                }
            msg = (
                f"Bucket '{self.bucket}' créé et opérationnel sur {client.endpoint} !"
                if bucket_created
                else f"Connexion réussie à Melodi Storage Server ({client.endpoint} / bucket '{self.bucket}') !"
            )
            return {
                "success": True,
                "message": msg,
                "ping_ms": elapsed_ms,
                "bucket_exists": True,
                "bucket_created": bucket_created,
            }
        except Exception as exc:
            elapsed_ms = round((time.perf_counter() - start) * 1000, 2)
            return {
                "success": False,
                "message": f"Échec de connexion à Melodi Storage Server : {exc}",
                "ping_ms": elapsed_ms,
            }
