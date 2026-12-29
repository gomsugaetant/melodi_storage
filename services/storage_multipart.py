"""Mixin d'upload multipart S3 (Presigned Direct-to-Storage & Proxy) pour Melodi Storage Server.

Responsabilité unique :
    Encapsuler l'encodage du jeton multipart (`upload_id::base64(key)`) et le cycle
    complet ``init_multipart`` → ``get_presigned_part_url`` / ``upload_part`` →
    ``complete_multipart`` / ``abort_multipart`` du contrat ``StorageInterface``.
"""
from __future__ import annotations

import asyncio
import base64
import hashlib
import inspect
import logging
import mimetypes
from typing import Any, Dict, List, Optional, Union

from werkzeug.utils import secure_filename

from core.file_management.storage_interface import (
    MultipartInitResult,
    PartUploadResult,
    StorageFile,
)
from modules.melodi_storage.config import PROVIDER_ID

logger = logging.getLogger("melodi_storage.multipart")


def encode_multipart_token(upload_id: str, full_key: str) -> str:
    """Encode l'identifiant d'upload S3 et la clé complète dans un jeton opaque."""
    b64_key = base64.urlsafe_b64encode(full_key.encode("utf-8")).decode("ascii")
    return f"{upload_id}::{b64_key}"


def decode_multipart_token(token: str) -> tuple[str, str]:
    """Décode un jeton multipart en couple ``(upload_id, full_key)``."""
    if "::" not in (token or ""):
        raise ValueError("Identifiant multipart Melodi Storage Server invalide.")
    upload_id, b64_key = token.split("::", 1)
    full_key = base64.urlsafe_b64decode(b64_key.encode("ascii")).decode("utf-8")
    return upload_id, full_key


class StorageMultipartMixin:
    """Mixin fournissant les opérations S3 Multipart Upload à ``MelodiStorageServerBackend``."""

    async def init_multipart(
        self,
        filename: str,
        path_dir: Union[str, List[str]] = "",
        total_size: int = 0,
        mime_type: str = "application/octet-stream",
        part_size: Optional[int] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> MultipartInitResult:
        """Initialise un upload multipart S3 et retourne le jeton + transport recommandé."""
        caps = self.get_capabilities()  # type: ignore[attr-defined]
        eff_part_size = max(caps.min_part_size, min(caps.max_part_size, int(part_size or caps.default_part_size)))
        s3_key = self._to_s3_key(filename, path_dir)  # type: ignore[attr-defined]
        meta_str = {str(k): str(v) for k, v in (metadata or {}).items() if v is not None}
        upload_id = await self._client().create_multipart_upload(  # type: ignore[attr-defined]
            bucket=self.bucket,  # type: ignore[attr-defined]
            key=s3_key,
            content_type=mime_type or "application/octet-stream",
            metadata=meta_str,
        )
        token = encode_multipart_token(upload_id, s3_key)
        return MultipartInitResult(
            provider_upload_id=token,
            part_size=eff_part_size,
            transport=caps.default_frontend_transport,
            transport_config={"bucket": self.bucket},  # type: ignore[attr-defined]
        )

    async def get_presigned_part_url(
        self,
        provider_upload_id: str,
        part_number: int,
        expires_in: int = 900,
    ) -> Dict[str, Any]:
        """Génère une URL pré-signée SigV4 ``PUT`` pour téléverser une part directement."""
        upload_id, full_key = decode_multipart_token(provider_upload_id)
        exp = int(expires_in or self._config.get("presign_expires_seconds") or 900)  # type: ignore[attr-defined]
        url = self._client().presign(  # type: ignore[attr-defined]
            method="PUT",
            bucket=self.bucket,  # type: ignore[attr-defined]
            key=full_key,
            expires_secs=exp,
            extra_query=[("partNumber", str(int(part_number))), ("uploadId", upload_id)],
        )
        return {"url": url, "headers": {}}

    async def upload_part(
        self,
        provider_upload_id: str,
        part_number: int,
        chunk_data: Any,
        expected_sha256: Optional[str] = None,
    ) -> PartUploadResult:
        """Transfère une part en mode proxy avec vérification SHA-256 optionnelle."""
        upload_id, full_key = decode_multipart_token(provider_upload_id)
        if isinstance(chunk_data, (bytes, bytearray, memoryview)):
            raw = bytes(chunk_data)
        elif hasattr(chunk_data, "__aiter__"):
            buf = bytearray()
            async for block in chunk_data:
                if block:
                    buf.extend(block)
            raw = bytes(buf)
        elif hasattr(chunk_data, "read"):
            raw = chunk_data.read()
            if inspect.iscoroutine(raw):
                raw = await raw
        else:
            raise TypeError("Type de chunk non supporté pour upload_part().")

        digest = hashlib.sha256(raw).hexdigest()
        if expected_sha256 and digest.lower() != expected_sha256.strip().lower():
            raise ValueError(f"Intégrité SHA-256 invalide pour la part {part_number}.")

        etag = await self._client().upload_part(  # type: ignore[attr-defined]
            bucket=self.bucket,  # type: ignore[attr-defined]
            key=full_key,
            upload_id=upload_id,
            part_number=part_number,
            data=raw,
        )
        return PartUploadResult(part_number=part_number, etag=etag, size=len(raw), sha256=digest)

    async def complete_multipart(
        self,
        provider_upload_id: str,
        parts: List[Dict[str, Any]],
        filename: str,
        path_dir: Union[str, List[str]] = "",
        visibility: str = "private",
        access_rights: str = "rw",
        mime_type: Optional[str] = None,
        metadata: Optional[Dict[str, Any]] = None,
    ) -> StorageFile:
        """Finalise l'upload multipart S3 et retourne le descripteur ``StorageFile``."""
        upload_id, full_key = decode_multipart_token(provider_upload_id)
        comp = await self._client().complete_multipart_upload(  # type: ignore[attr-defined]
            bucket=self.bucket,  # type: ignore[attr-defined]
            key=full_key,
            upload_id=upload_id,
            parts=parts,
        )
        file_size = sum(int(p.get("size") or 0) for p in parts)
        etag = comp.get("etag") or ""
        custom_meta: Dict[str, Any] = {}
        try:
            head = await asyncio.to_thread(
                self._client().head_object_sync,  # type: ignore[attr-defined]
                bucket=self.bucket,  # type: ignore[attr-defined]
                key=full_key,
            )
            file_size = int(head.get("size") or file_size)
            etag = head.get("etag") or etag
            custom_meta = dict(head.get("custom_metadata") or {})
        except Exception as exc:
            logger.debug("HeadObject post-complete_multipart ignoré pour %s: %s", full_key, exc)

        if metadata and hasattr(self, "set_metadata"):
            try:
                updated = await asyncio.to_thread(
                    self.set_metadata,  # type: ignore[attr-defined]
                    filename,
                    metadata,
                    path_dir,
                    True,
                )
                if isinstance(updated, dict) and isinstance(updated.get("custom_metadata"), dict):
                    custom_meta.update(updated["custom_metadata"])
            except Exception as exc:
                logger.debug("set_metadata post-complete_multipart ignoré pour %s: %s", full_key, exc)

        eff_mime = mime_type or mimetypes.guess_type(filename)[0] or "application/octet-stream"
        dir_str = path_dir if isinstance(path_dir, str) else "/".join([p for p in path_dir if p])
        safe_name = secure_filename(filename) or filename
        return StorageFile(
            filename=safe_name,
            path_dir=dir_str,
            file_size=file_size,
            mime_type=eff_mime,
            storage_backend=PROVIDER_ID,
            metadata={
                **custom_meta,
                "filename": safe_name,
                "path": self._get_safe_path(filename, path_dir),  # type: ignore[attr-defined]
                "size": file_size,
                "mime_type": eff_mime,
                "etag": etag,
                "visibility": custom_meta.get("visibility", visibility),
                "backend": PROVIDER_ID,
            },
        )

    async def abort_multipart(self, provider_upload_id: str) -> bool:
        """Annule un upload multipart S3 en cours et libère les parts temporaires."""
        try:
            upload_id, full_key = decode_multipart_token(provider_upload_id)
        except ValueError:
            return False
        return await self._client().abort_multipart_upload(  # type: ignore[attr-defined]
            bucket=self.bucket,  # type: ignore[attr-defined]
            key=full_key,
            upload_id=upload_id,
        )
