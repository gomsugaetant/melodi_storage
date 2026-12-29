"""
Client S3 asynchrone/synchrone léger basé sur `httpx` + SigV4 natif
pour communiquer avec Melodi Storage Server (serveur_stokage).
"""
from __future__ import annotations

import hashlib
import xml.etree.ElementTree as ET
from typing import Any, AsyncIterator, Dict, List, Optional, Tuple
from urllib.parse import quote, unquote, urlencode

import httpx

from .sigv4 import UNSIGNED_PAYLOAD, generate_presigned_url, sign_request_headers, uri_encode_component, uri_encode_path


def encode_s3_meta_value(value: Any) -> str:
    """Encode une valeur de métadonnée pour header HTTP ``x-amz-meta-*`` (UTF-8 / retours ligne sûrs)."""
    raw = str(value)
    if all(32 <= ord(ch) <= 126 for ch in raw) and not raw.startswith("utf8:"):
        return raw
    return "utf8:" + quote(raw, safe="")


def decode_s3_meta_value(value: Any) -> str:
    """Décode une valeur de header HTTP ``x-amz-meta-*`` éventuellement encodée en ``utf8:``."""
    raw = str(value)
    if raw.startswith("utf8:"):
        return unquote(raw[5:])
    return raw


class S3RequestError(Exception):
    """Erreur HTTP retournée par Melodi Storage Server."""

    def __init__(self, message: str, status_code: int = 500, body: str = ""):
        super().__init__(message)
        self.status_code = status_code
        self.body = body


def _strip_ns(tag: str) -> str:
    return tag.split("}", 1)[-1] if "}" in tag else tag


class MelodiS3Client:
    """Client HTTP S3 Path-Style pour Melodi Storage Server."""

    def __init__(
        self,
        *,
        endpoint: str,
        access_key: str,
        secret_key: str,
        region: str = "us-east-1",
        public_endpoint: str = "",
        verify_ssl: bool = True,
        timeout: float = 120.0,
        transport: Any = None,
    ):
        self.endpoint = (endpoint or "").strip().rstrip("/")
        self.public_endpoint = (public_endpoint or "").strip().rstrip("/") or self.endpoint
        self.access_key = access_key or ""
        self.secret_key = secret_key or ""
        self.region = (region or "us-east-1").strip()
        self.verify_ssl = bool(verify_ssl)
        self.timeout = float(timeout)
        self._transport = transport

    def _build_url(self, bucket: str = "", key: str = "", query_params: Optional[List[Tuple[str, str]]] = None) -> str:
        if bucket and key:
            path = f"/{bucket}/{key.lstrip('/')}"
        elif bucket:
            path = f"/{bucket}"
        else:
            path = "/"
        url = f"{self.endpoint}{uri_encode_path(path)}"
        if query_params:
            qs = "&".join(
                f"{uri_encode_component(k)}={uri_encode_component(v)}" if v != "" else uri_encode_component(k)
                for k, v in query_params
            )
            url = f"{url}?{qs}"
        return url

    def _signed_headers(
        self,
        method: str,
        url: str,
        headers: Optional[Dict[str, str]] = None,
        payload: bytes = b"",
        payload_sha256: Optional[str] = None,
        query_params: Optional[List[Tuple[str, str]]] = None,
    ) -> Dict[str, str]:
        return sign_request_headers(
            method=method,
            url=url,
            headers=headers,
            payload=payload,
            payload_sha256=payload_sha256,
            access_key=self.access_key,
            secret_key=self.secret_key,
            region=self.region,
            query_params=query_params,
        )

    def _async_client(self) -> httpx.AsyncClient:
        kwargs: Dict[str, Any] = {"verify": self.verify_ssl, "timeout": self.timeout}
        if self._transport is not None:
            kwargs["transport"] = self._transport
        return httpx.AsyncClient(**kwargs)

    def _sync_client(self) -> httpx.Client:
        kwargs: Dict[str, Any] = {"verify": self.verify_ssl, "timeout": self.timeout}
        if self._transport is not None:
            kwargs["transport"] = self._transport
        return httpx.Client(**kwargs)

    @staticmethod
    def _raise_if_error(resp: httpx.Response, action: str) -> None:
        if resp.status_code == 404:
            raise FileNotFoundError(f"S3 {action}: ressource introuvable (404).")
        if resp.status_code >= 400:
            raise S3RequestError(
                f"Erreur Melodi Storage Server ({action}) HTTP {resp.status_code}: {resp.text[:300]}",
                status_code=resp.status_code,
                body=resp.text[:500],
            )

    def presign(
        self,
        *,
        method: str,
        bucket: str,
        key: str,
        expires_secs: int = 900,
        extra_query: Optional[List[Tuple[str, str]]] = None,
    ) -> str:
        return generate_presigned_url(
            endpoint=self.public_endpoint,
            method=method,
            bucket=bucket,
            key=key,
            access_key=self.access_key,
            secret_key=self.secret_key,
            region=self.region,
            expires_secs=expires_secs,
            extra_query=extra_query,
        )

    # --- Buckets ---

    async def list_buckets(self) -> List[str]:
        url = self._build_url()
        headers = self._signed_headers("GET", url)
        async with self._async_client() as client:
            resp = await client.get(url, headers=headers)
            self._raise_if_error(resp, "ListBuckets")
            root = ET.fromstring(resp.text)
            buckets: List[str] = []
            for elem in root.iter():
                if _strip_ns(elem.tag) == "Name" and elem.text:
                    buckets.append(elem.text.strip())
            return buckets

    async def head_bucket(self, bucket: str) -> bool:
        url = self._build_url(bucket=bucket)
        headers = self._signed_headers("HEAD", url)
        async with self._async_client() as client:
            resp = await client.head(url, headers=headers)
            if resp.status_code == 404:
                return False
            self._raise_if_error(resp, "HeadBucket")
            return True

    async def create_bucket(self, bucket: str) -> bool:
        url = self._build_url(bucket=bucket)
        headers = self._signed_headers("PUT", url)
        async with self._async_client() as client:
            resp = await client.put(url, headers=headers)
            if resp.status_code == 409:
                return True
            self._raise_if_error(resp, "CreateBucket")
            return True

    # --- Objects (Async) ---

    async def put_object(
        self,
        *,
        bucket: str,
        key: str,
        data: bytes,
        content_type: str = "application/octet-stream",
        metadata: Optional[Dict[str, str]] = None,
    ) -> Dict[str, Any]:
        url = self._build_url(bucket=bucket, key=key)
        hdrs: Dict[str, str] = {"Content-Type": content_type or "application/octet-stream"}
        for k, v in (metadata or {}).items():
            if v is not None:
                hdrs[f"x-amz-meta-{str(k).strip().lower()}"] = encode_s3_meta_value(v)
        signed = self._signed_headers("PUT", url, headers=hdrs, payload=data)
        async with self._async_client() as client:
            resp = await client.put(url, headers=signed, content=data)
            self._raise_if_error(resp, "PutObject")
            return {
                "etag": (resp.headers.get("ETag") or resp.headers.get("etag") or "").strip('"'),
                "size": len(data),
            }

    async def stream_object(
        self,
        *,
        bucket: str,
        key: str,
        offset: int = 0,
        length: Optional[int] = None,
        chunk_size: int = 1024 * 1024,
    ) -> AsyncIterator[bytes]:
        url = self._build_url(bucket=bucket, key=key)
        hdrs: Dict[str, str] = {}
        if offset > 0 or length is not None:
            start = max(0, int(offset))
            if length is not None:
                end = start + max(0, int(length)) - 1
                hdrs["Range"] = f"bytes={start}-{end}"
            else:
                hdrs["Range"] = f"bytes={start}-"
        signed = self._signed_headers("GET", url, headers=hdrs)
        async with self._async_client() as client:
            async with client.stream("GET", url, headers=signed) as resp:
                if resp.status_code == 404:
                    raise FileNotFoundError(f"Objet S3 '{key}' introuvable.")
                if resp.status_code >= 400:
                    body = await resp.aread()
                    raise S3RequestError(
                        f"Erreur S3 GetObject HTTP {resp.status_code}: {body[:300]!r}",
                        status_code=resp.status_code,
                    )
                async for chunk in resp.aiter_bytes(chunk_size=max(4096, int(chunk_size))):
                    if chunk:
                        yield chunk

    async def copy_object_metadata(
        self,
        *,
        bucket: str,
        key: str,
        content_type: str,
        metadata: Dict[str, str],
    ) -> Dict[str, Any]:
        url = self._build_url(bucket=bucket, key=key)
        hdrs: Dict[str, str] = {
            "x-amz-copy-source": uri_encode_path(f"/{bucket}/{key.lstrip('/')}"),
            "x-amz-metadata-directive": "REPLACE",
            "Content-Type": content_type or "application/octet-stream",
        }
        for k, v in (metadata or {}).items():
            if v is not None:
                hdrs[f"x-amz-meta-{str(k).strip().lower()}"] = encode_s3_meta_value(v)
        signed = self._signed_headers("PUT", url, headers=hdrs)
        async with self._async_client() as client:
            resp = await client.put(url, headers=signed)
            self._raise_if_error(resp, "CopyObject")
            return {"etag": (resp.headers.get("ETag") or "").strip('"')}

    async def list_objects_v2(
        self,
        *,
        bucket: str,
        prefix: str = "",
        delimiter: Optional[str] = None,
        continuation_token: Optional[str] = None,
        max_keys: int = 100,
    ) -> Dict[str, Any]:
        q: List[Tuple[str, str]] = [("list-type", "2"), ("max-keys", str(max(1, min(int(max_keys), 1000))))]
        if prefix:
            q.append(("prefix", prefix))
        if delimiter:
            q.append(("delimiter", delimiter))
        if continuation_token:
            q.append(("continuation-token", continuation_token))

        url = self._build_url(bucket=bucket, query_params=q)
        signed = self._signed_headers("GET", url, query_params=q)
        async with self._async_client() as client:
            resp = await client.get(url, headers=signed)
            self._raise_if_error(resp, "ListObjectsV2")
            root = ET.fromstring(resp.text)

            contents: List[Dict[str, Any]] = []
            common_prefixes: List[str] = []
            next_token: Optional[str] = None

            for child in root:
                tag = _strip_ns(child.tag)
                if tag == "Contents":
                    item: Dict[str, Any] = {}
                    for sub in child:
                        st = _strip_ns(sub.tag)
                        if st == "Key":
                            item["key"] = sub.text or ""
                        elif st == "Size":
                            item["size"] = int(sub.text or 0)
                        elif st == "LastModified":
                            item["last_modified"] = sub.text or ""
                        elif st == "ETag":
                            item["etag"] = (sub.text or "").strip('"')
                    if item.get("key"):
                        contents.append(item)
                elif tag == "CommonPrefixes":
                    for sub in child:
                        if _strip_ns(sub.tag) == "Prefix" and sub.text:
                            common_prefixes.append(sub.text)
                elif tag == "NextContinuationToken" and child.text:
                    next_token = child.text.strip()

            return {
                "contents": contents,
                "common_prefixes": common_prefixes,
                "next_continuation_token": next_token,
            }

    # --- Multipart Upload ---

    async def create_multipart_upload(
        self,
        *,
        bucket: str,
        key: str,
        content_type: str = "application/octet-stream",
        metadata: Optional[Dict[str, str]] = None,
    ) -> str:
        q = [("uploads", "")]
        url = self._build_url(bucket=bucket, key=key, query_params=q)
        hdrs: Dict[str, str] = {"Content-Type": content_type or "application/octet-stream"}
        for k, v in (metadata or {}).items():
            if v is not None:
                hdrs[f"x-amz-meta-{str(k).strip().lower()}"] = encode_s3_meta_value(v)
        signed = self._signed_headers("POST", url, headers=hdrs, query_params=q)
        async with self._async_client() as client:
            resp = await client.post(url, headers=signed)
            self._raise_if_error(resp, "CreateMultipartUpload")
            root = ET.fromstring(resp.text)
            for elem in root.iter():
                if _strip_ns(elem.tag) == "UploadId" and elem.text:
                    return elem.text.strip()
            raise S3RequestError("UploadId manquant dans la réponse CreateMultipartUpload.", status_code=500)

    async def upload_part(
        self,
        *,
        bucket: str,
        key: str,
        upload_id: str,
        part_number: int,
        data: bytes,
    ) -> str:
        q = [("partNumber", str(part_number)), ("uploadId", upload_id)]
        url = self._build_url(bucket=bucket, key=key, query_params=q)
        signed = self._signed_headers("PUT", url, payload=data, query_params=q)
        async with self._async_client() as client:
            resp = await client.put(url, headers=signed, content=data)
            self._raise_if_error(resp, "UploadPart")
            return (resp.headers.get("ETag") or resp.headers.get("etag") or "").strip('"')

    async def complete_multipart_upload(
        self,
        *,
        bucket: str,
        key: str,
        upload_id: str,
        parts: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        q = [("uploadId", upload_id)]
        url = self._build_url(bucket=bucket, key=key, query_params=q)
        sorted_parts = sorted(parts, key=lambda p: int(p["part_number"]))
        xml_parts = "".join(
            f"<Part><PartNumber>{int(p['part_number'])}</PartNumber><ETag>\"{str(p.get('etag', '')).strip('\"')}\"</ETag></Part>"
            for p in sorted_parts
        )
        body = f"<CompleteMultipartUpload>{xml_parts}</CompleteMultipartUpload>".encode("utf-8")
        signed = self._signed_headers(
            "POST",
            url,
            headers={"Content-Type": "application/xml"},
            payload=body,
            query_params=q,
        )
        async with self._async_client() as client:
            resp = await client.post(url, headers=signed, content=body)
            self._raise_if_error(resp, "CompleteMultipartUpload")
            etag = ""
            try:
                root = ET.fromstring(resp.text)
                for elem in root.iter():
                    if _strip_ns(elem.tag) == "ETag" and elem.text:
                        etag = elem.text.strip().strip('"')
                        break
            except Exception:
                pass
            return {"etag": etag}

    async def abort_multipart_upload(self, *, bucket: str, key: str, upload_id: str) -> bool:
        q = [("uploadId", upload_id)]
        url = self._build_url(bucket=bucket, key=key, query_params=q)
        signed = self._signed_headers("DELETE", url, query_params=q)
        async with self._async_client() as client:
            resp = await client.delete(url, headers=signed)
            if resp.status_code == 404:
                return False
            self._raise_if_error(resp, "AbortMultipartUpload")
            return True

    # --- Méthodes synchrones (pour les méthodes sync héritées de StorageInterface) ---

    def get_object_sync(self, *, bucket: str, key: str) -> bytes:
        url = self._build_url(bucket=bucket, key=key)
        signed = self._signed_headers("GET", url)
        with self._sync_client() as client:
            resp = client.get(url, headers=signed)
            self._raise_if_error(resp, "GetObject")
            return resp.content

    def head_object_sync(self, *, bucket: str, key: str) -> Dict[str, Any]:
        url = self._build_url(bucket=bucket, key=key)
        signed = self._signed_headers("HEAD", url)
        with self._sync_client() as client:
            resp = client.head(url, headers=signed)
            self._raise_if_error(resp, "HeadObject")
            custom_meta: Dict[str, str] = {}
            for k, v in resp.headers.items():
                kl = k.lower()
                if kl.startswith("x-amz-meta-"):
                    custom_meta[kl[len("x-amz-meta-"):]] = decode_s3_meta_value(v)
            return {
                "size": int(resp.headers.get("Content-Length") or 0),
                "mime_type": resp.headers.get("Content-Type") or "application/octet-stream",
                "etag": (resp.headers.get("ETag") or "").strip('"'),
                "modified_at": resp.headers.get("Last-Modified") or "",
                "custom_metadata": custom_meta,
            }

    def copy_object_metadata_sync(
        self,
        *,
        bucket: str,
        key: str,
        content_type: str,
        metadata: Dict[str, Any],
    ) -> Dict[str, Any]:
        url = self._build_url(bucket=bucket, key=key)
        hdrs: Dict[str, str] = {
            "x-amz-copy-source": uri_encode_path(f"/{bucket}/{key.lstrip('/')}"),
            "x-amz-metadata-directive": "REPLACE",
            "Content-Type": content_type or "application/octet-stream",
        }
        for k, v in (metadata or {}).items():
            if v is not None:
                hdrs[f"x-amz-meta-{str(k).strip().lower()}"] = encode_s3_meta_value(v)
        signed = self._signed_headers("PUT", url, headers=hdrs)
        with self._sync_client() as client:
            resp = client.put(url, headers=signed)
            self._raise_if_error(resp, "CopyObject")
            return {"etag": (resp.headers.get("ETag") or "").strip('"')}

    def delete_object_sync(self, *, bucket: str, key: str) -> bool:
        url = self._build_url(bucket=bucket, key=key)
        signed = self._signed_headers("DELETE", url)
        with self._sync_client() as client:
            resp = client.delete(url, headers=signed)
            if resp.status_code == 404:
                return False
            self._raise_if_error(resp, "DeleteObject")
            return True
