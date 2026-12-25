from __future__ import annotations

import hashlib
import unittest
from datetime import datetime, timezone
from urllib.parse import parse_qs, urlsplit

import httpx

from base.services.storage_service_registry import StorageServiceRegistry, validate_storage_backend
from modules.melodi_storage_server.config import PROVIDER_ID
from modules.melodi_storage_server.services.sigv4 import generate_presigned_url, sign_request_headers
from modules.melodi_storage_server.services.storage_backend import MelodiStorageServerBackend


class _MockMelodiS3Server:
    """Simule les endpoints S3 de Melodi Storage Server en mémoire pour httpx.MockTransport."""

    def __init__(self) -> None:
        self.buckets: set[str] = set()
        self.objects: dict[tuple[str, str], dict] = {}
        self.multiparts: dict[str, dict] = {}

    def handler(self, request: httpx.Request) -> httpx.Response:
        method = request.method.upper()
        path = request.url.path.lstrip("/")
        qs = parse_qs(request.url.query.decode("utf-8"), keep_blank_values=True)

        # Vérifier qu'une signature SigV4 est bien présente
        assert "Authorization" in request.headers and request.headers["Authorization"].startswith("AWS4-HMAC-SHA256 ")

        if not path:
            xml_buckets = "".join(f"<Bucket><Name>{b}</Name></Bucket>" for b in sorted(self.buckets))
            return httpx.Response(200, text=f"<ListAllMyBucketsResult><Buckets>{xml_buckets}</Buckets></ListAllMyBucketsResult>")

        parts = path.split("/", 1)
        bucket = parts[0]
        key = parts[1] if len(parts) > 1 else ""

        # Bucket operations
        if not key:
            if method == "HEAD":
                return httpx.Response(200 if bucket in self.buckets else 404)
            if method == "PUT":
                self.buckets.add(bucket)
                return httpx.Response(200)
            if method == "GET" and qs.get("list-type") == ["2"]:
                prefix = (qs.get("prefix") or [""])[0]
                delimiter = (qs.get("delimiter") or [None])[0]
                contents_xml = []
                common_prefixes: set[str] = set()
                for (b, k), obj in sorted(self.objects.items()):
                    if b != bucket or not k.startswith(prefix):
                        continue
                    rem = k[len(prefix):]
                    if delimiter and delimiter in rem:
                        sub = prefix + rem.split(delimiter, 1)[0] + delimiter
                        common_prefixes.add(sub)
                        continue
                    contents_xml.append(
                        f"<Contents><Key>{k}</Key><Size>{len(obj['data'])}</Size><ETag>\"{obj['etag']}\"</ETag></Contents>"
                    )
                cp_xml = "".join(f"<CommonPrefixes><Prefix>{p}</Prefix></CommonPrefixes>" for p in sorted(common_prefixes))
                return httpx.Response(
                    200,
                    text=f"<ListBucketResult>{''.join(contents_xml)}{cp_xml}</ListBucketResult>",
                )

        # Multipart init
        if method == "POST" and "uploads" in qs:
            uid = f"upl_{len(self.multiparts) + 1}"
            self.multiparts[uid] = {"bucket": bucket, "key": key, "parts": {}, "content_type": request.headers.get("Content-Type", "application/octet-stream")}
            return httpx.Response(200, text=f"<InitiateMultipartUploadResult><UploadId>{uid}</UploadId></InitiateMultipartUploadResult>")

        # Multipart part upload
        if method == "PUT" and "uploadId" in qs and "partNumber" in qs:
            uid = qs["uploadId"][0]
            pnum = int(qs["partNumber"][0])
            raw = request.content
            etag = hashlib.md5(raw).hexdigest()
            self.multiparts[uid]["parts"][pnum] = raw
            return httpx.Response(200, headers={"ETag": f'"{etag}"'})

        # Multipart complete
        if method == "POST" and "uploadId" in qs:
            uid = qs["uploadId"][0]
            mp = self.multiparts.pop(uid)
            assembled = b"".join(mp["parts"][k] for k in sorted(mp["parts"].keys()))
            etag = hashlib.md5(assembled).hexdigest()
            self.objects[(mp["bucket"], mp["key"])] = {
                "data": assembled,
                "content_type": mp["content_type"],
                "etag": etag,
                "meta": {},
            }
            return httpx.Response(200, text=f"<CompleteMultipartUploadResult><ETag>\"{etag}\"</ETag></CompleteMultipartUploadResult>")

        # Multipart abort
        if method == "DELETE" and "uploadId" in qs:
            uid = qs["uploadId"][0]
            existed = uid in self.multiparts
            self.multiparts.pop(uid, None)
            return httpx.Response(204 if existed else 404)

        # CopyObject (metadata replace / set_visibility)
        if method == "PUT" and "x-amz-copy-source" in request.headers:
            obj = self.objects.get((bucket, key))
            if not obj:
                return httpx.Response(404)
            new_meta = {
                k[len("x-amz-meta-"):]: v
                for k, v in request.headers.items()
                if k.lower().startswith("x-amz-meta-")
            }
            obj["meta"] = new_meta
            return httpx.Response(200, headers={"ETag": f'"{obj["etag"]}"'})

        # Standard object PUT / GET / HEAD / DELETE
        if method == "PUT":
            raw = request.content
            etag = hashlib.md5(raw).hexdigest()
            meta = {
                k[len("x-amz-meta-"):]: v
                for k, v in request.headers.items()
                if k.lower().startswith("x-amz-meta-")
            }
            self.objects[(bucket, key)] = {
                "data": raw,
                "content_type": request.headers.get("Content-Type", "application/octet-stream"),
                "etag": etag,
                "meta": meta,
            }
            return httpx.Response(200, headers={"ETag": f'"{etag}"'})

        if method == "HEAD":
            obj = self.objects.get((bucket, key))
            if not obj:
                return httpx.Response(404)
            hdrs = {
                "Content-Length": str(len(obj["data"])),
                "Content-Type": obj["content_type"],
                "ETag": f'"{obj["etag"]}"',
            }
            for mk, mv in obj["meta"].items():
                hdrs[f"x-amz-meta-{mk}"] = mv
            return httpx.Response(200, headers=hdrs)

        if method == "GET":
            obj = self.objects.get((bucket, key))
            if not obj:
                return httpx.Response(404)
            data = obj["data"]
            rng = request.headers.get("Range")
            if rng and rng.startswith("bytes="):
                s, e = rng[6:].split("-", 1)
                start = int(s)
                end = int(e) if e else len(data) - 1
                return httpx.Response(206, content=data[start : end + 1])
            return httpx.Response(200, content=data)

        if method == "DELETE":
            existed = (bucket, key) in self.objects
            self.objects.pop((bucket, key), None)
            return httpx.Response(204 if existed else 404)

        return httpx.Response(405)


class TestMelodiStorageServerModule(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.mock_s3 = _MockMelodiS3Server()
        self.transport = httpx.MockTransport(self.mock_s3.handler)
        self.backend = MelodiStorageServerBackend(
            config={
                "endpoint": "http://127.0.0.1:9000",
                "public_endpoint": "https://s3.example.com",
                "bucket": "melodi",
                "region": "us-east-1",
                "access_key": "melodiadmin",
                "secret_key": "melodiadmin",
                "root_prefix": "erp",
                "upload_mode": "presigned_put",
                "download_mode": "presigned_url",
            },
            transport=self.transport,
        )

    def test_sigv4_headers_and_presigned_url(self):
        dt = datetime(2026, 12, 25, 12, 0, 0, tzinfo=timezone.utc)
        hdrs = sign_request_headers(
            method="GET",
            url="http://127.0.0.1:9000/melodi/docs/test.pdf",
            access_key="melodiadmin",
            secret_key="melodiadmin",
            region="us-east-1",
            now=dt,
        )
        self.assertIn("AWS4-HMAC-SHA256 Credential=melodiadmin/20261225/us-east-1/s3/aws4_request", hdrs["Authorization"])

        presigned = generate_presigned_url(
            endpoint="https://s3.example.com",
            method="PUT",
            bucket="melodi",
            key="erp/video.mp4",
            access_key="melodiadmin",
            secret_key="melodiadmin",
            region="us-east-1",
            expires_secs=900,
            extra_query=[("partNumber", "1"), ("uploadId", "upl_1")],
            now=dt,
        )
        parsed = urlsplit(presigned)
        self.assertEqual(parsed.netloc, "s3.example.com")
        self.assertEqual(parsed.path, "/melodi/erp/video.mp4")
        qs = parse_qs(parsed.query)
        self.assertEqual(qs["X-Amz-Algorithm"], ["AWS4-HMAC-SHA256"])
        self.assertEqual(qs["partNumber"], ["1"])
        self.assertEqual(qs["uploadId"], ["upl_1"])
        self.assertIn("X-Amz-Signature", qs)

    def test_storage_service_registry_validation(self):
        is_valid, missing = validate_storage_backend(self.backend)
        self.assertTrue(is_valid)
        self.assertEqual(missing, [])

        reg = StorageServiceRegistry()
        desc = reg.register_service({
            "id": PROVIDER_ID,
            "name": "Melodi Storage Server",
            "backend": self.backend,
        })
        caps = desc.to_dict()["capabilities"]
        self.assertTrue(caps["supports_presigned_upload"])
        self.assertTrue(caps["supports_presigned_download"])
        self.assertTrue(caps["supports_list_objects"])
        self.assertTrue(caps["supports_folders"])
        self.assertTrue(caps["supports_visibility"])

    async def test_full_backend_lifecycle(self):
        # 1) Test connection + auto-create bucket
        tc = await self.backend.test_connection(create_bucket_if_missing=True)
        self.assertTrue(tc["success"])
        self.assertTrue(tc["bucket_created"])

        # 2) Save, exists, read, read_stream, metadata
        stored = await self.backend.save(b"hello melodi storage", "report.pdf", path_dir="finance", visibility="private")
        self.assertEqual(stored.storage_backend, PROVIDER_ID)
        self.assertTrue(self.backend.exists("report.pdf", path_dir="finance"))
        self.assertEqual(self.backend.read("report.pdf", path_dir="finance"), b"hello melodi storage")

        partial = bytearray()
        async for chunk in self.backend.read_stream("report.pdf", path_dir="finance", offset=6, length=6):
            partial.extend(chunk)
        self.assertEqual(bytes(partial), b"melodi")

        # 3) Visibility toggle
        vis_meta = await self.backend.set_visibility("report.pdf", "public", path_dir="finance")
        self.assertEqual(vis_meta["visibility"], "public")
        self.assertEqual(self.backend.get_metadata("report.pdf", path_dir="finance")["visibility"], "public")

        # 4) Create folder + ListObjectsV2 with delimiter="/"
        folder_obj = await self.backend.create_folder("courses/2026")
        self.assertTrue(folder_obj.is_dir)
        listed = await self.backend.list_objects(prefix="", delimiter="/")
        dir_names = sorted(i.filename for i in listed.items if i.is_dir)
        self.assertEqual(dir_names, ["courses", "finance"])

        # 5) Presigned download target
        dl = await self.backend.get_download_target("report.pdf", path_dir="finance")
        self.assertEqual(dl.mode, "presigned_url")
        self.assertTrue(dl.url.startswith("https://s3.example.com/melodi/erp/finance/report.pdf?"))

        # 6) Multipart upload (init -> presign -> upload_part -> complete)
        init_res = await self.backend.init_multipart("big.bin", path_dir="archives", total_size=10)
        self.assertEqual(init_res.transport, "presigned_put")
        signed_part = await self.backend.get_presigned_part_url(init_res.provider_upload_id, 1)
        self.assertIn("partNumber=1", signed_part["url"])

        p1 = await self.backend.upload_part(init_res.provider_upload_id, 1, b"12345")
        p2 = await self.backend.upload_part(init_res.provider_upload_id, 2, b"67890")
        done = await self.backend.complete_multipart(
            init_res.provider_upload_id,
            [p1.to_dict(), p2.to_dict()],
            "big.bin",
            path_dir="archives",
        )
        self.assertEqual(done.file_size, 10)
        self.assertEqual(self.backend.read("big.bin", path_dir="archives"), b"1234567890")

        # 7) Delete
        self.assertTrue(self.backend.delete("big.bin", path_dir="archives"))
        self.assertFalse(self.backend.exists("big.bin", path_dir="archives"))

    def test_secret_encryption_at_rest(self):
        from modules.melodi_storage_server.services.secret_cipher import ENC_PREFIX, decrypt_secret, encrypt_secret

        enc = encrypt_secret("super-secret-s3-key")
        self.assertTrue(enc.startswith(ENC_PREFIX))
        self.assertNotIn("super-secret-s3-key", enc)
        self.assertEqual(decrypt_secret(enc), "super-secret-s3-key")
        # Rétrocompatibilité avec valeur en clair historique
        self.assertEqual(decrypt_secret("legacy-plain"), "legacy-plain")


if __name__ == "__main__":
    unittest.main()
