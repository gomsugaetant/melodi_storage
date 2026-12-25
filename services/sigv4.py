"""
Signature AWS Signature V4 (headers & Presigned URLs) en Python pur,
strictement alignée avec Melodi Storage Server (`serveur_stokage/src/auth/{sigv4,presign}.rs`).
"""
from __future__ import annotations

import hashlib
import hmac
from datetime import datetime, timezone
from typing import Dict, Iterable, List, Optional, Tuple
from urllib.parse import quote, urlsplit

UNSIGNED_PAYLOAD = "UNSIGNED-PAYLOAD"
EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()


def uri_encode_component(value: str) -> str:
    return quote(str(value), safe="-_.~")


def uri_encode_path(path: str) -> str:
    return quote(str(path), safe="-_.~/")


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _derive_signing_key(secret_key: str, date_stamp: str, region: str, service: str = "s3") -> bytes:
    k_date = _hmac_sha256(("AWS4" + secret_key).encode("utf-8"), date_stamp)
    k_region = _hmac_sha256(k_date, region)
    k_service = _hmac_sha256(k_region, service)
    return _hmac_sha256(k_service, "aws4_request")


def _canonical_query_string(params: Iterable[Tuple[str, str]]) -> str:
    encoded = sorted((uri_encode_component(k), uri_encode_component(v)) for k, v in params)
    return "&".join(f"{k}={v}" for k, v in encoded)


def build_canonical_request(
    *,
    method: str,
    raw_path: str,
    query_params: Iterable[Tuple[str, str]],
    headers: Dict[str, str],
    signed_headers: List[str],
    payload_hash: str,
) -> str:
    canon_uri = uri_encode_path(raw_path or "/")
    canon_qs = _canonical_query_string(query_params)

    lower_headers = {k.strip().lower(): " ".join(str(v).strip().split()) for k, v in headers.items()}
    sorted_signed = sorted({h.strip().lower() for h in signed_headers})
    canon_headers = "".join(f"{h}:{lower_headers.get(h, '')}\n" for h in sorted_signed)
    signed_str = ";".join(sorted_signed)

    return "\n".join([
        method.upper(),
        canon_uri,
        canon_qs,
        canon_headers,
        signed_str,
        payload_hash,
    ])


def compute_sigv4_signature(
    *,
    secret_key: str,
    date_stamp: str,
    region: str,
    service: str,
    amz_date: str,
    canonical_request: str,
) -> str:
    scope = f"{date_stamp}/{region}/{service}/aws4_request"
    req_hash = hashlib.sha256(canonical_request.encode("utf-8")).hexdigest()
    string_to_sign = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{req_hash}"
    signing_key = _derive_signing_key(secret_key, date_stamp, region, service)
    return hmac.new(signing_key, string_to_sign.encode("utf-8"), hashlib.sha256).hexdigest()


def sign_request_headers(
    *,
    method: str,
    url: str,
    headers: Optional[Dict[str, str]] = None,
    payload: bytes = b"",
    payload_sha256: Optional[str] = None,
    access_key: str,
    secret_key: str,
    region: str = "us-east-1",
    query_params: Optional[List[Tuple[str, str]]] = None,
    now: Optional[datetime] = None,
) -> Dict[str, str]:
    """
    Retourne les en-têtes HTTP complets signés en AWS Signature V4.
    """
    dt = now or datetime.now(timezone.utc)
    amz_date = dt.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = dt.strftime("%Y%m%d")

    parsed = urlsplit(url)
    host = parsed.netloc
    raw_path = parsed.path or "/"

    q_params: List[Tuple[str, str]] = list(query_params or [])
    if parsed.query and not query_params:
        for pair in parsed.query.split("&"):
            if not pair:
                continue
            if "=" in pair:
                k, v = pair.split("=", 1)
                q_params.append((k, v))
            else:
                q_params.append((pair, ""))

    p_hash = payload_sha256 or (hashlib.sha256(payload).hexdigest() if payload else EMPTY_SHA256)

    out_headers: Dict[str, str] = {}
    for k, v in (headers or {}).items():
        if v is not None:
            out_headers[str(k)] = str(v)

    out_headers["Host"] = host
    out_headers["x-amz-date"] = amz_date
    out_headers["x-amz-content-sha256"] = p_hash

    # Signer host + tous les x-amz-* + content-type si présent
    signed_keys = sorted({
        k.lower()
        for k in out_headers.keys()
        if k.lower() in ("host", "content-type") or k.lower().startswith("x-amz-")
    })

    canonical_request = build_canonical_request(
        method=method,
        raw_path=raw_path,
        query_params=q_params,
        headers=out_headers,
        signed_headers=signed_keys,
        payload_hash=p_hash,
    )
    signature = compute_sigv4_signature(
        secret_key=secret_key,
        date_stamp=date_stamp,
        region=region,
        service="s3",
        amz_date=amz_date,
        canonical_request=canonical_request,
    )
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    out_headers["Authorization"] = (
        f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
        f"SignedHeaders={';'.join(signed_keys)}, Signature={signature}"
    )
    return out_headers


def generate_presigned_url(
    *,
    endpoint: str,
    method: str,
    bucket: str,
    key: str,
    access_key: str,
    secret_key: str,
    region: str = "us-east-1",
    expires_secs: int = 900,
    extra_query: Optional[List[Tuple[str, str]]] = None,
    now: Optional[datetime] = None,
) -> str:
    """
    Génère une URL présignée AWS Signature V4 (Path-Style) compatible avec Melodi Storage Server.
    """
    dt = now or datetime.now(timezone.utc)
    amz_date = dt.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = dt.strftime("%Y%m%d")

    parsed = urlsplit(endpoint.strip().rstrip("/"))
    scheme = parsed.scheme or "http"
    host = parsed.netloc
    base_path = parsed.path.rstrip("/")
    clean_key = key.lstrip("/")
    raw_path = f"{base_path}/{bucket}/{clean_key}"

    credential = f"{access_key}/{date_stamp}/{region}/s3/aws4_request"
    query_params: List[Tuple[str, str]] = [
        ("X-Amz-Algorithm", "AWS4-HMAC-SHA256"),
        ("X-Amz-Credential", credential),
        ("X-Amz-Date", amz_date),
        ("X-Amz-Expires", str(max(1, int(expires_secs)))),
        ("X-Amz-SignedHeaders", "host"),
    ]
    if extra_query:
        query_params.extend(extra_query)

    canonical_request = build_canonical_request(
        method=method.upper(),
        raw_path=raw_path,
        query_params=query_params,
        headers={"host": host},
        signed_headers=["host"],
        payload_hash=UNSIGNED_PAYLOAD,
    )
    signature = compute_sigv4_signature(
        secret_key=secret_key,
        date_stamp=date_stamp,
        region=region,
        service="s3",
        amz_date=amz_date,
        canonical_request=canonical_request,
    )
    query_params.append(("X-Amz-Signature", signature))

    qs = "&".join(f"{uri_encode_component(k)}={uri_encode_component(v)}" for k, v in query_params)
    return f"{scheme}://{host}{uri_encode_path(raw_path)}?{qs}"
