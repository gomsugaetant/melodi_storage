"""Chiffrement authentifié au repos des secrets de Melodi Storage Server.

Responsabilité unique :
    Chiffrer et déchiffrer la ``secret_key`` S3 avant persistance en base de données
    en dérivant une clé cryptographique depuis ``core_secret_key`` / ``MELODI_SECRET_KEY``,
    avec rétrocompatibilité transparente pour les valeurs historiques en clair.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import os
import secrets
from typing import Any

ENC_PREFIX = "enc:v1:"


def _resolve_master_secret(app: Any = None) -> bytes:
    """Résout le secret maître applicatif depuis la config Core ou l'environnement."""
    candidates = [
        os.environ.get("MELODI_SECRET_KEY"),
        getattr(getattr(app, "config", None), "SECRET_KEY", None),
        getattr(getattr(app, "config", None), "CORE_SECRET_KEY", None),
    ]
    for cand in candidates:
        if cand and str(cand).strip():
            return str(cand).strip().encode("utf-8")

    # Lecture de config/core_secret_key.config si présent
    cfg_path = os.path.join(os.getcwd(), "config", "core_secret_key.config")
    if os.path.isfile(cfg_path):
        try:
            with open(cfg_path, "r", encoding="utf-8") as fh:
                val = fh.read().strip()
                if val:
                    return val.encode("utf-8")
        except OSError:
            pass

    return b"melodi-storage-server-ephemeral-fallback-key"


def _derive_keys(master: bytes, salt: bytes) -> tuple[bytes, bytes]:
    enc_key = hashlib.sha256(master + b"|enc|" + salt).digest()
    mac_key = hashlib.sha256(master + b"|mac|" + salt).digest()
    return enc_key, mac_key


def _keystream(enc_key: bytes, nonce: bytes, length: int) -> bytes:
    out = bytearray()
    counter = 0
    while len(out) < length:
        block = hashlib.sha256(enc_key + nonce + counter.to_bytes(4, "big")).digest()
        out.extend(block)
        counter += 1
    return bytes(out[:length])


def encrypt_secret(plaintext: str, app: Any = None) -> str:
    """Chiffre un secret en chaîne authentifiée ``enc:v1:...`` (HMAC-SHA256 + CTR)."""
    if not plaintext:
        return ""
    if plaintext.startswith(ENC_PREFIX):
        return plaintext

    master = _resolve_master_secret(app)
    nonce = secrets.token_bytes(16)
    enc_key, mac_key = _derive_keys(master, nonce)
    raw = plaintext.encode("utf-8")
    stream = _keystream(enc_key, nonce, len(raw))
    cipher = bytes(a ^ b for a, b in zip(raw, stream))
    tag = hmac.new(mac_key, nonce + cipher, hashlib.sha256).digest()
    token = base64.urlsafe_b64encode(nonce + tag + cipher).decode("ascii")
    return f"{ENC_PREFIX}{token}"


def decrypt_secret(stored: str, app: Any = None) -> str:
    """Déchiffre un secret ``enc:v1:...`` (ou retourne la valeur en clair si legacy)."""
    if not stored:
        return ""
    if not stored.startswith(ENC_PREFIX):
        return stored

    token = stored[len(ENC_PREFIX) :]
    try:
        blob = base64.urlsafe_b64decode(token.encode("ascii"))
    except Exception as exc:
        raise ValueError("Format de secret chiffré invalide.") from exc
    if len(blob) < 48:
        raise ValueError("Secret chiffré tronqué.")

    nonce = blob[:16]
    tag = blob[16:48]
    cipher = blob[48:]
    master = _resolve_master_secret(app)
    enc_key, mac_key = _derive_keys(master, nonce)
    expected_tag = hmac.new(mac_key, nonce + cipher, hashlib.sha256).digest()
    if not hmac.compare_digest(tag, expected_tag):
        raise ValueError("Échec de vérification d'intégrité de la clé secrète.")

    stream = _keystream(enc_key, nonce, len(cipher))
    raw = bytes(a ^ b for a, b in zip(cipher, stream))
    return raw.decode("utf-8")
