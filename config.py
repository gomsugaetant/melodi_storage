from __future__ import annotations

from core import get_prefix_table
from core.db.base_module_tables import BaseModuleTables

MODULE_NAME = "melodi_storage_server"
PREFIX_TABLE = get_prefix_table(MODULE_NAME)
PROVIDER_ID = "melodi_storage_server"


class StorageServerTables(BaseModuleTables):
    """Tables SQL préfixées du module `melodi_storage_server`."""

    CONFIG = f"{PREFIX_TABLE}config"


class StorageServerDefaults:
    ENDPOINT = "http://127.0.0.1:9000"
    BUCKET = "melodi"
    REGION = "us-east-1"
    UPLOAD_MODE = "presigned_put"       # presigned_put | proxy_chunked
    DOWNLOAD_MODE = "presigned_url"     # presigned_url | stream
    PRESIGN_EXPIRES_SECONDS = 900
    VERIFY_SSL = True
