"""Migration initiale idempotente pour la table de configuration Melodi Storage Server."""
from __future__ import annotations

from sqlalchemy import text

from modules.melodi_storage_server.config import StorageServerTables


async def migrate(options: dict) -> bool:
    """Crée la table de configuration PostgreSQL si elle n'existe pas encore."""
    migration = options.get("migration")
    session = getattr(migration, "current_session", None)
    if session is None:
        return False

    table_name = StorageServerTables.CONFIG
    ddl = f"""
    CREATE TABLE IF NOT EXISTS {table_name} (
        id VARCHAR(50) PRIMARY KEY DEFAULT 'default',
        endpoint VARCHAR(500) NOT NULL DEFAULT 'http://127.0.0.1:9000',
        public_endpoint VARCHAR(500),
        bucket VARCHAR(255) NOT NULL DEFAULT 'melodi',
        region VARCHAR(64) NOT NULL DEFAULT 'us-east-1',
        access_key VARCHAR(255) NOT NULL DEFAULT '',
        secret_key VARCHAR(512) NOT NULL DEFAULT '',
        root_prefix VARCHAR(255) NOT NULL DEFAULT '',
        upload_mode VARCHAR(32) NOT NULL DEFAULT 'presigned_put',
        download_mode VARCHAR(32) NOT NULL DEFAULT 'presigned_url',
        presign_expires_seconds INTEGER NOT NULL DEFAULT 900,
        verify_ssl BOOLEAN NOT NULL DEFAULT TRUE,
        created_at TIMESTAMP NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMP NOT NULL DEFAULT NOW()
    )
    """
    await session.execute(text(ddl))
    return True
