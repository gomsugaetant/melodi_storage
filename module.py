"""Point d'entrée du module MELODI Storage Server (`melodi_storage_server`)."""
from __future__ import annotations

import logging
from typing import Any

from core.module import ApplicationModule, Permission
from modules.melodi_storage_server.config import MODULE_NAME, PROVIDER_ID
from modules.melodi_storage_server.controllers import (
    StorageServerAdminWebController,
    StorageServerConfigAPIController,
)
from modules.melodi_storage_server.models import MelodiStorageServerConfigModel
from modules.melodi_storage_server.services import (
    MelodiStorageServerBackend,
    StorageServerConfigService,
)

logger = logging.getLogger("melodi_storage_server.module")


class MelodiStorageServerModule(ApplicationModule):
    """
    Module connecteur officiel entre MELODI ERP et Melodi Storage Server (serveur S3 Rust).
    Enregistre automatiquement le fournisseur `melodi_storage_server` dans `StorageServiceRegistry`.
    """

    def __init__(self) -> None:
        super().__init__(name=MODULE_NAME, router_name=MODULE_NAME)
        self.config_service: StorageServerConfigService | None = None
        self.storage_backend: MelodiStorageServerBackend | None = None

    def _get_permissions(self) -> list[Permission]:
        return [
            Permission(
                self,
                "config:read",
                description="Consulter la configuration Melodi Storage Server",
                title_key="mss.perm_config_read_title",
                description_key="mss.perm_config_read_desc",
            ),
            Permission(
                self,
                "config:write",
                description="Modifier et tester la configuration Melodi Storage Server",
                title_key="mss.perm_config_write_title",
                description_key="mss.perm_config_write_desc",
            ),
        ]

    async def run_dev_migrations(self) -> None:
        if getattr(self.app, "db", None):
            await self.app.db.create_all([MelodiStorageServerConfigModel])

    def _register_routes(self) -> None:
        for router in (self.api_router, self.api_admin_router):
            router.add_route("/config", StorageServerConfigAPIController.get_config, methods=["GET"])
            router.add_route("/config", StorageServerConfigAPIController.save_config, methods=["POST"])
            router.add_route("/test-connection", StorageServerConfigAPIController.test_connection, methods=["POST"])

        self.admin_router.add_route("", StorageServerAdminWebController.index, methods=["GET"])
        self.admin_router.add_route("/", StorageServerAdminWebController.index, methods=["GET"])

    async def _register_storage_provider(self) -> None:
        assert self.config_service is not None
        backend = await self.config_service.apply_to_backend()
        payload = {
            "id": PROVIDER_ID,
            "name": "Melodi Storage Server",
            "description": "Serveur de stockage objet distribué S3 (SigV4, Presigned Multipart/Download, dossiers et visibilité).",
            "icon": "cloud_upload",
            "config_url": f"/admin/{MODULE_NAME}",
            "module": MODULE_NAME,
            "backend": backend,
            "capabilities": backend.get_capabilities().to_dict(),
        }

        hook_manager = getattr(self.app, "hook_manager", None)
        if hook_manager is not None and hasattr(hook_manager, "action"):
            try:
                await hook_manager.action.execute("base", "register_storage_service", payload)
                return
            except Exception as exc:
                logger.warning("Fallback enregistrement direct StorageServiceRegistry: %s", exc)

        from base.services.storage_service_registry import StorageServiceRegistry

        registry = StorageServiceRegistry.get_instance(self.app)
        registry.register_service(payload)
        storage_facade = getattr(self.app, "storage", None)
        if storage_facade is not None:
            storage_facade.register_backend(PROVIDER_ID, backend)

    async def load(self) -> None:
        self.permissions = self._get_permissions()
        self.config_service = StorageServerConfigService(self)
        self.storage_backend = MelodiStorageServerBackend()

        if getattr(getattr(self.app, "server", None), "app", None) and self.app.server.app.debug:
            await self.run_dev_migrations()
        else:
            try:
                await self.config_service.ensure_schema()
            except Exception as exc:
                logger.warning("ensure_schema melodi_storage_server: %s", exc)

        self._register_routes()
        await self._register_storage_provider()

    def stop(self) -> None:
        """Désenregistre proprement le backend à l'arrêt du module."""
        storage_facade = getattr(self.app, "storage", None)
        if storage_facade is not None and hasattr(storage_facade, "unregister_backend"):
            storage_facade.unregister_backend(PROVIDER_ID)


module = MelodiStorageServerModule()
