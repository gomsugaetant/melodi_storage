"""Contrôleur API REST pour la configuration et le diagnostic de Melodi Storage Server."""
from __future__ import annotations

from typing import Any

from core.routing import Request, Response
from core.routing.decorator import require_permission
from modules.melodi_storage_server.config import MODULE_NAME
from modules.melodi_storage_server.services.config_service import StorageServerConfigService


class StorageServerConfigAPIController:
    """Contrôleur API REST pour la configuration et le diagnostic de Melodi Storage Server."""

    @staticmethod
    def _get_service(request: Request) -> StorageServerConfigService:
        mod = getattr(request, "module", None) or request.app.module_manager.modules.get(MODULE_NAME)
        if mod and getattr(mod, "config_service", None):
            return mod.config_service
        return StorageServerConfigService(mod)

    @staticmethod
    async def _read_json(request: Request) -> dict[str, Any]:
        if hasattr(request, "get_json"):
            data = request.get_json()
            if hasattr(data, "__await__"):
                data = await data
            return data if isinstance(data, dict) else {}
        data = getattr(request, "json", None)
        return data if isinstance(data, dict) else {}

    @staticmethod
    async def _capture_error(request: Request, exc: Exception, error_code: str) -> None:
        """Remonte toute erreur technique au bug tracker universel sans PII."""
        tracker = getattr(getattr(request, "app", None), "error_tracker", None)
        if tracker is not None:
            try:
                await tracker.capture_exception(exc, module=MODULE_NAME, error_code=error_code)
            except Exception:
                pass

    @staticmethod
    @require_permission("melodi_storage_server.config:read")
    async def get_config(request: Request, response: Response):
        """GET /api/melodi_storage_server/config"""
        try:
            svc = StorageServerConfigAPIController._get_service(request)
            data = await svc.get_safe_config()
            return response.send_json({"success": True, "data": data})
        except Exception as exc:
            await StorageServerConfigAPIController._capture_error(request, exc, f"{MODULE_NAME}.api.get_config_failed")
            return response.send_json({"success": False, "error": str(exc)}, status=500)

    @staticmethod
    @require_permission("melodi_storage_server.config:write")
    async def save_config(request: Request, response: Response):
        """POST /api/melodi_storage_server/config"""
        try:
            body = await StorageServerConfigAPIController._read_json(request)
            svc = StorageServerConfigAPIController._get_service(request)
            data = await svc.save_config(body)
            return response.send_json({
                "success": True,
                "message": "Configuration Melodi Storage Server enregistrée avec succès.",
                "data": data,
            })
        except ValueError as exc:
            return response.send_json({"success": False, "error": str(exc)}, status=400)
        except Exception as exc:
            await StorageServerConfigAPIController._capture_error(request, exc, f"{MODULE_NAME}.api.save_config_failed")
            return response.send_json({"success": False, "error": str(exc)}, status=500)

    @staticmethod
    @require_permission("melodi_storage_server.config:write")
    async def test_connection(request: Request, response: Response):
        """POST /api/melodi_storage_server/test-connection"""
        try:
            body = await StorageServerConfigAPIController._read_json(request)
            svc = StorageServerConfigAPIController._get_service(request)
            res = await svc.test_connection(override=body)
            return response.send_json({"success": bool(res.get("success")), "data": res, "message": res.get("message")})
        except Exception as exc:
            await StorageServerConfigAPIController._capture_error(
                request, exc, f"{MODULE_NAME}.api.test_connection_failed"
            )
            return response.send_json({"success": False, "error": str(exc)}, status=500)
