from __future__ import annotations

from core.page_builder import Component, Page
from core.routing import Request, Response, require_permission
from core.utils import _url
from base.components import admin_layout
from modules.melodi_storage_server.config import MODULE_NAME


class StorageServerAdminWebController:
    """Contrôleur Web SPA pour la configuration de Melodi Storage Server (/admin/melodi_storage_server)."""

    @staticmethod
    @require_permission("melodi_storage_server.config:read")
    async def index(request: Request, response: Response):
        content = Component(module_name=MODULE_NAME, name="config_shell")
        content.add_template("spa/config_shell.html")
        content.require_js(
            _url("static", {"module": MODULE_NAME, "path": ["spa", "config", "app.js"]}),
            priority=25,
            type="module",
        )
        page = Page("Melodi Storage Server", admin_layout(content))
        return await response.render_page(page)
