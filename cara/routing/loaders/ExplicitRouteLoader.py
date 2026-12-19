"""
Explicit Route Loader for loading routes from routes.api, routes.web, and routes.websocket modules.
"""

from __future__ import annotations

import importlib

from cara.exceptions import RouteRegistrationException
from cara.facades import Log
from cara.routing.Route import Route
from cara.support import modularize


def _is_module_or_parent(missing: str | None, module_path: str) -> bool:
    """Whether a ModuleNotFoundError names the route module itself (or its package),
    as opposed to something the route module imports."""
    return missing is not None and (
        module_path == missing or module_path.startswith(missing + ".")
    )


class ExplicitRouteLoader:
    """Loads explicit routes from routes.api.register_routes(), routes.web.register_routes(), and routes.websocket.register_routes()"""

    def __init__(self, application):
        self.application = application

    def load(self) -> list[Route]:
        """Load explicit routes from all route modules."""
        all_routes = []

        # Define route modules to load
        route_modules = [
            ("routes.api.location", "routes.api"),
            ("routes.web.location", "routes.web"),
            ("routes.websocket.location", "routes.websocket"),
        ]

        # Load routes from each module
        for location_key, module_name in route_modules:
            routes = self._load_from_location(location_key, module_name)
            all_routes.extend(routes)

        return all_routes

    def _load_from_location(self, location_key: str, module_name: str) -> list[Route]:
        """Load routes from a specific location.

        Only a module that is truly absent, or has no ``register_routes``,
        contributes no route. A module that exists but cannot be imported (a
        syntax error, a renamed import of a generated shard) or whose
        ``register_routes()`` raises refuses to boot: the old ``[]`` +
        warning booted an app that answered 404 to every request.
        """
        try:
            module_path = modularize(self.application.make(location_key))
            try:
                module = importlib.import_module(module_path)
            except ModuleNotFoundError as e:
                if not _is_module_or_parent(e.name, module_path):
                    raise
                return []

            register_routes = getattr(module, "register_routes", None)
            if register_routes is None:
                return []
            raw = register_routes()

            if isinstance(raw, list):
                return raw
            if raw is None:
                return []
            return [raw]

        except Exception as e:
            Log.error(
                "Unexpected error during route registration from %s: %s",
                module_name,
                e,
                exc_info=True,
            )
            raise RouteRegistrationException(
                f"Unexpected error during route registration from {module_name}: {e}"
            ) from e
