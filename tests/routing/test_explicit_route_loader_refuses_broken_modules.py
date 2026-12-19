"""A route module that exists but cannot load refuses to boot the app.

``ExplicitRouteLoader`` used to turn every import failure of ``routes.api``
(a syntax error, a renamed import) and every ``ImportError`` /
``AttributeError`` raised inside ``register_routes()`` into ``[]`` plus one
warning: the API booted with no route and answered 404 to everything,
health probes included. Only a module that is truly absent (or has no
``register_routes``) contributes no route now; any other failure raises
``RouteRegistrationException``, which ``Application.boot_providers`` turns
into a refused start.
"""

from __future__ import annotations

import sys
import textwrap
import uuid
from pathlib import Path

import pytest

from cara.exceptions import RouteRegistrationException
from cara.routing.loaders.ExplicitRouteLoader import ExplicitRouteLoader


class _Application:
    def __init__(self, locations: dict[str, str]) -> None:
        self.locations = locations

    def make(self, key: str) -> str:
        return self.locations[key]


@pytest.fixture
def package(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """A throwaway ``routes``-like package on ``sys.path``."""
    name = f"_explicit_routes_{uuid.uuid4().hex}"
    root = tmp_path / name
    root.mkdir()
    (root / "__init__.py").write_text("")
    monkeypatch.syspath_prepend(str(tmp_path))

    def write(module: str, source: str) -> str:
        (root / f"{module}.py").write_text(textwrap.dedent(source))
        return f"{name}.{module}"

    yield name, write
    for loaded in [m for m in sys.modules if m == name or m.startswith(name + ".")]:
        del sys.modules[loaded]


def _loader(api: str, web: str, websocket: str) -> ExplicitRouteLoader:
    return ExplicitRouteLoader(
        _Application(
            {
                "routes.api.location": api,
                "routes.web.location": web,
                "routes.websocket.location": websocket,
            }
        )
    )


def test_a_syntax_error_in_a_route_module_refuses_to_boot(package) -> None:
    name, write = package
    api = write("api", "def register_routes(:\n    return []\n")

    with pytest.raises(RouteRegistrationException, match="invalid syntax"):
        _loader(api, f"{name}.web", f"{name}.websocket").load()


def test_a_broken_import_inside_a_route_module_refuses_to_boot(package) -> None:
    name, write = package
    api = write(
        "api",
        f"""
        from {name}.renamed_shard import register as shard

        def register_routes():
            return shard()
        """,
    )

    with pytest.raises(RouteRegistrationException, match="renamed_shard"):
        _loader(api, f"{name}.web", f"{name}.websocket").load()


@pytest.mark.parametrize("error", ["ImportError", "AttributeError"])
def test_a_failure_inside_register_routes_refuses_to_boot(package, error) -> None:
    name, write = package
    api = write(
        "api",
        f"""
        def register_routes():
            raise {error}("group_003 lost its controller")
        """,
    )

    with pytest.raises(RouteRegistrationException, match="group_003"):
        _loader(api, f"{name}.web", f"{name}.websocket").load()


def test_an_absent_route_module_contributes_no_route(package) -> None:
    name, write = package
    api = write(
        "api",
        """
        ROUTE = object()

        def register_routes():
            return [ROUTE]
        """,
    )
    web = write("web", "VALUE = 1\n")  # present, but no register_routes

    routes = _loader(api, web, f"{name}.websocket").load()

    assert routes == [sys.modules[api].ROUTE]


def test_an_absent_route_package_contributes_no_route() -> None:
    absent = f"_absent_routes_{uuid.uuid4().hex}"

    assert _loader(f"{absent}.api", f"{absent}.web", f"{absent}.websocket").load() == []
