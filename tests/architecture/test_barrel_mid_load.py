"""BarrelMidLoad: no import binds a barrel's half-built submodule (§5.1).

The exemption cases matter as much as the detections here: this rule fires on
a shape that is written thousands of times legitimately, so a copy that got
the ancestor rule or the module-object contract wrong would red a
correct tree.
"""

from __future__ import annotations

from pathlib import Path

from cara.architecture.scanners.BarrelMidLoad import BarrelMidLoad

from ._fixtures import make_manifest, write


def _messages(root: Path, **overrides) -> list[str]:
    return [
        str(finding) for finding in BarrelMidLoad.scan(make_manifest(root, **overrides))
    ]


def _package(root: Path, barrel: str) -> Path:
    package = root / "app" / "services"
    write(package / "__init__.py", barrel)
    write(package / "Report.py", "class Report:\n    pass\n")
    write(package / "Export.py", "class Export:\n    pass\n")
    return package


CLASS_BARREL = "from .Export import Export\nfrom .Report import Report\n"


def test_a_sibling_importing_through_its_own_barrel_is_a_finding(tmp_path: Path) -> None:
    package = _package(tmp_path, CLASS_BARREL)
    write(
        package / "Export.py",
        "from app.services import Report\n\n\nclass Export:\n    pass\n",
    )

    messages = _messages(tmp_path)

    assert any("binds a half-built module" in message for message in messages)
    assert any(
        "from app.services.Report import Report" in message for message in messages
    )


def test_the_direct_submodule_path_is_the_fix(tmp_path: Path) -> None:
    package = _package(tmp_path, CLASS_BARREL)
    write(
        package / "Export.py",
        "from app.services.Report import Report\n\n\nclass Export:\n    pass\n",
    )

    assert _messages(tmp_path) == []


def test_a_relative_sibling_import_resolves_to_the_same_package(tmp_path: Path) -> None:
    package = _package(tmp_path, CLASS_BARREL)
    write(package / "Export.py", "from . import Report\n\n\nclass Export:\n    pass\n")

    # ``from . import Report`` targets the package itself, so it is the same
    # order-fragile shape spelled relatively.
    assert _messages(tmp_path) != []


def test_an_ancestor_barrel_import_is_a_finding(tmp_path: Path) -> None:
    # A subpackage import re-enters the package, so every name bound after it
    # can be observed half-built — including by this subpackage's own modules.
    _package(tmp_path, "from .catalog.Sync import Sync\nfrom .Report import Report\n")
    write(
        tmp_path / "app" / "services" / "catalog" / "Sync.py",
        "from app.services import Report\n\n\nclass Sync:\n    pass\n",
    )

    assert _messages(tmp_path) != []


def test_a_name_the_ancestor_binds_first_is_still_a_finding(tmp_path: Path) -> None:
    # There is no "first-pinned" exemption: the barrel's first line
    # ``from .Export import Export`` RUNS Export.py, and when Export.py loads
    # ``app.services.catalog.Sync``, Sync asks for ``Export`` before the barrel
    # has bound it and receives the half-built submodule.
    _package(tmp_path, CLASS_BARREL)
    write(
        tmp_path / "app" / "services" / "Export.py",
        "from app.services.catalog.Sync import Sync\n\n\nclass Export:\n    pass\n",
    )
    write(
        tmp_path / "app" / "services" / "catalog" / "Sync.py",
        "from app.services import Export\n\n\nclass Sync:\n    pass\n",
    )

    assert any(
        "from app.services.Export import Export" in message
        for message in _messages(tmp_path)
    )


def test_an_absolute_self_prefixed_barrel_line_changes_nothing(
    tmp_path: Path,
) -> None:
    _package(
        tmp_path,
        "from app.services.Export import Export\nfrom .Report import Report\n",
    )
    write(
        tmp_path / "app" / "services" / "catalog" / "Sync.py",
        "from app.services import Report\n\n\nclass Sync:\n    pass\n",
    )

    assert _messages(tmp_path) != []


def test_a_module_object_export_is_not_a_footgun(tmp_path: Path) -> None:
    package = tmp_path / "app" / "services"
    write(package / "__init__.py", "from . import catalog\n")
    write(package / "catalog" / "__init__.py", "")
    write(package / "Export.py", "from app.services import catalog\n")

    # ``from . import catalog`` binds a MODULE on purpose (the module-object
    # contract); there is no class hiding behind the name.
    assert _messages(tmp_path) == []


def test_a_name_that_is_not_a_submodule_is_never_ambiguous(tmp_path: Path) -> None:
    package = tmp_path / "app" / "services"
    write(package / "__init__.py", "from .Report import Report, REPORT_LIMIT\n")
    write(package / "Report.py", "REPORT_LIMIT = 10\n\n\nclass Report:\n    pass\n")
    write(package / "Export.py", "from app.services import REPORT_LIMIT\n")

    assert _messages(tmp_path) == []


def test_an_unrelated_package_import_is_left_alone(tmp_path: Path) -> None:
    _package(tmp_path, CLASS_BARREL)
    write(tmp_path / "app" / "jobs" / "__init__.py", "from .SyncJob import SyncJob\n")
    write(tmp_path / "app" / "jobs" / "SyncJob.py", "class SyncJob:\n    pass\n")
    write(
        tmp_path / "app" / "services" / "Export.py",
        "from app.jobs import SyncJob\n\n\nclass Export:\n    pass\n",
    )

    # ``app.jobs`` is fully loaded before ``app.services`` asks for a name from
    # it — a cross-package barrel import is the SANCTIONED form (§5.1).
    assert _messages(tmp_path) == []


def test_a_checkout_under_a_directory_named_tests_is_still_scanned(
    tmp_path: Path,
) -> None:
    """The test-file skip asked ``"tests" in path.parts`` of the ABSOLUTE path,
    so a deployable checked out anywhere below a directory called ``tests``
    had every file skipped and passed without being read."""
    deployable = tmp_path / "tests" / "api"
    package = _package(deployable, CLASS_BARREL)
    write(
        package / "Export.py",
        "from app.services import Report\n\n\nclass Export:\n    pass\n",
    )

    assert any("binds a half-built module" in m for m in _messages(deployable))


def test_a_tests_directory_inside_the_product_is_still_skipped(tmp_path: Path) -> None:
    package = _package(tmp_path, CLASS_BARREL)
    write(package / "tests" / "test_export.py", "from app.services import Report\n")

    assert _messages(tmp_path) == []


LAZY_BARREL = (
    "from cara._LazyExports import _install_lazy_exports\n\n"
    "_LAZY_EXPORTS: dict[str, tuple[str, str]] = {\n"
    '    "Export": (".Export", "Export"),\n'
    '    "REPORT_LIMIT": (".Report", "REPORT_LIMIT"),\n'
    '    "Report": (".Report", "Report"),\n'
    '    "Sync": (".catalog", "Sync"),\n'
    "}\n\n"
    "_install_lazy_exports(__name__, _LAZY_EXPORTS)\n"
)


def test_a_lazy_barrel_entry_collides_like_the_eager_reexport(tmp_path: Path) -> None:
    # While Export.py runs, the lazy lookup finds no ``Report`` class on a
    # half-built ``Report`` submodule and the import falls back to
    # ``sys.modules["app.services.Report"]`` — the module, not the class.
    package = _package(tmp_path, LAZY_BARREL)
    write(
        package / "Export.py",
        "from app.services import Report\n\n\nclass Export:\n    pass\n",
    )

    assert any(
        "from app.services.Report import Report" in message
        for message in _messages(tmp_path)
    )


def test_a_lazy_ancestor_barrel_entry_is_a_finding(tmp_path: Path) -> None:
    _package(tmp_path, LAZY_BARREL)
    write(
        tmp_path / "app" / "services" / "catalog" / "Sync.py",
        "from app.services import Export\n\n\nclass Sync:\n    pass\n",
    )

    assert _messages(tmp_path) != []


def test_a_lazy_entry_that_does_not_collide_is_never_ambiguous(tmp_path: Path) -> None:
    package = _package(tmp_path, LAZY_BARREL)
    # ``REPORT_LIMIT`` lives in Report.py and ``Sync`` in a subpackage: neither
    # name is a submodule of the barrel's own package.
    write(
        package / "Export.py",
        "from app.services import REPORT_LIMIT, Sync\n\n\nclass Export:\n    pass\n",
    )

    assert _messages(tmp_path) == []
