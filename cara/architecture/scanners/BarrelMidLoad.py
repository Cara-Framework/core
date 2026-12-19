"""BarrelMidLoad: the import that binds a half-built module (DOCTRINE §5.1).

A module inside package ``P`` that writes ``from P import X`` — where
``P/__init__.py`` re-exports ``X`` as a class via ``from .X import X``, so the
exported name COLLIDES with a submodule filename — is order-fragile. While
``P``'s ``__init__`` is still executing, that import resolves to the
half-built SUBMODULE object rather than the class, and the failure surfaces
far away, at call time::

    TypeError: 'module' object is not callable

Type checkers cannot see it: they resolve the final re-exported symbol, never
the partial-init state. The fix is always mechanical, and always the same::

    from P import X          ->   from P.X import X

The same fragility applies to an ANCESTOR barrel: a file in ``P.sub`` doing
``from P import X`` can run while ``P.X`` itself is still executing. There is
no exemption for a name the ancestor binds first: ``from .X import X`` on the
barrel's first line RUNS ``X.py``, and anything ``X.py`` loads (a module of
``P.sub`` included) asks for ``X`` before the barrel has bound it, so that
import, too, receives the half-built submodule.

A generated LAZY barrel (``_LAZY_EXPORTS = {"X": (".X", "X"), ...}``) collides
the same way: while ``X.py`` is mid-load, the lazy lookup finds no ``X`` on the
half-built submodule and the import falls back to ``sys.modules["P.X"]`` — the
module again. Its table is read exactly like the eager ``from .X import X``.

Two shapes are deliberately NOT findings. ``from . import X`` (no asname)
binds a module ON PURPOSE — the module-object contract — and a name that does
not collide with a submodule filename was never ambiguous to begin with.

Prior state: this scanner's logic lived in four hand-maintained product copies
of ``test_import_wiring.py``, one of whose headers admitted it was ported from
another product's reference copy. The bug it prevents has shipped to production
at least twice.
"""

from __future__ import annotations

import ast
from pathlib import Path

from cara.architecture._ast_utils import (
    IMPORT_NODE_TYPES,
    nodes_of,
    parse,
    python_files,
    relpath,
)
from cara.architecture.Finding import Finding
from cara.architecture.Manifest import Manifest


def _lazy_targets(node: ast.stmt) -> ast.Dict | None:
    """The literal dict of a module-level ``_LAZY_EXPORTS`` assignment."""
    if isinstance(node, ast.Assign) and len(node.targets) == 1:
        target = node.targets[0]
    elif isinstance(node, ast.AnnAssign):
        target = node.target
    else:
        return None
    if (
        isinstance(target, ast.Name)
        and target.id == "_LAZY_EXPORTS"
        and isinstance(node.value, ast.Dict)
    ):
        return node.value
    return None


def _class_reexports(package: Path) -> set[str]:
    """Names the barrel exports from a submodule OF THE SAME NAME.

    Two spellings bind that shape: the eager ``from .X import X`` and the lazy
    table entry ``"X": (".X", "X")``. Only a COLLIDING re-export is
    order-fragile; a namespace module exported with ``from . import X`` is
    module-valued by design and stays out.
    """
    tree = parse(package / "__init__.py") if (package / "__init__.py").is_file() else None
    if tree is None:
        return set()
    names: set[str] = set()
    for node in tree.body:
        table = _lazy_targets(node)
        if table is not None:
            for key, value in zip(table.keys, table.values, strict=True):
                if (
                    isinstance(key, ast.Constant)
                    and isinstance(key.value, str)
                    and isinstance(value, ast.Tuple)
                    and len(value.elts) == 2
                    and all(
                        isinstance(elt, ast.Constant) and isinstance(elt.value, str)
                        for elt in value.elts
                    )
                    and value.elts[0].value == f".{key.value}"
                    and value.elts[1].value == key.value
                ):
                    names.add(key.value)
            continue
        if not isinstance(node, ast.ImportFrom) or node.level != 1 or node.module is None:
            continue
        for alias in node.names:
            exported = alias.asname or alias.name
            if node.module == exported and alias.name == exported:
                names.add(exported)
    return names


def _is_test_file(path: Path, root: Path, rel: str) -> bool:
    """Whether ``path`` sits under a ``tests`` directory OF THE PRODUCT.

    This used to ask ``"tests" in path.parts`` — every component of the
    ABSOLUTE path, the ones above the deployable included. A checkout that
    happened to live under any directory called ``tests`` (a CI workspace, a
    fixtures tree, a sandbox) therefore skipped every file and reported a
    clean pass over code the scanner never read: the vacuously green guard §9
    forbids. Only the part of the path the product owns is judged — below the
    declared scan root, and along the deployable-relative path.
    """
    return "tests" in path.relative_to(root).parts or "tests" in Path(rel).parts


def _absolute_module(node: ast.ImportFrom, own_package: str) -> str | None:
    """The dotted absolute module an ``ImportFrom`` targets."""
    if node.level == 0:
        return node.module
    parts = own_package.split(".")
    if node.level - 1 > len(parts):
        return None
    base = parts[: len(parts) - (node.level - 1)] if node.level > 1 else parts
    if node.module:
        base = [*base, node.module]
    return ".".join(base) if base else None


class BarrelMidLoad:
    """No import can bind a barrel's half-built submodule (§5.1)."""

    @staticmethod
    def scan(manifest: Manifest) -> list[Finding]:
        deployable = manifest.roots.deployable
        reexports: dict[str, set[str]] = {}

        def colliding(package: str) -> set[str]:
            if package not in reexports:
                reexports[package] = _class_reexports(
                    deployable / package.replace(".", "/")
                )
            return reexports[package]

        findings: list[Finding] = []
        for root in manifest.roots.scan_dirs("barrel_mid_load"):
            for path in python_files(root):
                if path.name == "__init__.py":
                    continue
                rel = relpath(path, deployable)
                if _is_test_file(path, root, rel):
                    continue
                tree = parse(path)
                if tree is None:
                    continue
                own_package = ".".join(Path(rel).with_suffix("").parts[:-1])
                for node in nodes_of(tree, IMPORT_NODE_TYPES):
                    if not isinstance(node, ast.ImportFrom):
                        continue
                    module = _absolute_module(node, own_package)
                    if module is None:
                        continue
                    if module != own_package and not own_package.startswith(module + "."):
                        continue
                    unsafe = colliding(module)
                    findings.extend(
                        Finding(
                            rel,
                            node.lineno,
                            f"`from {module} import {alias.name}` binds a half-built "
                            f"module while the barrel loads — write "
                            f"`from {module}.{alias.name} import {alias.name}`",
                        )
                        for alias in node.names
                        if alias.name in unsafe
                    )
        return findings
