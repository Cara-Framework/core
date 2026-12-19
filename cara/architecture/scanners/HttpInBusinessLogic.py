"""HttpInBusinessLogic: transport types stop at the edge (DOCTRINE §5).

A service, repository, job, listener or port that imports ``cara.http`` /
``cara.request`` / ``cara.response`` — or calls ``abort()`` (or its
``abort_if`` / ``abort_unless`` siblings, bare or read off ``cara.helpers``) — has bound a
business rule to one delivery mechanism. It can no longer run from a queue
consumer, a CLI command or a test without an HTTP request object, and the
worker deployable does not even have that layer.

Business logic raises a DOMAIN exception; the edge translates it to a status
code. That translation is the controller's whole job.

Scope is ``roots.scan_dirs("http_in_business_logic")`` — a product declares
exactly which of its layers count as business logic, because that genuinely
differs (an api has ``controllers``, a worker's cross-cutting logic lives in
``support``). The RULE does not differ, which is why it lives here.
"""

from __future__ import annotations

import ast

from cara.architecture._ast_utils import all_nodes, iter_modules
from cara.architecture.Finding import Finding
from cara.architecture.Manifest import Manifest

#: Edge helper that raises an HTTP response. Never legal in business logic.
ABORT_CALL = "abort"

#: The whole edge-helper family: ``abort`` and its conditional siblings.
_ABORT_CALLS = frozenset({ABORT_CALL, "abort_if", "abort_unless"})

#: The module that defines the abort helpers, so ``helpers.abort_if(...)`` is
#: the same call as the bare name.
_HELPERS_MODULE = "cara.helpers"


def _dotted(node: ast.AST) -> str:
    """``a.b.c`` for a Name/Attribute chain, ``""`` for anything else."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        prefix = _dotted(node.value)
        return f"{prefix}.{node.attr}" if prefix else ""
    return ""


def _helpers_names(tree: ast.Module) -> set[str]:
    """Every dotted name ``cara.helpers`` answers to in this module."""
    names: set[str] = set()
    for node in all_nodes(tree):
        if isinstance(node, ast.Import):
            names.update(
                alias.asname or alias.name
                for alias in node.names
                if alias.name == _HELPERS_MODULE
            )
        elif isinstance(node, ast.ImportFrom) and node.module and not node.level:
            names.update(
                alias.asname or alias.name
                for alias in node.names
                if f"{node.module}.{alias.name}" == _HELPERS_MODULE
            )
    return names


def _matches(module: str, prefixes: tuple[str, ...]) -> bool:
    return any(module == p or module.startswith(p + ".") for p in prefixes)


class HttpInBusinessLogic:
    """Business layers import no HTTP transport type and never ``abort()``."""

    @staticmethod
    def scan(manifest: Manifest) -> list[Finding]:
        prefixes = manifest.http_import_prefixes
        findings: list[Finding] = []
        for _path, rel, tree in iter_modules(
            manifest.roots.scan_dirs("http_in_business_logic"),
            manifest.roots.deployable,
        ):
            helpers = _helpers_names(tree)
            for node in all_nodes(tree):
                if isinstance(node, ast.ImportFrom) and node.module:
                    if _matches(node.module, prefixes):
                        findings.append(
                            Finding(
                                rel,
                                node.lineno,
                                f"imports an HTTP type from {node.module} — raise a "
                                f"domain exception and let the edge translate it",
                            )
                        )
                    elif not node.level:
                        # ``from cara import request`` binds the transport
                        # PACKAGE itself: ``cara`` is no HTTP prefix, so the
                        # module test above never saw it, yet every HTTP type
                        # is one attribute away from the name it binds.
                        findings.extend(
                            Finding(
                                rel,
                                node.lineno,
                                f"imports {node.module}.{alias.name} — HTTP "
                                f"transport stops at the edge",
                            )
                            for alias in node.names
                            if _matches(f"{node.module}.{alias.name}", prefixes)
                        )
                elif isinstance(node, ast.Import):
                    findings.extend(
                        Finding(
                            rel,
                            node.lineno,
                            f"imports {alias.name} — HTTP transport stops at the edge",
                        )
                        for alias in node.names
                        if _matches(alias.name, prefixes)
                    )
                elif isinstance(node, ast.Call) and (
                    (isinstance(node.func, ast.Name) and node.func.id in _ABORT_CALLS)
                    or (
                        isinstance(node.func, ast.Attribute)
                        and node.func.attr in _ABORT_CALLS
                        and _dotted(node.func.value) in helpers
                    )
                ):
                    called = (
                        node.func.id
                        if isinstance(node.func, ast.Name)
                        else node.func.attr
                    )
                    findings.append(
                        Finding(
                            rel,
                            node.lineno,
                            f"calls {called}() — raise a domain exception instead",
                        )
                    )
        return findings
