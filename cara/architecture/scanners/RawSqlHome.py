"""RawSqlHome: raw SQL lives in repositories and nowhere else (DOCTRINE §5).

Raw SQL reaches the database in two forms, and both are repository-only:

* EXECUTING — ``DB.select`` / ``DB.select_one`` / ``DB.statement``, a
  ``DatabaseManager`` instance's equivalents, or a DB-API ``cursor()`` /
  ``cursor.execute(SQL, ...)``;
* COMPOSING — ``.where_raw`` / ``.select_raw`` / ``.order_by_raw`` /
  ``.group_by_raw`` / ``.having_raw`` / ``.join_raw`` on any builder.

A bare SQL string literal anywhere outside a raw-SQL home counts too: a
query that is merely *written* elsewhere is a query whose owner is already
wrong, whatever executes it later.

Three exemptions, and only three:

* module/class/function DOCSTRINGS — prose about a query is not a query;
* SCHEMA METADATA (a class's ``__indexes__`` / ``__views__``, and the
  constants whose text they become, resolved by the migration generator's own
  ``SchemaMetadata``) — the model IS the schema's single source of truth (the
  atlas's migration rule), so its own DDL is a declaration, not a stray query;
* ONE deliberate QUERY COMPILER class per product, opted in by naming
  :data:`QUERY_COMPILER_MARKER` in its docstring. Doctrine allows exactly
  one such class; a second is itself a Finding, so the escape hatch cannot
  quietly become a second persistence layer.

Which trees hold a legal home is ``manifest.raw_sql_homes``: each entry is a
POSIX path fragment matched against a contiguous run of a file's
deployable-relative path parts, so ``"repositories"`` exempts a repository at
any depth while ``"commons/gates/persistence"`` exempts only that package.

A product adopting this guard over a tree that is not yet clean pins the
debt in ``seam_allowlists[_ALLOWLIST_KEY]`` as ``path -> site count``: exact,
shrink-only, and stale-loud (see :mod:`cara.architecture._ratchet`). That is
the only sanctioned way to widen scope without weakening the rule.

Prior state: four product copies of this scanner enforced three different
rules — one honoured both exemptions, one only schema metadata, one neither.
The identical doctrine sentence fired differently per tree, which is the
drift DOCTRINE §11 exists to end.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from pathlib import Path

from cara.architecture._ast_utils import (
    IMPORT_NODE_TYPES,
    _path_has_fragment,
    all_nodes,
    docstring_node_ids,
    iter_modules,
    nodes_of,
)
from cara.architecture._ratchet import _ratchet
from cara.architecture.Finding import Finding
from cara.architecture.Manifest import Manifest
from cara.eloquent import SchemaMetadata

#: ``seam_allowlists`` key holding ``path -> raw-SQL site count`` for a tree a
#: product adopted the guard over before cleaning it. Shrink-only.
_ALLOWLIST_KEY = "raw_sql_home"

#: Docstring marker that opts a class into being THE product's query compiler.
QUERY_COMPILER_MARKER = "Doctrine §5 query compiler"

EXEC_METHODS = frozenset({"select", "select_one", "select_prepared", "statement"})
COMPOSE_METHODS = frozenset(
    {"where_raw", "select_raw", "order_by_raw", "group_by_raw", "having_raw", "join_raw"}
)
CURSOR_EXEC_METHODS = frozenset({"execute", "executemany"})

SQL_START = re.compile(
    r"^\s*(?:"
    r"SELECT\b[\s\S]*\bFROM\b|SELECT\s+1\b|"
    r"INSERT\b[\s\S]*\bINTO\b|UPDATE\b[\s\S]*\bSET\b|"
    r"DELETE\b[\s\S]*\bFROM\b|WITH\b[\s\S]*\b(?:SELECT|INSERT|UPDATE|DELETE)\b|"
    r"TRUNCATE\s+TABLE\b|(?:ALTER|CREATE|DROP)\s+(?:TABLE|INDEX|VIEW)\b"
    r")",
    re.IGNORECASE,
)

#: Where a literal stands in its file: ``(line, column)``.
_Position = tuple[int, int]


def _position(node: ast.expr) -> _Position:
    return node.lineno, node.col_offset


def _bound_name(node: ast.AST | None) -> str | None:
    """Return a stable dotted name for a local/attribute expression."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        owner = _bound_name(node.value)
        return f"{owner}.{node.attr}" if owner else None
    return None


def _bound_database_names(tree: ast.Module) -> set[str]:
    """Every local name that reaches the database driver directly.

    Covers the facade under any alias (``from cara.facades import DB as D``)
    and explicit manager instances obtained from constructor injection,
    ``resolve("DB")`` or an application/container ``make("DB")`` call.
    """
    nodes = all_nodes(tree)
    facades: set[str] = set()
    managers: set[str] = set()
    resolvers: set[str] = set()
    for node in nodes_of(tree, IMPORT_NODE_TYPES):
        if not isinstance(node, ast.ImportFrom) or not node.module:
            continue
        if node.module == "cara.facades":
            facades.update(
                alias.asname or alias.name for alias in node.names if alias.name == "DB"
            )
        elif node.module == "cara.eloquent":
            for alias in node.names:
                bound = alias.asname or alias.name
                if alias.name == "DatabaseManager":
                    managers.add(bound)
        elif node.module == "cara.foundation":
            resolvers.update(
                alias.asname or alias.name
                for alias in node.names
                if alias.name == "resolve"
            )

    instances: set[str] = {
        argument.arg
        for node in nodes
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        for argument in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs)
        if isinstance(argument.annotation, ast.Name)
        and argument.annotation.id in managers
    }
    assignments = [
        node
        for node in nodes
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None
    ]
    changed = True
    while changed:
        changed = False
        for assignment in assignments:
            value = assignment.value
            resolves_manager = _bound_name(value) in instances
            if isinstance(value, ast.Call):
                first_arg = value.args[0] if value.args else None
                resolves_manager = resolves_manager or (
                    isinstance(first_arg, ast.Constant)
                    and first_arg.value == "DB"
                    and (
                        isinstance(value.func, ast.Name)
                        and value.func.id in resolvers
                        or isinstance(value.func, ast.Attribute)
                        and value.func.attr in {"make", "resolve"}
                    )
                )
                resolves_manager = resolves_manager or (
                    isinstance(value.func, ast.Name) and value.func.id in managers
                )
            if not resolves_manager:
                continue
            targets = (
                assignment.targets
                if isinstance(assignment, ast.Assign)
                else [assignment.target]
            )
            for target in targets:
                name = _bound_name(target)
                if name and name not in instances:
                    instances.add(name)
                    changed = True
    return facades | instances


def _literal_text(node: ast.AST) -> str | None:
    """The static text of a string constant or f-string, if it has any."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(
            value.value
            for value in node.values
            if isinstance(value, ast.Constant) and isinstance(value.value, str)
        )
    return None


def _contains_sql_literal(node: ast.Call) -> bool:
    return any(
        bool(text and SQL_START.search(text))
        for argument in (*node.args, *(keyword.value for keyword in node.keywords))
        if (text := _literal_text(argument)) is not None
    )


def _schema_constants(tree: ast.Module, path: Path) -> Iterator[tuple[Path, _Position]]:
    """``(file, position)`` of each constant the module's classes write their
    schema from, here or in a sibling. A position, not a node: the resolver
    parses the sibling itself."""
    for node in nodes_of(tree, (ast.ClassDef,)):
        if any(SchemaMetadata.lists(node)):
            for constant in SchemaMetadata(tree, path, node).constants():
                yield constant.path.resolve(), _position(constant.node)


def _schema_metadata_node_ids(tree: ast.Module) -> set[int]:
    """Nodes written inside a class's ``__indexes__`` / ``__views__``."""
    return {
        id(child)
        for node in nodes_of(tree, (ast.ClassDef,))
        for _attribute, value in SchemaMetadata.lists(node)
        for child in ast.walk(value)
    }


def query_compiler_classes(tree: ast.Module) -> list[ast.ClassDef]:
    """Top-level classes whose docstring opts into the compiler exemption."""
    return [
        node
        for node in tree.body
        if isinstance(node, ast.ClassDef)
        and QUERY_COMPILER_MARKER in (ast.get_docstring(node, clean=False) or "")
    ]


def raw_sql_findings(
    tree: ast.Module,
    rel: str,
    *,
    schema_constants: frozenset[_Position] = frozenset(),
) -> list[Finding]:
    """Every raw-SQL site in one module, exemptions already applied.

    ``schema_constants`` are where this module's own constants stand that a
    model, here or in a sibling, writes its schema metadata from.

    Public so a product may assert the rule against a synthetic tree without
    reimplementing it — the mistake this scanner replaces.
    """
    database_names = _bound_database_names(tree)
    compiler_ids = {
        id(child)
        for compiler in query_compiler_classes(tree)
        for child in ast.walk(compiler)
    }
    findings: list[Finding] = []
    for node in nodes_of(tree, (ast.Call,)):
        if id(node) in compiler_ids:
            continue
        if not isinstance(node.func, ast.Attribute):
            continue
        receiver = node.func.value
        method = node.func.attr
        receiver_is_database = _bound_name(receiver) in database_names
        if method in COMPOSE_METHODS or (
            method in EXEC_METHODS
            and (receiver_is_database or _contains_sql_literal(node))
        ):
            findings.append(Finding(rel, node.lineno, f".{method}(...) composes raw SQL"))
        elif method == "cursor":
            findings.append(
                Finding(rel, node.lineno, ".cursor(...) reaches the driver directly")
            )
        elif method in CURSOR_EXEC_METHODS and _contains_sql_literal(node):
            findings.append(
                Finding(rel, node.lineno, f".{method}(SQL, ...) executes SQL")
            )

    excluded = docstring_node_ids(tree) | _schema_metadata_node_ids(tree) | compiler_ids
    for node in all_nodes(tree):
        if id(node) in excluded:
            continue
        text = _literal_text(node)
        if not text or not SQL_START.search(text):
            continue
        if _position(node) not in schema_constants:
            findings.append(Finding(rel, node.lineno, "SQL literal outside a repository"))
    return findings


class RawSqlHome:
    """Raw SQL only inside a declared repository home (DOCTRINE §5)."""

    @staticmethod
    def scan(manifest: Manifest) -> list[Finding]:
        pinned = manifest.seam_allowlists.get(_ALLOWLIST_KEY, {})
        findings: list[Finding] = []
        counts: dict[str, int] = {}
        compilers: list[str] = []
        modules = list(
            iter_modules(
                manifest.roots.scan_dirs("raw_sql_home"), manifest.roots.deployable
            )
        )
        schema_constants: dict[Path, set[_Position]] = {}
        for path, _rel, tree in modules:
            for home, position in _schema_constants(tree, path):
                schema_constants.setdefault(home, set()).add(position)
        for path, rel, tree in modules:
            if _path_has_fragment(rel, manifest.raw_sql_homes):
                continue
            compilers.extend(
                f"{rel}:{node.lineno} {node.name}"
                for node in query_compiler_classes(tree)
            )
            hits = raw_sql_findings(
                tree,
                rel,
                schema_constants=frozenset(schema_constants.get(path.resolve(), ())),
            )
            if not hits:
                continue
            # A file the product has NOT pinned reports every site, so the
            # message names the statement to move. A pinned file reports only
            # its count, through the ratchet, so growth and stale pins fail
            # without re-listing debt the product already acknowledged.
            if rel in pinned:
                counts[rel] = len(hits)
            else:
                findings.extend(hits)
        findings.extend(
            _ratchet(
                key=_ALLOWLIST_KEY,
                current=counts,
                pinned=pinned,
                message="raw SQL outside a repository home",
            )
        )
        if len(compilers) > 1:
            findings.append(
                Finding(
                    "app/architecture_manifest.py",
                    0,
                    "only ONE query-compiler class is legal product-wide, found: "
                    + ", ".join(sorted(compilers)),
                )
            )
        return findings
