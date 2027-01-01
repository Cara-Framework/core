"""Model class structure and schema metadata discovery."""

from __future__ import annotations

import ast
import re
from pathlib import Path

from .ModelDeclarationRefused import ModelDeclarationRefused
from .SchemaMetadata import SchemaMetadata


def _model_discovery_parse_model_file(self, file_path: Path) -> dict | None:
    """Parse model file and extract Field.* structure."""
    with open(file_path, "r", encoding="utf-8") as f:
        content = f.read()

    tree = ast.parse(content)

    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and self._is_model_class(node):
            return self._extract_model_structure(
                node, file_path, SchemaMetadata(tree, file_path, node)
            )

    return None


def _model_discovery_is_model_class(self, class_node: ast.ClassDef) -> bool:
    """Check if class extends Model."""
    for base in class_node.bases:
        if isinstance(base, ast.Name) and base.id == "Model":
            return True
    return False


def _model_discovery_extract_model_structure(
    self, class_node: ast.ClassDef, file_path: Path, metadata: SchemaMetadata
) -> dict:
    """Extract model structure from AST looking for table attribute and fields() method.

    ``metadata`` resolves the constants the class writes its schema from: the
    file is parsed, never imported, so nothing else can supply their values."""
    model_info = {
        "name": class_node.name,
        "filename": file_path.stem,
        "file": str(file_path),
        "table": None,
        "fields": {},
        "uses_soft_deletes": False,
        "has_fields_method": False,
        # Standalone constraint calls inside ``fields()`` —
        # ``field.unique([...])`` and ``field.index([...])`` —
        # are collected here and emitted as ``table.unique([...])``
        # / ``table.index([...])`` in the generated migration.
        # Without this collection the composite indexes were
        # silently dropped and Postgres rejected later
        # ``ON CONFLICT (col_a, col_b)`` upserts (``no unique or
        # exclusion constraint matching the ON CONFLICT
        # specification``).
        "composite_uniques": [],
        "composite_indexes": [],
        # First-class table CHECK constraints declared as
        # ``field.check("expression", name="...")``. Blueprint already
        # supports this verb; discovery must carry it into generated create
        # migrations instead of forcing models through raw ``__indexes__``
        # ALTER TABLE SQL.
        "checks": [],
        # Multi-column foreign keys declared as
        # ``field.foreign(["a", "b"]).references(["x", "y"]).on("t")``.
        # The local columns are a list (so there is no single ``fields``
        # entry to hang them off, the way scalar FKs do), so they are
        # collected here and emitted as
        # ``table.foreign(["a", "b"]).references(["x", "y"]).on("t")``.
        # Each entry mirrors the scalar ``foreign_key`` shape but with
        # column LISTS: {"columns": [...], "references": [...],
        # "on": str, "on_delete": str|None, "on_update": str|None}.
        "composite_foreign_keys": [],
        # SQL VIEWs that depend on this table. Defined via
        # ``__views__`` on the model class, each entry is a dict
        # with ``name`` (view name) and ``sql`` (CREATE OR REPLACE
        # VIEW ...). The migration generator appends these as
        # DB.statement() calls after the CREATE TABLE block.
        "views": [],
        # Raw-SQL schema objects the Blueprint can't express —
        # partial/expression/GIN indexes, partial UNIQUE indexes (the
        # ON CONFLICT targets), CHECK constraints and GENERATED columns.
        # Defined via ``__indexes__`` on the model class, each entry a
        # dict with ``name``, ``up`` (forward SQL) and ``down`` (rollback).
        # The generator appends ``up`` after CREATE TABLE and ``down`` into
        # down(), keeping the MODEL the single source of truth so
        # ``make:migration --overwrite`` regenerates them.
        "indexes": [],
        # Column renames, DECLARED: ``__renamed_from__ = {"new": "old"}``.
        # A diff cannot tell a rename from a drop plus an add — they are
        # the same two facts — so every tool that guesses emits DROP+ADD
        # and throws the column's data away. Evolve-mode planning reads
        # this map and emits ``RENAME COLUMN`` instead; undeclared, it
        # refuses to guess. Regenerate mode ignores it: a regenerated
        # creator only ever states the CURRENT name.
        "renamed_from": {},
    }

    # Check if model uses MakesSoftDeletes
    for base in class_node.bases:
        if isinstance(base, ast.Name) and base.id == "MakesSoftDeletes":
            model_info["uses_soft_deletes"] = True

    # Class-level literal constants (``STATUS_PENDING = "pending"``, …) so a
    # ``field.string(...).default(self.STATUS_PENDING)`` schema default
    # resolves to its LITERAL value in the generated migration. The
    # migration is a standalone class with no such attribute, so emitting
    # ``self.STATUS_PENDING`` verbatim raised AttributeError on up().
    self._class_constants = {
        name: constant.node.value for name, constant in metadata.class_constants.items()
    }
    self._class_name = class_node.name

    for node in class_node.body:
        if isinstance(node, ast.Assign):
            self._parse_model_attribute(node, model_info)
        elif isinstance(node, ast.FunctionDef) and node.name == "fields":
            model_info["has_fields_method"] = True
            self._parse_fields_method(node, model_info)

    for attribute, value in SchemaMetadata.lists(class_node):
        entries = self._parse_schema_metadata(attribute, value, metadata)
        if attribute == "__views__":
            model_info["views"] = entries
        else:
            model_info["indexes"] = [
                # ``down`` is optional: a plain index has one obvious undo.
                {"down": f"DROP INDEX IF EXISTS {entry['name']}", **entry}
                for entry in entries
            ]

    # Set default table name if not specified
    if not model_info["table"]:
        model_info["table"] = self._snake_case(class_node.name)

    # Note: Runtime field processing removed to avoid database connection issues
    # AST parsing provides sufficient field information for migration generation

    return model_info


def _model_discovery_parse_model_attribute(
    self, assign_node: ast.Assign, model_info: dict
):
    """Parse model class attributes looking for __columns__ dict, __table__, and other special attributes."""
    for target in assign_node.targets:
        if isinstance(target, ast.Name):
            # Parse __table__ attribute
            if target.id == "__table__" and isinstance(assign_node.value, ast.Constant):
                model_info["table"] = assign_node.value.value

            # Parse __columns__ = {...} dict (old syntax)
            elif target.id == "__columns__" and isinstance(assign_node.value, ast.Dict):
                self._parse_fields_dict(assign_node.value, model_info)

            # Parse __fillable__ = [...] (future feature)
            elif target.id == "__fillable__" and isinstance(assign_node.value, ast.List):
                fillable = []
                for element in assign_node.value.elts:
                    if isinstance(element, ast.Constant):
                        fillable.append(element.value)
                model_info["fillable"] = fillable

            # Parse __guarded__ = [...] (future feature)
            elif target.id == "__guarded__" and isinstance(assign_node.value, ast.List):
                guarded = []
                for element in assign_node.value.elts:
                    if isinstance(element, ast.Constant):
                        guarded.append(element.value)
                model_info["guarded"] = guarded

            # Parse __primary_key__ = "id" (future feature)
            elif target.id == "__primary_key__" and isinstance(
                assign_node.value, ast.Constant
            ):
                model_info["primary_key"] = assign_node.value.value

            # Parse __connection__ = "database_name" (future feature)
            elif target.id == "__connection__" and isinstance(
                assign_node.value, ast.Constant
            ):
                model_info["connection"] = assign_node.value.value

            # Parse __timestamps__ = False (future feature)
            elif target.id == "__timestamps__" and isinstance(
                assign_node.value, ast.Constant
            ):
                model_info["timestamps"] = assign_node.value.value

            # Parse __partition__ = {"by": "hash", "key": ..., "partitions": n,
            # "storage": {...}}
            # (``cara.eloquent.schema.HashPartitioning``). A literal by contract:
            # anything else is kept as-is and refused by the renderer, never
            # silently dropped into an unpartitioned table.
            elif target.id == "__partition__":
                try:
                    model_info["partition"] = ast.literal_eval(assign_node.value)
                except ValueError:
                    model_info["partition"] = ast.unparse(assign_node.value)

            # Parse __renamed_from__ = {"new_name": "old_name"}
            elif target.id == "__renamed_from__" and isinstance(
                assign_node.value, ast.Dict
            ):
                model_info["renamed_from"] = self._parse_renamed_from_attribute(
                    assign_node.value
                )


def _model_discovery_parse_fields_dict(self, dict_node: ast.Dict, model_info: dict):
    """Parse __columns__ = {...} dictionary and extract Field.* definitions."""
    for key, value in zip(dict_node.keys, dict_node.values, strict=False):
        if isinstance(key, ast.Constant) and isinstance(value, ast.Call):
            field_name = key.value
            field_definition = self._extract_field_definition(value)
            if field_definition:
                model_info["fields"][field_name] = field_definition


def _model_discovery_parse_fields_method(
    self, method_node: ast.FunctionDef, model_info: dict
):
    """Parse fields() method that returns Schema.build(lambda field: (...)) or dict with up/down."""
    for stmt in method_node.body:
        if isinstance(stmt, ast.Return):
            # Check if it returns a dict with 'up' and 'down' keys (raw SQL)
            if isinstance(stmt.value, ast.Dict):
                self._parse_raw_sql_fields(stmt.value, model_info)
            # Check if it's Schema.build(lambda field: (...))
            elif (
                isinstance(stmt.value, ast.Call)
                and isinstance(stmt.value.func, ast.Attribute)
                and isinstance(stmt.value.func.value, ast.Name)
                and stmt.value.func.value.id == "Schema"
                and stmt.value.func.attr == "build"
                and stmt.value.args
                and isinstance(stmt.value.args[0], ast.Lambda)
            ):
                self._parse_lambda_fields(stmt.value.args[0], model_info)


def _model_discovery_snake_case(self, camel_str: str) -> str:
    """Convert CamelCase to snake_case."""
    s1 = re.sub("(.)([A-Z][a-z]+)", r"\1_\2", camel_str)
    return re.sub("([a-z0-9])([A-Z])", r"\1_\2", s1).lower()


def _model_discovery_parse_renamed_from_attribute(self, dict_node: ast.Dict) -> dict:
    """Parse ``__renamed_from__ = {"new": "old"}`` from AST.

    Both sides must be string literals: the map is read by a planner that
    writes ``RENAME COLUMN`` against a production table, so a computed key
    is refused rather than resolved. A non-literal entry is skipped and
    the rename simply is not declared — which makes the planner fall back
    to reporting a drop and an add for a human to judge, the safe default.
    """
    renames: dict[str, str] = {}
    for key, value in zip(dict_node.keys, dict_node.values, strict=False):
        if (
            isinstance(key, ast.Constant)
            and isinstance(key.value, str)
            and isinstance(value, ast.Constant)
            and isinstance(value.value, str)
        ):
            renames[key.value] = value.value
    return renames


def _model_discovery_parse_schema_metadata(
    self, attribute: str, value: ast.expr, metadata: SchemaMetadata
) -> list[dict[str, str]]:
    """The entries of ``__indexes__`` (``name``, ``up`` and an optional
    ``down``) or ``__views__`` (``name`` and ``sql``), each key as its text.

    Anything the parser cannot read is REFUSED, never skipped: a dropped entry
    means the generator emits no DDL, ``schema:check`` has nothing to compare,
    and the object simply never exists while every gate stays green."""

    def refused(node: ast.AST, problem: str) -> ModelDeclarationRefused:
        return ModelDeclarationRefused(
            self._class_name,
            f"{attribute} {problem} (line {getattr(node, 'lineno', '?')}). The model "
            f"is parsed, never imported: write {attribute} as a list of "
            "{"
            + ", ".join(f'"{key}": ...' for key in SchemaMetadata.KEYS[attribute])
            + "}, each value a string, a string constant of the class, the module "
            "or a sibling module, or an f-string of those.",
        )

    if not isinstance(value, ast.List):
        raise refused(value, "is not a list literal")
    entries = []
    for element in value.elts:
        # A helper call spliced in (``*ledger(...)``), a name, a ``**base``:
        # valid Python that builds the right list at import, and invisible here.
        if not isinstance(element, ast.Dict) or None in element.keys:
            raise refused(
                element,
                f"element `{ast.unparse(element)[:80]}` is not a dict literal",
            )
        resolved = metadata.entry(attribute, element)
        name = resolved.get("name")
        called = f"entry '{name.text}'" if name else "entry"
        for key in SchemaMetadata.KEYS[attribute]:
            if key == "down" and key not in resolved:
                continue
            text = resolved.get(key)
            if text is None or not text.text:
                raise refused(element, f"{called} has no resolvable '{key}'")
        entries.append({key: text.text for key, text in resolved.items()})
    return entries


def _model_discovery_parse_raw_sql_fields(self, dict_node: ast.Dict, model_info: dict):
    """Parse fields() method that returns {'up': function, 'down': function}."""
    has_up_function = False
    has_down_function = False

    for key, value in zip(dict_node.keys, dict_node.values, strict=False):
        if (
            isinstance(key, ast.Constant)
            and key.value in ["up", "down"]
            and isinstance(value, ast.Name)
        ):
            if key.value == "up":
                has_up_function = True
            elif key.value == "down":
                has_down_function = True

    if has_up_function:
        model_info["has_raw_sql"] = True
        model_info["has_up_function"] = True
        model_info["has_down_function"] = has_down_function

        # Extract SQL dependencies from the up() function (will be called later with all_known_tables)
        model_info["needs_sql_dependency_resolution"] = True
