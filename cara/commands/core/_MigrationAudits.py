"""The separate checks ``audit_migrations`` makes of a parsed migration directory
against the models: columns, named DDL, indexes and which tables are covered.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

from cara.schema import stored_name

from .MigrationFile import MigrationFile
from .Violation import Violation

# ``CREATE [UNIQUE] INDEX [CONCURRENTLY] [IF NOT EXISTS] <name> ON <table>`` —
# both halves captured, because rule 5 is about WHICH table's index escaped its
# model. Model side: ``declared_index_names``; both compare as STORED (63-byte) names.
_CREATE_INDEX_ON_RE = re.compile(
    r"CREATE\s+(?:UNIQUE\s+)?INDEX\s+(?:CONCURRENTLY\s+)?"
    r"(?:IF\s+NOT\s+EXISTS\s+)?\"?(?P<name>\w+)\"?\s+ON\s+"
    r"(?:ONLY\s+)?\"?(?:\w+\"?\.\"?)?(?P<table>\w+)\"?",
    re.IGNORECASE,
)


# ``CREATE TABLE [IF NOT EXISTS] <table>`` in raw SQL — the duplicate-table
# check has to see past filenames, since raw SQL can create a table a
# generated file already owns.
_CREATE_TABLE_RE = re.compile(
    r"CREATE\s+(?:UNLOGGED\s+)?TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?"
    r"\"?(?:\w+\"?\.\"?)?(?P<table>\w+)\"?",
    re.IGNORECASE,
)


def _audit_model_projection(
    migrations_dir: Path, model_infos: list[dict]
) -> list[Violation]:
    """Require each generated table projection to equal its model schema.

    Directory-shape checks cannot see a changed column modifier (a removed
    default stayed in the file while this read clean) or named DDL text; the
    comparator and the render ``make:migration`` uses are the sources here.
    """
    from cara.eloquent.migrations.ModelMigrationComparator import (
        ModelMigrationComparator,  # local: heavy optional dep
    )

    comparator = ModelMigrationComparator()
    comparator.migrations_dir = migrations_dir
    violations: list[Violation] = []
    for model_info in model_infos:
        if not model_info.get("has_fields_method") or not model_info.get("table"):
            continue
        table = str(model_info["table"])
        generated = sorted(migrations_dir.glob(f"*_create_{table}_table.py"))
        # Missing/duplicate creators already have precise convention findings.
        if len(generated) != 1:
            continue
        violations.extend(_audit_named_ddl(generated[0], model_info))
        diffs = comparator.compare_model_with_migrations(model_info)
        if not diffs:
            continue
        details = ", ".join(
            f"{diff.name} ({'/'.join(diff.changed_attrs) or diff.kind})" for diff in diffs
        )
        violations.append(
            Violation(
                rule="model-schema-drift",
                path=generated[0].name,
                message=f"model table '{table}' differs from its projection: {details}",
                remedy="regenerate (craft make:migration --overwrite --force)",
            )
        )
    return violations


def _audit_named_ddl(path: Path, model_info: dict) -> list[Violation]:
    """Named DDL whose TEXT differs from the model's render, by entry name.

    The column comparator cannot see ``__indexes__``, so a changed CHECK read
    as in sync (``listing_end_lifecycle_check``, 2026-11-12). The file IS the
    render: its ``DB.statement`` SQL must equal the render's, spacing aside.
    """
    from cara.eloquent.migrations.MigrationGenerator import (
        MigrationGenerator,  # local: heavy optional dep
    )

    def statements(source: str) -> set[str]:
        return {
            " ".join(node.args[0].value.split())
            for node in ast.walk(ast.parse(source))
            if isinstance(node, ast.Call)
            and getattr(node.func, "attr", None) == "statement"
            and node.args
            and isinstance(getattr(node.args[0], "value", None), str)
        }

    rendered = MigrationGenerator().generate_create_migration(model_info)
    differing = statements(rendered or "") ^ statements(path.read_text("utf-8"))
    if not rendered or not differing:
        return []
    names = {
        str(entry["name"])
        for entry in model_info.get("indexes") or []
        for sql in differing
        if entry.get("name") and re.search(rf"\b{re.escape(entry['name'])}\b", sql)
    }
    listed = ", ".join(repr(name) for name in sorted(names)) or "(unnamed)"
    return [
        Violation(
            rule="named-ddl-drift",
            path=path.name,
            message=f"named DDL {listed} differs from what the model renders",
            remedy="regenerate (craft make:migration --overwrite --force)",
        )
    ]


def _audit_indexes(
    entry: MigrationFile,
    model_indexes: dict[str, set[str]],
) -> list[Violation]:
    """Rule 5: an index on a MODEL table must be declared by that model.

    An index that exists only inside a migration file survives exactly until the
    next regenerate-from-models, which rebuilds the file from the model and
    drops it — silently, because nothing compares the two. No historical
    exemptions: history is regenerated, not preserved.
    """
    violations: list[Violation] = []
    seen: set[str] = set()

    for _, text in entry.sql_constants:
        for match in _CREATE_INDEX_ON_RE.finditer(text):
            index_name, table = stored_name(match["name"]), match["table"]
            if table not in model_indexes or index_name in seen:
                continue
            if index_name in model_indexes[table]:
                continue
            seen.add(index_name)
            violations.append(
                Violation(
                    rule="undeclared-index",
                    path=entry.path.name,
                    message=(
                        f"index '{index_name}' on model table '{table}' is not "
                        "declared by the model — regeneration will drop it"
                    ),
                    remedy=(
                        f"move it into {table}'s model __indexes__ (or field.index) "
                        "and regenerate"
                    ),
                    human_only=True,
                    blocks_fix=True,
                )
            )
    return violations


def _created_tables(entry: MigrationFile) -> set[str]:
    """Table names the file CREATEs in raw SQL.

    Generated files build tables through the Blueprint DSL, not raw
    ``CREATE TABLE``, so this reports what raw SQL creates — the only way a
    duplicate can slip past the generator's naming.
    """
    tables: set[str] = set()
    for _, text in entry.sql_constants:
        for match in _CREATE_TABLE_RE.finditer(text):
            tables.add(match.group("table").lower())
    return tables


def _audit_table_coverage(
    creators: dict[str, set[str]],
    generated_files: set[str],
    model_indexes: dict[str, set[str]],
) -> list[Violation]:
    """Rules 1 and 4: exactly one creating file per model table, no orphans."""
    violations: list[Violation] = []

    for table in sorted(model_indexes):
        files = creators.get(table, set())
        if not files:
            violations.append(
                Violation(
                    rule="missing-migration",
                    path=f"create_{table}_table.py",
                    message=f"model table '{table}' has no create migration",
                    remedy="regenerate (craft make:migration --overwrite --force)",
                )
            )

    for table, files in sorted(creators.items()):
        if len(files) > 1:
            violations.append(
                Violation(
                    rule="duplicate-table",
                    path=", ".join(sorted(files)),
                    message=(f"table '{table}' is created by {len(files)} files"),
                    remedy=(
                        "delete the redundant file; one table is created by "
                        "exactly one migration"
                    ),
                    # A duplicate involving a hand-written file is a human call:
                    # regeneration would delete one side without being asked.
                    human_only=True,
                    blocks_fix=True,
                )
            )
        elif table not in model_indexes and files <= generated_files:
            violations.append(
                Violation(
                    rule="orphan-migration",
                    path=next(iter(files)),
                    message=(
                        f"creates table '{table}', which no model declares "
                        "(model deleted or renamed?)"
                    ),
                    remedy="regenerate to drop it, or declare the owning model",
                )
            )

    return violations
