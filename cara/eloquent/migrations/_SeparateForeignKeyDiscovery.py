"""Standalone scalar and composite foreign-key call discovery."""

from __future__ import annotations

import ast

from .ModelDeclarationRefused import ModelDeclarationRefused


def _foreign_key_refused(self, node: ast.AST, reason: str) -> ModelDeclarationRefused:
    """The error for a ``field.foreign(...)`` chain discovery cannot read."""
    return ModelDeclarationRefused(
        getattr(self, "_class_name", None),
        f"cannot read the foreign key {ast.unparse(node)} ({reason})",
    )


def _foreign_key_literal(self, call: ast.Call, node: ast.AST, what: str) -> str:
    """A table, action or constraint name: a literal string, or refused."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    raise _foreign_key_refused(self, call, f"{what} must be a literal string")


def _foreign_key_columns(self, call: ast.Call, node: ast.AST, what: str):
    """A column name or list of them, resolved like every column, or refused."""
    resolved = self._foreign_key_arg(node)
    if resolved is None:
        raise _foreign_key_refused(
            self,
            call,
            f"{what} must be a literal column name, a class constant of the "
            "model, or a list of them",
        )
    return resolved


def _extract_separate_foreign_key_definition(self, call_node: ast.Call) -> dict:
    """Extract ``field.foreign(...).references(...).on(...)`` metadata.

    Every argument the key is built from must resolve: column names through
    ``_foreign_key_arg`` (a literal or the model's own class constant), the
    table, the actions and the name as literals. One that does not is
    refused, naming the model and the expression. Returning "no key" instead
    made the declared FOREIGN KEY vanish from the generated migration, and
    ``migrations:check`` / ``schema:check`` read the same blind discovery, so
    no gate could notice.
    """

    field_name = None
    name = None
    references = None
    on_table = None
    on_delete = None
    on_delete_columns = None
    on_update = None

    current = call_node
    while isinstance(current, ast.Call) and isinstance(current.func, ast.Attribute):
        method_name = current.func.attr
        if method_name == "foreign":
            if not current.args:
                raise _foreign_key_refused(self, current, "foreign() names no column")
            field_name = _foreign_key_columns(
                self, current, current.args[0], "the local column"
            )
            if len(current.args) > 1:
                name = _foreign_key_literal(
                    self, current, current.args[1], "the constraint name"
                )
            for keyword in current.keywords:
                if keyword.arg == "name":
                    name = _foreign_key_literal(
                        self, current, keyword.value, "the constraint name"
                    )
        elif method_name == "references" and current.args:
            references = _foreign_key_columns(
                self, current, current.args[0], "the referenced column"
            )
        elif method_name == "on" and current.args:
            on_table = _foreign_key_literal(
                self, current, current.args[0], "the referenced table"
            )
        elif method_name in ("on_delete", "onDelete") and current.args:
            on_delete = _foreign_key_literal(
                self, current, current.args[0], "the ON DELETE action"
            )
            if len(current.args) > 1:
                on_delete_columns = _foreign_key_columns(
                    self, current, current.args[1], "the ON DELETE columns"
                )
            for keyword in current.keywords:
                if keyword.arg == "columns":
                    on_delete_columns = _foreign_key_columns(
                        self, current, keyword.value, "the ON DELETE columns"
                    )
        elif method_name in ("on_update", "onUpdate") and current.args:
            on_update = _foreign_key_literal(
                self, current, current.args[0], "the ON UPDATE action"
            )
        current = current.func.value

    if not on_table:
        raise _foreign_key_refused(
            self, call_node, "no referenced table: chain .on(<table>)"
        )
    is_composite = isinstance(field_name, list)
    if is_composite and (
        not isinstance(references, list) or len(references) != len(field_name)
    ):
        raise _foreign_key_refused(
            self,
            call_node,
            "a composite key references a list of as many columns as it holds",
        )
    if not is_composite and isinstance(references, list):
        raise _foreign_key_refused(
            self, call_node, "a single-column key references a single column"
        )

    return {
        "composite": is_composite,
        "field": field_name,
        "name": name,
        "references": references if is_composite else references or "id",
        "on": on_table,
        "on_delete": on_delete,
        **({"on_delete_columns": on_delete_columns} if on_delete_columns else {}),
        "on_update": on_update,
    }
