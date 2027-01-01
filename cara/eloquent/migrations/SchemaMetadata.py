"""What a model's raw schema metadata says, read from its source.

``__indexes__`` and ``__views__`` hold SQL the Blueprint cannot express. Two
readers must agree on what they declare: the migration generator turns every
entry into DDL, and the Guard Pack's ``raw_sql_home`` exempts that SQL from "a
query lives in a repository". This is the one resolver both use, so the
constants the guard exempts are the ones the generator reads, and no others.

AST only: the model is parsed, never imported, and this module loads neither
the generator nor a model.
"""

from __future__ import annotations

import ast
from collections.abc import Iterator
from pathlib import Path
from typing import ClassVar, NamedTuple


class _Constant(NamedTuple):
    """A literal ``NAME = "..."`` a schema entry is written from, and the file
    that assigns it."""

    path: Path
    node: ast.Constant


class _Text(NamedTuple):
    """An entry's resolved string and the constants it was written from."""

    text: str
    constants: tuple[_Constant, ...] = ()


class SchemaMetadata:
    """The names one model class may write its schema metadata from.

    A bare name resolves the way Python resolves it in a class body: a literal
    of the class, then one of the module, then one the module imports by name
    from a sibling (``from .EventLogRoutines import _REFEREE_FUNCTION``: one
    relative level, a module file next to the model). Nothing else resolves.
    """

    #: The attributes that declare raw SQL, and the entry keys each reads.
    KEYS: ClassVar[dict[str, tuple[str, ...]]] = {
        "__indexes__": ("name", "up", "down"),
        "__views__": ("name", "sql"),
    }

    def __init__(self, tree: ast.Module, path: Path, class_node: ast.ClassDef) -> None:
        self._class_node = class_node
        self.class_constants = _literals(class_node.body, path)
        self._constants = {
            **_sibling_literals(tree, path),
            **_literals(tree.body, path),
            **self.class_constants,
        }

    @classmethod
    def lists(cls, class_node: ast.ClassDef) -> Iterator[tuple[str, ast.expr]]:
        """``(attribute, value)`` for each schema metadata assignment of a
        class, annotated or not."""
        for node in class_node.body:
            if isinstance(node, ast.Assign):
                targets = node.targets
            elif isinstance(node, ast.AnnAssign) and node.value is not None:
                targets = [node.target]
            else:
                continue
            for target in targets:
                if isinstance(target, ast.Name) and target.id in cls.KEYS:
                    yield target.id, node.value

    def resolve(self, node: ast.AST) -> _Text | None:
        """A string expression as its text: a literal, a constant's name, or
        an f-string that interpolates only such names; ``None`` for the rest.
        Adjacent literals arrive already merged by the parser."""
        if isinstance(node, ast.Constant):
            return _Text(node.value) if isinstance(node.value, str) else None
        if isinstance(node, ast.Name):
            constant = self._constants.get(node.id)
            if constant is None or not isinstance(constant.node.value, str):
                return None
            return _Text(constant.node.value, (constant,))
        if not isinstance(node, ast.JoinedStr):
            return None
        parts: list[_Text] = []
        for value in node.values:
            if isinstance(value, ast.FormattedValue):
                # ``{NAME!r}`` and ``{NAME:>8}`` are not the constant's text.
                if value.conversion != -1 or value.format_spec is not None:
                    return None
                value = value.value
            part = self.resolve(value)
            if part is None:
                return None
            parts.append(part)
        return _Text(
            "".join(part.text for part in parts),
            tuple(constant for part in parts for constant in part.constants),
        )

    def entry(self, attribute: str, element: ast.Dict) -> dict[str, _Text | None]:
        """One entry's keys that ``attribute`` reads; ``None`` marks a value
        that is written but does not resolve."""
        return {
            key.value: self.resolve(value)
            for key, value in zip(element.keys, element.values, strict=True)
            if isinstance(key, ast.Constant) and key.value in self.KEYS[attribute]
        }

    def constants(self) -> Iterator[_Constant]:
        """Every constant whose text ends up in this class's schema."""
        for attribute, value in self.lists(self._class_node):
            for element in value.elts if isinstance(value, ast.List) else ():
                if isinstance(element, ast.Dict):
                    for resolved in self.entry(attribute, element).values():
                        if resolved is not None:
                            yield from resolved.constants


def _literals(body: list[ast.stmt], path: Path) -> dict[str, _Constant]:
    """The ``NAME = <literal>`` assignments of one module or class body."""
    return {
        target.id: _Constant(path, node.value)
        for node in body
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
        for target in node.targets
        if isinstance(target, ast.Name)
    }


def _sibling_literals(tree: ast.Module, path: Path) -> dict[str, _Constant]:
    """The literals a model imports by name from modules next to it. One that
    cannot be read resolves nothing, so the entry that needs it is refused."""
    found: dict[str, _Constant] = {}
    for node in tree.body:
        if (
            not isinstance(node, ast.ImportFrom)
            or node.level != 1
            or not node.module
            or "." in node.module
        ):
            continue
        sibling = path.parent / f"{node.module}.py"
        try:
            literals = _literals(
                ast.parse(sibling.read_text(encoding="utf-8")).body, sibling
            )
        except OSError, UnicodeDecodeError, SyntaxError:
            continue
        for alias in node.names:
            if alias.name in literals:
                found[alias.asname or alias.name] = literals[alias.name]
    return found


__all__ = ["SchemaMetadata"]
