"""Canonical definition of ``ErrorContractExtractor``."""

from __future__ import annotations

import ast
from pathlib import Path

from .ConflictingErrorStatus import ConflictingErrorStatus
from .ErrorDiscriminator import ErrorDiscriminator
from .Errors import (
    _GENERIC_FALLBACKS,
    FRAMEWORK_ERROR_ROOTS,
    STATUS_HINTS,
    _class_constant,
    _dict_string,
    _emitted_status,
    _has_key,
)
from .Sources import _parse_source, _statements, _walk
from .UntypedErrorResponse import UntypedErrorResponse


class ErrorContractExtractor:
    """Collect the error discriminators of a framework + application pair.

    ``app_roots`` are the application's own emitters (its exception package,
    its middleware, its controllers); files and directories are both accepted.
    The framework's roots are added automatically — an application does not
    have to know where the framework raises, and cannot forget to look there.
    """

    def __init__(
        self,
        app_roots: tuple[Path, ...] | list[Path] = (),
        *,
        framework_roots: tuple[Path, ...] = FRAMEWORK_ERROR_ROOTS,
        status_hints: dict[str, int] | None = None,
    ):
        self._roots = (*framework_roots, *app_roots)
        self._hints = dict(STATUS_HINTS if status_hints is None else status_hints)
        # One extractor answers ``discriminators()``, ``statuses()`` and
        # ``untyped_responses()`` from the same read of the source. Each used
        # to walk every root again: a generator asking all three re-scanned
        # the framework and the application three times (Synkronus: 1.6 s of
        # a build, for one answer). Read once per extractor, like
        # ``ControllerContractExtractor._reach``.
        self._scanned: tuple[list[ErrorDiscriminator], list[str]] | None = None
        self._class_statuses: dict[str, int] | None = None

    def extract(self) -> list[ErrorDiscriminator]:
        """Every discriminator, sorted by ``type``."""
        return list(self._scan()[0])

    def untyped_responses(self) -> list[str]:
        """``module:function`` for every HTTP error body with no ``type``."""
        return list(self._scan()[1])

    def require_typed_responses(self) -> None:
        """Fail when any HTTP error body cannot be branched on."""
        holes = self.untyped_responses()
        if holes:
            raise UntypedErrorResponse(
                "HTTP error responses without a machine-readable 'type': "
                + ", ".join(holes)
            )

    def _scan(self) -> tuple[list[ErrorDiscriminator], list[str]]:
        if self._scanned is not None:
            return self._scanned
        found: dict[str, ErrorDiscriminator] = {}
        untyped: list[str] = []

        def register(source: str, error_type: str, status: int | None) -> None:
            resolved = status if status is not None else self._hints.get(error_type)
            existing = found.get(error_type)
            if existing is None:
                found[error_type] = ErrorDiscriminator(error_type, resolved, source)
                return
            if resolved is None or existing.status == resolved:
                return
            if existing.status is None:
                found[error_type] = ErrorDiscriminator(error_type, resolved, source)
                return
            raise ConflictingErrorStatus(
                f"error type {error_type!r} is emitted with status "
                f"{existing.status} ({existing.source}) and "
                f"{resolved} ({source})"
            )

        class_statuses = self._resolved_class_statuses()
        for path in self._source_files():
            tree = _parse_source(path)
            label = path.name
            self._scan_classes(tree, label, register, class_statuses)
            self._scan_emissions(tree, label, register, untyped)
            self._scan_literal_bodies(tree, label, register)

        self._scanned = (
            sorted(found.values(), key=lambda row: row.type),
            sorted(set(untyped)),
        )
        return self._scanned

    def discriminators(self) -> list[str]:
        """Every error ``type``, sorted — the union a client branches on."""
        return [row.type for row in self.extract()]

    def statuses(self) -> dict[str, int]:
        """``type -> HTTP status`` for every discriminator whose status is known."""
        return {row.type: row.status for row in self.extract() if row.status is not None}

    def exception_statuses(self) -> dict[str, int]:
        """``class name -> HTTP status`` for every exception class that states
        one: its own ``status_code``, else the nearest base's that does — what
        a ``raise`` of it answers (``ControllerContractExtractor``). An
        application class of the same name as a framework one wins: it is the
        one the application raises."""
        return dict(self._resolved_class_statuses())

    def _resolved_class_statuses(self) -> dict[str, int]:
        """The one inheritance-resolved ``class -> status`` map, read once:
        ``exception_statuses()`` answers it and ``_scan_classes`` lends it to
        the bodies a class builds without a ``status_code`` of its own."""
        if self._class_statuses is not None:
            return self._class_statuses
        classes: dict[str, tuple[int | None, tuple[str, ...]]] = {}
        for path in self._files_in_root_order():
            tree = _parse_source(path)
            for cls in (
                node for node in _statements(tree) if isinstance(node, ast.ClassDef)
            ):
                classes[cls.name] = (_own_status(cls), _base_names(cls))

        def status_of(name: str, seen: frozenset[str]) -> int | None:
            if name not in classes or name in seen:
                return None
            own, bases = classes[name]
            if own is not None:
                return own
            for base in bases:
                inherited = status_of(base, seen | {name})
                if inherited is not None:
                    return inherited
            return None

        self._class_statuses = {
            name: status
            for name in sorted(classes)
            if (status := status_of(name, frozenset())) is not None
        }
        return self._class_statuses

    def _source_files(self) -> list[Path]:
        return sorted(self._files_in_root_order())

    def _files_in_root_order(self) -> list[Path]:
        """Every source file once, framework roots before the application's."""
        seen: dict[Path, None] = {}
        for root in self._roots:
            if root.is_file():
                seen.setdefault(root.resolve(), None)
                continue
            for path in sorted(root.rglob("*.py")):
                if path.name != "__init__.py":
                    seen.setdefault(path.resolve(), None)
        return list(seen)

    @staticmethod
    def _scan_classes(
        tree: ast.AST, label: str, register, class_statuses: dict[str, int]
    ) -> None:
        """Typed exception classes: ``error_type``, handler fallbacks, bodies.

        A class lends its status to the error bodies it builds, which is the
        only place those two facts sit together: its own ``status_code``, else
        the one it inherits (``ChannelMerged(EntityNotFound)`` answers 404, and
        its ``channel_merged`` body was published with no status at all).
        """
        for cls in (node for node in _statements(tree) if isinstance(node, ast.ClassDef)):
            status = _own_status(cls)
            if status is None:
                status = next(
                    (
                        class_statuses[base]
                        for base in _base_names(cls)
                        if base in class_statuses
                    ),
                    None,
                )
            declared = _class_constant(cls, "error_type")
            if isinstance(declared, str):
                register(f"{label}:{cls.name}", declared, status)
            for constant, fallback_status in _GENERIC_FALLBACKS.items():
                value = _class_constant(cls, constant)
                if isinstance(value, str):
                    register(f"{label}:{cls.name}", value, fallback_status)
            for payload in (node for node in _walk(cls) if isinstance(node, ast.Dict)):
                error_type = _dict_string(payload, "type")
                if error_type and _has_key(payload, "error"):
                    register(f"{label}:{cls.name}", error_type, status)

    @staticmethod
    def _scan_emissions(tree: ast.AST, label: str, register, untyped: list[str]) -> None:
        """Inline ``response.json({...}, 4xx)`` emitters, per function scope."""
        for fn in (
            node
            for node in _statements(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        ):
            # ``payload = {...}`` one line above the emission is the common
            # shape; resolve it so the body is still readable at the call.
            local_dicts: dict[str, ast.Dict] = {}
            for node in _statements(fn):
                if isinstance(node, (ast.Assign, ast.AnnAssign)) and isinstance(
                    node.value, ast.Dict
                ):
                    targets = (
                        node.targets if isinstance(node, ast.Assign) else [node.target]
                    )
                    for target in targets:
                        if isinstance(target, ast.Name):
                            local_dicts[target.id] = node.value

            for call in (node for node in _walk(fn) if isinstance(node, ast.Call)):
                if not (
                    isinstance(call.func, ast.Attribute)
                    and call.func.attr == "json"
                    and call.args
                ):
                    continue
                payload: ast.AST = call.args[0]
                if isinstance(payload, ast.Name):
                    payload = local_dicts.get(payload.id, payload)
                status = _emitted_status(call)
                if status is None or status < 400 or not isinstance(payload, ast.Dict):
                    continue
                error_type = _dict_string(payload, "type")
                if error_type:
                    register(f"{label}:{getattr(call, 'lineno', 0)}", error_type, status)
                elif _has_key(payload, "error"):
                    # Named by module and function, not by line: a hole an
                    # application deliberately allows must not move every time
                    # an unrelated line above it changes.
                    untyped.append(f"{label}:{fn.name}")

    @staticmethod
    def _scan_literal_bodies(tree: ast.AST, label: str, register) -> None:
        """``{"error": ..., "type": ...}`` literals with no HTTP status.

        Socket frames and helper builders emit the same envelope without ever
        touching a status argument. The discriminator is still part of the
        contract, so it is collected with whatever status the hints settle.
        """
        for payload in (node for node in _walk(tree) if isinstance(node, ast.Dict)):
            error_type = _dict_string(payload, "type")
            if error_type and _has_key(payload, "error"):
                register(label, error_type, None)


def _own_status(cls: ast.ClassDef) -> int | None:
    """The ``status_code`` ``cls`` states in its own body."""
    raw = _class_constant(cls, "status_code")
    return raw if isinstance(raw, int) and not isinstance(raw, bool) else None


def _base_names(cls: ast.ClassDef) -> tuple[str, ...]:
    return tuple(
        base.id if isinstance(base, ast.Name) else base.attr
        for base in cls.bases
        if isinstance(base, (ast.Name, ast.Attribute))
    )
