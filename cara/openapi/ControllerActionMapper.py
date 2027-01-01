"""Canonical definition of ``ControllerActionMapper``."""

from __future__ import annotations

import ast
from pathlib import Path

from .Controllers import (
    _ACTION_FUNCTIONS,
    _DECLARED_RESOURCE,
    _PAGE_RESPONSE_METHOD,
    controller_action_functions,
)
from .Inference import SERIALIZER_METHODS
from .Sources import _walk
from .UnknownDeclaredResource import UnknownDeclaredResource

# The response methods whose first argument is the envelope's ``data``.
_DATA_RESPONSE_METHODS = frozenset({"envelope", _PAGE_RESPONSE_METHOD})


class ControllerActionMapper:
    """AST-map ``Controller@action`` -> ``(resource_name, is_list)``.

    ``serializer_helpers`` lets an application register its own module-level
    serialization helpers — ``name -> (resource_name, is_list)`` — for actions
    that hand a collection to a helper instead of naming the resource.
    """

    def __init__(
        self,
        controllers_dir: Path,
        known_resources: set[str],
        serializer_helpers: dict[str, tuple[str, bool]] | None = None,
    ):
        self._dir = controllers_dir
        self._known = known_resources
        self._helpers = dict(serializer_helpers or {})

    def map(self) -> dict[str, tuple[str, bool]]:
        mapping: dict[str, tuple[str, bool]] = {}
        for controller, action, functions in controller_action_functions(self._dir):
            resolved = self._action_resource(functions)
            if resolved is not None:
                mapping[f"{controller}@{action}"] = resolved
        return mapping

    def _action_resource(self, functions: _ACTION_FUNCTIONS) -> tuple[str, bool] | None:
        """Find the resource an action serializes, and whether it is a list.

        Signals, strongest first:

        * ``@resource(Name)`` / ``@resource(Name[])`` in the action docstring
        * the response's own data: ``response.paginated(X.collection(rows))``
          or ``response.envelope([X(r).to_dict() for r in rows])``
                                                  -> (Resource, list)
        * ``Resource.collection(...)`` elsewhere  -> (Resource, list)
        * a registered serialization helper call  -> its declared framing
        * ``Resource(x).to_array()/.to_dict()``   -> (Resource, single)
        * a bare ``Resource(x)`` construction

        The response's data comes before a collection found elsewhere because
        an action may build a second one for its ``meta`` (how old the rows
        are). ``response.paginated(...)`` forces list framing. A comprehension's rows
        that are only a PART of the data (``{"sent": [...], "refused": n}``)
        say nothing about the data's own shape, so they do not map the action.
        Nor does a resource that is one KEY's value of a dict literal
        (``{"operation": id, "approval": Resource(a).to_dict()}``): the data is
        the dict, not that resource (a ``**Resource(x).to_dict()`` spread is
        the data's own shape and still maps it). An action whose every response
        answers such a dict maps nothing: a resource it builds is for something
        else (the record a refusal shows).
        """
        declared = self._declared_resource(functions[0])
        if declared is not None:
            return declared

        data_resource: str | None = None
        list_resource: str | None = None
        single_resource: str | None = None
        row_resource: str | None = None
        helper_resource: tuple[str, bool] | None = None
        paginated = False

        for fn in functions:
            rows = {id(call) for call in self._comprehension_rows(fn)}
            parts = {id(call) for call in self._dict_value_parts(fn)}
            for sub in _walk(fn):
                if not isinstance(sub, ast.Call):
                    continue
                func = sub.func
                # ``response.paginated(...)`` -> list envelope.
                if isinstance(func, ast.Attribute) and func.attr == _PAGE_RESPONSE_METHOD:
                    paginated = True
                # The response's data is a list of one resource.
                if (
                    isinstance(func, ast.Attribute)
                    and func.attr in _DATA_RESPONSE_METHODS
                    and (rendered := self._data_rows_resource(sub, fn)) is not None
                ):
                    data_resource = rendered
                # A registered application serialization helper.
                if isinstance(func, ast.Name) and func.id in self._helpers:
                    candidate = self._helpers[func.id]
                    if candidate[0] in self._known:
                        helper_resource = candidate
                # ``Resource.collection(...)``
                if (
                    isinstance(func, ast.Attribute)
                    and func.attr == "collection"
                    and isinstance(func.value, ast.Name)
                    and func.value.id in self._known
                ):
                    list_resource = func.value.id
                # ``Resource(...)`` construction (single, unless paginated).
                if isinstance(func, ast.Name) and func.id in self._known:
                    if id(sub) in rows:
                        row_resource = func.id
                    elif id(sub) not in parts:
                        single_resource = func.id

        if data_resource is not None:
            return (data_resource, True)
        if self._answers_only_literals(functions):
            return None
        if list_resource is not None:
            return (list_resource, True)
        if helper_resource is not None:
            return helper_resource
        if single_resource is not None:
            return (single_resource, paginated)
        if row_resource is not None and paginated:
            return (row_resource, True)
        return None

    @staticmethod
    def _answers_only_literals(functions: _ACTION_FUNCTIONS) -> bool:
        """Whether every response is a dict literal of keyed values, with no
        spread and none rendered by a resource itself (``to_response``)."""
        answers = []
        for fn in functions:
            for call in _walk(fn):
                if not isinstance(call, ast.Call) or not isinstance(
                    call.func, ast.Attribute
                ):
                    continue
                if call.func.attr == "to_response":
                    return False
                if call.func.attr in _DATA_RESPONSE_METHODS:
                    answers.append(call.args[0] if call.args else None)
        return bool(answers) and all(
            isinstance(data, ast.Dict) and None not in data.keys for data in answers
        )

    def _dict_value_parts(self, fn: ast.AST) -> list[ast.Call]:
        """Every ``Resource(...)`` built as a keyed value of a dict literal."""
        return [
            call
            for node in _walk(fn)
            if isinstance(node, ast.Dict)
            for key, value in zip(node.keys, node.values, strict=True)
            if key is not None
            for call in _walk(value)
            if isinstance(call, ast.Call)
            and isinstance(call.func, ast.Name)
            and call.func.id in self._known
        ]

    def _comprehension_rows(self, fn: ast.AST) -> list[ast.Call]:
        """Every ``Resource(...)`` a list comprehension builds once per row."""
        return [
            call
            for node in _walk(fn)
            if isinstance(node, ast.ListComp)
            for call in _walk(node.elt)
            if isinstance(call, ast.Call)
            and isinstance(call.func, ast.Name)
            and call.func.id in self._known
        ]

    def _data_rows_resource(self, call: ast.Call, fn: ast.AST) -> str | None:
        """The row resource when a response's data IS a list of one, a
        ``Resource.collection(...)`` or a list comprehension, written in place
        or through a local (``rows = [...]``)."""
        data = call.args[0] if call.args else None
        if isinstance(data, ast.Name):
            data = next(
                (
                    node.value
                    for node in _walk(fn)
                    if isinstance(node, ast.Assign)
                    and len(node.targets) == 1
                    and isinstance(node.targets[0], ast.Name)
                    and node.targets[0].id == data.id
                ),
                None,
            )
        if (
            isinstance(data, ast.Call)
            and isinstance(data.func, ast.Attribute)
            and data.func.attr == "collection"
            and isinstance(data.func.value, ast.Name)
            and data.func.value.id in self._known
        ):
            return data.func.value.id
        if not isinstance(data, ast.ListComp):
            return None
        element = data.elt
        if (
            isinstance(element, ast.Call)
            and isinstance(element.func, ast.Attribute)
            and element.func.attr in SERIALIZER_METHODS
        ):
            element = element.func.value
        if (
            isinstance(element, ast.Call)
            and isinstance(element.func, ast.Name)
            and element.func.id in self._known
        ):
            return element.func.id
        return None

    def _declared_resource(self, fn: ast.AST) -> tuple[str, bool] | None:
        """Read an explicit ``@resource(...)`` declaration from the docstring.

        The AST signals below can only see a resource the ACTION ITSELF names.
        When serialization legitimately lives below the controller — a service
        that serializes inside its own cache closure, so the cache stores a
        codec-safe dict rather than ORM rows — the action never mentions the
        resource and the route would silently lose its response schema. The
        docstring declaration is the explicit source of truth for that case,
        mirroring how the routing DSL already makes the controller docstring
        the route source of truth.

            @resource(SomeDetailResource)    -> single
            @resource(SomeRowResource[])     -> list
        """
        doc = ast.get_docstring(fn)
        if not doc:
            return None
        match = _DECLARED_RESOURCE.search(doc)
        if match is None:
            return None
        name, is_list = match.group(1), match.group(2) is not None
        # A declared-but-unknown resource is a typo that would emit a dangling
        # ``$ref`` (or silently drop the schema) — exactly the drift this
        # generator exists to catch, so fail loudly instead of degrading.
        if name not in self._known:
            raise UnknownDeclaredResource(
                f"@resource({name}) declares an unknown resource. "
                f"Known: {', '.join(sorted(self._known))}"
            )
        return (name, is_list)
