"""Best-effort JSON-schema inference for serializer payload expressions.

A ``JsonResource`` builds its wire payload as a runtime dict, so there is no
static return type to read. What IS static is the shape of the *expression*
behind each key, and the framework owns the vocabulary those expressions are
written in: the ``opt_*`` coercion helpers from
``cara.http.resources.Serialization`` and the ``Resource(...)`` /
``Resource.collection(...)`` composition contract of ``JsonResource``.

This module turns such an expression into a JSON-schema fragment. It never
fabricates a type it cannot see: anything not self-describing degrades to the
permissive ``{}``, which honestly means "this key exists, type unknown".
"""

from __future__ import annotations

import ast
from functools import reduce
from typing import Any

# ``opt_*`` helper name -> JSON-schema type. Exactly the helpers
# ``cara.http.resources.Serialization`` defines: the same wrapper means the same
# wire type in every application, because the framework is the one coercing.
# An application that adds its own helper registers it — the framework never
# guesses at a name it does not own.
OPT_TYPE: dict[str, dict[str, Any]] = {
    "opt_int": {"type": "integer", "nullable": True},
    "opt_float": {"type": "number", "nullable": True},
    "opt_bool": {"type": "boolean", "nullable": True},
    "opt_str": {"type": "string", "nullable": True},
    "opt_datetime": {"type": "string", "format": "date-time", "nullable": True},
    "opt_list": {"type": "array", "items": {}, "nullable": True},
}

# Builtin cast name -> JSON-schema type.
CAST_TYPE: dict[str, dict[str, Any]] = {
    "int": {"type": "integer"},
    "float": {"type": "number"},
    "bool": {"type": "boolean"},
    "str": {"type": "string"},
}

# Every call whose NAME alone settles the wire type of its result. Applications
# extend this with their own coercion helpers.
CALL_TYPE: dict[str, dict[str, Any]] = {**OPT_TYPE, **CAST_TYPE}

# Builtins whose result is a JSON array whatever they are handed. Matched on
# the bare builtin only — ``self.resource.sorted()`` is a model's own method,
# which the framework does not own. Without them every ``sorted(...)`` key was
# published as ``{}`` (Synkronus, ~30 keys; perms2 review, 2026-11-11). Not
# a table an application extends, so it stays out of the barrel.
_SEQUENCE_BUILTINS: frozenset[str] = frozenset({"list", "sorted", "tuple"})

# A wholly-permissive schema: "this field exists, type unknown". Honest stand-in
# for values we cannot derive statically (a bare ORM read / helper call).
ANY_SCHEMA: dict[str, Any] = {}

# Wrapper calls that pass the real payload dict through unchanged; the dict we
# want is their first positional argument.
PASSTHROUGH_WRAPPERS = frozenset(
    {
        "normalize",
        "_sanitize",
        "_filter_missing",
    }
)

# Serializer methods a resource class exposes, and the calls that mean "this
# payload continues one produced elsewhere" (a parent class or a model), whose
# keys are therefore not statically knowable.
SERIALIZER_METHODS = ("to_array", "to_dict")
DYNAMIC_BASE_CALLS = ("serialize", "normalize")


def resource_ref(name: str) -> dict[str, Any]:
    """A ``$ref`` at the component schema emitted for ``name``."""
    return {"$ref": f"#/components/schemas/{name}"}


def const_schema(node: ast.Constant) -> dict[str, Any]:
    """Schema for a literal constant; ``None`` carries no type information."""
    value = node.value
    if value is None:
        return dict(ANY_SCHEMA)
    if isinstance(value, bool):
        return {"type": "boolean"}
    if isinstance(value, int):
        return {"type": "integer"}
    if isinstance(value, float):
        return {"type": "number"}
    if isinstance(value, str):
        # A literal in a wire resource is a discriminator/value contract, not
        # merely an arbitrary string. OpenAPI 3.0 represents that with a
        # singleton enum (``const`` only arrived in later JSON Schema dialects).
        return {"type": "string", "enum": [value]}
    return dict(ANY_SCHEMA)


def _callee_name(func: ast.AST) -> str | None:
    if isinstance(func, ast.Attribute):
        return func.attr
    if isinstance(func, ast.Name):
        return func.id
    return None


def infer_value_schema(
    node: ast.AST,
    locals_map: dict[str, dict[str, Any]] | None = None,
    call_types: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Best-effort JSON-schema for a payload key's value EXPRESSION.

    Self-describing expressions (``opt_*`` wrappers, casts, literals, nested
    resource references) yield a precise-ish type; everything else yields the
    permissive ``{}`` (any).

    ``locals_map`` resolves bare ``Name`` references to a type derived from an
    earlier ``name = self.opt_float(...)`` style binding in the same method —
    the pattern where every key is precomputed into a local and the returned
    dict literal just references it.

    ``call_types`` is the name-settles-the-type table; it defaults to the
    framework's own :data:`CALL_TYPE` and an application widens it with its own
    coercion helpers.
    """
    locals_map = locals_map or {}
    call_types = CALL_TYPE if call_types is None else call_types
    # Bare ``amount`` / ``rating`` — resolve from an earlier typed binding.
    if isinstance(node, ast.Name):
        return dict(locals_map.get(node.id, ANY_SCHEMA))
    # ``self.opt_float(x)`` / ``self.opt_int(x)`` / ... — the dominant pattern.
    if isinstance(node, ast.Call):
        func = node.func
        # ``sorted(keys)`` / ``list(rows)`` / ``tuple(pair)`` -> an array.
        if isinstance(func, ast.Name) and func.id in _SEQUENCE_BUILTINS:
            return {"type": "array", "items": dict(ANY_SCHEMA)}
        # ``self.opt_xxx(...)`` or bare ``opt_xxx(...)``.
        attr = _callee_name(func)
        if attr in call_types:
            return dict(call_types[attr])
        # ``SomeResource.collection(...)`` -> array of that resource.
        if (
            isinstance(func, ast.Attribute)
            and func.attr == "collection"
            and (isinstance(func.value, ast.Name) and func.value.id.endswith("Resource"))
        ):
            return {"type": "array", "items": resource_ref(func.value.id)}
        # ``SomeResource(x).to_array()`` / ``.to_dict()`` -> that resource.
        if isinstance(func, ast.Attribute) and func.attr in SERIALIZER_METHODS:
            inner = func.value
            if (
                isinstance(inner, ast.Call)
                and isinstance(inner.func, ast.Name)
                and inner.func.id.endswith("Resource")
            ):
                return resource_ref(inner.func.id)
        return dict(ANY_SCHEMA)
    if isinstance(node, ast.Constant):
        return const_schema(node)
    # ``a != b`` / ``lo <= x < hi`` / ``not a`` — Python defines these as
    # ``bool`` whatever the operands are. (``a and b`` / ``a or b`` are not:
    # they return an operand, see the ``BoolOp`` branch below.)
    if isinstance(node, ast.Compare) or (
        isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not)
    ):
        return {"type": "boolean"}
    if isinstance(node, (ast.List, ast.Tuple)):
        # A copy, as everywhere else: handing out the shared ``ANY_SCHEMA``
        # let one caller's in-place edit retype every unknown value after it.
        return {"type": "array", "items": dict(ANY_SCHEMA)}
    if isinstance(node, ast.Dict):
        properties: dict[str, Any] = {}
        required: list[str] = []
        open_schema = False
        for key, value in zip(node.keys, node.values, strict=False):
            if isinstance(key, ast.Constant) and isinstance(key.value, str):
                properties[key.value] = infer_value_schema(
                    value,
                    locals_map,
                    call_types,
                )
                required.append(key.value)
            else:
                # ``{**bundle}`` / a computed key carries members this AST
                # cannot name. Keep the visible literal keys, but stay open.
                open_schema = True
        schema: dict[str, Any] = {
            "type": "object",
            "properties": properties,
        }
        if required:
            schema["required"] = required
        if open_schema:
            schema["additionalProperties"] = True
            schema["x-fields-partial"] = True
        return schema
    if isinstance(node, ast.DictComp):
        return {"type": "object", "additionalProperties": True}
    if isinstance(node, ast.ListComp):
        return {"type": "array", "items": dict(ANY_SCHEMA)}
    # ``a if cond else b`` — unify the two branches.
    if isinstance(node, ast.IfExp):
        # ``None`` is not an unknowable expression here; it is an explicit
        # nullable branch. Preserve the other branch's registered helper/ref
        # schema instead of letting the generic ``{}`` sentinel erase it.
        if _is_none_literal(node.body):
            return nullable(
                infer_value_schema(node.orelse, locals_map, call_types),
            )
        if _is_none_literal(node.orelse):
            return nullable(
                infer_value_schema(node.body, locals_map, call_types),
            )
        body = infer_value_schema(node.body, locals_map, call_types)
        orelse = infer_value_schema(node.orelse, locals_map, call_types)
        # ``Resource.collection(rows) if shown else []``: an empty display
        # sends no item, so it cannot disagree with the other branch's.
        if _is_empty_sequence(node.orelse) and body.get("type") == "array":
            return body
        if _is_empty_sequence(node.body) and orelse.get("type") == "array":
            return orelse
        return unify(body, orelse)
    # ``a or b`` / ``a and b`` — describe the operands we can.
    if isinstance(node, ast.BoolOp):
        schemas = [
            infer_value_schema(value, locals_map, call_types) for value in node.values
        ]
        known = [
            schema
            for schema, value in zip(schemas, node.values, strict=True)
            if schema != ANY_SCHEMA and not _is_empty_sequence(value)
        ]
        # ``rows or []``: the empty display says only "an array", which a
        # typed operand already does; alone it is all there is to say.
        if not any(schema.get("type") == "array" for schema in known):
            known = [schema for schema in schemas if schema != ANY_SCHEMA]
        if not known:
            return dict(ANY_SCHEMA)
        merged = reduce(unify, known)
        # ``row.get("state") or "in_stock"``: the literal is the fallback, not
        # the vocabulary, so an unknown operand keeps the type but opens the
        # values, however deep the fallback nests them (``facts.get("state")
        # or {"code": "unknown"}``), and the keys of a fallback object: the
        # real value can carry more of them. A ``None`` operand adds no value,
        # only null.
        if any(
            schema == ANY_SCHEMA and not _is_none_literal(value)
            for schema, value in zip(schemas, node.values, strict=True)
        ):
            merged = _with_open_keys(_without_enums(merged))
        return nullable(merged) if any(map(_is_none_literal, node.values)) else merged
    return dict(ANY_SCHEMA)


def _is_none_literal(node: ast.AST) -> bool:
    return isinstance(node, ast.Constant) and node.value is None


def _is_empty_sequence(node: ast.AST) -> bool:
    """``[]`` / ``()``: an array that sends no item."""
    return isinstance(node, (ast.List, ast.Tuple)) and not node.elts


def _without_enums(schema: Any) -> Any:
    """``schema`` with every value list removed, a property named ``enum`` kept."""
    if isinstance(schema, list):
        return [_without_enums(item) for item in schema]
    if isinstance(schema, dict):
        return {
            key: _without_enums(item)
            for key, item in schema.items()
            if not (key == "enum" and isinstance(item, list))
        }
    return schema


def _with_open_keys(schema: dict[str, Any]) -> dict[str, Any]:
    """``schema``, every object in it declared to carry keys it does not name."""
    if "properties" not in schema:
        return schema
    return {
        **schema,
        "properties": {
            key: _with_open_keys(item) for key, item in schema["properties"].items()
        },
        "additionalProperties": True,
        "x-fields-partial": True,
    }


def nullable(schema: dict[str, Any]) -> dict[str, Any]:
    """``schema``, or ``null``.

    A reference is wrapped as ``{"allOf": [ref], "nullable": true}``: in
    OpenAPI 3.0 every key beside a ``$ref`` is ignored, so ``{"$ref": ...,
    "nullable": true}`` told a client generator the value is never null
    (Synkronus: ``OrderResource.channel`` and 30 more keys, cold hunt
    2026-12-19).
    """
    if schema == ANY_SCHEMA:
        return dict(ANY_SCHEMA)
    if "$ref" in schema:
        return {"allOf": [{"$ref": schema["$ref"]}], "nullable": True}
    out = dict(schema)
    out["nullable"] = True
    return out


def unify(a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
    """Merge two candidate schemas for the same key (ternary branches).

    The result says what EITHER branch can send, and nothing narrower. It
    used to start from the first branch and keep whatever that one said, so
    ``A(x).to_dict() if c else B(y).to_dict()`` was published as ``A``, a key
    only the first branch sends as required, a key only the second sends not
    at all, and the first branch's ``format`` for both. Only what both
    branches state survives; what they disagree on is not known.
    """
    if a == b:
        return dict(a)
    if a == ANY_SCHEMA or b == ANY_SCHEMA:
        return dict(ANY_SCHEMA)
    if a.get("type") != b.get("type"):
        return dict(ANY_SCHEMA)
    if "type" not in a:
        # Two references (``$ref`` / ``allOf``): the same one, nullable on
        # either side, is that reference. Two different ones are not the
        # first of them.
        if _reference(a) != _reference(b):
            return dict(ANY_SCHEMA)
        return nullable(_reference(a))
    # Keys are named only where both branches name theirs: an object one
    # branch builds from a literal and the other gets from a helper is an
    # object, with no key this can vouch for.
    keyed = "properties" in a and "properties" in b
    partial = bool(a.get("x-fields-partial") or b.get("x-fields-partial"))
    out: dict[str, Any] = {}
    for key, value in a.items():
        if key == "nullable":
            out[key] = True if value or b.get("nullable") else value
        elif key == "enum":
            # The vocabulary is the union of both branches' values, and only
            # a branch that names its values has one: ``"x" if c else
            # opt_str(y)`` can send anything.
            if "enum" in b:
                out[key] = sorted({*value, *b["enum"]})
        elif key == "items":
            if "items" in b:
                out[key] = unify(value, b["items"])
        elif key == "properties":
            # The same holds one level down, for every key either sends.
            if keyed:
                other = b["properties"]
                out[key] = {
                    **{
                        name: unify(schema, other[name]) if name in other else schema
                        for name, schema in value.items()
                    },
                    **{
                        name: schema
                        for name, schema in other.items()
                        if name not in value
                    },
                }
        elif key == "required":
            # Required only where both branches send it.
            sent = [name for name in value if keyed and name in b.get("required", [])]
            if sent:
                out[key] = sent
        elif key in _OPEN_MARKERS and partial:
            out[key] = True
        elif key in b and b[key] == value:
            out[key] = value
    if "nullable" not in out and b.get("nullable"):
        out["nullable"] = True
    if partial:
        out.update(dict.fromkeys(_OPEN_MARKERS, True))
    return out


_OPEN_MARKERS = ("additionalProperties", "x-fields-partial")


def _reference(schema: dict[str, Any]) -> dict[str, Any]:
    """The reference ``schema`` names, without its nullability: ``{"allOf":
    [ref], "nullable": true}`` (what :func:`nullable` makes) is ``ref``."""
    core = {key: value for key, value in schema.items() if key != "nullable"}
    parts = core.get("allOf")
    if set(core) == {"allOf"} and isinstance(parts, list) and len(parts) == 1:
        return dict(parts[0])
    return core


def dict_payload(node: ast.AST) -> ast.Dict | None:
    """Return the payload ``Dict`` a ``return`` statement produces.

    Handles a bare ``return {...}`` and registered pass-through wrappers. The
    ``return self._sanitize(data)``
    variable case is resolved by the extractor, which tracks the variable.
    """
    if isinstance(node, ast.Dict):
        return node
    if isinstance(node, ast.Call) and node.args:
        name = _callee_name(node.func)
        if name in PASSTHROUGH_WRAPPERS and isinstance(node.args[0], ast.Dict):
            return node.args[0]
    return None


def passthrough_var(node: ast.AST) -> str | None:
    """Return the variable a ``return`` yields, through pass-through wrappers."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Call) and node.args:
        name = _callee_name(node.func)
        if name in PASSTHROUGH_WRAPPERS and isinstance(node.args[0], ast.Name):
            return node.args[0].id
    return None
