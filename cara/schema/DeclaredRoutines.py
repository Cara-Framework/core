"""What the models declare of triggers and functions, and one shape to compare by.

:func:`declared_routines` reads each ``__indexes__`` entry that creates one;
:func:`trigger_shape` and :func:`function_shape` take out of a definition the one
thing a probe spells otherwise, the relation or the name it stands under.
"""

from __future__ import annotations

import re

from cara.schema.DeclaredIndex import stored_name

_FUNCTION_RE = re.compile(
    r"CREATE\s+(?:OR\s+REPLACE\s+)?FUNCTION\s+(?:\"?\w+\"?\.)?\"?(?P<name>\w+)\"?\s*\(",
    re.IGNORECASE,
)
_TRIGGER_RE = re.compile(
    r"CREATE\s+(?P<replace>OR\s+REPLACE\s+)?(?:CONSTRAINT\s+)?TRIGGER\s+\"?(?P<name>\w+)\"?",
    re.IGNORECASE,
)
_BODY_RE = re.compile(
    r"\bAS\s+(?:(?P<tag>\$\w*\$)(?P<dollar>.*?)(?P=tag)|'(?P<quoted>(?:[^']|'')*)')",
    re.IGNORECASE | re.DOTALL,
)
_LANGUAGE_RE = re.compile(r"\bLANGUAGE\s+'?\"?(?P<language>\w+)", re.IGNORECASE)
#: ``pg_get_functiondef``'s head up to the argument list: the (schema
#: qualified) name is the one thing a probe in ``pg_temp`` spells otherwise.
_FUNCTIONDEF_HEAD_RE = re.compile(
    r"^\s*CREATE\s+OR\s+REPLACE\s+(?P<kind>FUNCTION|PROCEDURE)\s+[^(]+\(",
    re.IGNORECASE,
)


def _flat(text: str) -> str:
    return " ".join(str(text or "").split())


def declared_routines(model: dict) -> list[dict]:
    """Each ``__indexes__`` entry that creates a function or a trigger.

    ``{"label", "up", "functions": [(name, body, language)],
    "function_statements": [statement], "triggers": [(name, statement)]}``;
    ``function_statements`` runs parallel to ``functions``: the whole
    ``CREATE FUNCTION`` statement, header clauses after the body included.
    """
    found: list[dict] = []
    for entry in model.get("indexes") or []:
        up = entry.get("up") or ""
        functions = []
        function_statements = []
        for match in _FUNCTION_RE.finditer(up):
            body = _BODY_RE.search(up, match.end())
            language = _LANGUAGE_RE.search(up, match.end())
            if body is None:
                continue
            text = (
                body["dollar"]
                if body["tag"] is not None
                else body["quoted"].replace("''", "'")
            )
            functions.append(
                (
                    stored_name(match["name"]),
                    _flat(text),
                    (language["language"] if language else "").lower(),
                )
            )
            # A ";" inside the body is the body's; the statement ends at the
            # first one after it (LANGUAGE, SECURITY, SET may follow the body).
            end = up.find(";", body.end())
            function_statements.append(up[match.start() : end if end >= 0 else None])
        triggers = []
        for match in _TRIGGER_RE.finditer(up):
            end = up.find(";", match.end())
            triggers.append(
                (
                    stored_name(match["name"]),
                    up[match.start() : end if end >= 0 else None],
                )
            )
        if functions or triggers:
            found.append(
                {
                    "label": entry.get("name") or "",
                    "up": up,
                    "functions": functions,
                    "function_statements": function_statements,
                    "triggers": triggers,
                }
            )
    return found


def _on_relation(table: str, probe: str | None = None) -> re.Pattern:
    names = "|".join(re.escape(name) for name in (table, probe) if name)
    return re.compile(rf'\bON\s+(?:[\w"]+\.)?"?(?:{names})"?(?=\s)', re.IGNORECASE)


def trigger_shape(definition: str, table: str, probe: str | None = None) -> str:
    """A ``pg_get_triggerdef`` with the relation it sits on taken out."""
    return _flat(_on_relation(table, probe).sub(f"ON {table}", definition or "", count=1))


def function_shape(definition: str) -> str:
    """A ``pg_get_functiondef`` with the function's (qualified) name taken
    out: arguments, result, language, SECURITY, volatility, strictness,
    parallel safety, ``SET`` options and body are what is compared."""
    return _flat(
        _FUNCTIONDEF_HEAD_RE.sub(
            lambda match: f"CREATE OR REPLACE {match['kind'].upper()} (",
            definition or "",
            count=1,
        )
    )


__all__ = ["declared_routines", "function_shape", "trigger_shape"]
