"""A function ``CREATE OR REPLACE`` cannot change: drop it, create it again.

Postgres refuses to replace a function in place when its result changes
(``RETURNS TABLE`` with one more column), an input parameter is renamed or a
parameter default goes away, and it reads other argument TYPES as another
function: the old overload stays beside the new one and calls turn ambiguous.
The change is then DROP + CREATE, and the DROP is refused while a trigger, a
view or another function depends on the old one. So one statement batch, run
by apply (and by rollback) in one transaction, does all of it:

1. keep the owner, the grants and the comment of what is about to go;
2. drop the dependants, the outermost first, then the function;
3. create the declared function;
4. create the dependants again, the innermost first, from the server's text;
5. give the owner, the grants and the comment back;
6. run the rest of the entry.

After step 5 the database is what a ``CREATE OR REPLACE`` would have left, so
step 6 does what it does there: a ``REVOKE``, ``GRANT`` or ``COMMENT`` the
entry declares has the last word. Given back at the very end, the old grants
opened to PUBLIC again a function the model had just closed. For the same
reason a function in the middle of an entry gets its own back right after its
CREATE, before the next statement.

Step 1 and 5 read the catalogue when they RUN instead of carrying grants in
the text: a structure clone has none (``pg_dump --no-privileges``), so a plan
naming them would never derive the same id in ``schema:plan --rehearse``.
Without them a function kept from PUBLIC came back executable by everybody.

A dependant that is not a trigger, a plain view or a function (an index, a
CHECK, a generated column, a materialized view) is data or a scan, not a
statement: the planner refuses and names it.

Postgres records no dependency for a call inside a quoted body. Such callers
are ordered, not remade: ``cara.schema.Operation.sort_operations``.
"""

from __future__ import annotations

import re
from collections.abc import Callable, Iterable

from cara.schema.Dependant import Dependant

#: The owner, grants and comment of one kept object. ``CASE`` and not ``AND``:
#: ``to_regprocedure`` raises on a view's name, and AND has no order.
_HELD = """SELECT p.proowner, COALESCE(p.proacl, acldefault('f', p.proowner)),
      obj_description(p.oid, 'pg_proc') FROM pg_proc p
      WHERE p.oid = CASE {noun} WHEN 'ROUTINE' THEN to_regprocedure({name}) END
    UNION ALL SELECT c.relowner, COALESCE(c.relacl, acldefault('r', c.relowner)),
      obj_description(c.oid, 'pg_class') FROM pg_class c
      WHERE c.oid = CASE {noun} WHEN 'VIEW' THEN to_regclass({name}) END"""

#: Its grants as data, in one order, so before and after compare as equal.
_GRANTS = """COALESCE((SELECT jsonb_agg(jsonb_build_object(
      'to', CASE e.grantee WHEN 0 THEN 'PUBLIC'
                           ELSE quote_ident(pg_get_userbyid(e.grantee)) END,
      'may', e.privilege_type, 'pass_on', e.is_grantable)
      ORDER BY e.grantee, e.privilege_type, e.is_grantable)
      FROM aclexplode(o.acl) e), '[]'::jsonb)"""

_KEEP = (
    """DO $cara_keep$ BEGIN
  PERFORM set_config('cara.kept', COALESCE((SELECT jsonb_agg(jsonb_build_object(
    'noun', k.noun, 'name', k.becomes, 'owner', pg_get_userbyid(o.owner),
    'comment', o.comment, 'grants', """
    + _GRANTS
    + """))
  FROM (VALUES {kept}) k(noun, was, becomes) CROSS JOIN LATERAL (
    """
    + _HELD.replace("{noun}", "k.noun").replace("{name}", "k.was")
    + """
  ) o(owner, acl, comment)), '[]'::jsonb)::text, true);
END $cara_keep$"""
)

#: Gives back what exists again by now, and keeps the rest for the next one.
_GIVE_BACK = (
    """DO $cara_keep$ DECLARE k jsonb; g jsonb; has jsonb; class text;
  later jsonb := '[]'; BEGIN
  FOR k IN SELECT * FROM jsonb_array_elements(current_setting('cara.kept')::jsonb) LOOP
    IF (CASE k->>'noun' WHEN 'VIEW' THEN to_regclass(k->>'name')::oid
        ELSE to_regprocedure(k->>'name')::oid END) IS NULL THEN
      later := later || jsonb_build_array(k);
      CONTINUE;
    END IF;
    class := CASE k->>'noun' WHEN 'VIEW' THEN 'TABLE' ELSE 'ROUTINE' END;
    IF k->>'owner' <> current_user THEN
      EXECUTE format('ALTER %s %s OWNER TO %I', k->>'noun', k->>'name', k->>'owner');
    END IF;
    SELECT """
    + _GRANTS
    + """ INTO has FROM (
    """
    + _HELD.replace("{noun}", "(k->>'noun')").replace("{name}", "(k->>'name')")
    + """
    ) o(owner, acl, comment);
    IF has <> k->'grants' THEN
      FOR g IN SELECT * FROM jsonb_array_elements(has) LOOP
        EXECUTE format('REVOKE ALL ON %s %s FROM %s', class, k->>'name', g->>'to');
      END LOOP;
      FOR g IN SELECT * FROM jsonb_array_elements(k->'grants') LOOP
        EXECUTE format('GRANT %s ON %s %s TO %s%s', g->>'may', class, k->>'name',
          g->>'to',
          CASE WHEN (g->>'pass_on')::boolean THEN ' WITH GRANT OPTION' ELSE '' END);
      END LOOP;
    END IF;
    IF k->>'comment' IS NOT NULL THEN
      EXECUTE format('COMMENT ON %s %s IS %L', k->>'noun', k->>'name', k->>'comment');
    END IF;
  END LOOP;
  PERFORM set_config('cara.kept', later::text, true);
END $cara_keep$"""
)


def signature(name: str, arguments: str) -> str:
    """``"name"(argument types)``, as DROP and ``to_regprocedure`` read it."""
    return f'"{name}"({arguments})'


#: What an argument list is made of, as far as reading it needs: quoted text and
#: comments whole, brackets, the ``,`` between arguments, and where a default begins.
_ARGUMENT_TOKEN_RE = re.compile(
    r"(?P<text>'(?:[^']|'')*'|\"[^\"]*\")|(?P<comment>--[^\n]*|/\*.*?\*/)"
    r"|(?P<open>[(\[])|(?P<close>[)\]])|(?P<comma>,)"
    r"|(?P<default>\bDEFAULT\b|:?=)|(?P<word>\w+|.)",
    re.IGNORECASE | re.DOTALL,
)


def declared_arguments(statement: str) -> str:
    """The argument list of a ``CREATE FUNCTION`` as DROP reads it: as declared,
    without the defaults. For a declaration the server could not spell."""
    kept: list[str] = []
    depth, skipping = 0, False
    for token in _ARGUMENT_TOKEN_RE.finditer(statement, statement.index("(")):
        if token["close"]:
            depth -= 1
            if not depth:
                break
        if depth == 1 and (token["comma"] or token["default"]):
            skipping = bool(token["default"])
        if depth and not skipping and not token["comment"]:
            kept.append(token[0])
        if token["open"]:
            depth += 1
    return re.sub(r"\s+", " ", "".join(kept)).replace(" ,", ",").strip()


def drop_function_sql(name: str, arguments: str | None) -> str:
    """By name alone when ``arguments`` is None: the only one of its name."""
    named = f'"{name}"' if arguments is None else signature(name, arguments)
    return f"DROP ROUTINE IF EXISTS {named}"


def rebuild_sql(
    renewed: list[tuple[str, str]],
    drops: list[str],
    creates: list[str],
    dependants: Iterable[Dependant],
    created_here: Callable[[Dependant], bool] = lambda dependant: False,
    rest: str = "",
) -> str:
    """The whole batch: see the module docstring.

    ``renewed`` pairs the :func:`signature` that goes with the one that comes
    in its place. ``drops`` takes them away and ``creates`` makes them, each
    text ending with the function it brings; ``rest`` is what the entry does
    after the last of them. ``created_here`` says which dependants ``creates``
    and ``rest`` already make (a trigger the same entry declares), so they are
    dropped and not made twice.
    """
    dependants = list(dependants)
    kept = [("ROUTINE", was, becomes) for was, becomes in renewed]
    kept += [
        ("VIEW" if d.kind == "view" else "ROUTINE", d.identity, d.identity)
        for d in dependants
        if d.identity
    ]
    values = ", ".join(
        "(" + ", ".join("'" + part.replace("'", "''") + "'" for part in row) + ")"
        for row in kept
    )
    *earlier, last = creates
    parts = (
        _KEEP.replace("{kept}", values),
        *(d.drop_sql for d in dependants),
        *drops,
        *(part for create in earlier for part in (create, _GIVE_BACK)),
        last,
        *(d.create_sql for d in reversed(dependants) if not created_here(d)),
        _GIVE_BACK,
        rest,
    )
    # On a line of its own: a part may end in a ``--`` comment.
    return "\n;\n".join(text for part in parts if (text := part.strip("; \t\r\n")))


def merged(groups: Iterable[Iterable[Dependant]]) -> list[Dependant]:
    """Several functions' dependants in one droppable order, each once."""
    return list(dict.fromkeys(d for group in groups for d in group))


__all__ = [
    "declared_arguments",
    "drop_function_sql",
    "merged",
    "rebuild_sql",
    "signature",
]
