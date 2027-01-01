"""What hangs on a function, in the order it can be dropped."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass


@dataclass(frozen=True)
class Dependant:
    """An object Postgres will not let a function be dropped under."""

    kind: str  # "trigger", "view", "function", or "other": cannot be remade
    name: str
    table: str | None
    description: str
    drop_sql: str | None = None
    create_sql: str | None = None
    #: ``schema.name`` of a view, ``schema.name(arguments)`` of a function.
    identity: str | None = None


#: Direct dependants of the referenced objects in ``{refs}``. ``pg_depend``
#: names a view through its ``_RETURN`` rule, and a partition's copy of a
#: trigger beside the trigger itself (``tgparentid``), which goes and comes
#: back with it. Internal dependencies (a view's own rule and row type) are
#: the object itself. A view with grants on single columns is not remade.
_DEPENDANTS_SQL = """
SELECT DISTINCT
  d.refclassid::regclass::text || ':' || d.refobjid::text AS used,
  d.classid::regclass::text || ':' || COALESCE(v.oid, d.objid)::text AS node,
  CASE WHEN p.oid IS NOT NULL THEN 'function'
       WHEN t.oid IS NOT NULL THEN 'trigger'
       WHEN v.oid IS NOT NULL THEN 'view' ELSE 'other' END AS kind,
  COALESCE(p.proname, t.tgname, v.relname, con.conname, ic.relname, a.attname)::text
    AS name,
  COALESCE(tc.relname, cc.relname, it.relname, ac.relname)::text AS table_name,
  pg_describe_object(d.classid, d.objid, d.objsubid) AS description,
  CASE WHEN p.oid IS NOT NULL
       THEN format('%I.%I(%s)', pn.nspname, p.proname, oidvectortypes(p.proargtypes))
       WHEN v.oid IS NOT NULL THEN format('%I.%I', vn.nspname, v.relname)
  END AS identity,
  CASE WHEN p.oid IS NOT NULL
       THEN format('DROP ROUTINE IF EXISTS %I.%I(%s)', pn.nspname, p.proname,
                   oidvectortypes(p.proargtypes))
       WHEN t.oid IS NOT NULL
       THEN format('DROP TRIGGER IF EXISTS %I ON %I.%I', t.tgname, tn.nspname, tc.relname)
       WHEN v.oid IS NOT NULL
       THEN format('DROP VIEW IF EXISTS %I.%I', vn.nspname, v.relname)
  END AS drop_sql,
  CASE WHEN p.oid IS NOT NULL THEN pg_get_functiondef(p.oid)
       WHEN t.oid IS NOT NULL
       THEN pg_get_triggerdef(t.oid) || COALESCE((
         SELECT string_agg(format('; ALTER TABLE ONLY %I.%I %s TRIGGER %I',
             sn.nspname, sc.relname,
             CASE s.tgenabled WHEN 'D' THEN 'DISABLE' WHEN 'R' THEN 'ENABLE REPLICA'
                              ELSE 'ENABLE ALWAYS' END,
             s.tgname), '' ORDER BY sc.relname)
         FROM pg_trigger s JOIN pg_class sc ON sc.oid = s.tgrelid
         JOIN pg_namespace sn ON sn.oid = sc.relnamespace
         WHERE s.tgenabled <> 'O' AND s.tgname = t.tgname AND (s.oid = t.oid
           OR s.tgrelid IN (SELECT relid FROM pg_partition_tree(t.tgrelid)))), '')
       WHEN v.oid IS NOT NULL
       THEN format('CREATE VIEW %I.%I%s AS %s', vn.nspname, v.relname,
                   ' WITH (' || array_to_string(v.reloptions, ', ') || ')',
                   rtrim(pg_get_viewdef(v.oid), '; '))
  END AS create_sql,
  v.reltype::text AS row_type, vt.typarray::text AS array_type
FROM pg_depend d
LEFT JOIN pg_proc p ON d.classid = 'pg_proc'::regclass AND p.oid = d.objid
  AND p.prokind <> 'a'
LEFT JOIN pg_namespace pn ON pn.oid = p.pronamespace
LEFT JOIN pg_trigger t ON d.classid = 'pg_trigger'::regclass AND t.oid = d.objid
LEFT JOIN pg_class tc ON tc.oid = t.tgrelid
LEFT JOIN pg_namespace tn ON tn.oid = tc.relnamespace
LEFT JOIN pg_rewrite r ON d.classid = 'pg_rewrite'::regclass AND r.oid = d.objid
LEFT JOIN pg_class v ON v.oid = r.ev_class AND v.relkind = 'v'
  AND r.rulename = '_RETURN' AND NOT EXISTS (SELECT 1 FROM pg_attribute g
    WHERE g.attrelid = v.oid AND g.attacl IS NOT NULL)
LEFT JOIN pg_namespace vn ON vn.oid = v.relnamespace
LEFT JOIN pg_type vt ON vt.oid = v.reltype
LEFT JOIN pg_constraint con ON d.classid = 'pg_constraint'::regclass
  AND con.oid = d.objid
LEFT JOIN pg_class cc ON cc.oid = con.conrelid
LEFT JOIN pg_index i ON d.classid = 'pg_class'::regclass AND i.indexrelid = d.objid
LEFT JOIN pg_class ic ON ic.oid = i.indexrelid
LEFT JOIN pg_class it ON it.oid = i.indrelid
LEFT JOIN pg_attrdef ad ON d.classid = 'pg_attrdef'::regclass AND ad.oid = d.objid
LEFT JOIN pg_class ac ON ac.oid = ad.adrelid
LEFT JOIN pg_attribute a ON a.attrelid = ad.adrelid AND a.attnum = ad.adnum
WHERE (d.refclassid, d.refobjid) IN ({refs}) AND d.deptype <> 'i'
  AND COALESCE(t.tgparentid, 0) = 0
"""


def read_dependants(
    run: Callable, functions: Iterable[int], respell_view: Callable[[str, str], str]
) -> dict[int, tuple[Dependant, ...]]:
    """Everything that hangs on each function, in the order it can be dropped.

    The order is by dependency and then by name, never by OID: a structure
    clone numbers its objects anew and must derive the same text.

    ``respell_view`` brings a view's text to the spelling the server gives it
    once it is parsed again (a cast moves inside ``ARRAY[...]``), which is
    what a clone or a view this step already made again reads back as.
    """
    children: dict[str, dict[str, Dependant]] = {}
    reads: dict[str, list[str]] = {}
    level = {f"pg_proc:{int(oid)}" for oid in functions}
    roots = sorted(level)
    asked: set[str] = set()
    while level:
        asked |= level
        refs = ", ".join(
            f"('{catalogue}'::regclass::oid, {oid}::oid)"
            for catalogue, oid in (used.split(":") for used in sorted(level))
        )
        level = set()
        for row in run(_DEPENDANTS_SQL.replace("{refs}", refs)) or []:
            node = row["node"]
            create_sql = row["create_sql"]
            if row["kind"] == "view":
                create_sql = respell_view(row["identity"], create_sql)
            children.setdefault(row["used"], {})[node] = Dependant(
                kind=row["kind"],
                name=row["name"] or "",
                table=row["table_name"],
                description=row["description"],
                drop_sql=row["drop_sql"],
                create_sql=create_sql,
                identity=row["identity"],
            )
            if row["kind"] == "view":
                oid = node.split(":")[1]
                reads[node] = [
                    f"pg_class:{oid}",
                    f"pg_type:{row['row_type']}",
                    f"pg_type:{row['array_type']}",
                ]
            else:
                reads[node] = [node] if row["kind"] == "function" else []
            level |= set(reads[node]) - asked

    def outermost_first(root: str) -> tuple[Dependant, ...]:
        found: list[Dependant] = []
        seen = {root}

        def visit(used: list[str]) -> None:
            below = {node: d for ref in used for node, d in children.get(ref, {}).items()}
            for node, dependant in sorted(
                below.items(), key=lambda item: (item[1].kind, item[1].description)
            ):
                if node in seen:
                    continue
                seen.add(node)
                visit(reads[node])
                found.append(dependant)

        visit([root])
        return tuple(found)

    return {int(root.split(":")[1]): outermost_first(root) for root in roots}


__all__ = ["Dependant", "read_dependants"]
