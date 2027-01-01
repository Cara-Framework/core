"""The raw-SQL guard exempts what the migration generator reads, and no more.

The guard had its own copy of the generator's constant lookup, and the two
disagreed: a view whose SQL was named by a constant passed the guard while the
generator dropped the view in silence, and an index named by a class constant
was generated while the guard called it a stray query. Every case here plays
one model through BOTH.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from cara.architecture.scanners.RawSqlHome import RawSqlHome
from cara.eloquent.migrations import ModelDeclarationRefused, ModelDiscoverer

from ._fixtures import make_manifest, write

INDEX = "CREATE INDEX widget_status ON widget (status)"
VIEW = "CREATE VIEW open_widget AS SELECT id FROM widget WHERE status = 'open'"
QUERY = "SELECT id FROM widget WHERE status = ?"


def _generated(root: Path, model: str) -> dict:
    path = write(root / "commons" / "models" / "Widget.py", model)
    return ModelDiscoverer()._parse_model_file(path)


def _flagged(root: Path) -> list[str]:
    return [str(finding) for finding in RawSqlHome.scan(make_manifest(root))]


def test_a_view_named_by_a_sibling_constant_is_generated_and_not_flagged(
    tmp_path: Path,
) -> None:
    write(
        tmp_path / "commons" / "models" / "WidgetViews.py",
        f'_OPEN = "{VIEW}"\n',
    )

    model = _generated(
        tmp_path,
        "from .WidgetViews import _OPEN as _OPEN_WIDGET\n\n\n"
        "class Widget(Model):\n"
        '    __views__ = [{"name": "open_widget", "sql": _OPEN_WIDGET}]\n',
    )

    assert model["views"] == [{"name": "open_widget", "sql": VIEW}]
    assert _flagged(tmp_path) == []


def test_an_index_named_by_a_class_constant_is_generated_and_not_flagged(
    tmp_path: Path,
) -> None:
    model = _generated(
        tmp_path,
        "class Widget(Model):\n"
        f'    STATUS_INDEX = "{INDEX}"\n'
        '    __indexes__ = [{"name": "widget_status", "up": STATUS_INDEX}]\n',
    )

    assert model["indexes"] == [
        {
            "name": "widget_status",
            "up": INDEX,
            "down": "DROP INDEX IF EXISTS widget_status",
        }
    ]
    assert _flagged(tmp_path) == []


def test_a_class_constant_wins_over_a_module_one_of_the_same_name(
    tmp_path: Path,
) -> None:
    model = _generated(
        tmp_path,
        f'_DDL = "{QUERY}"\n\n\n'
        "class Widget(Model):\n"
        f'    _DDL = "{INDEX}"\n'
        '    __indexes__ = [{"name": "widget_status", "up": _DDL}]\n',
    )

    assert model["indexes"][0]["up"] == INDEX
    # The module's own is named by nothing: a stray query.
    [finding] = _flagged(tmp_path)
    assert finding.startswith("commons/models/Widget.py:1:")


def test_an_annotated_declaration_is_generated_like_a_plain_one(tmp_path: Path) -> None:
    model = _generated(
        tmp_path,
        "class Widget(Model):\n"
        "    __views__: ClassVar[list[dict]] = [\n"
        f'        {{"name": "open_widget", "sql": "{VIEW}"}}\n'
        "    ]\n",
    )

    assert model["views"] == [{"name": "open_widget", "sql": VIEW}]
    assert _flagged(tmp_path) == []


@pytest.mark.parametrize(
    ("declaration", "problem"),
    [
        (
            '__views__ = [{"name": "open_widget", "sql": _MISSING}]',
            "'open_widget'.*'sql'",
        ),
        ('__views__ = [{"name": _MISSING, "sql": "CREATE VIEW x"}]', "'name'"),
        ('__views__ = [{"name": _MISSING, "sql": _MISSING}]', "'name'"),
        ('__views__ = [open_view("widget")]', "not a dict literal"),
        ("__views__ = VIEWS", "not a list literal"),
        ('__indexes__ = [{"name": _MISSING, "up": _MISSING}]', "'name'"),
        ('__indexes__ = [{"name": "i", "up": "x", "down": _MISSING}]', "'i'.*'down'"),
        ('__indexes__ = [{**BASE, "name": "i", "up": "x"}]', "not a dict literal"),
        ('__indexes__ = [{"name": "i", "up": Other.DDL}]', "'i'.*'up'"),
    ],
)
def test_a_declaration_the_generator_cannot_read_is_refused(
    tmp_path: Path, declaration: str, problem: str
) -> None:
    with pytest.raises(ModelDeclarationRefused, match=problem) as refused:
        _generated(tmp_path, f'class Widget(Model):\n    DDL = "x"\n    {declaration}\n')

    assert str(refused.value).startswith("Widget: ")


def test_a_sibling_that_does_not_parse_refuses_the_entry_and_not_the_scan(
    tmp_path: Path,
) -> None:
    write(tmp_path / "commons" / "models" / "WidgetIndexes.py", "_STATUS = (\n")

    with pytest.raises(ModelDeclarationRefused, match="'widget_status'"):
        _generated(
            tmp_path,
            "from .WidgetIndexes import _STATUS\n\n\n"
            "class Widget(Model):\n"
            '    __indexes__ = [{"name": "widget_status", "up": _STATUS}]\n',
        )
    assert _flagged(tmp_path) == []


def test_a_query_beside_the_ddl_stays_a_stray_query(tmp_path: Path) -> None:
    write(
        tmp_path / "commons" / "models" / "WidgetIndexes.py",
        f'_STATUS = "{INDEX}"\n_REPORT = "{QUERY}"\n',
    )

    model = _generated(
        tmp_path,
        "from .WidgetIndexes import _REPORT, _STATUS\n\n\n"
        "class Widget(Model):\n"
        '    __indexes__ = [{"name": "widget_status", "up": _STATUS, "note": _REPORT}]\n',
    )

    assert model["indexes"][0]["up"] == INDEX
    [finding] = _flagged(tmp_path)
    assert finding.startswith("commons/models/WidgetIndexes.py:2:")
