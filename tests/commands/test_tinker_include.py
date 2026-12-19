"""``tinker --include`` binds the module it names, in every mode.

Found 2026-12-19 (cold hunt, cara-schema-tooling-2-04): ``__import__("a.b")``
answers the top-level package ``a``, which was bound under the leaf name
``b`` — ``models.Product`` raised AttributeError. And ``--execute`` /
``--file`` never applied ``--include`` at all.
"""

from __future__ import annotations

from cara.commands.core.TinkerCommand import TinkerCommand
from tests.commands._fixtures import make_command


def _command() -> TinkerCommand:
    return make_command(
        TinkerCommand,
        options={"quiet": True, "verbose": False},
        _add_enhanced_features=lambda shell: None,
    )


def test_a_dotted_include_binds_the_leaf_module():
    from cara.tinker import Shell

    shell = Shell()
    _command()._include_modules(["os.path"], shell)

    import os.path

    assert shell.namespace["path"] is os.path


def test_execute_sees_an_included_module():
    assert (
        _command().handle(execute="assert path.join('a', 'b')", include="os.path") is None
    )


def test_file_sees_an_included_module(tmp_path):
    script = tmp_path / "script.py"
    script.write_text("assert path.join('a', 'b')\n", encoding="utf-8")

    assert _command().handle(file=str(script), include="os.path") is None
