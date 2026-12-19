"""A command module that cannot be imported fails the CLI loudly.

``CommandLoader.load`` used to wrap every import in ``suppress(ImportError)``:
a broken import inside a core command (a renamed symbol, a missing module)
made its ``@CommandRegistry`` decorator never run, so ``craft queue:work``
answered Typer's "No such command" with no traceback at all. Optional
dependency groups do not need that shelter: every core module imports with
``psycopg2``/``faker``/``pika``/``redis`` absent and defers them to call time
(``OptionalDependencyError``), so an ImportError at load is always a defect.
"""

from __future__ import annotations

import sys
import uuid

import pytest

from cara.commands.CommandLoader import CommandLoader
from cara.commands.CommandRegistry import CommandRegistry


def _package(tmp_path, monkeypatch, modules: dict[str, str]) -> str:
    name = f"cara_loader_probe_{uuid.uuid4().hex}"
    root = tmp_path / name
    root.mkdir()
    (root / "__init__.py").write_text("")
    for module, body in modules.items():
        (root / f"{module}.py").write_text(body)
    monkeypatch.syspath_prepend(str(tmp_path))
    return name


@pytest.fixture
def clean_modules():
    before = set(sys.modules)
    yield
    for name in set(sys.modules) - before:
        if name.startswith("cara_loader_probe_"):
            del sys.modules[name]


def test_a_command_module_with_a_broken_import_raises(
    tmp_path, monkeypatch, clean_modules
):
    package = _package(
        tmp_path,
        monkeypatch,
        {
            "healthy": "LOADED = True\n",
            "broken": "import cara_no_such_module_for_the_loader_probe\n",
        },
    )

    with pytest.raises(ModuleNotFoundError, match="cara_no_such_module"):
        CommandLoader(package).load()


def test_a_missing_command_package_raises(clean_modules):
    with pytest.raises(ModuleNotFoundError):
        CommandLoader(f"cara_loader_probe_{uuid.uuid4().hex}").load()


def test_the_core_package_loads_every_command():
    CommandLoader("cara.commands.core").load()

    names = {getattr(cls, "name", None) for cls in CommandRegistry.get()}
    assert {"queue:work", "migrate", "schedule:work"} <= names


def test_hot_reload_watches_the_loaded_command_package():
    """The watcher reads the package the loader imported; no second, silent
    import of ``cara.commands.core`` stands beside it."""
    import os

    import cara.commands.core as core
    from cara.commands.Command import Command

    command = Command.__new__(Command)
    command.loader = CommandLoader("cara.commands.core")

    path = command._get_core_commands_path()
    assert path == core.__path__[0]
    assert os.path.isdir(path)
