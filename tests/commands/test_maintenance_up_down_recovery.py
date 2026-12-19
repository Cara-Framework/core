"""``craft up`` must always be able to end maintenance mode, and say when it could not.

``CheckMaintenanceMode`` answers 503 on the MAINTENANCE file's existence alone.
``craft up`` used to parse the file before removing it, so an empty or
truncated file (``touch MAINTENANCE``, or ``craft down`` interrupted mid-write)
raised and kept the API down until someone deleted the file by hand. And when
the removal itself failed, ``up`` printed the error and exited 0.

The commands run through ``CommandRunner``'s real callback, so the exit code is
the one an operator or a script sees.
"""

from __future__ import annotations

import importlib
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest
import typer

from cara.commands.CommandRunner import CommandRunner
from cara.exceptions import StorageException

# The package re-exports each command class under its module's name, so the
# modules (whose ``paths`` the fixture redirects) are imported by path.
up_module = importlib.import_module("cara.commands.core.UpCommand")
down_module = importlib.import_module("cara.commands.core.DownCommand")


@pytest.fixture
def base(tmp_path, monkeypatch):
    monkeypatch.setattr(up_module, "paths", lambda *_a: str(tmp_path))
    monkeypatch.setattr(down_module, "paths", lambda *_a: str(tmp_path))
    monkeypatch.setattr(up_module.UpCommand, "_is_production", lambda _self: False)
    return tmp_path


def _run(command_class, name, **options):
    application = SimpleNamespace(call=lambda fn, *args, **kw: fn(*args, **kw))
    runner = CommandRunner(application, instrument_commands=False)
    runner._make_callback(command_class, name, [])(**options)


def test_up_removes_an_empty_maintenance_file(base):
    (base / "MAINTENANCE").write_text("")

    _run(up_module.UpCommand, "up", dry=False, force=False)

    assert not (base / "MAINTENANCE").exists()


def test_up_removes_a_maintenance_file_that_is_not_an_object(base):
    (base / "MAINTENANCE").write_text("[]")

    _run(up_module.UpCommand, "up", dry=False, force=False)

    assert not (base / "MAINTENANCE").exists()


def test_up_exits_non_zero_when_the_file_cannot_be_removed(base):
    (base / "MAINTENANCE").write_text(json.dumps({"message": "m"}))
    os.chmod(base, 0o555)
    try:
        with pytest.raises(typer.Exit) as exit_info:
            _run(up_module.UpCommand, "up", dry=False, force=False)
    finally:
        os.chmod(base, 0o755)

    assert exit_info.value.exit_code == 1
    assert (base / "MAINTENANCE").exists()


def test_dry_run_shows_a_readable_empty_object_as_readable(base, capsys):
    """``{}`` parsed fine: it is an ACTIVE state with no details, not an
    unreadable one."""
    (base / "MAINTENANCE").write_text("{}")

    _run(up_module.UpCommand, "up", dry=True, force=False)

    out = capsys.readouterr().out
    assert "Status: ACTIVE\n" in out
    assert "unreadable" not in out
    assert (base / "MAINTENANCE").exists()


def test_dry_run_shows_an_empty_file_as_unreadable(base, capsys):
    (base / "MAINTENANCE").write_text("")

    _run(up_module.UpCommand, "up", dry=True, force=False)

    assert "Status: ACTIVE (contents unreadable)" in capsys.readouterr().out


def test_an_interrupted_down_leaves_the_previous_state_whole(base, monkeypatch):
    """The write is cut AFTER the new document went to disk and before it
    was published: the name still holds the previous state, whole. A writer
    that opened MAINTENANCE itself with ``"w"`` would have truncated it by
    then."""
    previous = {"enabled": True, "message": "before"}
    (base / "MAINTENANCE").write_text(json.dumps(previous))
    seen_at_cut: list[object] = []

    def cut(_fd):
        seen_at_cut.append(json.loads((base / "MAINTENANCE").read_text()))
        raise OSError("interrupted mid-write")

    monkeypatch.setattr(os, "fsync", cut)
    command = down_module.DownCommand(None)

    with pytest.raises(StorageException):
        command._create_file({"enabled": True, "message": "after"})

    assert seen_at_cut == [previous]
    assert json.loads((base / "MAINTENANCE").read_text()) == previous
    assert sorted(p.name for p in base.iterdir()) == ["MAINTENANCE"]


def test_down_publishes_the_whole_document_in_one_rename(base, monkeypatch):
    """Until the rename the name holds the previous state; the rename swaps
    in a sibling (same directory, so same filesystem) that already holds the
    whole new document."""
    previous = {"enabled": True, "message": "before"}
    (base / "MAINTENANCE").write_text(json.dumps(previous))
    renames: list[tuple[object, object, object]] = []
    real_replace = os.replace

    def watched(source, target):
        renames.append(
            (
                os.path.dirname(os.fspath(source)) == str(base),
                json.loads(Path(source).read_text(encoding="utf-8")),
                json.loads((base / "MAINTENANCE").read_text()),
            )
        )
        real_replace(source, target)

    monkeypatch.setattr(os, "replace", watched)

    down_module.DownCommand(None)._create_file({"enabled": True, "message": "after"})

    assert renames == [(True, {"enabled": True, "message": "after"}, previous)]
    assert json.loads((base / "MAINTENANCE").read_text())["message"] == "after"
    assert sorted(p.name for p in base.iterdir()) == ["MAINTENANCE"]


def test_down_then_up_round_trips(base):
    _run(
        down_module.DownCommand,
        "down",
        dry=False,
        force=False,
        message="Back soon",
    )
    assert json.loads((base / "MAINTENANCE").read_text())["message"] == "Back soon"
    assert sorted(p.name for p in base.iterdir()) == ["MAINTENANCE"]

    _run(up_module.UpCommand, "up", dry=False, force=False)

    assert not (base / "MAINTENANCE").exists()


def test_down_promises_nothing_the_middleware_does_not_do(base, capsys):
    """``CheckMaintenanceMode`` answers the same 503 to every request while the
    file exists. ``down`` used to take ``--secret``, ``--allow`` and
    ``--retry``, store them, and print "Use ?secret=<your-secret> to bypass" —
    an operator who trusted that was locked out with the secret, from the
    allowed IP, and no Retry-After was ever sent. The command offers only what
    holds: the operator's note, shown by ``up`` and ``down``."""
    offered = {
        flag.lstrip("-")
        for option in down_module.DownCommand._cli_options
        for flag in option["name"].split("|")
    }
    assert offered == {"dry", "message", "f", "force"}

    _run(down_module.DownCommand, "down", dry=False, force=False, message="Deploy")

    state = json.loads((base / "MAINTENANCE").read_text())
    assert set(state) == {"enabled", "created_at", "message"}
    shown = capsys.readouterr().out
    for promise in ("secret", "Secret", "Allowed IPs", "Retry After"):
        assert promise not in shown
