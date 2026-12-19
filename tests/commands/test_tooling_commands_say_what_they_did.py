"""Operator commands do what they say, exit non-zero when they did not, and keep secrets.

Found 2026-12-19 (cold hunt, cara-schema-tooling-1-02/07/08/09/10/11):

* ``cache:clear --tags`` looked for a ``flush_tags`` the cache manager never
  had and flushed the WHOLE cache (locks, claims, rate-limit buckets).
* ``key:generate`` printed the first 20 characters of the current and the new
  APP_KEY without ``--show``, and accepted ``--length 16``, whose 29-byte
  ``base64:`` key every consumer (``SignedToken``, ``Cursor``, production boot)
  refuses.
* ``down``, ``key:generate`` and every ``make:*`` printed an error and exited
  0; a declined ``migrate`` / ``cache:clear`` exited 0 too.
* ``commands:list`` listed only ``@command`` classes (no application command)
  and read an ``options`` attribute nothing sets.
* ``make:model`` imported the non-existent ``cara.orm``; the job stub named
  queue ``"default"`` (not canonical) and priority ``"normal"`` (not a level).

The exit codes are read through ``CommandRunner``'s real callback.
"""

from __future__ import annotations

import importlib
import json
import os
import pathlib
from types import SimpleNamespace

import pytest
import typer
from rich.console import Console

import cara
from cara.cache import Cache
from cara.cache.drivers import FileCacheDriver
from cara.commands.CommandBase import CommandBase
from cara.commands.CommandRunner import CommandRunner
from cara.queues import AMQP_PRIORITY_LEVELS

from ._fixtures import make_command

cache_clear = importlib.import_module("cara.commands.core.CacheClearCommand")
generate_key = importlib.import_module("cara.commands.core.GenerateKeyCommand")
down = importlib.import_module("cara.commands.core.DownCommand")
make_event = importlib.import_module("cara.commands.core.MakeEventCommand")
make_model = importlib.import_module("cara.commands.core.MakeModelCommand")
list_commands = importlib.import_module("cara.commands.core.ListCommandsCommand")
migrate = importlib.import_module("cara.commands.core.MigrateCommand")

_OLD_KEY = "base64:OLDSECRETabcdefghijklmnopqrstuvwxyz0123456789"


def _application(bindings=None):
    bindings = bindings or {}
    return SimpleNamespace(
        call=lambda fn, *args, **kw: fn(*args, **kw),
        make=lambda key: bindings[key],
    )


def _exit_code(command_class, name, application=None, /, **options) -> int:
    runner = CommandRunner(application or _application(), instrument_commands=False)
    try:
        runner._make_callback(command_class, name, [])(**options)
    except typer.Exit as exit_info:
        return exit_info.exit_code
    return 0


def _recorded(command: CommandBase) -> Console:
    console = Console(record=True, width=300, color_system=None)
    command.console = console
    return console


# ── cache:clear --tags ───────────────────────────────────────────────────


def test_cache_clear_tags_flushes_only_the_tagged_entries(tmp_path, monkeypatch):
    cache = Cache(application=None, default_driver="file")
    cache.add_driver(
        "file",
        FileCacheDriver(
            str(tmp_path),
            default_ttl=60,
            signing_key=b"cache-clear-tags-test-key-32-bytes",
        ),
    )
    cache.put("account-lock:7", "held", 60)
    cache.tags("catalog").put("page", "cached", 60)
    monkeypatch.setattr(cache_clear.CacheClearCommand, "_is_production", lambda _s: False)
    command = make_command(
        cache_clear.CacheClearCommand,
        {"force": True, "dry": False},
        application=_application({Cache: cache}),
    )

    command.handle(tags="catalog")

    assert cache.tags("catalog").get("page") is None
    assert cache.get("account-lock:7") == "held"


def test_a_declined_cache_clear_exits_non_zero(monkeypatch):
    monkeypatch.setattr(cache_clear.CacheClearCommand, "_is_production", lambda _s: True)
    monkeypatch.setattr(
        cache_clear.CacheClearCommand, "_confirm_production", lambda _s: False
    )
    cache = SimpleNamespace(flush=pytest.fail)
    code = _exit_code(
        cache_clear.CacheClearCommand,
        "cache:clear",
        _application({Cache: cache}),
        dry=False,
        force=False,
        tags=None,
    )
    assert code == 1


def test_a_declined_migrate_exits_non_zero(monkeypatch):
    monkeypatch.setattr(migrate.MigrateCommand, "_is_production", lambda _s: True)
    monkeypatch.setattr(migrate.MigrateCommand, "_confirm_production", lambda _s: False)
    command = make_command(migrate.MigrateCommand, {"force": False})
    assert command.handle() == 1


# ── key:generate ─────────────────────────────────────────────────────────


@pytest.fixture
def env_file(tmp_path, monkeypatch):
    monkeypatch.setattr(generate_key, "paths", lambda *_a: str(tmp_path))
    path = tmp_path / ".env"
    path.write_text(f"APP_NAME=x\nAPP_KEY={_OLD_KEY}\n")
    return path


def _key_command(options, production=False):
    command = make_command(generate_key.GenerateKeyCommand, options)
    command._is_production = lambda: production
    command._confirm_production = lambda: False
    return command, _recorded(command)


def _written_key(env_file) -> str:
    for line in env_file.read_text().splitlines():
        if line.startswith("APP_KEY="):
            return line.split("=", 1)[1]
    raise AssertionError("no APP_KEY")


def test_key_generate_never_echoes_key_material(env_file):
    command, console = _key_command({"force": True})

    assert command.handle() is None

    new_key = _written_key(env_file)
    output = console.export_text()
    for secret in (_OLD_KEY, new_key):
        body = secret.removeprefix("base64:")
        assert body[:8] not in output
    assert "Current key: present" in output


def test_key_generate_dry_run_and_production_prompt_echo_nothing(env_file):
    command, console = _key_command({"dry": True})
    command.handle()
    declined, declined_console = _key_command({}, production=True)

    assert declined.handle() == 1

    for output in (console.export_text(), declined_console.export_text()):
        assert _OLD_KEY.removeprefix("base64:")[:8] not in output
    assert _written_key(env_file) == _OLD_KEY


def test_show_prints_the_new_key_and_only_the_new_key(env_file):
    command, console = _key_command({"force": True, "show": True})
    command.handle()

    output = console.export_text()
    assert _written_key(env_file) in output
    assert _OLD_KEY.removeprefix("base64:")[:8] not in output


@pytest.mark.parametrize(
    ("length", "encoding"), [("16", None), ("18", "base64"), ("16", "raw")]
)
def test_a_key_under_the_consumers_floor_is_refused(env_file, length, encoding):
    command, console = _key_command({"force": True})

    assert command.handle(length=length, encoding=encoding) == 1

    assert _written_key(env_file) == _OLD_KEY
    assert "32 bytes" in console.export_text()


@pytest.mark.parametrize("encoding", ["hex", "base64", "raw"])
def test_fewer_than_16_random_bytes_is_refused_whatever_the_encoding(env_file, encoding):
    # ``--length 14 --encoding hex`` writes a 32-byte string (``hex:`` + 28
    # chars) that passes the consumers' written-string floor, yet carries
    # only 112 random bits. The entropy floor is on the random bytes.
    command, console = _key_command({"force": True})

    assert command.handle(length="14", encoding=encoding) == 1

    assert _written_key(env_file) == _OLD_KEY
    assert "at least 16 random bytes" in console.export_text()


def test_every_written_key_passes_the_floor_its_consumers_apply(env_file):
    for length, encoding in (
        ("19", "base64"),
        ("16", "hex"),
        ("24", "raw"),
        (None, None),
    ):
        command, _console = _key_command({"force": True})
        assert command.handle(length=length, encoding=encoding) is None
        assert len(_written_key(env_file).encode("utf-8")) >= 32


def test_key_generate_exits_non_zero_without_an_env_file(tmp_path, monkeypatch):
    monkeypatch.setattr(generate_key, "paths", lambda *_a: str(tmp_path))
    code = _exit_code(
        generate_key.GenerateKeyCommand,
        "key:generate",
        dry=False,
        length=None,
        encoding=None,
        force=True,
        show=False,
    )
    assert code == 1


# ── down / make:* exit codes ─────────────────────────────────────────────


def test_down_exits_non_zero_when_the_site_stays_live(tmp_path, monkeypatch):
    monkeypatch.setattr(down, "paths", lambda *_a: str(tmp_path))
    os.chmod(tmp_path, 0o555)
    try:
        code = _exit_code(
            down.DownCommand,
            "down",
            dry=False,
            force=False,
            message=None,
        )
    finally:
        os.chmod(tmp_path, 0o755)

    assert code == 1
    assert not (tmp_path / "MAINTENANCE").exists()


def test_make_refusing_to_overwrite_exits_non_zero(tmp_path, monkeypatch):
    monkeypatch.setattr(make_event, "paths", lambda *_a: str(tmp_path))
    (tmp_path / "OrderShipped.py").write_text("# mine\n")

    code = _exit_code(
        make_event.MakeEventCommand,
        "make:event",
        name="OrderShipped",
        dry=False,
        force=False,
    )

    assert code == 1
    assert (tmp_path / "OrderShipped.py").read_text() == "# mine\n"


def test_make_with_an_invalid_name_exits_non_zero(tmp_path, monkeypatch):
    monkeypatch.setattr(make_model, "paths", lambda *_a: str(tmp_path))
    code = _exit_code(
        make_model.MakeModelCommand,
        "make:model",
        name="9lives",
        table=None,
        fillable=None,
        dry=False,
        force=False,
    )
    assert code == 1


# ── commands:list ────────────────────────────────────────────────────────


class _AppCommand(CommandBase):
    """An application command registered the way providers do it."""

    name = "dev:widget"
    help = "An application command"
    _cli_options = [{"name": "--yes", "help": "skip", "is_flag": True}]

    def handle(self, yes: bool = False) -> int:
        return 0


def test_commands_list_shows_application_commands_and_their_options():
    holder = SimpleNamespace()
    application = _application({"commands": holder})
    runner = CommandRunner(application, instrument_commands=False)
    holder.runner = runner
    runner.register(list_commands.ListCommandsCommand)
    runner.register(_AppCommand)
    command = make_command(list_commands.ListCommandsCommand, {"json": True}, application)
    console = _recorded(command)

    command.handle()

    output = console.export_text()
    listed = {entry["name"]: entry for entry in json.loads(output[output.index("\n[") :])}
    assert listed["dev:widget"]["options"] == ["--yes"]
    assert "--json" in listed["commands:list"]["options"]


# ── scaffolds ────────────────────────────────────────────────────────────


def test_make_model_writes_a_model_that_imports():
    command = object.__new__(make_model.MakeModelCommand)
    code = command._generate_model_code(
        {"class_name": "Widget", "table_name": "widget", "fillable": ["name"]}
    )

    namespace: dict = {}
    exec(compile(code, "<generated Widget>", "exec"), namespace)

    from cara.eloquent.models import Model

    assert issubclass(namespace["Widget"], Model)


def test_the_job_stub_declares_a_real_priority_and_no_made_up_queue():
    stub = (
        pathlib.Path(cara.__file__).parent / "commands" / "stubs" / "Job.stub"
    ).read_text()
    code = stub.replace("{{ class_name }}", "Widget").replace("{{ docstring }}", "Widget")

    namespace: dict = {}
    exec(compile(code, "<generated Widget>", "exec"), namespace)
    job = namespace["Widget"]()

    assert job.priority in AMQP_PRIORITY_LEVELS
    # No invented queue: dispatch refuses a job without a canonical one.
    assert job.queue is None
