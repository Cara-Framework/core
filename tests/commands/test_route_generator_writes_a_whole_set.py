"""``routes:generate`` writes the whole route set or none of it.

Found 2026-12-19 (cold hunt, cara-schema-tooling-2-02). Each artifact was
compiled and written in turn, shards before their aggregator: a shard that
failed to compile returned 1 after the shards before it were already
replaced, beside the old aggregator and the old later shards. And the
``--backup`` path lived on the instance, so a later file with no backup of
its own was "rolled back" with the previous file's contents.
"""

from __future__ import annotations

import importlib

import pytest

from cara.commands.core.RouteGeneratorCommand import RouteGeneratorCommand
from cara.exceptions import StorageException

from ._fixtures import make_command

_MODULE = importlib.import_module("cara.commands.core.RouteGeneratorCommand")
_RENDERING = importlib.import_module("cara.commands.core._RouteRendering")


def _command(monkeypatch, tmp_path, options, artifacts):
    monkeypatch.setattr(_MODULE, "paths", lambda _name: str(tmp_path))
    monkeypatch.setattr(_RENDERING, "paths", lambda _name: str(tmp_path))
    cmd = make_command(RouteGeneratorCommand, options)
    cmd._find_controllers = lambda: ["Controller.py"]
    cmd._parse_controllers_enhanced = lambda controllers: [{"routes": True}]
    cmd._filter_routes_by_type = lambda data, route_type: data
    cmd._generate_route_artifacts = lambda data, route_type: dict(artifacts)
    cmd._show_usage_tips = lambda: None
    return cmd


def _seed(tmp_path, files):
    for path, content in files.items():
        target = tmp_path / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)


def test_a_shard_that_does_not_compile_leaves_every_file_as_it_was(monkeypatch, tmp_path):
    old = {
        "routes/generated/api/group_000.py": "OLD_0 = 0\n",
        "routes/generated/api/group_001.py": "OLD_1 = 1\n",
        "routes/api.py": "OLD_AGGREGATOR = 1\n",
    }
    _seed(tmp_path, old)
    new = {
        "routes/generated/api/group_000.py": "NEW_0 = 0\n",
        "routes/generated/api/group_001.py": "def broken(:\n",
        "routes/api.py": "NEW_AGGREGATOR = 1\n",
    }
    cmd = _command(monkeypatch, tmp_path, {"overwrite": True, "type": "api"}, new)

    assert cmd.handle(type="api") == 1
    for path, content in old.items():
        assert (tmp_path / path).read_text() == content, f"{path} was overwritten"


def test_a_failed_write_never_restores_another_files_backup(monkeypatch, tmp_path):
    _seed(tmp_path, {"routes/api.py": "API = 1\n"})
    cmd = _command(monkeypatch, tmp_path, {"overwrite": True, "backup": True}, {})
    assert cmd._write_routes_file_safe("routes/api.py", "API = 2\n")

    cmd._test_generated_file = lambda path: False
    with pytest.raises(StorageException):
        cmd._write_routes_file_safe("routes/web.py", "WEB = 1\n")

    web = tmp_path / "routes" / "web.py"
    assert not web.exists() or web.read_text() != "API = 1\n", (
        "routes/web.py was 'rolled back' to the backup of routes/api.py"
    )
