"""``model:prune``, ``storage:link`` and ``routes:list`` must exit non-zero when they fail.

Found 2026-12-19 (cold hunt, cara-schema-tooling-2-05). ``CommandRunner``
turns only an int return into an exit code, and the three returned None after
a failure: a model whose prune raised (an ``ERROR`` row), an unknown
``--model``, a link that was not created, a route table that could not be
read. A scheduler or a script chained on ``&&`` read each as success.
"""

from __future__ import annotations

from cara.commands.core.ModelPruneCommand import ModelPruneCommand
from cara.commands.core.RouteListCommand import RouteListCommand
from cara.commands.core.StorageLinkCommand import StorageLinkCommand
from cara.eloquent.concerns import MakesPrunable

from ._fixtures import make_command


class _Prunable(MakesPrunable):
    def prunable(self):
        return None

    def prune(self, batch_size: int = 1000, **_kw):
        return 3


class _Broken(MakesPrunable):
    def prunable(self):
        return None

    def prune(self, batch_size: int = 1000, **_kw):
        raise RuntimeError("kaboom")


def _prune(options=None, models=()):
    cmd = make_command(ModelPruneCommand, options, _MakesPrunable=MakesPrunable)
    cmd._load_models = lambda: list(models)
    return cmd


def test_model_prune_exits_non_zero_when_a_model_fails():
    assert _prune(models=[_Prunable, _Broken]).handle() == 1


def test_model_prune_exits_non_zero_for_an_unknown_model():
    assert _prune(options={"model": "Ghost"}, models=[_Prunable]).handle() == 1


def test_model_prune_still_exits_zero_when_everything_pruned():
    assert _prune(models=[_Prunable]).handle() is None


def test_storage_link_exits_non_zero_when_a_link_was_not_created(tmp_path):
    occupied = tmp_path / "public" / "storage"
    occupied.parent.mkdir()
    occupied.write_text("not a link")
    cmd = make_command(StorageLinkCommand, {"force": False, "relative": False})
    cmd._get_storage_links = lambda: {str(occupied): str(tmp_path / "app" / "public")}

    assert cmd.handle() == 1


def test_storage_link_exits_zero_when_the_link_was_created(tmp_path):
    link = tmp_path / "public" / "storage"
    cmd = make_command(StorageLinkCommand, {"force": False, "relative": False})
    cmd._get_storage_links = lambda: {str(link): str(tmp_path / "app" / "public")}

    assert cmd.handle() is None
    assert link.is_symlink()


def test_routes_list_exits_non_zero_when_routes_cannot_be_read():
    cmd = make_command(RouteListCommand)

    def unreadable():
        raise RuntimeError("router not bound")

    cmd._get_routes = unreadable

    assert cmd.handle() == 1
