"""EnvReadDiscipline and HttpInBusinessLogic see ``cara.helpers``.

``cara.helpers`` re-exports ``env`` from ``cara.environment`` and defines
``abort`` / ``abort_if`` / ``abort_unless``. Both laws keyed on one spelling
only (the ``cara.environment`` module, a bare ``abort`` name), so the
convenience module was a door past each of them.
"""

from __future__ import annotations

from pathlib import Path

from cara.architecture.scanners.EnvReadDiscipline import EnvReadDiscipline
from cara.architecture.scanners.HttpInBusinessLogic import HttpInBusinessLogic

from ._fixtures import make_manifest, write


def _messages(scanner, root: Path) -> list[str]:
    return [str(finding) for finding in scanner.scan(make_manifest(root))]


def _service(root: Path, source: str) -> None:
    write(root / "app" / "services" / "Report.py", source)


def test_env_imported_from_cara_helpers_is_an_environment_read(tmp_path: Path) -> None:
    _service(tmp_path, "from cara.helpers import env\n\nSECRET = env('SECRET')\n")

    messages = _messages(EnvReadDiscipline, tmp_path)

    assert len(messages) == 2
    assert any("imports env from cara.helpers" in m for m in messages)
    assert any("reads the environment via `env`" in m for m in messages)


def test_env_read_off_the_helpers_module_is_an_environment_read(tmp_path: Path) -> None:
    _service(
        tmp_path,
        "from cara import helpers\nimport cara.helpers as h\n\n"
        "A = helpers.env('A')\nB = h.env('B')\n",
    )

    messages = _messages(EnvReadDiscipline, tmp_path)

    assert len(messages) == 2
    assert any("`helpers.env`" in m for m in messages)
    assert any("`h.env`" in m for m in messages)


def test_other_helpers_names_are_not_environment_reads(tmp_path: Path) -> None:
    _service(tmp_path, "from cara.helpers import config\n\nX = config('app.name')\n")

    assert _messages(EnvReadDiscipline, tmp_path) == []


def test_abort_if_and_abort_unless_are_aborts(tmp_path: Path) -> None:
    _service(
        tmp_path,
        "from cara.helpers import abort_if, abort_unless\n\n\n"
        "def run(ok):\n    abort_if(not ok, 404)\n    abort_unless(ok, 403)\n",
    )

    messages = _messages(HttpInBusinessLogic, tmp_path)

    assert any("calls abort_if()" in m for m in messages)
    assert any("calls abort_unless()" in m for m in messages)


def test_abort_read_off_the_helpers_module_is_an_abort(tmp_path: Path) -> None:
    _service(
        tmp_path,
        "from cara import helpers\n\n\n"
        "def run(ok):\n    helpers.abort(404)\n    helpers.abort_unless(ok, 403)\n",
    )

    messages = _messages(HttpInBusinessLogic, tmp_path)

    assert len(messages) == 2
    assert any("calls abort()" in m for m in messages)
    assert any("calls abort_unless()" in m for m in messages)


def test_an_abort_method_of_another_object_is_not_the_http_helper(
    tmp_path: Path,
) -> None:
    _service(tmp_path, "def run(transaction):\n    transaction.abort()\n")

    assert _messages(HttpInBusinessLogic, tmp_path) == []
