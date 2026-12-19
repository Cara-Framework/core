"""Command output prints message text as data, not as Rich markup.

Found 2026-12-19 (cold hunt, cara-schema-tooling-1-01). ``CommandBase``
handed every message to ``console.print`` as markup: ``schema:plan --sql``,
``migrate --show`` and ``migrate:rollback --show`` print DDL through it, and a
CHECK ``key ~ '^[a-z][a-z0-9_]*$'`` came out as ``'^*$'`` (the SQL a reviewer
approved was not the SQL in the plan); a message holding ``[/api/v1]`` raised
``MarkupError`` and the command exited 1; ``error()`` printed a literal
``<error>…</error>``. The command tag vocabulary (``<info>``, ``<fg=…>``) is
interpreted by ``CommandBase``; everything else is text.
"""

from __future__ import annotations

from rich.console import Console

from cara.commands.CommandBase import CommandBase

_CHECK = "ALTER TABLE t ADD CONSTRAINT k CHECK (key ~ '^[a-z][a-z0-9_]*$')"


def _command() -> tuple[CommandBase, Console]:
    command = CommandBase()
    console = Console(record=True, width=200, color_system=None)
    command.console = console
    return command, console


def test_sql_character_classes_survive_every_helper() -> None:
    command, console = _command()

    command.info(f"      → {_CHECK}")
    command.line(f"{_CHECK};")
    command.warning(_CHECK)
    command.error(_CHECK)
    command.success(_CHECK)
    command.debug(_CHECK)

    output = console.export_text()
    assert output.count("'^[a-z][a-z0-9_]*$'") == 6
    assert "'^*$'" not in output


def test_a_closing_bracket_tag_in_text_is_printed_not_parsed() -> None:
    command, console = _command()

    command.line("see [/api/v1] route")
    command.info("[bold]not a style[/bold]")

    output = console.export_text()
    assert "see [/api/v1] route" in output
    assert "[bold]not a style[/bold]" in output


def test_the_command_tag_vocabulary_styles_and_disappears() -> None:
    command, console = _command()

    command.error("x")
    command.line("<info>done</info> <comment>note</comment> <fg=gray>(daily)</fg=gray>")
    command.line("<fg=white;bg=gray>Queue: q</fg=white;bg=gray> <unknown>kept</unknown>")

    lines = console.export_text().splitlines()
    assert lines == ["x", "done note (daily)", "Queue: q <unknown>kept</unknown>"]


def test_table_cells_are_text() -> None:
    command, console = _command()

    command.table(["pattern"], [["^[a-z]+$"], ["[/x]"]])

    output = console.export_text()
    assert "^[a-z]+$" in output
    assert "[/x]" in output
