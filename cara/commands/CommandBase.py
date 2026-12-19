"""
Command Base Class for the Cara framework.

This module provides the base class for all CLI commands in the application.
"""

from __future__ import annotations

import re
from typing import Any

from rich.console import Console as RichConsole
from rich.progress import track
from rich.table import Table
from rich.text import Text

from cara.configuration import config, is_production_environment

#: The style of each named message tag (``<info>…</info>``).
_TAG_STYLES = {
    "info": "#30e047",
    "comment": "#e5c07b",
    "question": "#56b6c2",
    "error": "bold #e06c75",
}

#: Colours a ``<fg=…;bg=…>`` tag may name; Rich spells gray ``bright_black``.
_TAG_COLOURS = {
    "black": "black",
    "red": "red",
    "green": "green",
    "yellow": "yellow",
    "blue": "blue",
    "magenta": "magenta",
    "cyan": "cyan",
    "white": "white",
    "gray": "bright_black",
}

_COLOUR_NAMES = "|".join(_TAG_COLOURS)
_TAG = re.compile(
    r"<(?P<tag>info|comment|question|error)>(?P<body>.*?)</(?P=tag)>"
    rf"|<fg=(?P<fg>{_COLOUR_NAMES})(?:;bg=(?P<bg>{_COLOUR_NAMES}))?>"
    r"(?P<coloured>.*?)</fg=[^>]*>",
    re.DOTALL,
)


def _styled_text(message: Any, style: str = "") -> Text:
    """``message`` as Rich ``Text``: its characters are data, never markup.

    Command messages carry SQL, regexes and paths: printed as Rich markup, a
    CHECK ``key ~ '^[a-z][a-z0-9_]*$'`` lost its ``[a-z]`` classes (the DDL a
    reviewer approves differed from the plan) and a ``[/api/v1]`` raised
    ``MarkupError``. The one styling language a message may carry is the
    command tag vocabulary (``<info>…</info>``, ``<fg=yellow>…</fg=yellow>``),
    which is interpreted here; any other text, tag-like or not, prints as is.
    """
    message = str(message)
    text = Text(style=style)
    position = 0
    for match in _TAG.finditer(message):
        text.append(message[position : match.start()])
        if match.group("tag"):
            text.append(match.group("body"), style=_TAG_STYLES[match.group("tag")])
        else:
            colour = _TAG_COLOURS[match.group("fg")]
            if match.group("bg"):
                colour = f"{colour} on {_TAG_COLOURS[match.group('bg')]}"
            text.append(match.group("coloured"), style=colour)
        position = match.end()
    text.append(message[position:])
    return text


class CommandBase:
    """
    Base for all commands: provides self.console and helpers like info, error, table, etc.
    Also stores parsed CLI options so self.option(name) works.
    """

    def __init__(self, application: Any = None):
        self.console = RichConsole()
        self.application = application
        # container for parsed options from Typer
        self._parsed_options: dict[str, Any] = {}
        super().__init__()

    def set_parsed_options(self, opts: dict[str, Any]):
        """
        Called by CommandRunner to pass CLI flags into this instance.
        """
        self._parsed_options = opts

    def option(self, name: str, default=None):
        """
        Return the parsed CLI option value by name, or default if not provided.
        """
        return self._parsed_options.get(name, default)

    def info(self, message: str):
        self.console.print(_styled_text(message, "#fff"))

    def error(self, message: str, **kwargs):
        """
        Display an error message.
        Accepts **kwargs to be compatible with other loggers.
        """
        self.console.print(_styled_text(message, _TAG_STYLES["error"]))

    def warning(self, message: str):
        self.console.print(_styled_text(message, "#e5c07b"))

    def success(self, message: str):
        self.console.print(_styled_text(f"✓ {message}", "bold #30e047"))

    def debug(self, message: str):
        self.console.print(_styled_text(message, "dim"))

    def line(self, message: str = ""):
        """Print a line; only the command tag vocabulary styles it."""
        self.console.print(_styled_text(message))

    def table(self, headers, rows):
        table = Table(show_header=True, header_style="bold #e5c07b")
        for h in headers:
            table.add_column(_styled_text(h))
        for row in rows:
            table.add_row(*[_styled_text(cell) for cell in row])
        self.console.print(table)

    def progress(self, items, description="Processing"):
        return track(items, description=description)

    def _is_production(self) -> bool:
        """Check if running in production environment."""
        return is_production_environment(config("app.env", ""))

    def confirm(
        self, prompt: str = "Are you sure you want to continue?", default: bool = False
    ) -> bool:
        """Prompt the user for yes/no confirmation. Returns True for yes."""
        _ = default  # reserved for future default-on-enter behaviour
        return self._confirm_yes_no(prompt)

    def _confirm_yes_no(self, prompt: str = "Are you sure you want to continue?") -> bool:
        """Prompt the user for yes/no confirmation. Returns True for yes."""
        while True:
            answer = input(f"\n{prompt} (yes/no): ").strip().lower()
            if answer in ("yes", "y"):
                return True
            if answer in ("no", "n"):
                return False
            self.warning("Please answer 'yes' or 'no'")
