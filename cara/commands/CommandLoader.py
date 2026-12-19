"""
Command Loader for the Cara framework.

This module provides utilities for dynamically loading CLI command classes from the application.
"""

from __future__ import annotations

import importlib
import pkgutil


class CommandLoader:
    """Loads command modules from a given package and allows manual registration of custom
    commands."""

    def __init__(self, package: str):
        self.package = package
        self.custom_commands = []

    def add_command(self, cmd_cls):
        """Register a custom command class manually."""
        self.custom_commands.append(cmd_cls)

    def get_custom_commands(self):
        return self.custom_commands

    def load(self):
        """Import the package and every module in it, so each command's
        ``@CommandRegistry`` decorator runs.

        An ImportError propagates. Optional dependency groups never raise
        here: every core module imports with ``psycopg2``/``faker``/``pika``/
        ``redis`` absent and defers them to call time
        (``OptionalDependencyError``). An ImportError at load is therefore a
        defect, and swallowing it (as this loop once did) made the broken
        command vanish behind Typer's "No such command" with no traceback.
        """
        module = importlib.import_module(self.package)
        if not hasattr(module, "__path__"):
            return
        for _, name, _ in pkgutil.iter_modules(module.__path__):
            importlib.import_module(f"{self.package}.{name}")
