"""
Maintenance Mode Command for the Cara framework.

This module provides a CLI command to enable maintenance mode with enhanced UX.
"""

from __future__ import annotations

import contextlib
import json
import os
import tempfile
from pathlib import Path
from typing import Any

import pendulum

from cara.commands.CommandBase import CommandBase
from cara.decorators import command
from cara.exceptions import CaraException, StorageException
from cara.support import paths


@command(
    name="down",
    help="Put the application into maintenance mode with advanced options.",
    options=[
        {
            "name": "--dry",
            "help": "Show what would be configured without creating maintenance file",
            "type": bool,
            "default": False,
            "is_flag": True,
        },
        {
            "name": "--message",
            "help": (
                "Operator's note, shown by craft up and craft down"
                " (visitors always get the fixed 503 answer)"
            ),
            "type": str,
            "default": None,
            "is_flag": False,
        },
        {
            "name": "-f|--force",
            "help": "Force enable even if already in maintenance mode",
            "type": bool,
            "default": False,
            "is_flag": True,
        },
    ],
)
class DownCommand(CommandBase):
    """Put application into maintenance mode with enhanced configuration options."""

    def __init__(self, application=None):
        super().__init__(application)
        self.base_path = Path(paths("base"))
        self.maintenance_file = self.base_path / "MAINTENANCE"

    def handle(self, message: str | None = None):
        """Handle maintenance mode activation with enhanced UX.

        The MAINTENANCE file is the whole contract: ``CheckMaintenanceMode``
        answers one fixed 503 to every request while it exists. The command
        offers nothing that middleware does not honour — no bypass secret, no
        allowed IPs, no Retry-After (once taken, stored and never read, so an
        operator trusting them was locked out). ``message`` is the operator's
        note, shown by ``up`` and ``down``.
        """
        self.info("🔧 Maintenance Mode Activation")

        # Check current status: already down is the state asked for.
        if self._check_existing_maintenance():
            return

        config = self._build_configuration(message)

        # Dry run mode
        if self.option("dry"):
            self._show_dry_run(config)
            return

        # Create maintenance file. A failure exits non-zero: a
        # ``craft down && deploy`` must not deploy onto a site still live.
        try:
            self._activate_maintenance(config)
        except Exception as e:
            self.error(f"❌ {e}")
            return 1

    def _check_existing_maintenance(self) -> bool:
        """Check if maintenance mode is already active."""
        if self._file_exists() and not self.option("force"):
            existing_info = self._get_file_info()
            self.warning("⚠️  Application is already in maintenance mode!")

            if existing_info:
                self.info("📋 Current configuration:")
                self.info(f"   Message: {existing_info.get('message', 'N/A')}")
                self.info(f"   Created: {existing_info.get('created_at', 'Unknown')}")

            self.info("💡 Use --force to override existing maintenance mode")
            return True

        return False

    def _build_configuration(self, message: str | None) -> dict[str, Any]:
        """Build the maintenance state: when it began and the operator's note."""
        return {
            "enabled": True,
            "created_at": pendulum.now("UTC").to_iso8601_string(),
            "message": message
            or "Application is temporarily unavailable for maintenance.",
        }

    def _show_dry_run(self, config: dict[str, Any]) -> None:
        """Show what would be configured in dry run mode."""
        self.info("🔍 DRY RUN MODE - No changes will be made")
        self.info("📋 Maintenance configuration that would be created:")
        self.info(f"   Message: {config['message']}")
        self.info(f"   File Location: {self.maintenance_file}")

    def _activate_maintenance(self, config: dict[str, Any]) -> None:
        """Activate maintenance mode with the given configuration."""
        self.info("🔧 Configuration:")
        self.info(f"   Message: {config['message']}")

        self.info("⚡ Activating maintenance mode...")

        try:
            self._create_file(config)
            self.info("✅ Application is now in maintenance mode!")
            self.info(f"📁 Maintenance file created: {self.maintenance_file}")

            self._show_usage_tips()

        except Exception as e:
            raise CaraException(f"Failed to activate maintenance mode: {e}") from e

    def _show_usage_tips(self) -> None:
        """Show helpful usage tips after activation."""
        self.info("\n💡 Usage Tips:")
        self.info("   • To disable maintenance mode: craft up")
        self.info("   • To check status: craft down --dry")
        self.info("   • Middleware will block requests with 503 status")

    def _file_exists(self) -> bool:
        """Check if maintenance file exists."""
        return self.maintenance_file.exists()

    def _get_file_info(self) -> dict[str, Any] | None:
        """Get maintenance file information."""
        if not self._file_exists():
            return None

        try:
            with open(self.maintenance_file, "r", encoding="utf-8") as f:
                value = json.load(f)
        except (OSError, json.JSONDecodeError) as exc:
            raise StorageException("Maintenance state is not valid JSON") from exc
        if not isinstance(value, dict):
            raise StorageException("Maintenance state must be a JSON object")
        return value

    def _create_file(self, config: dict[str, Any]) -> None:
        """Publish the maintenance file whole, through a sibling temp file.

        CheckMaintenanceMode answers 503 the moment the name exists, so writing
        the name itself with ``"w"`` published an empty file first, and an
        interrupted dump left a truncated one: a maintenance state no command
        could read back.
        """
        try:
            content = json.dumps(config, indent=2, default=str)
            fd, temporary = tempfile.mkstemp(prefix=".MAINTENANCE.", dir=self.base_path)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as handle:
                    handle.write(content)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.chmod(temporary, 0o644)
                os.replace(temporary, self.maintenance_file)
            except BaseException:
                with contextlib.suppress(OSError):
                    os.unlink(temporary)
                raise
        except Exception as e:
            raise StorageException(f"Failed to create maintenance file: {e}") from e
