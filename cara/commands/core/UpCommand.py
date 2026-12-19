"""
Maintenance Mode Deactivation Command for the Cara framework.

This module provides a CLI command to disable maintenance mode with enhanced UX.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from cara.commands.CommandBase import CommandBase
from cara.decorators import command
from cara.exceptions import CaraException, StorageException
from cara.support import paths


@command(
    name="up",
    help="Bring the application out of maintenance mode with enhanced feedback.",
    options=[
        {
            "name": "--dry",
            "help": "Show current maintenance status without making changes",
            "type": bool,
            "default": False,
            "is_flag": True,
        },
        {
            "name": "-f|--force",
            "help": "Force disable without confirmation in production",
            "type": bool,
            "default": False,
            "is_flag": True,
        },
    ],
)
class UpCommand(CommandBase):
    """Disable maintenance mode with enhanced user experience and safety checks."""

    def __init__(self, application=None):
        super().__init__(application)
        self.base_path = Path(paths("base"))
        self.maintenance_file = self.base_path / "MAINTENANCE"

    def handle(self):
        """Handle maintenance mode deactivation with enhanced UX."""
        self.info("🔓 Maintenance Mode Deactivation")

        # Check current status
        if not self._check_maintenance_status():
            return

        # The file's contents are for display only. CheckMaintenanceMode
        # answers 503 on the file's EXISTENCE, whatever it holds, so an empty
        # or truncated file (``touch MAINTENANCE``, an interrupted write) is
        # still maintenance mode — and the one command that ends it must not
        # stop at being unable to describe it.
        try:
            maintenance_info = self._get_maintenance_info()
        except StorageException as unreadable:
            self.warning(
                f"⚠️  {unreadable}: {self.maintenance_file} (shown as unreadable)"
            )
            maintenance_info = None

        # Dry run mode
        if self.option("dry"):
            self._show_dry_run(maintenance_info)
            return

        # Production safety check
        if self._requires_production_confirmation():
            return

        # A failure to remove the file reaches the command runner, which
        # exits non-zero: the API is still answering 503.
        self._deactivate_maintenance(maintenance_info)

    def _check_maintenance_status(self) -> bool:
        """Check if maintenance mode is currently active."""
        if not self._is_maintenance_active():
            self.warning("⚠️  Application is not in maintenance mode.")
            self.info("💡 Nothing to do - application is already live!")
            return False

        return True

    def _show_dry_run(self, maintenance_info: dict[str, Any] | None) -> None:
        """Show current maintenance status in dry run mode."""
        self.info("🔍 DRY RUN MODE - No changes will be made")
        self.info("📋 Current maintenance mode status:")

        # None is "could not be read"; an empty object read fine and says
        # nothing more than that the file exists.
        if maintenance_info is not None:
            self.info("   Status: ACTIVE")
            self.info(f"   Message: {maintenance_info.get('message', 'N/A')}")
            self.info(f"   Created: {maintenance_info.get('created_at', 'Unknown')}")
        else:
            self.info("   Status: ACTIVE (contents unreadable)")

        self.info(f"   File Location: {self.maintenance_file}")
        self.info("\n🔓 Would deactivate maintenance mode by removing the file")

    def _requires_production_confirmation(self) -> bool:
        """Check if production confirmation is required."""
        if self._is_production() and not self.option("force"):
            self.warning("⚠️  You are about to disable maintenance mode in PRODUCTION!")
            self.warning("   This will make the application available to all users.")

            if not self._confirm_production_action():
                self.info("❌ Maintenance mode deactivation aborted by user.")
                return True

        return False

    def _deactivate_maintenance(self, maintenance_info: dict[str, Any] | None) -> None:
        """Deactivate maintenance mode."""
        self.info("📋 Current maintenance configuration:")

        if maintenance_info is not None:
            self.info(f"   Message: {maintenance_info.get('message', 'N/A')}")
            self.info(f"   Active since: {maintenance_info.get('created_at', 'Unknown')}")

        self.info("⚡ Deactivating maintenance mode...")

        try:
            self._remove_maintenance_file()

            self.info("✅ Application is now live (maintenance mode disabled)!")
            self.info(f"🗑️  Maintenance file removed: {self.maintenance_file}")

            self._show_success_tips()

        except Exception as e:
            raise CaraException(f"Failed to disable maintenance mode: {e}") from e

    def _show_success_tips(self) -> None:
        """Show helpful tips after successful deactivation."""
        self.info("\n💡 Success Tips:")
        self.info("   • Application is now accepting all requests")
        self.info("   • Consider monitoring application performance")
        self.info("   • Check logs for any issues during maintenance")
        self.info("   • To enable maintenance mode again: craft down")

    def _is_maintenance_active(self) -> bool:
        """Check if maintenance mode is currently active."""
        return self.maintenance_file.exists()

    def _get_maintenance_info(self) -> dict[str, Any] | None:
        """Get current maintenance configuration."""
        if not self._is_maintenance_active():
            return None

        try:
            with open(self.maintenance_file, "r", encoding="utf-8") as f:
                value = json.load(f)
        except (OSError, json.JSONDecodeError) as exc:
            raise StorageException("Maintenance state is not valid JSON") from exc
        if not isinstance(value, dict):
            raise StorageException("Maintenance state must be a JSON object")
        return value

    def _remove_maintenance_file(self) -> None:
        """Remove maintenance file to deactivate maintenance mode."""
        try:
            self.maintenance_file.unlink()
        except Exception as e:
            raise StorageException(f"Failed to remove maintenance file: {e}") from e

    def _confirm_production_action(self) -> bool:
        """Get user confirmation for production actions."""
        return self._confirm_yes_no(
            "Are you sure you want to disable maintenance mode in PRODUCTION?"
        )
