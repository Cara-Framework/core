"""
Application Key Generation Command for the Cara framework.

This module provides a CLI command to generate and set secure application keys with enhanced UX.
"""

from __future__ import annotations

import secrets
from pathlib import Path

from cara.commands.CommandBase import CommandBase
from cara.decorators import command
from cara.exceptions import InvalidArgumentException, StorageException
from cara.security import require_independent_signing_key
from cara.support import paths

# Entropy floor on the random bytes, independent of the encoding.
_MIN_RANDOM_BYTES = 16


@command(
    name="key:generate",
    help="Generate a new secure application key and update the .env file.",
    options=[
        {
            "name": "--dry",
            "help": "Show what key would be generated without updating .env file",
            "type": bool,
            "default": False,
            "is_flag": True,
        },
        {
            "name": "--length",
            "help": (
                "Random bytes in the key (default: 32, min: 16, max: 256); "
                "the written APP_KEY must also reach 32 bytes"
            ),
            "type": int,
            "default": None,
            "is_flag": False,
        },
        {
            "name": "--encoding",
            "help": "Key encoding: base64, hex, or raw (default: base64)",
            "type": str,
            "default": None,
            "is_flag": False,
        },
        {
            "name": "-f|--force",
            "help": "Force generation without confirmation in production",
            "type": bool,
            "default": False,
            "is_flag": True,
        },
        {
            "name": "--show",
            "help": "Display the generated key in output",
            "type": bool,
            "default": False,
            "is_flag": True,
        },
    ],
)
class GenerateKeyCommand(CommandBase):
    """Generate secure application keys with enhanced configuration options."""

    def __init__(self, application=None):
        super().__init__(application)
        self.base_path = Path(paths("base"))
        self.env_file = self.base_path / ".env"

    def handle(
        self,
        length: str | None = None,
        encoding: str | None = None,
    ):
        """Handle application key generation with enhanced UX."""
        self.info("🔐 Application Key Generation")

        # Check .env file
        if not self.env_file.exists():
            self.error(f"❌ .env file not found at {self.env_file}")
            self.info(
                "💡 Create a .env file first or run this command from the project root"
            )
            return 1

        # Validate and parse parameters
        try:
            key_length = self._parse_length(length)
            key_encoding = self._parse_encoding(encoding)
        except Exception as e:
            self.error(f"❌ Parameter error: {e}")
            return 1

        # Production safety check
        if self._is_production() and not self.option("force"):
            self.warning(
                "⚠️  You are about to generate a new application key in PRODUCTION!"
            )
            self.warning(
                "   This will invalidate all existing sessions and encrypted data!"
            )

            if not self._confirm_production():
                self.info("❌ Key generation aborted by user.")
                return 1

        # Generate key
        try:
            new_key = self._generate_key(key_length, key_encoding)
        except Exception as e:
            self.error(f"❌ Key generation failed: {e}")
            return 1

        # Get current key for comparison
        current_key = self._get_current_key()

        # Dry run mode
        if self.option("dry"):
            self._show_dry_run(new_key, current_key, key_length, key_encoding)
            return

        # Update .env file
        try:
            self._update_env_file(new_key, current_key, key_length, key_encoding)
        except Exception as e:
            self.error(f"❌ {e}")
            return 1

    def _parse_length(self, length: str | None) -> int:
        """Parse and validate key length parameter.

        Two floors hold, and neither stands in for the other: here the
        entropy floor on the RANDOM bytes (128 bits, whatever the encoding),
        and in ``_generate_key`` the floor the APP_KEY's consumers apply to
        the WRITTEN string. ``--length 14 --encoding hex`` writes 32 bytes
        but carries only 112 random bits; ``--length 16 --encoding base64``
        carries 128 bits but writes 29 bytes.
        """
        if length is None:
            return 32

        try:
            key_length = int(length)
            if key_length <= 0:
                raise InvalidArgumentException("Length must be a positive integer")
            if key_length < _MIN_RANDOM_BYTES:
                raise InvalidArgumentException(
                    f"Length must be at least {_MIN_RANDOM_BYTES} random bytes "
                    f"({_MIN_RANDOM_BYTES * 8} bits)"
                )
            if key_length > 256:
                raise InvalidArgumentException("Length should not exceed 256")
            return key_length
        except ValueError as e:
            raise InvalidArgumentException(f"Invalid length parameter: {e}") from e

    def _parse_encoding(self, encoding: str | None) -> str:
        """Parse and validate encoding parameter."""
        if encoding is None:
            return "base64"

        encoding = encoding.lower()
        if encoding not in ["base64", "hex", "raw"]:
            raise InvalidArgumentException(
                f"Invalid encoding '{encoding}'. Use: base64, hex, or raw"
            )

        return encoding

    def _generate_key(self, length: int = 32, encoding: str = "base64") -> str:
        """Generate a secure random key with specified length and encoding.

        The written string must pass the same floor its consumers apply
        (``SignedToken``, ``Cursor``, ``opaque_reference``, production boot):
        ``--length 16`` gave a 29-byte ``base64:`` key that every one of them
        refused while this command reported success.
        """
        if encoding == "base64":
            key = f"base64:{secrets.token_urlsafe(length)}"
        elif encoding == "hex":
            key = f"hex:{secrets.token_hex(length)}"
        elif encoding == "raw":
            key = secrets.token_urlsafe(length)
        else:
            raise InvalidArgumentException(f"Unsupported encoding: {encoding}")
        try:
            require_independent_signing_key(value=key, variable_name="APP_KEY")
        except RuntimeError as exc:
            raise InvalidArgumentException(
                f"--length {length} with {encoding} encoding gives a "
                f"{len(key.encode('utf-8'))}-byte key: {exc}"
            ) from exc
        return key

    def _get_current_key(self) -> str | None:
        """Get current APP_KEY value from .env file."""
        if not self.env_file.exists():
            return None

        try:
            with open(self.env_file, "r", encoding="utf-8") as f:
                lines = f.readlines()

            for line in lines:
                if line.strip().startswith("APP_KEY="):
                    return line.strip().split("=", 1)[1] if "=" in line else ""
        except OSError, RuntimeError, AttributeError, ConnectionError:
            pass

        return None

    def _show_dry_run(
        self, new_key: str, current_key: str | None, length: int, encoding: str
    ):
        """Show what would be generated in dry run mode."""
        self.info("🔍 DRY RUN MODE - No changes will be made")
        self.info("🔧 Key generation configuration:")
        self.info(f"   Length: {length} bytes")
        self.info(f"   Encoding: {encoding}")
        self.info(f"   .env file: {self.env_file}")

        # Key material is never echoed in part: a prefix of a secret in a
        # terminal or CI log is a leak. ``--show`` is the one opt-in, and it
        # prints only the NEW key.
        if current_key:
            self.info("   Current key: present")
            self.info("   Action: Would REPLACE existing key")
        else:
            self.info("   Current key: None")
            self.info("   Action: Would ADD new key")

        if self.option("show"):
            self.info(f"\n🔑 Generated key preview: {new_key}")
        else:
            self.info("\n🔑 Generated key: not printed (use --show to see it)")

    def _update_env_file(
        self, new_key: str, current_key: str | None, length: int, encoding: str
    ):
        """Update the application key in .env file."""
        self.info("🔧 Configuration:")
        self.info(f"   Length: {length} bytes")
        self.info(f"   Encoding: {encoding}")
        self.info(f"   .env file: {self.env_file}")

        if current_key:
            self.info("   Current key: present")
            self.info("   Action: Replacing existing key")
        else:
            self.info("   Current key: None")
            self.info("   Action: Adding new key")

        self.info("⚡ Updating application key...")

        try:
            was_replaced = self._update_key_in_file(new_key)

            action = "replaced" if was_replaced else "added"
            self.info(f"✅ Application key {action} successfully!")

            if self.option("show"):
                self.info(f"🔑 New key: {new_key}")
            else:
                self.info("🔑 New key: not printed (use --show to see it)")

            self.info("\n💡 Important Notes:")
            self.info("   • All existing sessions will be invalidated")
            self.info("   • Encrypted data using the old key may become inaccessible")
            self.info("   • Consider restarting your application servers")
            self.info("   • Backup your .env file before making changes in production")

        except Exception as e:
            raise StorageException(f"Failed to update application key: {e}") from e

    def _update_key_in_file(self, new_key: str) -> bool:
        """Update APP_KEY in .env file, return True if key was replaced, False if added."""
        try:
            with open(self.env_file, "r", encoding="utf-8") as f:
                lines = f.readlines()
        except Exception as e:
            raise StorageException(f"Failed to read .env file: {e}") from e

        new_lines = []
        key_replaced = False

        for line in lines:
            if line.strip().startswith("APP_KEY="):
                new_lines.append(f"APP_KEY={new_key}\n")
                key_replaced = True
            else:
                new_lines.append(line)

        if not key_replaced:
            # Add new key at the end
            new_lines.append(f"\nAPP_KEY={new_key}\n")

        try:
            with open(self.env_file, "w", encoding="utf-8") as f:
                f.writelines(new_lines)
        except Exception as e:
            raise StorageException(f"Failed to write .env file: {e}") from e

        return key_replaced

    def _confirm_production(self) -> bool:
        """Get user confirmation for production key generation."""
        return self._confirm_yes_no(
            "Are you sure you want to generate a new key in PRODUCTION?"
        )
