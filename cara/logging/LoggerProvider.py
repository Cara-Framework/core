"""
Logger Provider for Cara Framework

This module provides the logging service provider for the Cara framework.
It configures Loguru through Cara's channel system and provides centralized logging.
"""

from __future__ import annotations

from typing import Any

from cara.configuration import config
from cara.exceptions import ConfigurationException
from cara.foundation import Provider
from cara.logging.ChannelConfigurator import resolve_log_level
from cara.logging.Logger import Logger
from cara.logging.PythonLoggerAdapter import install_cara_loggers


class LoggerProvider(Provider):
    """
    Service provider for logging services.

    Configures and registers the logging system with the application container.
    Uses Cara's channel-based configuration system for flexible logging setup.
    """

    def register(self) -> None:
        """Register logging services with the application container."""
        logging_config = config("logging", {})

        self._validate_logging_config(logging_config)
        self._configure_cara_logger(logging_config)

        if config("logging.intercept", True):
            self._configure_logging_interception()

    def _validate_logging_config(self, logging_config: dict[str, Any]) -> None:
        """
        Validate logging configuration early to fail fast on startup.

        Args:
            logging_config: Configuration from config/logging.py

        Raises:
            ConfigurationException: If any channel has an invalid log level

        The check is ``resolve_log_level``, the same resolver the configurator
        hands to loguru and ``Logger`` filters with: a level this accepts is
        one every later reader understands.
        """
        channels = logging_config.get("channels", {})
        for channel_name, channel_config in channels.items():
            level = channel_config.get("LEVEL", "DEBUG")
            try:
                resolve_log_level(level)
            except ValueError:
                raise ConfigurationException(
                    f"Invalid log level '{level}' for channel '{channel_name}'. "
                    "Valid levels: TRACE, DEBUG, INFO, SUCCESS, WARNING, ERROR, "
                    "CRITICAL. Check your .env file or config/logging.py"
                ) from None

    def _configure_cara_logger(self, logging_config: dict[str, Any]) -> None:
        """
        Configure Cara Logger with channel-based configuration.

        Args:
            logging_config: Configuration from config/logging.py
        """

        # Set configuration for Logger class
        Logger.set_config(logging_config)

        # Create Logger instance - validation already done above
        logger_instance = Logger()

        # Bind to container for facade resolution
        self.application.bind("logger", logger_instance)

    def _configure_logging_interception(self) -> None:
        """
        Laravel-style external library logging integration.

        Instead of silencing external libraries, we inject Cara Logger into them.
        This ensures all logs go through Cara's formatting system consistently.
        """

        # One pipeline for every stdlib logger: the root bridge replaces the
        # handlers ``basicConfig`` / a library left on the root (it used to
        # be a ``NullHandler`` that discarded every product logger's record)
        # and sets the third-party default level. It must run LAST: a later
        # ``basicConfig(force=True)`` would remove the bridge again.
        install_cara_loggers(config("logging.python_levels", None))
