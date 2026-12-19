"""One level vocabulary for the validator, the sinks and the runtime filter.

Live defect: ``LoggerProvider`` accepted ``TRACE`` / ``SUCCESS`` and any case
(``info``), ``ChannelConfigurator`` handed the raw value to ``logger.add`` and
``Logger._should_log_level`` read stdlib ``logging``. So ``LOG_LEVEL=info``
passed validation and then crashed boot in ``loguru.add`` (ValueError), and
``LOG_LEVEL=TRACE`` passed both and then every uncategorized ``Log.info``
raised ``ConfigurationException`` — requests 500, jobs failed.

All three now read loguru's registry through ``resolve_log_level``.
"""

from __future__ import annotations

from unittest.mock import Mock

import pytest

from cara.exceptions import ConfigurationException
from cara.logging import Logger
from cara.logging.ChannelConfigurator import ChannelConfigurator, resolve_log_level
from cara.logging.LoggerProvider import LoggerProvider


def _settings(level: str) -> dict:
    return {
        "default": "local",
        "stacks": {"local": ["console"]},
        "slack": {},
        "channels": {"console": {"ENABLED": True, "LEVEL": level}},
    }


@pytest.mark.parametrize("level", ["TRACE", "SUCCESS", "info", " Warning "])
def test_a_level_the_validator_accepts_reaches_loguru_and_the_filter(
    level, monkeypatch
) -> None:
    settings = _settings(level)
    LoggerProvider._validate_logging_config(Mock(), settings)

    sink = Mock()
    ChannelConfigurator(sink, settings).configure()
    added_level = sink.add.call_args.kwargs["level"]
    # The name loguru itself registers: ``logger.add(level="info")`` raises.
    assert added_level == level.strip().upper()

    monkeypatch.setattr(Logger, "_config", settings)
    logger = object.__new__(Logger)
    # No ConfigurationException on an uncategorized line.
    assert logger._should_log_level("ERROR") is True
    console_no = resolve_log_level(level)[1]
    assert logger._should_log_level("INFO") is (console_no <= 20)


def test_trace_lets_debug_through_and_success_holds_info_back(monkeypatch) -> None:
    logger = object.__new__(Logger)
    monkeypatch.setattr(Logger, "_config", _settings("TRACE"))
    assert logger._should_log_level("DEBUG") is True
    monkeypatch.setattr(Logger, "_config", _settings("SUCCESS"))
    assert logger._should_log_level("INFO") is False
    assert logger._should_log_level("WARNING") is True


@pytest.mark.parametrize("level", ["verbose", "", None, 20])
def test_a_level_loguru_does_not_know_stops_boot_in_the_validator(level) -> None:
    with pytest.raises(ConfigurationException, match="Invalid log level"):
        LoggerProvider._validate_logging_config(Mock(), _settings(level))


def test_the_slack_sink_gets_the_canonical_name_too() -> None:
    settings = _settings("INFO")
    settings["stacks"]["local"].append("slack")
    settings["channels"]["slack"] = {"ENABLED": True, "LEVEL": "error"}
    settings["slack"] = {"WEBHOOK_URL": "https://hooks.slack.test/x"}
    sink = Mock()
    ChannelConfigurator(sink, settings).configure()
    assert sink.add.call_args_list[0].kwargs["level"] == "ERROR"
