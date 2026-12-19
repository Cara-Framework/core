"""``best_effort_ctx`` logs a swallowed failure with its class and traceback.

Live defect: the context manager (about fifty call sites, billing's "rail
close after payment" among them) logged ``f"{label} failed: {e}"`` only, so a
``KeyError('tenant_id')`` read ``... failed: 'tenant_id'`` with no type and no
stack, while the decorator beside it logged ``exc_info=True``.
"""

from __future__ import annotations

from importlib import import_module

_MODULE = import_module("cara.support.BestEffort")


def test_the_block_failure_carries_its_class_and_traceback(monkeypatch) -> None:
    logged: list[tuple[str, dict]] = []

    class _Log:
        @staticmethod
        def warning(message, **kwargs):
            logged.append((message, kwargs))

    monkeypatch.setattr(_MODULE, "_log_facade", lambda: _Log)

    with _MODULE.best_effort_ctx("billing", label="rail close after payment"):
        raise KeyError("tenant_id")

    assert logged == [
        (
            "[best_effort] rail close after payment failed: KeyError: 'tenant_id'",
            {"category": "billing", "exc_info": True},
        )
    ]
