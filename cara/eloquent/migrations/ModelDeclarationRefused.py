"""``ModelDeclarationRefused``: a model declaration discovery cannot read."""

from __future__ import annotations

from cara.exceptions import MigrationException


class ModelDeclarationRefused(MigrationException, RuntimeError):
    """A model declares schema discovery cannot read without importing it: a
    ``field.foreign(...)`` chain, a ``field.check(...)`` or an
    ``__indexes__`` / ``__views__`` entry whose arguments do not resolve.

    Fatal for the whole discovery run, never "skip this model". Discovery
    tolerates a file it cannot parse at all (it may not be a model), but a
    refused declaration is a model it HAS read: skipping it drops the whole
    table from ``make:migration --overwrite`` and from ``migrations:check``
    and ``schema:check``, which then compare the same blind view and stay
    green. ``RuntimeError`` stays a second base for callers that catch the
    discovery failure generically.

    The message always opens with the model's name: the run stops on this
    error, so it is the only place the operator learns which model to fix.
    """

    def __init__(self, model: str | None, message: str):
        self.model = model or "<unknown model>"
        super().__init__(f"{self.model}: {message}")


__all__ = ["ModelDeclarationRefused"]
