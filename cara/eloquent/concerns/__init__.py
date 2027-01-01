"""Model Concerns Package.

Mixins that add specific functionality to Eloquent models,
following the Single Responsibility Principle.
"""

from cara._LazyExports import _install_lazy_exports

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "HasAttributes": (".HasAttributes", "HasAttributes"),
    "HasRelationships": (".HasRelationships", "HasRelationships"),
    "MakesPrunable": (".MakesPrunable", "MakesPrunable"),
    "MakesPublicId": (".MakesPublicId", "MakesPublicId"),
    "minting_public_ids": (".MakesPublicId", "minting_public_ids"),
}

__all__ = [
    "HasAttributes",
    "HasRelationships",
    "MakesPrunable",
    "MakesPublicId",
    "minting_public_ids",
]

_install_lazy_exports(__name__, _LAZY_EXPORTS)
