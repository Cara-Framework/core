"""Storage — layer barrel (generated, DOCTRINE §5.1)."""

from cara._LazyExports import _install_lazy_exports

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "FileDriver": (".drivers", "FileDriver"),
    "Storage": (".Storage", "Storage"),
    "StorageContract": (".contracts", "StorageContract"),
    "StorageProvider": (".StorageProvider", "StorageProvider"),
    "StoredEntry": (".contracts", "StoredEntry"),
}

__all__ = [
    "FileDriver",
    "Storage",
    "StorageContract",
    "StorageProvider",
    "StoredEntry",
]

_install_lazy_exports(__name__, _LAZY_EXPORTS)
