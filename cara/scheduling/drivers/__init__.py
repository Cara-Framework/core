"""Scheduling — layer barrel (generated, DOCTRINE §5.1). — drivers subpackage."""

from cara._LazyExports import _install_lazy_exports

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "APSchedulerDriver": (".APSchedulerDriver", "APSchedulerDriver"),
    "OVERLAP_LEASE_SECONDS": ("._OverlapLock", "OVERLAP_LEASE_SECONDS"),
}

__all__ = [
    "APSchedulerDriver",
    "OVERLAP_LEASE_SECONDS",
]

_install_lazy_exports(__name__, _LAZY_EXPORTS)
