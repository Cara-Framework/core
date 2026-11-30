"""Framework-owned tables, declared as models.

Cara writes five tables of its own: the ``failed_job`` dead-letter table
(``cara.queues.drivers``), the queue delivery ledger pair
(``cara.queues.delivery.QueueJobDeliveryStore``), the ``schema_operation``
ledger evolve mode records applied changes in (``schema:apply``), and the
``sign_in_lockout`` account counter of the login lockout
(``cara.authentication.SignInLockoutStore``). For as long as these lived
only as hand-written migrations, every product had to carry a private copy of
their DDL under a ``MODEL_LESS`` escape marker — the single exception that kept
"the migration directory is a function of the models" from being literally
true.

Declaring them here closes that hole. The product's ``ModelDiscoverer`` scans
the framework symlink like any other source tree, finds these classes, and
``make:migration`` generates their create files exactly as it does for product
models. One rule, no exceptions: every table's schema lives in a model, every
migration file is generated.

These classes are SCHEMA DECLARATIONS first. The runtime write path stays in
the stores (raw SQL is at home in a store/repository); nothing in the
framework routes writes through the ORM layer of these classes, and products
must not either — the ledger's compare-and-set lease protocol cannot be
expressed as model saves.
"""

from cara._LazyExports import _install_lazy_exports

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "FailedJob": (".FailedJob", "FailedJob"),
    "QueueJobDelivery": (".QueueJobDelivery", "QueueJobDelivery"),
    "QueueJobDeliveryHookRetryAudit": (
        ".QueueJobDeliveryHookRetryAudit",
        "QueueJobDeliveryHookRetryAudit",
    ),
    "SchemaOperation": (".SchemaOperation", "SchemaOperation"),
    "SignInLockout": (".SignInLockout", "SignInLockout"),
}

__all__ = [
    "FailedJob",
    "QueueJobDelivery",
    "QueueJobDeliveryHookRetryAudit",
    "SchemaOperation",
    "SignInLockout",
]

_install_lazy_exports(__name__, _LAZY_EXPORTS)
