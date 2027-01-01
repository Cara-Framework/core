"""Mixin for models that generate prefixed public IDs (e.g., PROD_01J5K...).

Models declare their prefix via ``__public_id_prefix__`` class attribute.

:func:`minting_public_ids` hands the 26 characters after the prefix to the
caller for the length of a block: an application that rebuilds the same data
again and again (a demo, a fixture) names its rows the same way each time, so a
link to one survives the rebuild. Outside such a block every id is a new ULID.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar

import ulid

#: Who mints the ids of the open :func:`minting_public_ids` block, if any.
_MINT: ContextVar[Callable[[type], str] | None] = ContextVar(
    "cara_public_id_mint", default=None
)


@contextmanager
def minting_public_ids(mint: Callable[[type], str]) -> Iterator[None]:
    """Inside the block ``mint(model)`` answers the 26 characters every new
    ``public_id`` carries after its model's prefix. It owes them unique per
    model: the column's own unique index refuses a repeat."""
    token = _MINT.set(mint)
    try:
        yield
    finally:
        _MINT.reset(token)


class _AutoPublicIdObserver:
    """Model observer that fills ``public_id`` at create-time.

    WHY an observer and not a ``@creating``/``@saving`` decorator hook:
    ``Model.create()`` (the primary write path — and the path a new-record
    ``save()`` routes through) fires the *observer* ``creating``/``created``
    events from ``QueryBuilder.create``, but does NOT fire the decorator
    model-events (those only run inside ``Model.save``/``delete`` via
    ``_fire_model_event``). So a ``@creating`` method on this mixin would
    silently miss ``.create()`` — exactly the SalesOrder gap: every writer
    that didn't hand-pass ``generate_public_id()`` inserted a NULL/absent
    ``public_id``. Registering this observer on each ``MakesPublicId`` model
    (see ``boot_MakesPublicId``) makes auto-fill fire on the one choke point
    every writer actually uses.

    Stateless singleton — one instance is shared by every model. An explicit
    ``public_id`` supplied by the caller is always preserved.
    """

    def creating(self, model) -> None:
        prefix = getattr(type(model), "__public_id_prefix__", "")
        if not prefix:
            return
        already = model.__dirty_attributes__.get("public_id") or (
            model.__attributes__.get("public_id")
        )
        if not already:
            # Routes through Model.__setattr__ → __dirty_attributes__, which
            # QueryBuilder.create merges into the INSERT (self._creates) right
            # after firing 'creating'.
            model.public_id = model.generate_public_id()


_AUTO_PUBLIC_ID = _AutoPublicIdObserver()


class MakesPublicId:
    """Provides generate_public_id() from a declarative prefix, and
    auto-fills ``public_id`` on create for every model that mixes it in."""

    __public_id_prefix__: str = ""

    def boot_MakesPublicId(self, builder):
        """Required by ``Model.boot`` — and the auto-fill wiring point.

        ``Model.boot`` walks the MRO and, for every base class whose name
        starts with ``Makes``, unconditionally calls ``boot_<ClassName>`` (see
        ``cara/eloquent/models/Model.py``). The sibling mixins satisfy this
        contract — ``MakesSoftDeletes.boot_MakesSoftDeletes`` registers a
        global scope, etc. Without a matching ``boot_MakesPublicId`` here,
        booting ANY model that mixes this in raises
        ``AttributeError: class model 'X' has no attribute
        boot_MakesPublicId`` on the first query.

        We use this per-class boot hook to register :class:`_AutoPublicIdObserver`
        exactly once per concrete model, so ``public_id`` is stamped on every
        ``.create()`` without any per-caller ``generate_public_id()`` passing.
        The guard is keyed on ``cls.__dict__`` (not inherited) so each concrete
        subclass registers its own observer — ``observe_events`` dispatches by
        exact ``model.__class__``, and boot runs once per instance so a bare
        flag on the class is the idempotency key.
        """
        cls = type(self)
        if "_makes_public_id_observed" not in cls.__dict__:
            cls._makes_public_id_observed = True
            cls.observe(_AUTO_PUBLIC_ID)
        return None

    @classmethod
    def generate_public_id(cls) -> str:
        """Generate a prefixed ULID-based public ID (:func:`minting_public_ids`
        while one is open)."""
        mint = _MINT.get()
        return f"{cls.__public_id_prefix__}{mint(cls) if mint else ulid.new()}"
