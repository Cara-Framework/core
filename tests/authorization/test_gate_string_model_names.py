"""A policy registered under a model NAME answers for that model only.

``Gate._model_name`` read a string as an instance and named it ``"str"``:
``Gate.policy("Product", ProductPolicy)`` then ``Gate.policy("Order",
OrderPolicy)`` both landed on ``_policies["str"]``, the second silently
replacing the first, and ``can:update,product`` (``CanPerform`` passes its
resource as a string) was decided by ``OrderPolicy``.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from cara.authorization import Gate, Policy
from cara.middleware.http import CanPerform


class User:
    def __init__(self, is_admin=False):
        self.is_admin = is_admin


class Product:
    pass


class ProductPolicy(Policy):
    def update(self, user, *_args):
        return user.is_admin


class OrderPolicy(Policy):
    def update(self, user, *_args):
        return True


def _gate(user) -> Gate:
    gate = Gate(user_resolver=lambda: user)
    gate.policy("Product", ProductPolicy)
    gate.policy("Order", OrderPolicy)
    return gate


def _can(gate, ability, resource, params=None):
    """What ``CanPerform`` asks the gate for ``can:<ability>,<resource>``."""
    middleware = CanPerform(SimpleNamespace(), ability, resource)
    parameters = middleware._extract_parameters(SimpleNamespace(params=params or {}))
    return gate.allows(ability, *parameters)


def test_string_named_policies_do_not_collide():
    plain = User()
    assert _can(_gate(plain), "update", "product") is False  # was True: OrderPolicy
    assert _can(_gate(plain), "update", "order") is True
    assert _can(_gate(User(is_admin=True)), "update", "product") is True


def test_name_class_and_instance_share_one_key():
    gate = Gate(user_resolver=User)
    gate.policy("Product", ProductPolicy)
    assert gate.for_user(User(is_admin=True)).allows("update", Product) is True
    assert gate.for_user(User(is_admin=True)).allows("update", Product()) is True
    assert gate.for_user(User()).allows("update", Product()) is False


def test_route_id_strings_match_no_policy():
    # ``can:update`` without a resource passes route ids first: an id is not
    # a registered model name, so the check fails closed.
    assert _can(_gate(User()), "update", None, {"id": "prd_123"}) is False


@pytest.mark.parametrize("name", ["", "   "])
def test_an_empty_name_is_refused_at_registration(name):
    with pytest.raises(TypeError):
        Gate().policy(name, ProductPolicy)
