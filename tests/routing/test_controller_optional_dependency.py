"""A controller dependency annotated ``X | None`` under postponed annotations
is injected by the route resolver, not left at its ``None`` default.

The resolver used to look the raw string ``"X | None"`` up in the module's
namespace, find nothing, skip the parameter and construct the controller with
the default — a bound service silently missing in every request.
"""

from __future__ import annotations

from cara.container import Container
from cara.routing.RouteResolver import RouteResolver


class Service:
    pass


class Controller:
    def __init__(self, required: Service, optional: Service | None = None) -> None:
        self.required = required
        self.optional = optional


def test_an_optional_dependency_is_resolved_from_the_container():
    container = Container()
    bound = Service()
    container.bind(Service, bound)

    resolver = RouteResolver.__new__(RouteResolver)
    resolver._container = container
    controller = resolver._instantiate_controller(Controller, container)

    assert controller.required is bound
    assert controller.optional is bound
