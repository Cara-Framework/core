"""The AMQP URL round-trips credentials and vhost through pika unchanged.

pika's ``URLParameters`` decodes userinfo and vhost with ``unquote``. The URL
was built with ``quote_plus``, so a space in ``RABBIT_PASSWORD`` became "+" and
reached the broker as a literal "+": every relay, worker and topology login
failed although the configured secret was right.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

pika = pytest.importorskip("pika")

from cara.queues.drivers.AMQPDriver import AMQPDriver  # noqa: E402


def _parsed(username: str, password: str, vhost: str):
    # _build_url reads only its ``opts`` argument.
    url = AMQPDriver._build_url(
        SimpleNamespace(),
        {
            "username": username,
            "password": password,
            "host": "rabbit.internal",
            "port": 5672,
            "vhost": vhost,
        },
    )
    return pika.URLParameters(url)


@pytest.mark.parametrize(
    "password",
    ["pa ss+w/rd", "plain", "a%b#c?d@e:f", "tr ailing "],
)
def test_password_reaches_pika_exactly(password: str) -> None:
    credentials = _parsed("relay user", password, "/").credentials
    assert credentials.username == "relay user"
    assert credentials.password == password


@pytest.mark.parametrize(
    ("vhost", "expected"),
    [("/", "/"), ("", "/"), ("prod", "prod"), ("/team/a b", "/team/a b"), ("v%1", "v%1")],
)
def test_vhost_reaches_pika_exactly(vhost: str, expected: str) -> None:
    assert _parsed("u", "p", vhost).virtual_host == expected
