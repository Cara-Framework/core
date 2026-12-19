"""``Accept-Encoding`` is parsed per RFC 9110, not matched as a substring.

``CompressResponses`` is the API's last global middleware. It read
``gzip; q=0`` and ``gzip;q=0.0`` (both: gzip NOT acceptable) as gzip
accepted, and ``gzipfoo`` as gzip, and answered with gzip bytes the client
had refused. Only the one spelling ``gzip;q=0`` was refused.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from cara.middleware.http import CompressResponses


def _accepts(value):
    request = SimpleNamespace(
        header=lambda name: value if name == "Accept-Encoding" else None
    )
    return CompressResponses._accepts_gzip(request)


@pytest.mark.parametrize(
    "header",
    [
        "gzip; q=0",
        "gzip;q=0.0",
        "gzip;q=0.000",
        "deflate, gzip ; q=0",
        "GZIP;Q=0",
        "gzipfoo",
        "br, identity",
        "*",
        "gzip;q=abc",
        "gzip;q=2",
        "",
        None,
    ],
)
def test_gzip_refused(header):
    assert _accepts(header) is False


@pytest.mark.parametrize(
    "header",
    [
        "gzip",
        "gzip, deflate, br",
        "br;q=1.0, gzip;q=0.8",
        "gzip; q=0.001",
        "x-gzip",
        "gzip;q=0, x-gzip;q=0.5",
        " Gzip ;level=1",
    ],
)
def test_gzip_accepted(header):
    assert _accepts(header) is True
