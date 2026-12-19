"""The email rule follows the address grammar mail servers actually use.

The local part is an RFC 5322 dot-atom over ASCII ``atext``, so an
apostrophe or ampersand address (``o'neil@company.ie``) is accepted. The
domain is LDH labels (letters, digits, inner hyphens, 1-63 characters)
ending in an alphabetic or ``xn--`` top-level label, so a domain no mail
can ever reach (``a@b_c.com``, ``x@-bad-.com``, ``a@b.123``) is refused.
"""

from __future__ import annotations

import pytest

from cara.validation.rules.EmailRule import EmailRule


@pytest.mark.parametrize(
    "address",
    [
        "o'neil@company.ie",
        "a&b@example.com",
        "first.last@example.co.uk",
        "user+tag@sub.domain.org",
        "x!#$%*/=?^_`{|}~-@example.com",
        "user@xn--80ak6aa92e.xn--p1ai",
        "user@a.io",
        "user@1password.com",
        "user@my-company.com",
    ],
)
def test_a_deliverable_address_is_accepted(address: str) -> None:
    assert EmailRule().validate("email", address, {}) is True


@pytest.mark.parametrize(
    "address",
    [
        "a@b_c.com",
        "x@-bad-.com",
        "x@bad-.com",
        "a@b.123",
        "ü@ex.com",
        "user@exämple.com",
        "_@-x-.com",
        "user@example.c-m",
        "user@example.xn--",
        "user@example",
        "user..name@example.com",
        ".user@example.com",
        "user.@example.com",
        "user@example..com",
        "user name@example.com",
        'us"er@example.com',
        "user@" + "a" * 64 + ".com",
        "user@example.com\n",
    ],
)
def test_an_undeliverable_address_is_refused(address: str) -> None:
    assert EmailRule().validate("email", address, {}) is False


def test_a_63_character_domain_label_is_accepted() -> None:
    assert EmailRule().validate("email", "user@" + "a" * 63 + ".com", {}) is True
