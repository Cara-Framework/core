"""Input boundaries of the ``url``, ``gt``/``gte``/``lt``/``lte``, ``ip``,
``json``, ``phone`` and ``required_if``/``required_unless`` rules.

Each case plays a losing scenario through ``Validation.make`` (the path every
``FormRequest`` takes) or the rule the validator instantiates:

* ``url`` admitted invisible / control code points (a zero-width space copied
  with a carrier tracking link), a port past 65535 and the host
  ``999.999.999.999``.
* A comparison rule looked its literal threshold up as a payload key first, so
  ``{"0": "-1"}`` moved the ``gt:0`` bound, and ``gt:`` / ``gt:0,5`` passed
  every value.
* ``ip`` / ``ipv6`` accepted a scope id carrying a newline.
* ``json`` raised RecursionError (a 500) on deep nesting.
* ``phone`` approved the stripped value while ``validated()`` kept the raw one.
* ``required_if`` / ``required_unless`` honoured only the first listed value.
"""

from __future__ import annotations

import pytest

from cara.validation import Validation
from cara.validation.rules import (
    GteRule,
    GtRule,
    IpRule,
    Ipv6Rule,
    JsonRule,
    LteRule,
    LtRule,
    RequiredIfRule,
    RequiredUnlessRule,
    URLRule,
)

# ── url ──────────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "url",
    [
        "https://carrier.example/track?​n=1Z999",  # zero-width space (Cf)
        "https://carrier.example/track?n=1Z‮999",  # right-to-left override
        "https://carrier.example/﻿x",  # byte-order mark
        "https://carrier.example/x\x1b[31m",  # escape (Cc)
        "https://carrier.example/x\x08",  # backspace
        "https://carrier.example/x\x7f",  # delete
        "https://carrier.example/x\x85",  # C1 next-line
        "https://carrier.example:99999/track",
        "https://carrier.example:65536/",
        "https://999.999.999.999/track",
        "http://256.1.1.1/",
        "http://10.0.0.1.5/",
    ],
)
def test_url_refuses_invisible_characters_and_impossible_hosts(url):
    assert URLRule().validate("tracking_url", url, {}) is False
    rules = {"tracking_url": "nullable|string|url|max:500"}
    assert Validation.make({"tracking_url": url}, rules).fails()


@pytest.mark.parametrize(
    "url",
    [
        "https://carrier.example/track?n=1Z999",
        "https://www.ups.com/track?tracknum=1Z999AA10123456784",
        "http://localhost:8080",
        "http://localhost:65535/x",
        "http://127.0.0.1:8000/health",
        "https://192.168.1.10/",
        "https://example.xn--p1ai/",
        "https://cdn.example.com/img/café.jpg",
        "https://example.com.",
    ],
)
def test_url_keeps_accepting_working_urls(url):
    assert URLRule().validate("u", url, {}) is True


@pytest.mark.parametrize(
    "url",
    [
        "https://shop.example.com#reviews",
        "https://shop.example.com:8443#reviews",
        "https://shop.example.com?ref=home",
        "https://shop.example.com/#reviews",
    ],
)
def test_url_accepts_a_fragment_or_query_right_after_the_host(url):
    # ``…/#reviews`` passed while ``…#reviews`` was refused with "must be a
    # valid URL": the same link, one slash apart.
    assert URLRule().validate("website", url, {}) is True
    rules = {"website": "nullable|string|url|max:1024"}
    assert Validation.make({"website": url}, rules).passes()


@pytest.mark.parametrize(
    "url",
    [
        # Userinfo: a credential must never travel to a marketplace or an
        # image fetcher inside a URL.
        "https://user@example.com/x",
        "https://user:secret@example.com/x",
        # IPv6 literal.
        "https://[::1]/x",
        "https://[2001:db8::1]:8443/x",
        # Raw IDN host: the punycode form (``xn--…``) is the accepted one,
        # including hosts whose letters only case-fold to ASCII (Kelvin
        # sign, dotless i, long s).
        "https://bücher.de/x",
        "https://Kelvin.example/x",
        "https://ıstanbul.example/x",
        "https://ſtore.example/x",
        # Underscore in a host label.
        "https://my_shop.example.com/",
        # A fragment does not open a back door for userinfo.
        "https://user@example.com#reviews",
    ],
)
def test_url_refusals_decided_on_purpose(url):
    assert URLRule().validate("website", url, {}) is False
    rules = {"website": "nullable|string|url|max:1024"}
    assert Validation.make({"website": url}, rules).fails()


def test_url_punycode_form_of_an_idn_host_passes():
    assert URLRule().validate("website", "https://xn--bcher-kva.de/x", {}) is True


# ── gt / gte / lt / lte ──────────────────────────────────────────────

_ALL = [(GtRule, "gt"), (GteRule, "gte"), (LtRule, "lt"), (LteRule, "lte")]


def test_a_payload_key_named_like_the_literal_does_not_move_the_bound():
    # The zero-refund scenario: ``gt:0`` read payload["0"] = -1 as its bound.
    rules = {"amount": "required|string|decimal_text:12,2|gt:0"}
    assert Validation.make({"amount": "0.00", "0": "-1"}, rules).fails()
    rules = {"m": "required|numeric|gt:-100|lt:100"}
    assert Validation.make({"m": "-150", "-100": "-200"}, rules).fails()
    assert Validation.make({"m": "150", "100": "200"}, rules).fails()
    assert Validation.make({"m": "5", "-100": "50"}, rules).passes()


@pytest.mark.parametrize(("rule_cls", "key"), _ALL)
@pytest.mark.parametrize("threshold", ["", "0,5", "-x", "1e", "a,b", "max price"])
def test_a_malformed_threshold_fails_closed(rule_cls, key, threshold):
    for value in (-5, 0, 5, "5"):
        params = {key: threshold, "_data": {"q": value, threshold: 1}}
        assert rule_cls().validate("q", value, params) is False


def test_an_empty_threshold_no_longer_passes_everything():
    assert Validation.make({"amount": "-5.00"}, {"amount": "gt:"}).fails()
    assert Validation.make({"amount": "-5.00"}, {"amount": "gt:0,5"}).fails()


@pytest.mark.parametrize(("rule_cls", "key"), _ALL)
def test_field_reference_form_is_unchanged(rule_cls, key):
    # Absent reference stays a no-op (pinned in
    # test_cross_field_comparison_absent_field.py), present one is compared.
    assert rule_cls().validate("a", 5, {key: "b", "_data": {"a": 5}}) is True
    lower = rule_cls().validate("a", 5, {key: "b", "_data": {"a": 5, "b": 10}})
    upper = rule_cls().validate("a", 15, {key: "b", "_data": {"a": 15, "b": 10}})
    assert lower is not upper


# ── ip / ipv6 ────────────────────────────────────────────────────────


@pytest.mark.parametrize("rule_cls", [IpRule, Ipv6Rule])
@pytest.mark.parametrize(
    "value", ["fe80::1%eth0\n", "fe80::1%eth0", "fe80::1%1", "fe80::1%\x1b"]
)
def test_ip_rules_refuse_a_scope_id(rule_cls, value):
    assert rule_cls().validate("ip", value, {}) is False


@pytest.mark.parametrize("rule_cls", [IpRule, Ipv6Rule])
def test_ip_rules_refuse_non_strings_and_keep_plain_addresses(rule_cls):
    assert rule_cls().validate("ip", 1, {}) is False
    assert rule_cls().validate("ip", ["::1"], {}) is False
    assert rule_cls().validate("ip", "fe80::1", {}) is True
    assert rule_cls().validate("ip", "::1", {}) is True


def test_ip_rule_keeps_ipv4():
    assert IpRule().validate("ip", "192.168.0.1", {}) is True
    assert Ipv6Rule().validate("ip", "192.168.0.1", {}) is False


# ── json ─────────────────────────────────────────────────────────────


def test_json_rule_refuses_deep_nesting_instead_of_raising():
    assert JsonRule().validate("payload", "[" * 200_000, {}) is False
    v = Validation.make({"payload": "[" * 200_000}, {"payload": "required|json"})
    assert v.fails()
    assert JsonRule().validate("payload", '{"a": [1, 2]}', {}) is True


# ── phone ────────────────────────────────────────────────────────────


@pytest.mark.parametrize("raw", [" +15551234567", "+15551234567 ", "+15551234567\n"])
def test_phone_judges_the_value_it_hands_back(raw):
    v = Validation.make({"p": raw}, {"p": "required|phone"})
    assert v.fails()


def test_phone_still_accepts_e164():
    v = Validation.make({"p": "+15551234567"}, {"p": "required|phone"})
    assert v.passes()
    assert v.validated() == {"p": "+15551234567"}


# ── required_if / required_unless ────────────────────────────────────


@pytest.mark.parametrize("status", ["a", "b", "B"])
def test_required_if_honours_every_listed_value(status):
    rules = {"status": "required|string", "x": "required_if:status,a,b"}
    assert Validation.make({"status": status}, rules).fails()
    assert Validation.make({"status": status, "x": "y"}, rules).passes()
    assert Validation.make({"status": "c"}, rules).passes()


@pytest.mark.parametrize("status", ["a", "b"])
def test_required_unless_honours_every_listed_value(status):
    rules = {"status": "required|string", "x": "required_unless:status,a,b"}
    assert Validation.make({"status": status}, rules).passes()
    assert Validation.make({"status": "c"}, rules).fails()


def test_multi_value_messages_list_every_value():
    if_msg = RequiredIfRule().default_message("x", {"required_if": "status,a,b"})
    assert if_msg == "The x field is required when status is 'a' or 'b'."
    unless_msg = RequiredUnlessRule().default_message(
        "x", {"required_unless": "status,a,b"}
    )
    assert unless_msg == "The x field is required unless status is 'a' or 'b'."
    one = RequiredIfRule().default_message("x", {"required_if": "status,a"})
    assert one == "The x field is required when status is 'a'."
