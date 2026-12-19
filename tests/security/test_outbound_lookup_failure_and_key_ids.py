"""A failed DNS lookup is not a verdict; an allowlist typo is not a policy;
a download's deadline bounds its lookups; a key id is never cast.

Each test plays the losing scenario of the 2026-12-19 cold hunt
(``cara-security-2-01``, ``-02``, ``-04``, ``-05``).
"""

from __future__ import annotations

import json
import socket
import time
from importlib import import_module

import pytest

from cara.security import (
    OutboundUrlLookupFailed,
    UnsafeOutboundUrl,
    assert_outbound_url_safe,
    outbound_url_reason,
    parse_host_allowlist,
    require_signing_keyring,
    resolve_outbound_url,
    unreadable_host_allowlist_tokens,
)

pinned = import_module("cara.security.PinnedHTTPSConnection")
broker_config = import_module("cara.queues.BrokerConfig")

_SENTENCE = "hostname fcm.googleapis.com does not resolve to a public address"


def _dns_outage(*_args, **_kwargs):
    raise socket.gaierror(socket.EAI_AGAIN, "Temporary failure in name resolution")


def _answers(address: str):
    def resolve(_host, port=None, **_kwargs):
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", (address, port or 443))]

    return resolve


# --- 01: a resolver outage is "not judged", in the same words ---------------


def test_a_dns_outage_reads_the_same_but_is_typed_as_not_judged() -> None:
    url = "https://fcm.googleapis.com/fcm/send/abc"

    assert outbound_url_reason(url, resolver=_dns_outage) == _SENTENCE
    assert outbound_url_reason(url, resolver=_answers("10.0.0.5")) == _SENTENCE

    with pytest.raises(OutboundUrlLookupFailed) as outage:
        assert_outbound_url_safe(url, label="push", resolver=_dns_outage)
    assert str(outage.value) == f"push: {_SENTENCE}"
    assert isinstance(outage.value, UnsafeOutboundUrl)  # still refused
    assert isinstance(outage.value.__cause__, socket.gaierror)

    with pytest.raises(UnsafeOutboundUrl) as private:
        assert_outbound_url_safe(url, label="push", resolver=_answers("10.0.0.5"))
    assert not isinstance(private.value, OutboundUrlLookupFailed)


def test_the_pinning_lookup_types_an_outage_and_keeps_one_sentence() -> None:
    url = "https://fcm.googleapis.com/x"

    with pytest.raises(OutboundUrlLookupFailed, match=_SENTENCE):
        resolve_outbound_url(url, label="feed", resolve_dns=False, resolver=_dns_outage)
    with pytest.raises(UnsafeOutboundUrl, match=_SENTENCE) as private:
        resolve_outbound_url(
            url, label="feed", resolve_dns=False, resolver=_answers("127.0.0.1")
        )
    assert not isinstance(private.value, OutboundUrlLookupFailed)


# --- 02: an unreadable allowlist entry is named, not dropped silently -------


def test_unreadable_allowlist_tokens_are_named_as_written() -> None:
    value = "https://fcm.googleapis.com, web.push.apple.com:443,,*.notify.windows.com"

    assert unreadable_host_allowlist_tokens(value) == (
        "https://fcm.googleapis.com",
        "web.push.apple.com:443",
    )
    # The parser itself keeps its contract: it never broadens the policy.
    assert parse_host_allowlist(value) == ("*.notify.windows.com",)
    assert unreadable_host_allowlist_tokens("fcm.googleapis.com, ") == ()


# --- 04: the download deadline bounds DNS, one lookup per hop ---------------


def _ok_response():
    class _Response:
        status = 200
        headers = {"Content-Type": "text/csv", "Content-Length": "3"}

        def __init__(self) -> None:
            self._chunks = [b"a,b"]

        def read(self, _size):
            return self._chunks.pop(0) if self._chunks else b""

        def close(self) -> None:
            return None

    class _Connection:
        def close(self) -> None:
            return None

    return _Connection(), _Response()


def test_a_slow_resolver_cannot_outlast_the_download_deadline(monkeypatch) -> None:
    calls: list[tuple] = []

    def slow(host, port=None, **_kwargs):
        calls.append((host, port))
        time.sleep(1.5)
        return _answers("93.184.216.34")(host, port)

    monkeypatch.setattr(socket, "getaddrinfo", slow)
    monkeypatch.setattr(
        pinned,
        "open_pinned_https",
        lambda *_a, **_kw: pytest.fail("no connect after the deadline"),
    )
    started = time.monotonic()
    with pytest.raises(UnsafeOutboundUrl, match="feed timed out"):
        pinned.download_public_https(
            "https://slow-dns.example/feed.csv",
            max_bytes=100,
            allowed_content_types={"text/csv"},
            user_agent="cara-test",
            deadline_seconds=0.4,
            label="feed",
        )
    assert time.monotonic() - started < 1.0
    assert calls == [("slow-dns.example", 443)]


def test_each_hop_resolves_once(monkeypatch) -> None:
    calls: list[tuple] = []

    def counted(host, port=None, **_kwargs):
        calls.append((host, port))
        return _answers("93.184.216.34")(host, port)

    monkeypatch.setattr(socket, "getaddrinfo", counted)
    monkeypatch.setattr(pinned, "open_pinned_https", lambda *_a, **_kw: _ok_response())

    body = pinned.download_public_https(
        "https://cdn.example/feed.csv",
        max_bytes=100,
        allowed_content_types={"text/csv"},
        user_agent="cara-test",
        deadline_seconds=5,
        label="feed",
    )
    assert body == b"a,b"
    assert calls == [("cdn.example", 443)]


# --- 05: a signing key id is a name, never a number -------------------------

_QUEUE_KEY = "queue-signing-key-material-for-tests-" * 2
_OLD_KEY = "older-queue-signing-key-material-tests-" * 2


def test_a_non_text_key_id_is_refused_instead_of_renamed() -> None:
    with pytest.raises(RuntimeError, match="must be read as text"):
        require_signing_keyring(
            active_key_id=1,  # type: ignore[arg-type]
            active_key=_QUEUE_KEY,
            previous_keys={},
        )


def test_a_numeric_looking_key_id_survives_the_environment(monkeypatch) -> None:
    monkeypatch.setenv("QUEUE_SIGNING_KEY_ID", "02")
    monkeypatch.setenv("QUEUE_SIGNING_KEY", _QUEUE_KEY)
    monkeypatch.setenv("QUEUE_SIGNING_PREVIOUS_KEYS", json.dumps({"01": _OLD_KEY}))
    monkeypatch.setenv("APP_KEY", "")
    monkeypatch.setenv("CACHE_SIGNING_KEY", "")

    key_id, keyring = broker_config.queue_signing_keyring()

    assert key_id == "02"
    assert sorted(keyring) == ["01", "02"]

    monkeypatch.setenv("QUEUE_SIGNING_KEY_ID", "0")
    monkeypatch.setenv("QUEUE_SIGNING_PREVIOUS_KEYS", "{}")
    assert broker_config.queue_signing_keyring()[0] == "0"
