"""Defects of the 2026-12-19 cold hunt (lane cara-http-1), each played as it lost.

* a client that drops mid-body (``http.disconnect`` before ``more_body`` went
  false) had its cut body parsed and acted on: ``qty=100`` read as ``qty=10``;
* ``Multipart/Form-Data`` (media types are case-insensitive) was routed to the
  form parser by ``all()`` and read there as no form at all;
* an upload named ``shoe..front.jpg`` was refused as a path;
* a numeric index after a named segment (``filter[tags][0]``) became an object
  key, so the same list was a list or a dict depending on its depth;
* ``FilterPipeline.cached()`` keyed a page without the base builder's
  constraints: workspace B was served workspace A's cached page;
* ``opt_int(±inf)`` raised ``OverflowError`` (a 500) where its twin
  ``opt_float`` answers None.
"""

from __future__ import annotations

import asyncio
import sqlite3
from decimal import Decimal
from typing import Any

import pytest

from cara.configuration import Configuration
from cara.eloquent import DatabaseManager
from cara.eloquent.query import QueryBuilder
from cara.eloquent.query.grammars import SQLiteGrammar
from cara.exceptions import BadRequestException
from cara.filtering.Filter import Filter
from cara.filtering.FilterPipeline import pipeline
from cara.filtering.FilterSet import FilterSet
from cara.http import Request
from cara.http.BodyLimits import BodyLimits
from cara.http.request.utils.QueryStringParser import QueryStringParser
from cara.http.resources.Serialization import opt_float, opt_int
from cara.testing.FacadeSwap import swap
from cara.testing.fakes import CacheFake


@pytest.fixture(autouse=True)
def _configuration(monkeypatch) -> None:
    monkeypatch.setattr(Configuration, "_instance", None)
    configuration = Configuration.empty()
    configuration.set("server.max_body_size", BodyLimits.DEFAULT_BODY_BYTES)
    configuration.set("server.max_file_size", BodyLimits.DEFAULT_FILE_BYTES)
    configuration.set("server.max_files", BodyLimits.DEFAULT_FILES)


def _request(messages: list[dict[str, Any]], content_type: str) -> Request:
    """A request whose ASGI ``receive`` plays ``messages`` in order."""

    pending = list(messages)

    async def receive() -> dict[str, Any]:
        if not pending:
            raise AssertionError("the body was read after the stream ended")
        return pending.pop(0)

    return Request(None).load(
        {
            "type": "http",
            "method": "POST",
            "path": "/products/p_1/images/upload",
            "query_string": b"",
            "headers": [(b"content-type", content_type.encode())],
        },
        receive,
    )


def _sent_whole(body: bytes, content_type: str) -> Request:
    return _request(
        [{"type": "http.request", "body": body, "more_body": False}], content_type
    )


def _run(coroutine: Any) -> Any:
    return asyncio.run(coroutine)


_DISCONNECT = {"type": "http.disconnect"}
_FORM = "application/x-www-form-urlencoded"


def _multipart(boundary: str, filename: str = "shoe.jpg") -> bytes:
    return (
        f"--{boundary}\r\n"
        f'Content-Disposition: form-data; name="file"; filename="{filename}"\r\n'
        "Content-Type: image/jpeg\r\n\r\n"
        "JPEGBYTES\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="is_primary"\r\n\r\n'
        "true\r\n"
        f"--{boundary}\r\n"
        'Content-Disposition: form-data; name="alt_text"\r\n\r\n'
        "Front view\r\n"
        f"--{boundary}--\r\n"
    ).encode()


# ── 02: a disconnect mid-body is a failed read, never the end of the body ──


def test_a_form_cut_by_a_disconnect_is_refused_not_read_short():
    request = _request(
        [
            {"type": "http.request", "body": b"qty=10", "more_body": True},
            _DISCONNECT,
        ],
        _FORM,
    )

    with pytest.raises(BadRequestException, match="connection closed"):
        _run(request.all())
    # The stream is gone: no later reader gets the cut bytes either.
    with pytest.raises(BadRequestException):
        _run(request.body())


def test_a_multipart_upload_cut_by_a_disconnect_keeps_no_part():
    body = _multipart("X")
    cut = body.index(b"is_primary") + 20
    request = _request(
        [
            {"type": "http.request", "body": body[:cut], "more_body": True},
            _DISCONNECT,
        ],
        "multipart/form-data; boundary=X",
    )

    with pytest.raises(BadRequestException):
        _run(request.files())
    with pytest.raises(BadRequestException):
        _run(request.all())


def test_a_body_sent_in_chunks_still_reads_whole():
    request = _request(
        [
            {"type": "http.request", "body": b"qty=1", "more_body": True},
            {"type": "http.request", "body": b"00", "more_body": False},
        ],
        _FORM,
    )

    assert _run(request.all()) == {"qty": "100"}


# ── 03: one media-type reader for every body branch ─────────────────


@pytest.mark.parametrize(
    "content_type",
    [
        "multipart/form-data; boundary=Xy",
        "Multipart/Form-Data; boundary=Xy",
        "MULTIPART/FORM-DATA ; boundary=Xy",
    ],
)
def test_multipart_parses_whatever_the_case_of_its_media_type(content_type):
    request = _sent_whole(_multipart("Xy"), content_type)

    assert _run(request.all()) == {"is_primary": "true", "alt_text": "Front view"}
    assert _run(request.files())["file"].content == b"JPEGBYTES"


def test_a_urlencoded_form_parses_whatever_the_case_of_its_media_type():
    request = _sent_whole(b"qty=100", "Application/X-WWW-Form-Urlencoded")

    assert _run(request.all()) == {"qty": "100"}


# ── 04: a filename is a label; only a path is refused ───────────────


@pytest.mark.parametrize("filename", ["shoe..front.jpg", "export..v2.csv", "a...b.png"])
def test_a_filename_with_a_double_dot_inside_is_a_name(filename):
    request = _sent_whole(_multipart("X", filename), "multipart/form-data; boundary=X")

    assert _run(request.files())["file"].filename == filename


@pytest.mark.parametrize("filename", ["..", "../shoe.jpg", "a/b.jpg", "a\\\\b.jpg"])
def test_a_filename_that_is_a_path_is_still_refused(filename):
    request = _sent_whole(_multipart("X", filename), "multipart/form-data; boundary=X")

    with pytest.raises(BadRequestException):
        _run(request.files())


# ── 05: every bracket segment is read by one rule, at any depth ──────


def _parse(query: str) -> dict:
    return QueryStringParser().parse(query)


def test_an_index_after_a_named_segment_is_a_list_position():
    assert _parse("filter[tags][0]=a&filter[tags][1]=b") == {
        "filter": {"tags": ["a", "b"]}
    }
    assert _parse("order[items][0][sku]=A&order[items][1][sku]=B") == {
        "order": {"items": [{"sku": "A"}, {"sku": "B"}]}
    }


def test_an_index_after_an_index_is_a_position_in_a_nested_list():
    assert _parse("a[0][1]=x") == {"a": [[None, "x"]]}


def test_a_trailing_append_after_an_index_keeps_the_index():
    assert _parse("a[0][]=v") == {"a": [["v"]]}
    assert _parse("tags[3000][]=v") == {"tags": {"3000": ["v"]}}


def test_a_deep_index_past_the_budget_is_still_an_object_key():
    assert _parse("filter[tags][5000]=a") == {"filter": {"tags": {"5000": "a"}}}


def test_the_urlencoded_body_reads_nested_lists_too():
    request = _sent_whole(b"order[items][0][sku]=A&order[items][1][sku]=B", _FORM)

    assert _run(request.all()) == {"order": {"items": [{"sku": "A"}, {"sku": "B"}]}}


# ── 06: a cached page is keyed by the statement it ran ──────────────


@pytest.fixture
def records(tmp_path):
    path = tmp_path / "records.sqlite"
    raw = sqlite3.connect(path)
    raw.executescript(
        """
        CREATE TABLE record (id INTEGER PRIMARY KEY, workspace_id INTEGER, name TEXT);
        INSERT INTO record (id, workspace_id, name) VALUES
            (1, 1, 'a-one'), (2, 1, 'a-two'), (3, 2, 'b-one');
        """
    )
    raw.commit()
    raw.close()
    manager = DatabaseManager("app", {"app": {"driver": "sqlite", "database": str(path)}})
    with swap("DB", manager), swap("cache", CacheFake()):
        yield path


def _workspace_records(workspace_id: int) -> QueryBuilder:
    return QueryBuilder(grammar=SQLiteGrammar, connection="app", table="record").where(
        "workspace_id", workspace_id
    )


def _names(rows) -> list[str]:
    return sorted(row["name"] if isinstance(row, dict) else row.name for row in rows)


@pytest.mark.usefixtures("records")
def test_a_cached_page_is_never_served_to_another_workspace():
    first = pipeline(_workspace_records(1)).cached("records", ttl=300)
    second = pipeline(_workspace_records(2)).cached("records", ttl=300)

    assert _names(first.get(limit=10, offset=0)) == ["a-one", "a-two"]
    assert _names(second.get(limit=10, offset=0)) == ["b-one"]
    assert first.count() == 2
    assert second.count() == 1


def test_the_same_request_still_hits_its_cached_page(records):
    first = pipeline(_workspace_records(1)).cached("records", ttl=300)
    assert _names(first.get(limit=10, offset=0)) == ["a-one", "a-two"]

    raw = sqlite3.connect(records)
    raw.execute("INSERT INTO record (id, workspace_id, name) VALUES (4, 1, 'a-new')")
    raw.commit()
    raw.close()

    again = pipeline(_workspace_records(1)).cached("records", ttl=300)
    assert _names(again.get(limit=10, offset=0)) == ["a-one", "a-two"]


class _NameFilter(Filter):
    """``name=any`` is an active filter that adds no WHERE clause."""

    name = "name"

    def validation_rules(self) -> dict[str, str]:
        return {"name": "nullable|string"}

    def parse(self, payload: dict[str, Any]) -> Any:
        return payload.get("name") or None

    def where_sql(self, value: Any, *, ctx: Any = None) -> tuple[str, list[Any]]:
        if value == "any":
            return "", []
        return "name = ?", [value]


class _RowResource:
    def __init__(self, row: dict[str, Any]) -> None:
        self._row = row

    def to_array(self) -> dict[str, Any]:
        return dict(self._row)


@pytest.mark.usefixtures("records")
def test_a_cached_page_reports_its_own_filter_state():
    """``name=any`` and no filter run the same SQL; each page envelope still
    reports the filter state of the request that asked for it."""
    filters = FilterSet([_NameFilter()])
    unfiltered = (
        pipeline(_workspace_records(1), filters=filters)
        .filter_by({})
        .cached("records", ttl=300)
    )
    any_name = (
        pipeline(_workspace_records(1), filters=filters)
        .filter_by({"name": "any"})
        .cached("records", ttl=300)
    )

    first = unfiltered.paginate(limit=10, offset=0, resource=_RowResource)
    second = any_name.paginate(limit=10, offset=0, resource=_RowResource)

    assert first["filter_state"] == {}
    assert first["cache_key"] == "no_filters"
    assert second["filter_state"] == {"name": "any"}
    assert second["cache_key"] == "name=any"
    assert _names(second["data"]) == ["a-one", "a-two"]


# ── 07: opt_int answers a non-finite number as unknown, like opt_float ──


@pytest.mark.parametrize(
    "value",
    [float("inf"), float("-inf"), float("nan"), Decimal("Infinity"), Decimal("NaN")],
)
def test_opt_int_answers_a_non_finite_number_as_unknown(value):
    assert opt_int(value) is None
    assert opt_float(value) is None


def test_opt_int_still_coerces_a_finite_number():
    assert opt_int(Decimal("12.9")) == 12
    assert opt_int("7") == 7
