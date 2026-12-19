"""``field.foreign(...)`` declarations: resolved like every other column name,
or refused — never dropped.

A model may name a column through its own class constant so the column has
ONE spelling shared with the repositories that query it. The column and the
index paths resolved ``self.CONSTANT``; the foreign-key path read only string
literals, so ``field.foreign(self.ORIGIN_CHANNEL_ID_COLUMN)`` became "no
foreign key" in silence: ``make:migration`` generated the table without it,
and ``migrations:check`` / ``schema:check`` read the same blind discovery and
agreed. A declaration discovery cannot read is an error, never a silent drop.
"""

from __future__ import annotations

import sys

import pytest

from cara.eloquent.migrations.ModelDeclarationRefused import ModelDeclarationRefused

from ._fixtures import write_model


def _model(foreign_chain: str, *, extra_constants: str = "") -> str:
    return f"""
        from cara.eloquent.schema import Schema

        class Shipment(Model):
            __table__ = "shipment"
            CHANNEL_COLUMN = "origin_channel_id"
            TENANT_COLUMN = "tenant_id"
            {extra_constants}

            @property
            def fields(self):
                return Schema.build(
                    lambda field: (
                        field.big_increments("id"),
                        field.unsigned_big_integer("tenant_id"),
                        field.unsigned_big_integer(self.CHANNEL_COLUMN),
                        {foreign_chain},
                    )
                )
    """


@pytest.mark.parametrize("owner", ["self", "cls", "Shipment"])
def test_scalar_foreign_key_on_a_class_constant_is_discovered(
    discoverer, tmp_path, owner
):
    chain = (
        f'field.foreign({owner}.CHANNEL_COLUMN).references("id")'
        '.on("channel").on_delete("restrict")'
    )
    info = discoverer._parse_model_file(
        write_model(tmp_path, "Shipment.py", _model(chain))
    )

    foreign_key = info["fields"]["origin_channel_id"].get("foreign_key")
    assert foreign_key is not None, "the declared foreign key was dropped"
    assert foreign_key["field"] == "origin_channel_id"
    assert foreign_key["references"] == "id"
    assert foreign_key["on"] == "channel"
    assert foreign_key["on_delete"] == "restrict"


def test_composite_foreign_key_resolves_constants_in_every_column_list(
    discoverer, tmp_path
):
    chain = (
        "field.foreign([self.CHANNEL_COLUMN, self.TENANT_COLUMN], "
        'name="shipment_channel_tenant_fk")'
        '.references(["id", self.TENANT_COLUMN]).on("channel")'
        '.on_delete("set null", columns=[self.CHANNEL_COLUMN])'
    )
    info = discoverer._parse_model_file(
        write_model(tmp_path, "Shipment.py", _model(chain))
    )

    assert info["composite_foreign_keys"] == [
        {
            "columns": ["origin_channel_id", "tenant_id"],
            "name": "shipment_channel_tenant_fk",
            "references": ["id", "tenant_id"],
            "on": "channel",
            "on_delete": "set null",
            "on_delete_columns": ["origin_channel_id"],
            "on_update": None,
        }
    ]


@pytest.mark.parametrize(
    "chain, expression",
    [
        # A name discovery cannot resolve (not a class constant of the model).
        (
            'field.foreign(CHANNEL).references("id").on("channel")',
            "field.foreign(CHANNEL)",
        ),
        # One unresolved element used to be skipped, the lists then differed in
        # length and the whole composite key vanished.
        (
            "field.foreign([self.CHANNEL_COLUMN, self.MISSING], "
            'name="shipment_channel_tenant_fk")'
            '.references(["id", "tenant_id"]).on("channel")',
            "self.MISSING",
        ),
        (
            'field.foreign(self.CHANNEL_COLUMN).references(self.MISSING).on("channel")',
            "references(self.MISSING)",
        ),
        (
            'field.foreign(self.CHANNEL_COLUMN).references("id").on("channel")'
            '.on_delete("set null", columns=[self.MISSING])',
            "on_delete('set null', columns=[self.MISSING])",
        ),
        # No referenced table: nothing to build a key from.
        (
            'field.foreign(self.CHANNEL_COLUMN).references("id")',
            "field.foreign(self.CHANNEL_COLUMN)",
        ),
        (
            'field.foreign(self.CHANNEL_COLUMN).references("id").on(TABLE)',
            "on(TABLE)",
        ),
        (
            'field.foreign(self.CHANNEL_COLUMN).references("id").on("channel")'
            ".on_delete(ACTION)",
            "on_delete(ACTION)",
        ),
        (
            "field.foreign([self.CHANNEL_COLUMN, self.TENANT_COLUMN], "
            'name="shipment_channel_tenant_fk").references(["id"]).on("channel")',
            "references(['id'])",
        ),
        # A key on a column the model never declares.
        (
            'field.foreign("parent_id").references("id").on("shipment")',
            "field.foreign('parent_id')",
        ),
    ],
)
def test_unreadable_foreign_key_declaration_fails_discovery(
    discoverer, tmp_path, chain, expression
):
    path = write_model(tmp_path, "Shipment.py", _model(chain))

    with pytest.raises(ModelDeclarationRefused) as refused:
        discoverer._parse_model_file(path)

    message = str(refused.value)
    assert message.startswith("Shipment: ")
    assert expression in message


# --------------------------------------------------------------------------
# The refusal stops the RUN. The directory scan skips a file it cannot parse
# (it may not be a model at all), and a refusal raised inside the parse used
# to be caught there too: the whole model then vanished from discovery, so
# ``make:migration --overwrite`` deleted its create-table migration and
# ``migrations:check`` saw neither model nor file and stayed green.
# --------------------------------------------------------------------------


_TYPO_CHAIN = 'field.foreign(self.CHANEL_COLUMN).references("id").on("channel")'


def _discover_from(discoverer, monkeypatch, root):
    """``discover_models()`` with the project root pointed at ``root``."""
    module = sys.modules[type(discoverer).__module__]
    monkeypatch.setattr(module, "paths", lambda _relative: str(root))
    return discoverer.discover_models()


def test_an_unreadable_foreign_key_stops_discovery_not_the_model(
    discoverer, tmp_path, monkeypatch
):
    write_model(tmp_path, "Shipment.py", _model(_TYPO_CHAIN))
    write_model(
        tmp_path,
        "Channel.py",
        'class Channel(Model):\n    __table__ = "channel"\n',
    )

    with pytest.raises(ModelDeclarationRefused) as refused:
        _discover_from(discoverer, monkeypatch, tmp_path)

    assert refused.value.model == "Shipment"
    assert "field.foreign(self.CHANEL_COLUMN)" in str(refused.value)


def test_an_unreadable_check_stops_the_scan(discoverer, tmp_path):
    write_model(
        tmp_path,
        "Shipment.py",
        _model('field.check(EXPRESSION, name="shipment_positive")'),
    )

    with pytest.raises(ModelDeclarationRefused, match=r"^Shipment: field\.check\(\)"):
        discoverer._scan_path_for_models(tmp_path)


def test_an_unresolvable_indexes_entry_stops_the_scan(discoverer, tmp_path):
    write_model(
        tmp_path,
        "Shipment.py",
        """
        class Shipment(Model):
            __table__ = "shipment"
            __indexes__ = [{"name": "shipment_idx", "up": f"CREATE INDEX {UNKNOWN}"}]
        """,
    )

    with pytest.raises(ModelDeclarationRefused, match=r"^Shipment: __indexes__"):
        discoverer._scan_path_for_models(tmp_path)


def test_a_file_that_does_not_parse_is_still_skipped(discoverer, tmp_path):
    write_model(tmp_path, "Broken.py", "def broken(:\n")
    write_model(
        tmp_path,
        "Channel.py",
        'class Channel(Model):\n    __table__ = "channel"\n',
    )

    models = discoverer._scan_path_for_models(tmp_path)

    assert [model["name"] for model in models] == ["Channel"]
