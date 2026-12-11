"""An annotated payload (``payload: dict = {...}``) is read like a plain one.

The extractor took the literal that built the returned variable only from
``payload = {...}``. A resource that wrote ``payload: dict = {...}`` and then
attached a gated key (``payload["x"] = ...``) was documented with that one
key, CLOSED: every unconditional key of the literal (the stock page's
``on_hand``) was a key the contract said it never sends.
"""

from __future__ import annotations

from pathlib import Path

from cara.openapi import ResourceSchemaExtractor


def _schema(tmp_path: Path, source: str) -> dict:
    directory = tmp_path / "resources"
    directory.mkdir()
    (directory / "ThingResource.py").write_text(source, encoding="utf-8")
    return ResourceSchemaExtractor(directory, {}).extract()["ThingResource"]


def test_the_annotated_literal_is_the_payload(tmp_path):
    schema = _schema(
        tmp_path,
        """
class ThingResource(BaseResource):
    def to_dict(self):
        payload: dict = {"on_hand": {"units": int(self.resource["units"])}}
        if "value" in self.resource:
            payload["value"] = str(self.resource["value"])
        return payload
""",
    )
    assert set(schema["properties"]) == {"on_hand", "value"}
    assert schema["required"] == ["on_hand"]
    assert "x-fields-partial" not in schema


def test_an_annotated_dynamic_base_leaves_the_schema_open(tmp_path):
    schema = _schema(
        tmp_path,
        """
class ThingResource(BaseResource):
    def to_dict(self):
        payload: dict = self.resource.serialize()
        payload["extra"] = 1
        return payload
""",
    )
    assert schema["x-fields-partial"] is True
    assert "extra" in schema["properties"]


def test_an_annotated_local_types_the_key_it_fills(tmp_path):
    schema = _schema(
        tmp_path,
        """
class ThingResource(BaseResource):
    def to_dict(self):
        count: int = int(self.resource["count"])
        return {"count": count}
""",
    )
    assert schema["properties"]["count"] == {"type": "integer"}
