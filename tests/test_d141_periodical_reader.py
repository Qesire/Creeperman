"""An authenticated V3 delivery to the prior writer still needs every check."""
from copy import deepcopy

import pytest

from creeperman.d140 import native, ocr, periodical_v3, printed_sites

WRITER = "313671c7fee7ddcb60a9501406b75c5fa0dbd7eb9b1f04ad2bc4e05b2c8bc1f4"
FLEET = "9891bcc89781ba7e0153b8bceb749329e753aec5cd9a50dbe1c625affc8066f2"


def test_verify_cross_release_grammar_without_granting_accounted_status(monkeypatch):
    monkeypatch.setattr(native, "version", lambda fmt: WRITER)
    task = dict(format="periodical", evidence_schema=native.SCHEMA, capabilities=["periodical"],
                source_id="test", origin_family="test", parser_version=FLEET)
    assert native.edition_v3(task) and native.edition_v2(task)
    assert not native.compatible(task)
    assert native.versions(["periodical"])["periodical-v3"] == WRITER
    assert not native.edition_v3(dict(task, parser_version="7"*64))
    row = dict(repair=periodical_v3.RULE, hostname="www.example.org", raw_token="www. example.org",
               year=1999, field_date="1999", source_file="x", locator="x:byte:0", byte_offset=0)
    outer = dict(ocr.record(row), source_id="test", origin_family="test")
    binding = {"input": {"bytes": 40}}
    proof = {"file": {"year": 1999}}
    ocr.verify_record(task,binding,proof,outer)
    assert not printed_sites.reference(outer)
    for patch in (dict(literal_url=None),dict(raw_token="www. other.org"),
                  dict(repair="dot-space-v1"),dict(locator="x:byte:1"),dict(byte_offset=99)):
        invalid=deepcopy(outer)
        invalid["ocr"].update(patch)
        with pytest.raises(ValueError):
            ocr.verify_record(task,binding,proof,invalid)
    with pytest.raises(ValueError):
        ocr.verify_record(task,binding,proof,dict(outer,observed_year=1999))
    monkeypatch.setattr(native,"version",lambda fmt:"9"*64)
    assert not native.edition_v3(task)
