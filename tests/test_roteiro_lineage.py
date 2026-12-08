"""Migrated ARC clocks remain leads even with a replay and 200 response metadata."""
import json

from creeperman import source_review
from creeperman.sources import parse_cdxj_line
from test_source_review import rule


ROTEIRO = "AWP-Roteiro-20090510220431-00003.arc.gz"
OTHER = "AWP-Other-20090510220431-00003.arc.gz"
INDEX = "https://arquivo.pt/datasets/cdxj/Roteiro.cdxj"
OTHER_INDEX = "https://arquivo.pt/datasets/cdxj/Other.cdxj"


def _cdxj(filename):
    payload = {"url": "http://example.org/page", "status": "200", "mime": "text/html",
               "filename": filename, "offset": "42", "length": "100"}
    return parse_cdxj_line("org,example)/page 19961211103243 " + json.dumps(payload), 7)


def test_bound_capture_index_rules_reject_migration_but_keep_cdxj_fields():
    generic = rule("capture_index")
    regular, migrated = _cdxj(OTHER), _cdxj(ROTEIRO)
    assert migrated["observed_year"] == 1996 and migrated["capture_status"] == "200"
    assert migrated["archive_filename"] == ROTEIRO and migrated["locator"] == "line:7"
    assert source_review._qualification({"source_url": INDEX}, regular, generic) is None
    assert source_review._qualification({"source_url": OTHER_INDEX}, migrated, generic) is None
    assert source_review._qualification({"source_url": OTHER_INDEX}, regular, generic) == (
        1996, "original_archive_record", "line:7", "archive_capture_timestamp")


def test_native_arc_rule_cannot_use_known_converted_arc_date():
    record = {"kind": "source_page_hint", "hostname": "example.org", "observed_year": 1996,
              "original_url": "http://example.org/page", "capture_status": 200, "locator": "arc:2",
              "time_envelope": {"source_kind": "arc", "record_type": "response",
                                "original_url": "http://example.org/page", "archive_date": "19961211103243"}}
    native = rule("native_page")
    task = {"format": "arc", "source_url": "https://arquivo.pt/fixtures/" + OTHER}
    assert source_review._qualification(task, record, native)
    assert source_review._qualification({**task, "source_url": task["source_url"].replace(OTHER, ROTEIRO)},
                                        record, native) is None
    assert source_review._qualification(
        {**task, "format": "archive-zip"}, {**record, "member_name": "batch/" + ROTEIRO}, native) is None
