"""Isolated source-shaped fixtures; counts are not production contributions."""
import hashlib
import json

from creeperman.core import canonical
from creeperman.source_execution import parse_bytes


def parse(raw, fmt):
    task = {"schema": "source-execution-v1", "source_id": "fixture-source",
            "source_url": "https://source.example.org/fixture", "origin_family": "fixture-family",
            "format": fmt, "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)}}
    manifest, output = parse_bytes(task, raw)
    return manifest, [json.loads(line) for line in output.splitlines()]


def test_profile_distinguishes_parsed_years_from_reference_only_and_qualification():
    raw = b"".join(canonical({"hostname": hostname, "original_url": "http://" + hostname + "/",
                             "observed_year": year, **extra})
                   for hostname, year, extra in (
                       ("capture.example.org", 1999, {"kind": "capture_index_hint"}),
                       ("capture.example.org", 1999, {"kind": "capture_index_hint"}),
                       ("outlink.example.org", 1998, {"kind": "html_reference", "year_evidence_for_target": False}),
                       ("undated.example.org", None, {"kind": "directory_url_undated"}),
                       ("later.example.org", 2015, {"kind": "source_page_hint"}),
                   ))
    manifest, rows = parse(raw, "observations")
    assert manifest["observation_profile"] == {
        "schema": "source-observation-profile-v1", "with_observed_year": 4,
        "without_observed_year": 1, "core_year_records": 3, "outside_core_year_records": 1,
        "explicit_reference_only_records": 1, "dated_reference_only_records": 1,
    }
    # Duplicate source rows stay duplicate counters. The explicit reference's
    # year remains available to distinguish later policy handling from loss in
    # the parser, even though it is not target website-year evidence.
    assert manifest["stats"] == {"records": 5, "observations": 5, "source_links": 0, "rejected": 0}
    assert rows[2]["record"]["observed_year"] == 1998
    assert rows[2]["record"]["year_evidence_for_target"] is False
    assert manifest["qualified_new_host_years"] is None and manifest["qualified_new_eed"] is None


def test_html_finding_aid_year_mentions_do_not_fill_observation_dates():
    raw = b'<h1>1997 web archive</h1><a href="https://data.example.org/captures.cdxj">Original index</a>'
    manifest, _ = parse(raw, "html")
    profile = manifest["observation_profile"]
    assert profile["with_observed_year"] == profile["core_year_records"] == 0
    assert profile["without_observed_year"] == profile["explicit_reference_only_records"] == 1
    assert manifest["stats"]["source_links"] == 1


def test_dmoz_and_text_observations_both_require_website_year_evidence():
    raw = b'<RDF xmlns:r="urn:r"><ExternalPage r:about="http://directory.example.org/"><date>1998</date></ExternalPage></RDF>'
    manifest, _ = parse(raw, "dmoz-rdf")
    assert manifest["observation_profile"]["without_observed_year"] == 1
    assert manifest["observation_profile"]["explicit_reference_only_records"] == 0
    assert manifest["observation_profile"]["core_year_records"] == 0
    manifest, _ = parse(b"Web archive files https://data.example.org/captures.cdxj\n", "text")
    assert manifest["stats"] == {"records": 2, "observations": 1, "source_links": 1, "rejected": 0}
    assert manifest["observation_profile"]["without_observed_year"] == 1
    assert manifest["observation_profile"]["explicit_reference_only_records"] == 1
    assert manifest["observation_profile"]["core_year_records"] == 0
