"""Discovery can select a reviewer without creating a website observation."""
import json
import sqlite3

import pytest

from creeperman import source_review
from creeperman.d140 import custodian_awards, directory_bot, material_routes as m, portfolio
from test_d140_custodian_rules import CATALOGUE, CMU, DRUM, PWA

SEARCH = m.publisher.query("Shanghai", "en")
OCR = "https://archive.org/download/powerplaymagazine-1999/May%201999_djvu.txt"
GRAPH = "https://britishlibrary.github.io/data.bl.uk/ukwa.ds.2/host-linkage/links.tsv"
CDX = "https://web.archive.org/cdx/search/cdx?url=example.org&output=json&from=1999&to=1999"
WAYBACK = "https://archive.org/wayback/available?url=http://example.org/&timestamp=2001"
DIRECTORY = "https://web.archive.org/web/20000506123456id_/http://dmoz.org/Regional/Europe/"


def test_registry_covers_the_actual_implementations():
    direct = set(custodian_awards.PROFILES) | set(directory_bot.RECIPES) | set(m.historical_review.ROUTES)
    assert set(m.ROUTES) == direct | {m.periodical_lists.RECIPE, m.retained_directory.VERSION}
    matrix = m.coverage()
    assert set(matrix) == set(portfolio.DIRECTIONS)
    assert not matrix["A1"] and not matrix["C"]
    assert set(matrix["B3"]) == {"jisc", "drum", "webwatch-hei-v1"}
    assert {key for group in matrix.values() for key in group} == set(m.ROUTES) | {
        rule["id"] for rule in source_review.adopted_review_rules({})}
    assert len(m.fixed()) == 13


@pytest.mark.parametrize("url,trial,name", [
    (SEARCH, "T2", "pastinter-v1"),
    (m.publisher.PRINT + "/url/" + "a"*24, "T2", "pastinter-v1"),
    (m.publisher.SCOUT + "1999/0219", "T3", "scout-v1"),
    (m.lsm_directory.ARCHIVE + "LSM.2001-01-02.gz", "T6", "lsm-site-v2"),
    (OCR, "T2", "powerplay-rated-sites-v1"),
    (DIRECTORY, "T6", "retained-directory-v1"),
])
def test_edition_handler_and_attribution_must_agree(url, trial, name):
    assert m.identify({"source_url": url}) == ("review_required", (name,))
    assert m.edition(url, trial) == name
    assert m.edition(url, "T7") is None


@pytest.mark.parametrize("url,name", [
    ("https://www.webarchive.org.uk/datasets/ukwa.ds.2/linkage/host-linkage.tsv.gz", "jisc"),
    (GRAPH, "jisc"), (CMU, "webkb"), (PWA, "arquivo"), (DRUM, "drum"),
    (CATALOGUE, "pandora"), ("https://pandora.nla.gov.au/tep/123", "pandora"),
    (CDX + "&showResumeKey=true", "ia-cdx-response"), (WAYBACK, "ia-wayback")
])
def test_real_authority_paths_not_generic_provider_names(url, name):
    assert m.identify({"url": url}) == ("review_required", (name,))
    assert m.edition(url, "T6") is None


@pytest.mark.parametrize("url", [
    CDX + "&fl=timestamp,original", "https://www.webarchive.org.uk/datasets/ukwa.ds.2/linkage/x.tsv.gz",
    GRAPH.replace("ds.2/host-linkage", "ds.1/classification"), GRAPH + "?mirror=1",
    PWA.replace("arquivo/", "mock/"), DRUM.replace("part01", "part02"),
    CMU.replace("cmu.edu/", "cmu.edu.example.org/"), CATALOGUE.replace("id_/", "if_/"),
    WAYBACK + "&timestamp=2000", CDX + "&showResumeKey=maybe", SEARCH + "&search_text=duplicate",
    m.publisher.SCOUT + "1999/0229", m.publisher.SCOUT + "2002/0101",
    DIRECTORY.replace("Regional", "Private"), OCR.replace("May", "%2FMay"),
    OCR.replace("powerplaymagazine-", "news-"), "https://archive.org/download/other/WWWYP.iso",
])
def test_no_transfer_of_trust_to_similar_sources(url):
    assert m.identify({"url": url, "title": "ISP Directory 1999", "year": 1999}) == ("unmapped", ())
    assert all(m.edition(url, t) is None for t in ("T2", "T3", "T6"))


def test_pinned_carrier_identity_detects_partial_and_contradictory_claims():
    for url, (name, size, hashes) in m.fixed().items():
        row = dict(source_url=url, expected_bytes=size, checksums=hashes)
        assert m.identify(row) == ("pin_match", (name,))
        assert m.identify(dict(row, checksums={})) == ("pin_required", (name,))
        assert m.identify(dict(row, input={"bytes": size - 1})) == ("conflict", (name,))
        assert m.identify(dict(row, **{k: "0" for k in hashes})) == ("conflict", (name,))
        assert m.identify(dict(row, url=url + "another")) == ("invalid", ())


def test_discovery_cli_no_sensitive_urls_duplicate_rows_or_credit(tmp_path, capsys):
    queue = tmp_path/"input.jsonl"
    urls = [CDX, SEARCH, m.publisher.PRINT + "/books", m.publisher.ARCHIVE,
            "https://archive.org/metadata/powerplaymagazine-test", "https://example.org/not-a-directory"]
    queue.write_text("".join(json.dumps({"url": url})+"\n" for url in urls))
    m.main(["--queue", str(queue), "--matches"])
    text = capsys.readouterr().out
    assert "https:" not in text and "Shanghai" not in text and "example.org" not in text
    result = json.loads(text)
    assert result["discovery_only"]
    report = result["queue"]
    assert report["rows"] == 6 and len(report["matches"]) == 5
    assert report["states"] == {"review_required": 2, "metadata_only": 3, "unmapped": 1}
    assert report["matches"][0]["recipes"] == ["ia-cdx", "ia-cdx-response"]


def test_live_db_inputs_are_read_only_and_scoped(tmp_path, capsys):
    path = tmp_path/"test.sqlite"
    with sqlite3.connect(path) as db:
        db.executescript("CREATE TABLE tasks(description,state); CREATE TABLE source_candidates(url,state);")
        db.executemany("INSERT INTO tasks VALUES(?,?)", [(json.dumps({"source_url": OCR}), state)
                                                          for state in ("READY", "LEASED", "DEFERRED", "DONE")])
        db.executemany("INSERT INTO source_candidates VALUES(?,?)", [(GRAPH, "pending"), (GRAPH, "deferred")])
    db.close()
    before = path.read_bytes()
    for flag, count, name in [("--frontier", 3, "powerplay-rated-sites-v1"), ("--catalog", 1, "jisc")]:
        m.main([flag, str(path)])
        assert json.loads(capsys.readouterr().out)["queue"]["groups"] == [
            {"recipes": [name], "count": count, "state": "review_required"}]
    assert path.read_bytes() == before

def test_origin_format_and_evidence_are_separate_checks():
    report = m.audit([dict(url="https://example.org/page", format="pdf"),
                      dict(url="https://www.webarchive.org.uk/datasets/ukwa.ds.2/linkage/"),
                      dict(url=CDX + "&fl=original,timestamp,digest,mimetype,statuscode")], matches=True)
    assert report["states"] == {"unmapped": 1, "metadata_only": 1, "review_required": 1}
    assert report["unmapped_checks"] == {"dated_pdf_directory": 1}
    assert report["matches"][-1]["recipes"] == ["ia-cdx-response"]
