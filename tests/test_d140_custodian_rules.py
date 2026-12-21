"""Synthetic custody and date counterexamples. No external calls or real ledgers."""
from __future__ import annotations

import hashlib
import io
import struct
import tarfile
import zlib
from collections import Counter
from types import SimpleNamespace

import pytest

from creeperman.d140 import custodian_rules as rules, drum_graph
from creeperman.extract import extract
from creeperman.sources import parse_cdxj_line

CATALOGUE = "https://web.archive.org/web/20111202110112id_/http://pandora.nla.gov.au:80/tep/12"
PWA = "https://raw.githubusercontent.com/arquivo/TestCollection/master/vid-url-timestamp.csv"
CMU = "https://www.cs.cmu.edu/afs/cs.cmu.edu/project/theo-20/www/data/webkb-data.gtar.gz"
DRUM = ("https://web.archive.org/web/20200109191049id_/"
        "http://conservancy.umn.edu/bitstream/11299/200445/1/EARLYWEB_1996_2000_part01.tar")
INSTANCE = "http://pandora.nla.gov.au/pan/12/19991201-0304/Site.com/news"
ITEM = f'<td>Archived <a href="{INSTANCE}">01 Dec 1999 03:04</a></td>'.encode()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def kw(data, url=CATALOGUE, fmt="html"):
    task = {"source_id": "test", "source_url": url, "format": fmt, "origin_family": "test",
            "input": {"sha256": sha(data), "bytes": len(data)}}
    context = SimpleNamespace(binding={"id": "a" * 64}, rule_version="synthetic-v1",
                              policy_sha256="b" * 64, tlds={"edu", "com", "au", "pt"},
                              historical_tlds={"yu": {"from_year": 1996, "through_year": 1999}})
    return {"task": task, "context": context, "reviewer": "synthetic", "location": "fixture",
            "receipt": {"sha256": sha(data), "url": url}}


def parse(data, **kwargs):
    return rules.pandora(data, source_url=kwargs.pop("source_url", CATALOGUE),
                         input_sha256=sha(data), **kwargs)


def packed(items):
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as tf:
        for name, data in items:
            meta = tarfile.TarInfo(name)
            meta.size = len(data)
            tf.addfile(meta, io.BytesIO(data))
    return out.getvalue()


def test_instance_year_is_neither_recovery_nor_subject_year():
    page = b"<p>Series 1996</p>\n" + ITEM + b'<a href="http://www.mere.com/">plain</a>'
    r, = rules.pandora_decisions(page, **kw(page))
    w = r["evidence"]["witness"]
    assert (r["hostname"], r["year"], r["parser_record_line"]) == ("site.com", 1999, 2)
    assert r["original_url"] == "http://Site.com/news"
    assert w["custody_time"] == "20111202110112" and not w["scheme_explicit"]
    assert "capture_status" not in r["evidence"]
    assert r["review_rule_id"] == rules.PANDORA_VERSION and r["source_sha256"] == sha(page)


@pytest.mark.parametrize("form,target", [
    ("nph-arch", "http://www.Site.com/"),
    ("parchive", "www.Site.com/"),
    ("pan", "https://www.Site.com/news"),
])
def test_same_entry_supports_issues_relative_paths_and_inline_markup(form, target):
    path = "pan/12/20000229-0015" if form == "pan" else f"{form}/2000/S2000-Feb-29"
    page = f'<td><li><a href="/{path}/{target}">1998 issue</a></li> archived\n<b>29 Feb 2000</b></td>'.encode()
    r, = parse(page, source_url="https://pandora.nla.gov.au/tep/12/")
    assert (r["hostname"], r["year"], r["witness"]["locator_format"]) == ("www.site.com", 2000, form)
    assert r["witness"]["custody_time"] is None


@pytest.mark.parametrize("old,new", [
    (b"19991201", b"19991202"), (b"19991201", b"19990229"), (b"0304", b"2500"),
    (b"/pan/12/", b"/pan/120/"), (b"Archived", b"Published"),
    (b"pandora.nla.gov.au", b"pandora.nla.gov.au.bad.com"),
    (b"Site.com/news", b"foo/article.pdf"), (b"Site.com/news", b"ftp://ftp.site.com/file"),
    (b"Site.com/news", b"Site.com@other.com/news"), (b"Site.com/news", b"index.html"),
    (b"Site.com/news", b"bad.com/../site.com"), (b"href=", b'href="/wrong" href='),
    (b"01 Dec 1999", b"01 Dec 1999 and 01 Dec 1998"), (b"01 Dec 1999", b"no date"),
])
def test_conflicts_and_unsupported_subjects_do_not_fall_through(old, new):
    assert parse(ITEM.replace(old, new)) == []


@pytest.mark.parametrize("source", [
    CATALOGUE.replace("web.archive.org", "web.archive.org.bad.com"),
    CATALOGUE.replace("id_/", "/"), CATALOGUE.replace("pandora.nla", "bad.nla"),
    CATALOGUE + "?url=bad", CATALOGUE.replace(":80/", ":1234/"),
])
def test_unapproved_catalogue_origin(source):
    with pytest.raises(ValueError):
        parse(ITEM, source_url=source)


def test_recovery_precedes_observation_no_inherited_dates():
    assert parse(ITEM, source_url=CATALOGUE.replace("20111202", "19980101")) == []
    assert parse(ITEM.replace(b"1999", b"2004")) == []
    assert parse(b"<script>" + ITEM + b"</script>") == []
    assert parse(b"<td>Archived </td>" + ITEM.replace(b"Archived", b"")) == []
    with pytest.raises(ValueError):
        parse(ITEM, tep="4")
    with pytest.raises(ValueError):
        rules.pandora_decisions(b"x" + ITEM, **kw(ITEM))
    with pytest.raises(ValueError):
        rules.pandora_decisions(ITEM.replace(b"1999", b"1998"), **kw(ITEM))


def test_decision_binds_policy_hostname_and_provenance():
    valid = ITEM.replace(b"Site.com", b"Site.yu")
    assert len(rules.pandora_decisions(valid, **kw(valid))) == 1
    invalid = valid.replace(b"1999", b"2000")
    assert not rules.pandora_decisions(invalid, **kw(invalid))
    data = ITEM + ITEM.replace(b"Site.com", b"Other.com")
    a, b = rules.pandora_decisions(data, **kw(data))
    assert a["evidence_id"] != b["evidence_id"]
    args = kw(ITEM)
    args["receipt"] = None
    with pytest.raises(ValueError):
        rules.pandora_decisions(ITEM, **args)


@pytest.mark.parametrize("field,value", [("sha256", "0" * 64), ("url", "https://other.com"),
                                         ("http", "404"), ("bytes", 0)])
def test_contradictory_http_receipt_is_not_a_valid_witness(field, value):
    args = kw(ITEM)
    args["receipt"][field] = value
    with pytest.raises(ValueError):
        rules.pandora_decisions(ITEM, **args)


def test_paired_date_before_link_and_negative_labels():
    page = f'<td>Archived 1999-12-01: <a href="{INSTANCE}">Issue 1997</a></td>'.encode()
    assert [r["year"] for r in parse(page)] == [1999]
    assert parse(page.replace(b"Archived", b"Not archived")) == []
    assert parse(ITEM.replace(b"Archived", b"Never archived")) == []
    assert parse(ITEM.replace(b"Dec", b"decxxx")) == []


def test_webkb_uses_exact_subject_http_date_and_ignores_link_year():
    first = b"Date: Sun, 15 Dec 1996 05:12:00 GMT\r\n"
    body = b'Last-Modified: Thu, 01 Jun 1995 00:00:00 GMT\r\nContent-Type: text/html\r\n\r\n<a href="http://target.com/">target</a>'
    data = packed([("webkb/misc/http:^^Site.com^abc", first + body),
                   ("webkb/misc/http:^^undated.com^index.html", body),
                   ("webkb/misc/http:^^ambiguous.com^index.html", first + first + body)])
    rows = list(rules.webkb_decisions(data, **kw(data, CMU, "webkb-tar")))
    assert [(r["hostname"], r["year"]) for r in rows] == [("site.com", 1996)]
    assert rows[0]["evidence_type"] == "reviewed_original_material"


def test_arquivo_original_url_timestamp_with_documented_subcollection_only():
    data = (b"id1index5,http://WWW.site.pt/,1998-12-12 01:38:52\n"
            b"id2index1,http://converted.pt/,1996-10-13 01:38:52\n"
            b"id3index5,pt)surt,1998-12-12 01:38:52\n"
            b"id4index5,http://bad.pt/,1999-02-29 01:38:52\n"
            b"id5index5,http://late.pt/,2002-03-11 01:38:52\n")
    assert len(list(rules.arquivo_rows(data, input_sha256=sha(data)))) == 2
    rows = list(rules.arquivo_decisions(data, **kw(data, PWA), capture_indexes={5: "fixture provenance"}))
    assert [(r["hostname"], r["year"]) for r in rows] == [("www.site.pt", 1998)]
    assert not list(rules.arquivo_decisions(data, **kw(data, PWA), capture_indexes={}))
    with pytest.raises(ValueError):
        list(rules.arquivo_decisions(data, **kw(data, PWA.replace("arquivo/", "fake/")), capture_indexes={}))


def test_old_native_profiles_keep_bound_source_and_reject_role_or_timestamp_drift():
    data = b"1999|source.com|target.com\t3\n"
    args = kw(data, "https://archive.com/link", "jisc")
    reviewer = args.pop("reviewer")
    rule = {"id": "old", "profile": "dated_web_graph", "reviewer": reviewer,
            "date_semantics": "source_capture_year", "date_locator": "column 1", "reason": "dated",
            "input_sha256": sha(data), "graph_roles": ["target", "source"], "year_semantics": "crawl"}
    records = [r for r, _ in extract(None, "jisc", stream=io.BytesIO(data))]
    for rec in records:
        output = rules.retained_decision(record=rec, line=1, **args, rules=[rule])
        assert output["evidence_type"] == "historical_graph"
        assert not rules.retained_decision(record={**rec, "observed_year": 1997}, line=1, **args, rules=[rule])
        assert not rules.retained_decision(record=rec, line=1, **args, rules=[{**rule, "input_sha256": "0" * 64}])
    assert [r["hostname"] for r in records] == ["source.com", "target.com"]
    cdx = '- 19990405123516 {"status":"200","mime":"text/html","url":"http://source.com/"}'
    row = parse_cdxj_line(cdx, 1)
    args["task"]["format"] = "cdxj"
    rule["profile"] = "capture_index"
    assert rules.retained_decision(record=row, line=1, **args, rules=[rule])
    assert not rules.retained_decision(record={**row, "capture_status": "404"}, line=1, **args, rules=[rule])
    assert not rules.retained_decision(record={**row, "year_evidence_for_target": False}, line=1, **args, rules=[rule])
    args["task"]["format"] = "warc"
    assert not rules.retained_decision(record=row, line=1, **args, rules=[rule])


CSV = "1996_part1/part-00001-test-c000.csv"
EDGE = b"alpha.com,www.beta.com,19970228,3,5\n"


def archive(tmp_path, body, *, cut=None, checksum=True, corrupt=False):
    name = tmp_path / "fixture.tar"
    items = []
    if checksum:
        sums = b"crc\x00" + struct.pack(">I", 16) + b"".join(
            struct.pack(">I", zlib.crc32(body[i:i + 16])) for i in range(0, len(body), 16))
        if corrupt:
            sums = sums[:8] + b"\x00\x00\x00\x00" + sums[12:]
        items.append((CSV.replace("/part", "/.part") + ".crc", sums))
    data = packed(items + [(CSV, body)])
    if cut is not None:
        data = data[:data.index(body) + cut]
    name.write_bytes(data)
    return name, data


def inspect(path, data, source=DRUM):
    return drum_graph.inspect_members(path, source_url=source, input_sha256=sha(data), input_bytes=len(data))


def test_drum_graph_native_endpoints_no_synthetic_www_and_no_tar_year(tmp_path):
    body = EDGE * 2 + b"bare,alpha.com,19980304,1,2\n" + b"new.com,old.com,20010203,1,9\n"
    path, data = archive(tmp_path, body)
    rows = list(drum_graph.drum_decisions(path, **kw(data, DRUM)))
    assert [(r["hostname"], r["year"]) for r in rows] == [
        ("alpha.com", 1997), ("www.beta.com", 1997), ("alpha.com", 1998),
        ("new.com", 2001), ("old.com", 2001)]
    assert rows[0]["evidence_id"] != rows[1]["evidence_id"]
    for r in rows:
        w = r["evidence"]["witness"]
        assert r["evidence_type"] == "historical_graph" and r["original_url"] is None
        assert w["recovery_url"] == DRUM and w["custody_time"] == "20200109191049"
        raw = bytes.fromhex(w["row_hex"])
        assert sha(raw) == w["row_sha256"]
        assert data[w["archive_offset"]:][:len(raw)] == raw
    wanted = {("www.alpha.com", 1997), ("alpha.com", 1998)}
    selected = list(drum_graph.drum_decisions(path, **kw(data, DRUM), wanted=wanted))
    assert len(selected) == 1 and selected[0]["evidence"]["graph_role"] == "target"


def test_drum_filters_impossible_calendar_scope_and_schema(tmp_path):
    body = (EDGE + EDGE.replace(b"0228", b"0229") + EDGE.replace(b"1997", b"2036")
            + EDGE.replace(b",3,5", b",0,5") + b"bad,row\n" + b"x.com,y.com,1997,1,2\n")
    path, data = archive(tmp_path, body, checksum=False)
    stats = Counter()
    inv = inspect(path, data)
    assert len(list(drum_graph.iter_edges(inv, inv.members[0], stats=stats))) == 1
    assert stats == Counter(rows=6, invalid_calendar=2, invalid_schema=2, outside_target_years=1, dated_rows=1)


def test_truncated_member_only_uses_verified_complete_lines(tmp_path):
    path, data = archive(tmp_path, EDGE * 5, cut=2 * len(EDGE) + 13)
    inv = inspect(path, data)
    m, = inv.members
    assert m.partial and m.csv_bytes == 2 * len(EDGE)
    assert m.crc["verified_blocks"] * 16 == m.verified_bytes
    assert m.csv_sha256 == sha(EDGE * 2)
    assert [e.line for e in drum_graph.iter_edges(inv, m)] == [1, 2]
    path.write_bytes(data + b"x")
    with pytest.raises(ValueError):
        list(drum_graph.iter_edges(inv, m))


@pytest.mark.parametrize("opts", [{"cut": 50, "checksum": False}, {"cut": 50, "corrupt": True}, {"corrupt": True}])
def test_drum_checksum_failure_and_unwitnessed_truncation_fail_closed(tmp_path, opts):
    path, data = archive(tmp_path, EDGE * 4, **opts)
    with pytest.raises(ValueError):
        inspect(path, data)


def test_drum_future_volumes_and_wrong_dataset(tmp_path):
    path, data = archive(tmp_path, EDGE)
    future = DRUM.replace("/1/EARLY", "/16/EARLY").replace("part01.tar", "part16.tar")
    assert inspect(path, data, future).members
    modern = "https://conservancy.umn.edu/bitstream/handle/11299/200445/EARLYWEB_1996_2000_part02.tar?sequence=2"
    assert inspect(path, data, modern).members
    for source in (DRUM.replace("/1/EARLY", "/8/EARLY"), DRUM.replace("200445", "200446"),
                   DRUM.replace("conservancy.umn.edu", "example.com")):
        with pytest.raises(ValueError):
            inspect(path, data, source)
    with pytest.raises(ValueError):
        inspect(path, data + b"x")
