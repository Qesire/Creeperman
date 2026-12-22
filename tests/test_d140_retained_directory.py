"""Local-only directory capture selection, worker admission and original replay."""
from __future__ import annotations

import base64
from collections import Counter
from datetime import datetime, timezone
from email.utils import format_datetime
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
from urllib.parse import urlencode

import pytest

from creeperman.d140 import protocol
from creeperman.d140 import retained_directory as rd


STAMP = "19991231235959"
ORIG = "http://www.dmoz.org:80/Arts/Music/Local/"
PAGE = b"""<html><title>Open Directory - Arts: Music: Local</title><body>
<a href="http://nav.example.com">Navigation</a>
<hr><ul><li><a href="http://www.venue.example.com/">Venue &amp; Music</a>
     More from <a href="http://reference.example.com/">Reference</a>
<li><a href="ftp://files.example.com/">Files</a>
<li><a href="https://second.example.org/site"><b>Other</b></a>
<li><a href="/Arts/A/">Subcategory</a><li><a href="http://dmoz.org/">Self</a>
<li>Comment <a href="http://aside.example.com">Referral</a></ul>
<!-- <hr><ul><li><a href="http://comment.example.org">link</a></ul> -->
<script>var a='<hr><ul><li><a href="http://code.example.org">link</a></ul>'</script>
<nav><hr><ul><li><a href="http://news.example.com/">News</a></ul></nav>
<hr><ul class="nav"><li><a href="http://nav2.example.com">Next</a></ul>
<footer><a href="http://footer.example.com">Copyright 2014</a></footer>
</body></html>"""


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def sha1(raw):
    return base64.b32encode(hashlib.sha1(raw).digest()).decode("ascii")


def row(original=ORIG, stamp=STAMP, payload=PAGE):
    return [stamp, original, "200", "text/html", sha1(payload), "2600"]


def index(*rows, target="dmoz.org/Arts/*", **params):
    values = {"url": target, "from": "1999", "to": "2001", "collapse": "urlkey",
              "fl": ",".join(rd.INDEX_FIELDS), "output": "json"}
    values.update(params)
    url = "https://web.archive.org/cdx/search/cdx?" + urlencode(values)
    raw = json.dumps([rd.INDEX_FIELDS, *rows, [], ["next-cursor"]]).encode()
    return raw, dict(status=200, exit=0, sha256=sha(raw), n=len(raw), url=url)


def find(*rows, **kw):
    body, receipt = index(*rows, **kw)
    return list(rd.index_rows(body, receipt, expected_sha256=sha(body)))


def stamp_date(stamp=STAMP):
    return format_datetime(datetime.strptime(stamp, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc), usegmt=True)


def header_pairs(original=ORIG, stamp=STAMP):
    return [("Link", "<" + original + '>; rel="original", <http://archive.org/>; rel="timegate"'),
            ("Content-Type", "text/html; charset=iso-8859-1"), ("Memento-Datetime", stamp_date(stamp)),
            ("Date", "Tue, 01 Jan 2030 00:00:00 GMT"), ("Set-Cookie", "ignore-me")]


def raw_headers(pairs):
    return ("HTTP/1.1 200 Connection established\r\n\r\nHTTP/1.1 200 OK\r\n"
            + "".join(k + ": " + v + "\r\n" for k, v in pairs) + "\r\n").encode("ascii")


def proof(item, page=PAGE, pairs=None, *, raw=None, **updates):
    headers = raw or raw_headers(header_pairs(item["original"], item["stamp"]) if pairs is None else pairs)
    receipt = dict(code=200, url=item["replay_url"], bytes=len(page), state="received", sha256=sha(page))
    receipt.update(updates)
    return rd.review_page(item, page, receipt, headers, expected_sha256=sha(page), headers_sha256=sha(headers))


def test_native_route_and_original_proof():
    raw, receipt = index(row())
    item, = rd.index_rows(raw, receipt, expected_sha256=sha(raw))
    assert item["original"] == ORIG and item["data_row"] == 1
    assert item["canonical"] == "http://www.dmoz.org/Arts/Music/Local/"
    task = rd.worker_task(item, data_kind="synthetic_fixture")
    protocol.validate_task(task, executing=True)
    assert task["source_url"] == item["replay_url"] and task["provider"] == rd.PROVIDER
    assert task["input"] == dict(sha256=None, bytes=None)
    assert task["capabilities"] == ["html"] and task["action"] == "consume"
    assert task["provenance"]["source_locator"] == "cdx:" + sha(raw) + ":row:1"
    headers = raw_headers(header_pairs())
    page_receipt = dict(status=200, exit=0, n=len(PAGE), sha256=sha(PAGE),
                        url="https://web.archive.org/web/" + STAMP + "id_/" + ORIG)
    args = dict(index_body=raw, index_receipt=receipt, index_sha256=sha(raw), expected_sha256=sha(PAGE),
                body=PAGE, receipt=page_receipt, headers=headers, headers_sha256=sha(headers), task=task)
    report = rd.verify_capture(item, **args)
    assert report["year"] == 1999 and report["year_basis"] == "directory_memento"
    assert report["body_binding"] == "indexed_digest"
    assert [r["hostname"] for r in report["rows"]] == ["www.venue.example.com", "second.example.org"]
    assert report["rows"][0]["label"] == "Venue & Music"
    for field in report["rows"]:
        start = field["byte_offset"]
        assert sha(PAGE[start:start+field["field_bytes"]]) == field["field_sha256"]
        assert not {"capture_timestamp", "validation_status", "approval"}.intersection(field)
    for key in ("index_sha256", "expected_sha256", "headers_sha256"):
        with pytest.raises(ValueError):
            rd.verify_capture(item, **{**args, key: "0"*64})
    with pytest.raises(ValueError):
        rd.verify_capture(dict(item, indexed_digest="A"*32), **args)
    with pytest.raises(ValueError):
        rd.verify_capture(item, **dict(args, task=dict(task, source_url="https://example.org/")))


def test_exact_capture_dedup_and_previous_scope():
    variants = [row(), row(ORIG.replace(":80", "")), row(ORIG.replace("www.", ""), payload=b"different"),
                row(ORIG.replace("Local", "Alias")), row(stamp="20000101000000")]
    values = find(*variants)
    a, b, c, d, e = values
    assert a["key"] == b["key"] != c["key"]
    assert rd.worker_task(a)["object_identity"] == rd.worker_task(b)["object_identity"]
    assert rd.replay_key("https://web.archive.org/web/" + STAMP + "id_/" + ORIG) == a["key"]
    assert list(rd.select(values)) == [a, c, e]
    assert list(rd.select(values, excluded=[a["key"]])) == [c, e]
    assert list(rd.select(values, exclude_digests=[(1999, c["indexed_digest"])])) == [a, e]
    assert list(rd.select(values, limit=1)) == [a]
    assert list(rd.select(values, limit=0)) == []
    assert rd.capture_key(ORIG.replace("Local", "local"), STAMP) != a["key"]


@pytest.mark.parametrize("param", [{"from": "1990"}, {"to": "2014"}, {"fl": "original"},
                                   {"target": "dmoz.org/*"}, {"target": "example.com/Arts/*"},
                                   {"target": "dmoz.org/Arts/"}, {"output": "text"}, {"filter": "x"}])
def test_no_generic_or_changed_index_scope(param):
    with pytest.raises(ValueError):
        find(row(), **param)


@pytest.mark.parametrize("patch", [dict(status=503), dict(exit=28), dict(code=404), dict(complete=False),
                                   dict(final_url="https://example.com"), dict(bytes=1), dict(n=0)])
def test_incomplete_or_redirected_index(patch):
    body, receipt = index(row())
    with pytest.raises(ValueError):
        list(rd.index_rows(body, {**receipt, **patch}, expected_sha256=sha(body)))


def test_different_cdx_columns_and_sha_are_rejected():
    body, receipt = index(row())
    with pytest.raises(ValueError):
        list(rd.index_rows(body, receipt, expected_sha256="a"*64))
    with pytest.raises(ValueError):
        list(rd.index_rows(body, dict(receipt, url=receipt["url"] + "&from=2000"), expected_sha256=sha(body)))
    corrupt = body.replace(b'"timestamp"', b'"other"')
    with pytest.raises(ValueError):
        list(rd.index_rows(corrupt, dict(receipt, sha256=sha(corrupt)), expected_sha256=sha(corrupt)))


@pytest.mark.parametrize("bad", ["http://www.dmoz.org.example.org/Arts/A/", "https://www.dmoz.org:80/Arts/",
                                 "https://www.dmoz.org@evil.example/Arts/", "http://user@dmoz.org/Arts/",
                                 "http://dmoz.org/Arts/%2e%2e/Other/", "http://dmoz.org/Arts/A%2FB/",
                                 "http://dmoz.org/Arts/A%252FB/", "http://dmoz.org/Arts/A%0dB/",
                                 "http://dmoz.org/Arts/A?x=1", "http://dmoz.org/Arts/#frag",
                                 "http://dmoz.org/Arts/A B/", "ftp://dmoz.org/Arts/A/",
                                 "http://dmoz.org/Arts//A/", "http://dmoz.org/Arts/A%G1/"])
def test_noncanonical_captures_never_become_tasks(bad):
    assert not find(row(bad))
    with pytest.raises(ValueError):
        rd.capture_key(bad, STAMP)


def test_capture_clocks_status_host_and_cdx_quality():
    invalid = []
    for pos, value in [(0, "20010230000000"), (0, "20140912130000"), (0, "19980101000000"),
                       (1, ORIG.replace("Arts", "Computers")), (2, "301"), (3, "image/gif"),
                       (4, "-"), (5, "0"), (5, "not decimal")]:
        bad = row()
        bad[pos] = value
        invalid.append(bad)
    only, = find(*invalid, row())
    assert only["data_row"] == len(invalid) + 1
    with pytest.raises(ValueError):
        rd.worker_task(dict(only, year=2000))
    with pytest.raises(ValueError):
        rd.worker_task(dict(only, replay_url="https://web.archive.org/web/" + STAMP + "id_/http://other.example/"))



def test_minimal_header_proof_keeps_no_transport_secrets():
    item, = find(row())
    raw = rd.header_proof(200, header_pairs())
    assert b"ignore-me" not in raw and b"2030" not in raw and b"archive.org" not in raw
    assert proof(item, raw=raw)["header_proof"]["stamp"] == STAMP
    with pytest.raises(ValueError):
        rd.header_proof(302, header_pairs())
    with pytest.raises(ValueError):
        proof(item, raw=raw + b"\n")
    with pytest.raises(ValueError):
        proof(item, raw=raw_headers(header_pairs()).replace(b"200 OK", b"404 Not Found"))
    with pytest.raises(ValueError):
        proof(item, raw=b"HTTP/1.1 302 Redirect\r\n\r\n" + raw_headers(header_pairs()))


@pytest.mark.parametrize("change", [
    [("Link", '<http://other.example/>; rel="original"')],
    [("Memento-Datetime", stamp_date())],
    [("Content-Type", "text/html")], [("Content-Length", "1")],
    [("Content-Range", "bytes 0-10/11")], [("Content-Encoding", "gzip")],
    [("Location", "https://example.com/")], [("x-archive-wayback-runtime-error", "failure")],
])
def test_replay_headers_reject_conflicting_or_partial_responses(change):
    item, = find(row())
    with pytest.raises(ValueError):
        proof(item, pairs=header_pairs() + change)


def test_digest_alone_never_supplies_date_or_original():
    item, = find(row())
    with pytest.raises(ValueError):
        proof(item, pairs=header_pairs(ORIG.replace("www.", "")))
    with pytest.raises(ValueError):
        proof(item, pairs=header_pairs(stamp="20000101000000"))
    with pytest.raises(ValueError):
        proof(item, pairs=header_pairs()[1:])
    with pytest.raises(ValueError):
        proof(item, pairs=[p for p in header_pairs() if p[0] != "Memento-Datetime"])
    with pytest.raises(ValueError):
        proof(item, pairs=[(k, "not a date" if k == "Memento-Datetime" else v) for k, v in header_pairs()])
    with pytest.raises(ValueError):
        proof(item, url=item["replay_url"].replace(STAMP, "20000101000000"))
    with pytest.raises(ValueError):
        proof(item, state="error")
    different, = find(row(payload=b"legacy indexed bytes"))
    report = proof(different)
    assert not report["indexed_digest_match"] and report["body_binding"] == "dated_original_replay"


def test_non_ascii_original_relation_quoting_requires_indexed_payload_digest():
    original = "http://www.dmoz.org:80/Arts/Espa%f1ol/"
    pairs = header_pairs(original.replace("%f1", "%25f1"))
    item, = find(row(original))
    assert proof(item, pairs=pairs)["header_proof"]["escaped"]
    changed, = find(row(original, payload=b"other"))
    with pytest.raises(ValueError):
        proof(changed, pairs=pairs)
    with pytest.raises(ValueError):
        proof(item, pairs=header_pairs(original.replace("%f1", "%252f")))
    assert not find(row(original.replace("%f1", "%25f1")))


def test_yahoo_uses_only_explicit_drst_website_target():
    body = b"""<title>Yahoo! Regional &gt; Countries &gt; Home</title><body>
    <ul><li><a href="http://rd.yahoo.com/dir/?http://news.example.com/">News</a></ul>
    <hr size=0><ul>
    <li><a href="http://srd.yahoo.com/drst/1234/*HTTP://www.directory.example.com">Official site</a>
    <li><a href="http://srd.yahoo.com/drst/4321/*https://other.example.org/section/">Site</a>
    <li><a href="http://srd.yahoo.com/drst/123/*ftp://not.example.org">FTP</a>
    <li><a href="http://srd.yahoo.com/drst/xyz/*http://bad.example.com">Malformed</a>
    <li><a href="http://srd.yahoo.com.evil.org/drst/12/*http://fake.example.org">Fake route</a>
    <li><a href="http://srd.yahoo.com/drst/12/*http://user@hidden.example.org">User info</a>
    <li><a href="http://srd.yahoo.com/drst/12/*http://rd.yahoo.com/redirect">Nested</a>
    <li><a href="http://other.example.com">Generic link</a>
    </ul></body>"""
    original = "http://dir.yahoo.com:80/Regional/Countries/Home/"
    item, = find(row(original, payload=body), target="dir.yahoo.com/Regional/", matchType="prefix")
    report = proof(item, body)
    assert report["template"] == "yahoo-drst-list"
    assert [r["hostname"] for r in report["rows"]] == ["www.directory.example.com", "other.example.org"]
    assert report["rows"][0]["href"].startswith("http://srd.yahoo.com/")
    assert report["rows"][0]["original_url"] == "HTTP://www.directory.example.com"
    unsupported = body.replace(b"Yahoo! Regional", b"Get Local - Regional")
    assert proof(item, unsupported)["rows"] == []


def test_unidentified_template_and_duplicate_anchors_do_not_create_listings():
    item, = find(row())
    assert proof(item, PAGE.replace(b"Arts:", b"World:"))["rows"] == []
    assert proof(item, PAGE.replace(b"<hr>", b"<p>"))["rows"] == []
    assert proof(item, PAGE.replace(b"<a href=", b'<a href="http://other.example.org/" href='))["rows"] == []
    with pytest.raises(ValueError):
        proof(item, PAGE.replace(b"</body>", b""))


@pytest.mark.skipif(not os.environ.get("D140_RETAINED_DIRECTORY"), reason="local original captures not supplied")
def test_bound_original_directories():
    """Optional offline regression. Only the aggregate counts are part of this repository."""
    root = Path(os.environ["D140_RETAINED_DIRECTORY"])
    directory = root / "directory-pages-20261201"
    index_dir = root / "index-followup-20261201/net"

    def read(p):
        return json.loads(p.read_bytes())

    @lru_cache(maxsize=6)
    def by_row(key):
        index_file = index_dir / (key + ".json")
        receipt = read(index_file)
        raw = index_file.with_suffix(".body").read_bytes()
        return {v["data_row"]: v for v in rd.index_rows(raw, receipt, expected_sha256=receipt["sha256"])}

    fields = Counter()
    keys, locators = set(), set()
    for folder in (directory, directory / "targeted"):
        scopes = read(folder / "scope.json")["pages"]
        for request in read(folder / "acquisition.json")["results"]:
            n, source = request["i"], request["source"]
            item = by_row(source["request"])[source["response_row"]]
            assert item["original"] == source["capture"]["original"]
            assert item["stamp"] == source["capture"]["timestamp"]
            assert item["key"] not in locators
            locators.add(item["key"])
            task = rd.worker_task(item)
            rd.verify_task(task, item)
            p = folder / "net" / f"page-{n:02}.body"
            scope = scopes[n]
            assert read(p.with_suffix(".json")) == request["meta"]
            report = rd.review_page(item, p.read_bytes(), request["meta"], p.with_suffix(".headers").read_bytes(),
                                    expected_sha256=scope["source_body_sha256"],
                                    headers_sha256=scope["headers_sha256"])
            assert report["indexed_digest_match"] == scope["indexed_digest_match"]
            fields[report["body_binding"]] += 1
            fields[report["template"]] += 1
            fields["fields"] += len(report["rows"])
            fields["listed"] += bool(report["rows"])
            keys.update((r["hostname"], report["year"]) for r in report["rows"])
    assert len(locators) == 45 and len(keys) == 1645
    assert fields == Counter({"fields": 1931, "listed": 42, "indexed_digest": 20, "dated_original_replay": 25,
                              "dmoz-primary-list": 42, "yahoo-drst-list": 2, None: 1})

