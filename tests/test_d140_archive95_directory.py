"""Synthetic, non-network archive projection and controller review."""
import copy
import hashlib
import io
import json
import tarfile
from types import SimpleNamespace

import pytest

from creeperman.d140 import archive95_directory as ar
from creeperman.d140.common import fingerprint, wire


PATH = "archive-b/bl3/index.shtml"
URL = "http://www.town.com/"
PAGE = (b"<title>NetControl.net Archive of ::Town</title>"
        b'<body>Archived Pages from 20th Century!!<center><br>File not found.<br>'
        b'<a href="http://www.town.com/shop">Store</a>'
        b'<a href="https://partner.org">Another site</a>')
STAMP = 854074740000


def entry(**extra):
    return dict({"url": URL, "path": PATH, "archived": STAMP, "modified": 978307200000,
                 "warn": False, "skip": False, "broken": False, "error": False}, **extra)


def manifest(monkeypatch, records):
    raw = json.dumps(records).encode()
    monkeypatch.setattr(ar, "INDEXES", {"netcontrol": ("NetControl Archived Pages", ar._sha(raw))})
    return raw


def release(tmp_path, monkeypatch):
    source = wire({"netcontrol": {"type": "Web Archive", "title": "NetControl Archived Pages",
                                  "archiveDate": "~1996", "publishDate": "1999"}})
    archive = tmp_path / ar.NAME
    with tarfile.open(archive, "w:gz") as container:
        for name, raw in [("input/sources.json", source),
                          ("input/archives/netcontrol.json", manifest(monkeypatch, [entry()])),
                          ("input/archives/netcontrol/" + PATH, PAGE)]:
            m = tarfile.TarInfo(name)
            m.mtime, m.size = 978307200, len(raw)
            container.addfile(m, io.BytesIO(raw))
    data = archive.read_bytes()
    monkeypatch.setattr(ar, "SIZE", len(data))
    monkeypatch.setattr(ar, "BODY", ar._sha(data))
    monkeypatch.setattr(ar, "SHA1", hashlib.sha1(data, usedforsecurity=False).hexdigest())
    monkeypatch.setattr(ar, "SOURCES", ar._sha(source))
    rows = ar.inspect(archive)
    assert len(rows) == 1
    monkeypatch.setattr(ar, "FIELDS", fingerprint(sorted(map(fingerprint, rows))))
    metadata = wire({"metadata": {"identifier": ar.ITEM}, "files": [
        {"name": ar.NAME, "source": "original", "sha1": ar.SHA1, "size": str(ar.SIZE)}]})
    ticket = "metadata:" + ar.ITEM
    inspection = dict(url=ar.METADATA, code=200, id="9" * 32, at=123.5, tep=ticket, bytes=len(metadata),
                      scope=fingerprint([ar.catalog_copies.VER, ticket, ar.METADATA]), state="received",
                      cost=dict(requests=1, bytes=len(metadata), last_status=200, unknown=False),
                      sha256=ar._sha(metadata))
    return archive, metadata, inspection


def kwargs(metadata, inspection):
    context = SimpleNamespace(binding={"id": "a" * 64}, rule_version="synthetic-v1", policy_sha256="b" * 64,
                              tlds={"com", "org"}, historical_tlds={})
    task = dict(source_id="test-source", source_url=ar.URL, origin_family="archive95-directory", format="tar",
                input=dict(sha256=ar.BODY, bytes=ar.SIZE))
    return dict(receipt=ar.receipt(metadata, inspection), task=task, context=context, reviewer="synthetic",
                location="sha256:" + ar.BODY)


def test_selected_real_tar_member_uses_only_the_indexed_host_and_year(tmp_path, monkeypatch):
    path, metadata, inspected = release(tmp_path, monkeypatch)
    proof, cert = ar.extract(path, metadata, inspected, wanted={("www.town.com", 1997)})
    [row] = ar.decisions(proof, cert, **kwargs(metadata, inspected))
    assert row["year"] == 1997 and row["hostname"] == "www.town.com"
    assert row["source_sha256"] == ar.BODY and row["source_url"] == ar.URL
    assert row["record_locator"] == "input/archives/netcontrol.json#/0"
    assert row["evidence"]["witness"]["page_sha256"] == ar._sha(PAGE)
    assert row["evidence"]["witness"]["row_archived_ms"] == STAMP
    assert row["original_url"] == URL and "http" not in row["verification_receipt"]
    with pytest.raises(ValueError):
        ar.extract(path, metadata, inspected, wanted={("partner.org", 1997)})


@pytest.mark.parametrize("change", [
    {"archived": None}, {"archived": 978307200}, {"archived": True}, {"archived": 1388534400000},
    {"archived": "854074740000"}, {"warn": True}, {"skip": True}, {"broken": True}, {"error": True},
    {"url": "http://town.com/"}, {"url": "ftp://www.town.com/"}, {"path": "../index.shtml"},
])
def test_no_date_substitution_or_alias_inference(monkeypatch, change):
    raw = manifest(monkeypatch, [entry(**change)])
    pages = {"input/archives/netcontrol/" + PATH: ar._page(PAGE, 267)}
    assert list(ar._fields("netcontrol", raw, 13, pages)) == []


@pytest.mark.parametrize("conflict", [
    b"since January 7, 1998",
    b"Last Updated:&nbsp;<!--webbot bot=Timestamp -->Monday,\r\nJanuary 19, 1998",
    b'<img alt="A title is copyright 1998 Some Publisher">',
])
def test_inconsistent_archive_date_is_not_rewritten(monkeypatch, conflict):
    raw = manifest(monkeypatch, [entry()])
    pages = {"input/archives/netcontrol/" + PATH: ar._page(PAGE + conflict, 72)}
    assert list(ar._fields("netcontrol", raw, 13, pages)) == []


def test_failed_page_and_unrelated_outbound_link_are_not_corroboration():
    assert not ar._page(PAGE.replace(b"::Town", b"::404 Not Found"), 72)
    assert ar._page(PAGE + b" Over 2000 products", 72)["latest"] == 0
    assert not ar._page(b"<title>A</title> www.town.com", 72)


def test_inventory_rechecks_and_hashes_are_not_interchangeable(tmp_path, monkeypatch):
    path, metadata, inspection = release(tmp_path, monkeypatch)
    for update in ({"state": "prior"}, {"code": 206}, {"sha256": "e" * 64},
                   {"tep": "metadata:elsewhere"}, {"scope": "f" * 64}, {"bytes": 32}):
        with pytest.raises(ValueError):
            ar.receipt(metadata, dict(inspection, **update))
    doc = json.loads(metadata)
    doc["files"][0]["sha1"] = "a" * 40
    modified = wire(doc)
    with pytest.raises(ValueError):
        ar.receipt(modified, dict(inspection, sha256=ar._sha(modified), bytes=len(modified)))
    monkeypatch.setattr(ar, "BODY", "e" * 64)
    with pytest.raises(ValueError):
        ar.inspect(path)


def test_packet_rejects_forged_entry_even_after_rehashing_selection(tmp_path, monkeypatch):
    fixture = release(tmp_path, monkeypatch)
    proof, cert = ar.extract(*fixture)
    options = kwargs(*fixture[1:])
    for field, bad in (("year", 1998), ("hostname", "partner.org"), ("page_offset", 7),
                       ("row_archived_ms", 978307200000), ("original_url", "http://partner.org/")):
        other = copy.deepcopy(proof)
        other["rows"][0][field] = bad
        with pytest.raises(ValueError):
            list(ar.decisions(other, dict(cert, selection=fingerprint(other)), **options))
        with pytest.raises(ValueError):
            list(ar.decisions(other, dict(cert, selection=fingerprint(other),
                                         fields=[fingerprint(other["rows"][0])]), **options))
    with pytest.raises(ValueError):
        list(ar.decisions(proof, dict(cert, lookup=dict(cert["lookup"], code=503)), **options))
    with pytest.raises(ValueError):
        list(ar.decisions(proof, cert, **{**options, "receipt": dict(options["receipt"], http=200)}))
