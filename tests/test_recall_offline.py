"""Only synthetic catalogue, OCR and transport data. No public or target requests."""
from contextlib import closing
import gzip
import hashlib
import json
import sqlite3
from types import SimpleNamespace

import pytest
import requests

from creeperman import recall_collection as rc, recall_offline as lane
from creeperman.recall_pace import index_first


LABELS = {b"org", b"net", b"com"}
ROOT = "https://archive.org"
TEXT = b"example.org https://EXAMPLE.org/page contact.name.com@news.net https://truncated.org_suffix/ "


def record(item):
    return dict(id=item, series="fixture", query_sha256="f"*64, doc_index=0)


class Archive:
    def __init__(self, text=TEXT, date="1999-04-03"):
        self.body = text + b" " * 2200
        self.info = dict(title="Synthetic resources", date=date)
        self.member = dict(name="Test File_djvu.txt", size=str(len(self.body)),
                           sha1=hashlib.sha1(self.body).hexdigest())
        self.doc = dict(metadata=self.info, files=[self.member])
        self.calls = []

    def __call__(self, url, limit):
        self.calls.append(url)
        if url.startswith(ROOT + "/metadata/"):
            self.info.setdefault("identifier", url.split("/")[-1])
            return lane.encode(self.doc)
        assert url == ROOT + "/download/" + self.info["identifier"] + "/Test%20File_djvu.txt"
        assert limit == len(self.body)
        return self.body


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("unexpected real HTTP call")
    monkeypatch.setattr(requests.sessions.Session, "request", forbidden)
    monkeypatch.setattr(lane.shutil, "disk_usage", lambda _: SimpleNamespace(free=20*1024**3))


def invoke(db, folder, names, get):
    return lane.run(db, folder, list(map(record, names)), LABELS, 32, 120, delay=0, get=get)


def test_literal_provenance_and_mail_privacy():
    archive = Archive(date="1999-00-00")
    archive.info["title"] = "Directory for 2004"
    meta, raw, size, n, urls = lane.source(record("fixture"), LABELS, archive)
    assert (n, urls) == (2, 1)
    assert meta["year"] == 1999 and meta["year_evidence_for_target"] is False
    assert meta["date_precision"] == "year"
    assert "publication_title_differs_from_metadata_date" in meta["flags"]
    assert size == len(archive.body) + len(lane.encode(archive.doc))
    assert meta["sha256"] == lane.sha(archive.body)
    assert meta["date_sha256"] == lane.sha(lane.encode(archive.doc))
    assert meta["catalogue_sha256"] == "f"*64 and meta["catalogue_row"] == 0
    assert b"contact.name.com" not in raw and b"truncated.org" not in raw
    rows = {r["hostname"]: r for r in map(json.loads, raw.splitlines())}
    assert rows["news.net"]["role"] == "address_domain_only"
    r = rows["example.org"]
    assert r["literal_url"] == "https://EXAMPLE.org/page"
    assert archive.body.startswith(r["literal_url"].encode(), r["byte_offset"])
    assert r["locator"] == f"Test File_djvu.txt:byte:{r['byte_offset']}"
    assert len(archive.calls) == 2


@pytest.mark.parametrize("target,patch", [
    ("doc", {"is_dark": True}), ("info", {"access-restricted-item": "true"}),
    ("doc", {"access-restricted-item": True}), ("info", {"collection": "inlibrary"}),
    ("info", {"collection": ["public", "printdisabled"]}),
    ("info", {"identifier": "changed"}), ("info", {"date": "1999-2005"}),
    ("info", {"date": "2000-02-31"}), ("member", {"private": True}),
    ("member", {"name": "../bad_djvu.txt"}), ("member", {"size": 6*1024**2}),
])
def test_non_public_ambiguous_or_unsafe_never_downloads_member(target, patch):
    archive = Archive()
    getattr(archive, target).update(patch)
    with pytest.raises(ValueError):
        lane.source(record("fixture"), LABELS, archive)
    assert archive.calls == [ROOT + "/metadata/fixture"]


@pytest.mark.parametrize("patch", [
    {"doc_index": -1}, {"doc_index": True}, {"doc_index": "4"},
    {"query_sha256": "bad"}, {"id": "../other"}, {"id": "trailing."},
])
def test_invalid_catalogue_binding_never_fetches(patch):
    archive = Archive()
    with pytest.raises(ValueError):
        lane.source({**record("fixture"), **patch}, LABELS, archive)
    assert not archive.calls


def test_bad_source_hash_cannot_enter_inbox(tmp_path):
    archive = Archive()
    archive.member["sha1"] = "a"*40
    with closing(sqlite3.connect(":memory:")) as db:
        result = invoke(db, tmp_path, ["one"], archive)
        assert not result["success"] and not list(tmp_path.iterdir())
        assert not db.execute("SELECT 1 FROM done WHERE body IS NOT NULL").fetchall()


@pytest.mark.parametrize("after_link", [False, True])
def test_crash_atomic_recovery_and_multisource_replay(tmp_path, monkeypatch, after_link):
    inbox = tmp_path / "inbox"
    inbox.mkdir()
    ledger = tmp_path / "test.db"
    archive = Archive(b"https://example.org/page ")
    original = lane.os.link

    def crash(source, dest):
        if after_link:
            original(source, dest)
        raise OSError("synthetic interruption")

    with closing(sqlite3.connect(ledger)) as db, monkeypatch.context() as patch:
        patch.setattr(lane.os, "link", crash)
        with pytest.raises(OSError, match="interruption"):
            invoke(db, inbox, ["one"], archive)
        digest, = db.execute("SELECT batch FROM done WHERE body IS NOT NULL").fetchone()
        assert digest and len(list(inbox.glob("*.jsonl.gz"))) == int(after_link)
    other = Archive(b"Independent publication https://example.org/page ")
    with closing(sqlite3.connect(ledger)) as db:
        result = invoke(db, inbox, ["one", "two", "two"], other)
        assert result["prior_pending"] == digest and result["success"] == 1
        assert len(other.calls) == 2 and result["digest"] != digest
        assert invoke(db, inbox, ["one", "two"], other)["attempted"] == 0
        assert not db.execute("SELECT 1 FROM done WHERE body IS NOT NULL").fetchall()
    assert len(list(inbox.iterdir())) == 2
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(rc.SCHEMA)
        assert rc.sync(db, tmp_path, None, None, byte_budget=10**6, floor=0)["observations"] == 2
        assert rc.sync(db, tmp_path, None, None, byte_budget=10**6, floor=0) == {"already_indexed": 2}
        assert index_first(db) == 2 and index_first(db) == 0
        assert db.execute("SELECT h,y FROM pace_first").fetchall() == [("example.org", 1999)]


def test_existing_inbox_collision_keeps_pending_receipt(tmp_path):
    archive = Archive()
    raw = lane.source(record("one"), LABELS, archive)[1]
    collision = tmp_path / (lane.sha(raw) + ".jsonl.gz")
    collision.write_bytes(gzip.compress(b"wrong"))
    with closing(sqlite3.connect(":memory:")) as db:
        with pytest.raises(ValueError, match="published file mismatch"):
            invoke(db, tmp_path, ["one"], archive)
        assert gzip.decompress(collision.read_bytes()) == b"wrong"
        assert db.execute("SELECT count(*) FROM done WHERE body IS NOT NULL").fetchone() == (1,)


@pytest.mark.parametrize("code", [403, 429, 503])
def test_refusal_persists_without_retrying_or_losing_completed_receipts(tmp_path, code):
    archive = Archive()
    calls = []

    def get(url, limit):
        calls.append(url)
        if url.endswith("/two"):
            raise lane.Status(code)
        return archive(url, limit)

    with closing(sqlite3.connect(":memory:")) as db:
        assert invoke(db, tmp_path, ["one", "two", "three"], get)["hold"] == f"HTTP {code}"
        assert invoke(db, tmp_path, ["two", "three"], get)["state"] == "provider_stop"
        assert len(calls) == 3 and len(list(tmp_path.glob("*.jsonl.gz"))) == 1


def test_recover_before_provider_hold_does_not_start_new_requests(tmp_path, monkeypatch):
    archive = Archive()
    calls = []

    def get(url, limit):
        calls.append(url)
        if url.endswith("/two"):
            raise lane.Status(429)
        return archive(url, limit)

    def fail_link(*_):
        raise OSError("link interrupted after provider hold")

    with closing(sqlite3.connect(":memory:")) as db:
        with monkeypatch.context() as patch:
            patch.setattr(lane.os, "link", fail_link)
            with pytest.raises(OSError, match="link interrupted"):
                invoke(db, tmp_path, ["one", "two"], get)
        assert invoke(db, tmp_path, ["two", "three"], get)["state"] == "provider_stop"
        assert len(calls) == 3 and len(list(tmp_path.glob("*.jsonl.gz"))) == 1
        assert db.execute("SELECT count(*) FROM done WHERE body IS NOT NULL").fetchone() == (0,)


@pytest.mark.parametrize("failure,recovers", [(TimeoutError(), True), (lane.Status(502), False)])
def test_transient_failure_gets_one_delayed_retry(tmp_path, monkeypatch, failure, recovers):
    clock = [1000]
    monkeypatch.setattr(lane.time, "time", lambda: clock[0])
    archive = Archive()
    calls = []

    def get(url, limit):
        calls.append(url)
        if len(calls) == 1 or not recovers:
            raise failure
        return archive(url, limit)

    with closing(sqlite3.connect(":memory:")) as db:
        assert invoke(db, tmp_path, ["one"], get)["done"] == 0
        clock[0] += 3599
        assert invoke(db, tmp_path, ["one"], get)["attempted"] == 0
        clock[0] += 1
        again = invoke(db, tmp_path, ["one"], get)
        assert again["success"] == int(recovers) and again["done"] == 1
        assert db.execute("SELECT count(*) FROM retry").fetchone() == (0,)
        clock[0] += 7200
        assert invoke(db, tmp_path, ["one"], get)["attempted"] == 0
        assert len(calls) == (3 if recovers else 2)


def test_redirect_cannot_contact_target(monkeypatch):
    calls = []

    class Response:
        status_code = 302
        headers = {"Location": "https://archive.org.example.org/target"}
        def __enter__(self):
            return self
        def __exit__(self, *args):
            pass

    def get(url, **kwargs):
        assert kwargs["allow_redirects"] is False
        calls.append(url)
        return Response()

    monkeypatch.setattr(requests, "get", get)
    with pytest.raises(ValueError, match="archive only"):
        lane.fetch(ROOT + "/metadata/fixture", 500)
    assert calls == [ROOT + "/metadata/fixture"]


def test_disk_reserve_defers_without_attempting_download(tmp_path, monkeypatch):
    monkeypatch.setattr(lane.shutil, "disk_usage", lambda _: SimpleNamespace(free=0))
    archive = Archive()
    with closing(sqlite3.connect(":memory:")) as db:
        info = invoke(db, tmp_path, ["one"], archive)
        assert info["hold"] == "disk" and info["attempted"] == 0 and not archive.calls
