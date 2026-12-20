"""Run the actual D112 chooser, parser, publisher and both distribution paths offline."""
from contextlib import closing
import gzip
import json
import sqlite3
import time

import pytest

import feedback61
import reproduce
import source61 as source


def test_real_step_and_redistribution(tmp_path, monkeypatch):
    reg = tmp_path / "registry.sqlite3"
    with closing(sqlite3.connect(reg)) as db:
        db.execute("CREATE TABLE jobs(id TEXT)")
    monkeypatch.setattr(source, "REG", reg)
    monkeypatch.setattr(source, "P", tmp_path)
    monkeypatch.setattr(source, "allow", lambda: True)
    monkeypatch.setattr(source, "pulse", lambda db: (2, []))
    monkeypatch.setattr(feedback61, "collect", lambda: {})
    reserved = gzip.compress(source.tag("already-seen"))
    (tmp_path / "reserved.gz").write_bytes(reserved)
    seed = {"hash": source.sha(reserved), "history": {}, "query": []}
    (tmp_path / "seed.json").write_text(json.dumps(seed))
    query = source.CONSTRAINT + "collection:synthetic"
    parent, child = source.url(query, 1), source.url(query, 2)
    reference = next(iter(source.REFERENCE112))
    docs = [dict(identifier=f"entry-{i}", collection=["testgroup"], title=f"Test issue {i}",
                 year=1999, date="1999-06-01", format=["DjVuTXT"]) for i in range(8)]
    docs.extend([dict(docs[0], identifier="already-seen", title="Reserved"),
                 dict(docs[0], identifier="restricted", **{"access-restricted-item": True}),
                 dict(docs[0], identifier="conflict", year=1998),
                 dict(docs[0], identifier="alias")])
    raw = json.dumps({"response": {"start": 2500, "numFound": 5000, "docs": docs}}).encode()

    def request(db, topic, link, windows_only):
        assert topic == "gain112-" + reference[:12]
        assert link == child and not windows_only
        with db:
            db.execute("INSERT INTO searches(id,at,state,topic,url) VALUES(3,0,'started',?,?)",
                       (topic, link))
        return 3, raw, time.monotonic()

    monkeypatch.setattr(source, "request", request)
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(source.SCHEMA)
        source.upgrade(db)
        with db:
            db.execute("INSERT INTO searches(id,at,topic,url,found,added,state,sha) "
                       "VALUES(1,0,'ordinary',?,5000,800,'ok',?)", (parent, reference))
            db.execute("INSERT INTO searches(id,at,topic,url,added,state) "
                       "VALUES(2,0,'ordinary',?,1,'ok')", (source.url(query, 3),))
        receipt = source.step(db)
        assert receipt["state"] == "published"
        assert (receipt["received"], receipt["accepted"]) == (12, 8)
        assert (receipt["added"], receipt["windows"], receipt["deferred"]) == (6, 2, 0)
        rows = db.execute("SELECT id,query_sha256,doc_index FROM editions UNION ALL "
                          "SELECT id,query_sha256,doc_index FROM win64").fetchall()
        assert len(set(k for k, _, _ in rows)) == 8
        assert all(digest == source.sha(raw) and docs[index]["identifier"] == k
                   for k, digest, index in rows)
        with db:
            db.execute("INSERT INTO searches(id,url,topic) VALUES(4,?,'retry')", (child,))
        replay = source.publish(db, 4, child, raw, time.monotonic(), seed, {})
        assert replay["accepted"] == 0


def test_staged_rows_go_first(monkeypatch, tmp_path):
    monkeypatch.setattr(source, "P", tmp_path)
    monkeypatch.setattr(source, "available", lambda db: 4800)
    monkeypatch.setattr(source, "allow", lambda: True)
    monkeypatch.setattr(source, "pulse", lambda db: (1, []))
    monkeypatch.setattr(source, "request", lambda *a, **kw: pytest.fail("unexpected catalogue request"))
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(source.SCHEMA)
        source.upgrade(db)
        with db:
            db.execute("INSERT INTO shelf64 VALUES(1,'test','collection','sha',0,1999,"
                       "'1999-01-01',?)", (bytes(16),))
        result = source.step(db)
        assert result["state"] == "distributed" and result["windows"] == 1
        assert db.execute("SELECT id FROM win64").fetchall() == [("test",)]


def test_refuse_wrong_production_directory():
    with pytest.raises(ValueError, match="Production digest mismatch"):
        reproduce.reconstruct("/synthetic/wrong-root")
