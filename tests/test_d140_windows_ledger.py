import gzip
import hashlib
import io
from pathlib import Path
import sqlite3

import pytest

from creeperman.d140 import windows_ledger as w

AUTH = "a"*64


def pack(root, *, revision=6, corrupt=False):
    ledger = w.canonical({"year":1998, "hostname":"news.example.org"})
    def sha(raw):
        return hashlib.sha256(raw).hexdigest()
    lsha = sha(ledger)
    name = "reviewed-"+lsha+".jsonl"
    delta = b"{}\n"
    pointer = dict(authority=AUTH, sha256=lsha, ledger=name, revision=revision, host_years=1,
                   delta_sha256=sha(delta), membership_sha256=sha(w.canonical(["news.example.org",1998])))
    with sqlite3.connect(root/"model.sqlite") as db:
        db.executescript("""
          CREATE TABLE discovery_seen(first_batch,hostname,year);
          INSERT INTO discovery_seen VALUES('first','news.example.org',1998);
          CREATE TABLE discovery_reviewed_records(batch_id,hostname,year,record);
          CREATE TABLE source_reviewed_publications(revision,sha256,ledger,host_years);
          CREATE TABLE source_reviewed_publication_batches(batch_id,revision);
          CREATE TABLE discovery_policy_meta(key,value);""")
        db.execute("INSERT INTO discovery_reviewed_records VALUES('first','news.example.org',1998,?)",
                   ("wrong" if corrupt else ledger.decode(),))
        db.execute("INSERT INTO source_reviewed_publications VALUES(?,?,?,1)", (revision,lsha,name))
        db.execute("INSERT INTO source_reviewed_publication_batches VALUES('first',?)", (revision,))
        db.execute("INSERT INTO discovery_policy_meta VALUES('source_settlement:published_sha256',?)",
                   (w.canonical(lsha),))
        db.execute("INSERT INTO discovery_policy_meta VALUES('source_settlement:published_revision',?)",
                   (str(revision),))
        db.commit()
        raw = db.serialize() if hasattr(db,"serialize") else (root/"model.sqlite").read_bytes()
    db.close()
    names = w.members(pointer,AUTH)
    files = [w.canonical(pointer), w.canonical(dict(authority=dict(id=AUTH),data_kind="recorded")),raw,ledger,delta]
    meta = dict(schema=w.FORMAT,pointer=pointer,bytes=len(raw),sha256=sha(raw),at=1000)
    return gzip.compress(w.canonical(meta)+raw+b"".join(
        w.canonical([n,len(v)])+v for n,v in zip(names,files) if n!="ledger.sqlite"))


def test_day_is_atomic_and_rechecked_without_network(tmp_path):
    buf = pack(tmp_path)
    opts = dict(authority=AUTH)
    def receive(opts, root):
        return w.unpack(io.BytesIO(buf),root,opts["authority"])
    day = "2026-12-21"
    a = w.pull(opts,tmp_path,date=day,fetch=receive)
    b = w.pull(opts,tmp_path,date=day,fetch=lambda *_:pytest.fail("repeated the transfer"))
    assert a["proof"] == b["proof"] and b["state"]=="verified"
    ledger = tmp_path/day/"ledger.sqlite"
    ledger.write_bytes(b"tampered")
    with pytest.raises((ValueError,sqlite3.DatabaseError)):
        w.pull(opts,tmp_path,date=day,check_only=True)


@pytest.mark.parametrize("broken",("network","mismatch","authority"))
def test_failure_does_not_publish_calendar_day(tmp_path, broken):
    data = pack(tmp_path,corrupt=broken=="mismatch")
    if broken=="network":
        data=data[:-20]
    opts=dict(authority=AUTH if broken!="authority" else "d"*64)
    with pytest.raises((EOFError,ValueError)):
        w.pull(opts,tmp_path,date="2026-12-22",fetch=lambda o,r:w.unpack(io.BytesIO(data),r,o["authority"]))
    assert not (tmp_path/"2026-12-22").exists()
    assert not list(tmp_path.glob(".daily-*"))


def test_ssh_is_a_pinned_private_one_way_route(tmp_path):
    f=tmp_path/"dummy"
    f.touch()
    opts=dict(address="100.122.0.10",identity=str(f),login="example",alias="pin",ssh=str(f),known_hosts=str(f))
    args=w.ssh_args(opts)
    assert "BatchMode=yes" in args and "StrictHostKeyChecking=yes" in args
    assert args[-1]=="python3 -IB -" and args[-2]=="example@100.122.0.10"
    with pytest.raises(ValueError):
        w.ssh_args(dict(opts,address="198.51.100.1"))
    with pytest.raises(ValueError):
        w.ssh_args(dict(opts,alias="a\nbad"))
