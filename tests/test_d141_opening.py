"""The opening statement must remain computable with no task tables."""
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import runpy
import sqlite3

import pytest

from creeperman.d140.windows_ledger import FORMAT, canonical

opening = runpy.run_path(str(Path(__file__).resolve().parents[1]/"scripts/d140/check_opening.py"))


@pytest.fixture
def book():
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript("""
            CREATE TABLE discovery_policy_meta(key,value);
            INSERT INTO discovery_policy_meta VALUES
                ('source_settlement:published_revision','4'),('source_settlement:published_sha256','"sha"');
            CREATE TABLE source_reviewed_publications(revision,sha256,ledger,host_years,created);
            INSERT INTO source_reviewed_publications VALUES
                (1,'old','a',1,100),(2,'next','b',2,110),(3,'more','c',3,120),(4,'sha','book',3,130);
            CREATE TABLE source_reviewed_publication_batches(batch_id,revision);
            INSERT INTO source_reviewed_publication_batches VALUES
                ('prior',1),('first',2),('second',3);
            CREATE TABLE discovery_batches(id,node_id,prior,net_eed,new_count);
            INSERT INTO discovery_batches VALUES
                ('prior',NULL,1,'0',0),('first','source',0,'0.1000',1),
                ('second','another',0,'0.2000',1),('reproof','better',0,'0',0),
                ('pending','later',0,'1.0000',1);
            CREATE TABLE discovery_seen(hostname,year,first_batch,prior,weight);
            INSERT INTO discovery_seen VALUES
                ('site.org',1998,'prior',1,'1.0000'),('site.org',1999,'first',0,'0.1000'),
                ('site.org',2000,'second',0,'0.2000'),('site.org',2001,'pending',0,'1.0000');
        """)
        members = b"".join(canonical(["site.org", year]) for year in (1998,1999,2000))
        yield db, dict(revision=4, sha256="sha", ledger="book", host_years=3,
                       membership_sha256=sha256(members).hexdigest())


def test_only_first_published_credits_and_no_queue(book):
    db, pointer = book
    result = opening["reconcile"](db, pointer)
    assert (result["published"], result["prior"], result["unpublished_keys"]) == (3, 1, 1)
    assert (result["first_credits"], result["first_batches"], result["original_eed"]) == (2, 3, "0.3000")
    db.executescript("CREATE TABLE tasks(state); INSERT INTO tasks VALUES('READY');")
    assert opening["reconcile"](db, pointer) == result
    db.execute("UPDATE discovery_batches SET node_id='different' WHERE id='first'")
    changed = opening["reconcile"](db, pointer)
    assert changed["membership_sha256"] == result["membership_sha256"]
    assert changed["first_sha256"] != result["first_sha256"]


@pytest.mark.parametrize("damage", [
    "UPDATE discovery_seen SET hostname='different.org' WHERE year=1998",
    "UPDATE discovery_seen SET prior=1 WHERE year=1999",
    "UPDATE discovery_batches SET net_eed=CASE id WHEN 'first' THEN '0.2000' ELSE '0.1000' END "
    "WHERE id IN ('first','second')",
    "INSERT INTO discovery_policy_meta VALUES('source_settlement:pending_publication','5')",
    "DELETE FROM source_reviewed_publications WHERE revision=2",
])
def test_bad_opening_even_with_unchanged_grand_total(book, damage):
    db, pointer = book
    db.execute(damage)
    with pytest.raises(ValueError):
        opening["reconcile"](db, pointer)


def test_cold_requires_actual_receipt(tmp_path):
    # Use the same sealed files as the Windows pull, including their real SQLite digest.
    pack = runpy.run_path(str(Path(__file__).with_name("test_d140_windows_ledger.py")))["pack"]
    import io
    from creeperman.d140 import windows_ledger as ledger

    day = tmp_path/"2026-12-30"
    day.mkdir()
    auth = "a"*64
    ledger.unpack(io.BytesIO(pack(tmp_path)), day, auth)
    proof = ledger.verify(day, auth)
    proof["files"]["ledger.sqlite"] = "0"*64
    (day/"verified.json").write_bytes(canonical(dict(day=day.name, schema=FORMAT, proof=proof)))
    with pytest.raises(ValueError, match="invalid daily pull"):
        opening["inspect"](day, cold=True)
