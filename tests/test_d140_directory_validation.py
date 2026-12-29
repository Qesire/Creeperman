"""Independent split and lexical replay. All examples are synthetic."""
from copy import deepcopy
import base64
import hashlib
import sqlite3
from urllib.parse import urlsplit

import pytest

from creeperman.d140 import directory_pattern as pattern
from creeperman.d140 import directory_validation as validation


def source(name, domain, label="Museum"):
    raw = f"""<!DOCTYPE NETSCAPE-Bookmark-file-1>
<!-- This is an automatically generated file. -->
<TITLE>Bookmarks for {label}</TITLE>
<H1>Bookmarks for {label}</H1>
<DL><p>
<DT><H3 ADD_DATE="899388863">Science</H3>
<DT><A HREF="https://folder.org/">Folder only</A>
<DT><A HREF="http://first.edu/" ADD_DATE="899388863">School</A>
<DT><A HREF='https://other.org/data?a=1&amp;b=2' ADD_DATE='926067592' LAST_VISIT="1500000000">Library</A>
<DT><A HREF="http://changed.org/" ADD_DATE="899388863" LAST_MODIFIED="1500000000">Migrated</A>
<DT><A HREF="http://edge.org/" ADD_DATE="915148800">Ambiguous</A>
<!-- <DT><A HREF="http://comment.org/" ADD_DATE="899388863">Comment</A> -->
</DL>""".encode()
    proof = dict(url=f"https://{domain}/{name}.html", provider="test-"+name,
                 attempt_id=name, bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    return raw, proof


def domain(host):
    return ".".join(host.split(".")[-2:])


def split(training, candidates):
    return validation.freeze(training, candidates, domain=domain, release="f"*64)


def predict(url, raw):
    return pattern.derive(url, raw)[1]


@pytest.fixture
def sample():
    _, train = source("train", "source.org", "College")
    raw, test = source("test", "test.edu")
    return split([train], [test]), raw, test


def test_cross_publisher_holdout_and_separate_controls(sample):
    manifest, raw, test = sample
    calls = []
    def load(attempt):
        calls.append(attempt)
        return raw, test
    receipt = validation.evaluate(manifest, load, predict)
    assert calls == ["test"] and receipt["action"] == "supported_subset"
    row, = receipt["reports"]
    assert row["raw_keys"] == row["supported"] == row["proposed"] == 2
    assert row["unmatched_raw"] == 0 and not row["failed_predictions"]
    assert row["excluded"] == dict(missing_anchor_date=1, changed_or_unknown_address=1, timezone_boundary=1)
    assert [n["proposed"] for n in row["synthetic_controls"]] == [0, 0]
    assert len({n["sha256"] for n in row["synthetic_controls"]} | {test["sha256"]}) == 3
    assert validation.evaluate(manifest, load, predict) == receipt


def test_same_page_repeated_domains_and_mirror_chains_cannot_validate():
    _, train = source("train", "one.org")
    _, sibling = source("sibling", "www.one.org", "University")
    _, mirror = source("mirror", "two.org")
    _, variant = source("variant", "two.org", "Third")
    with pytest.raises(ValueError, match="repeated sampling"):
        split([train], [train])
    for order in ([sibling,mirror,variant], [variant,sibling,mirror]):
        manifest = split([train], order)
        assert all(r["role"] == "excluded" for r in manifest["samples"][1:])
        receipt = validation.evaluate(manifest, None, None)
        assert receipt["action"] == "hold"
        assert receipt["reasons"] == ["no_independent_split"]
    assert validation.evaluate(split([], [sibling]), None, None)["action"] == "hold"


def test_duplicate_holdout_not_counted_as_second_publisher(sample):
    _, raw, test = sample
    _, train = source("train", "one.org", "College")
    _, mirror = source("mirror", "mirror.net")
    manifest = split([train], [test,mirror])
    result = validation.evaluate(manifest, lambda _: (raw, test), predict)
    assert len(result["reports"]) == 1
    assert manifest["samples"][2]["overlaps"] == "test"


@pytest.mark.parametrize("field,value",[
    ("year",1997), ("hostname","elsewhere.edu"), ("reference","https://first.edu/"),
    ("position",[9,4]), ("add_seconds","899388864"), ("edition","1998-01-01"),
    ("input_sha256","c"*64), ("source_url","https://other.org"),
    ("date_basis","never"), ("modified_seconds","1500000000"),
])
def test_misbound_prediction_and_retraction(sample, field, value):
    manifest, raw, test = sample
    load = lambda _: (raw, test)
    accepted = validation.evaluate(manifest, load, predict)
    def changed(url, data):
        rows = predict(url, data)
        if rows:
            target = rows[0]
            if field != "year":
                target = target["selector"] if field in target["selector"] else target["witness"]
            target[field] = value
        return rows
    result = validation.evaluate(manifest, load, changed, previous=accepted)
    assert result["action"] == "withdraw" and result["supersedes"] == accepted["digest"]
    assert "unreproduced_predictions" in result["reasons"]
    assert result["reports"][0]["unmatched_raw"] == 1


def test_no_artificial_credit_for_empty_predictions_or_ignored_negative_controls(sample):
    manifest, raw, test = sample
    load = lambda _: (raw, test)
    baseline = validation.evaluate(manifest, load, lambda url,_: predict(url,raw))
    assert baseline["reasons"] == ["failed_negative_controls"]
    empty = validation.evaluate(manifest, load, lambda *_: [])
    assert empty["action"] == "hold" and empty["reasons"] == ["no_supported_predictions"]
    assert empty["reports"][0]["unmatched_raw"] == 2


def test_receipt_manifest_and_original_tampering(sample):
    manifest, raw, test = sample
    altered = deepcopy(manifest)
    altered["samples"][1]["publisher"] = urlsplit(test["url"]).hostname + ".net"
    with pytest.raises(ValueError, match="changed validation"):
        validation.evaluate(altered, None, None)
    with pytest.raises(ValueError, match="foreign holdout"):
        validation.evaluate(manifest, lambda _: (raw,dict(test, provider="wrong")), predict)
    with pytest.raises(ValueError, match="changed publication"):
        validation.evaluate(manifest, lambda _: (raw + b" ",test), predict)


@pytest.fixture
def station(tmp_path):
    from creeperman.d140 import directory_forager, gate
    from creeperman.d140.common import fingerprint, wire
    state = tmp_path / "candidates.sqlite"
    frontier = tmp_path / "frontier.sqlite"
    with sqlite3.connect(state) as db:
        db.executescript(directory_forager.DDL)
    with sqlite3.connect(frontier) as db:
        db.executescript(gate.DDL)
    program = {"directory_pattern":"f"*64, "directory_validation":"b"*64}
    raw = wire(program) + b"\n"
    (tmp_path / "program.json").write_bytes(raw)
    q = dict(pin=hashlib.sha256(raw).hexdigest(), program=program)
    journal = tmp_path / "station-releases.jsonl"
    journal.write_bytes(wire(dict(event="installed", qualification=q, at=20)) + b"\n")

    def activate():
        with journal.open("ab") as stream:
            stream.write(wire(dict(event="active", qualification=q, at=25)) + b"\n")

    def paid(aid, name, label, at, *, card=None, issued=None, adopted=False, tamper=False):
        body, proof = source(aid, name, label)
        url, sha = proof["url"], proof["sha256"]
        provider = "directory-found-" + fingerprint(name)[:14]
        with sqlite3.connect(state) as db:
            db.execute("INSERT OR IGNORE INTO origins VALUES(?,?,?,?,0,0)",(name,name,provider,at))
            db.execute("INSERT INTO prospects(url,domain,at,state) VALUES(?,?,?,'paid')",
                       (url,name,card or at-2))
            if adopted:
                rule, _ = pattern.derive(url, body)
                db.execute("INSERT INTO rules VALUES(?,?,?,?,?,?)",(url,sha,"v5",wire(rule),aid,at))
        with sqlite3.connect(frontier) as db:
            db.execute("""INSERT INTO discovery_attempts
                (attempt_id,provider,url_sha256,issued,reported,lane,node_id,reason,expires)
                VALUES(?,?,?,?,?,'pages','seeder','directory_index_received',?)""",
                       (aid,provider,fingerprint(url),issued or at-1,at,at+120))
            db.execute("INSERT INTO discovery_responses VALUES(?,?,?)", (aid,sha,len(body)))
        path = tmp_path / "paid" / ("learned-"+fingerprint(url))
        path.mkdir(parents=True)
        if tamper:
            body = body.replace(b"folder.org",b"broken.org")
        (path / "index.json").write_bytes(wire(dict(
            url=url,attempt_id=aid,content=base64.b64encode(body).decode())))

    def run(**opts):
        return validation.station_tick(tmp_path, frontier=frontier, **opts)
    return state, paid, activate, run


def test_station_blind_incremental_and_no_replay(station):
    state, paid, activate, run = station
    paid("train","existing.org","School",10,adopted=True)
    paid("old","older.org","Art",11)
    assert run()["action"] == "waiting_for_activation"
    activate()
    result = run()
    assert result["action"]=="hold" and result["activated"]==25 and result["fitted"]==1
    paid("mirror","new.edu","School",32)
    paid("known","older.org","Different",33)
    paid("young","science.org","Institute",34)
    assert run(wall_seconds=0)["changed"]==0
    first = run(limit=1)
    assert first["counts"] == {"excluded":1} and first["pending"]==2
    last = run()
    assert last["action"]=="supported_subset" and last["counts"]=={"excluded":2,"supported_subset":1}
    assert last["training_sha"]==result["training_sha"]
    assert run()["changed"]==0
    with sqlite3.connect(state) as db:
        content = db.execute("SELECT detail FROM validation_samples WHERE attempt='young'").fetchone()[0]
        assert b"first.edu" not in content and b"<TITLE>" not in content
        assert db.execute("SELECT count(*) FROM validation_releases").fetchone()[0]==1
        assert db.execute("SELECT count(*) FROM rules").fetchone()[0]==1


def test_old_cards_inflight_and_changed_original_never_prove_a_new_rule(station):
    _, paid, activate, run = station
    paid("train","prior.org","Training",10,adopted=True)
    activate()
    run()
    paid("inflight","inflight.org","One",31,issued=21)
    paid("card","old.org","Two",32,card=24)
    paid("bad","changed.org","Three",33,tamper=True)
    result = run()
    assert result["counts"]=={"old_card":2,"hold":1}
    assert result["action"]=="hold" and result["pending"]==0


def test_later_mirror_retracts_independence_with_history(station):
    state, paid, activate, run = station
    paid("old","old.org","Former",10,adopted=True)
    activate()
    paid("new","test.org","School",31)
    assert run()["action"]=="supported_subset"
    paid("bridge","old.org","School",32)
    result = run()
    assert result["action"]=="hold" and result["counts"]=={"excluded":2}
    with sqlite3.connect(state) as db:
        detail = db.execute("SELECT detail FROM validation_samples WHERE attempt='new'").fetchone()[0]
        assert b"previous" in detail and b"supported_subset" in detail
