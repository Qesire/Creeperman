import json
import sqlite3

import pytest

from creeperman.catalog import SCHEMA
from creeperman.core import canonical
from creeperman.reviewed_links import PAGE_BYTES
from creeperman.source_frontier import Frontier, main
from creeperman.source_candidates import pending
from creeperman.store import Store


def test_reviewed_replay_queue_and_resume(tmp_path, capsys):
    store = Store(str(tmp_path / "store"))
    ref = store.put_bytes(b'<a href="//new.net/directory/#list">Cool links</a>'
                          b'<a href="./same">local</a><img src="http://image.org/a.gif">'
                          b'<a href="http://data.commoncrawl.org/a">excluded</a>')
    ledger = tmp_path / "decisions"
    decision = {"authority": "fixture", "validation_status": "verified_web_year",
                "evidence_type": "archive_replay", "hostname": "early.org", "year": 1999,
                "manifest_hash": "a" * 64, "ordinal": 1, "reviewer": "r",
                "rule_version": "v1", "evidence_id": "page", "reason": "verified original"}
    ledger.write_bytes(canonical({**decision, "validation_status": "pending_review"}) + canonical(decision))
    db = tmp_path / "catalog"
    with sqlite3.connect(db) as catalog:
        catalog.executescript(SCHEMA)
        catalog.execute("INSERT INTO manifests VALUES(?,?,?,?,?)", (decision["manifest_hash"], "job", "online", "fixture", "{}"))
        result = {"hostname": "early.org", "year": 1999, "state": "replay_review", "action": "replay",
                  "provider": "ia", "actual_original": "http://early.org/index.html",
                  "actual_timestamp": "19990701210000", "body_sha256": ref["sha256"], "response_ref": ref}
        catalog.execute("INSERT INTO results VALUES(?,?,?)", (decision["manifest_hash"], 1, json.dumps(result)))
    frontier_path = tmp_path / "frontier"
    args = ["--db", str(frontier_path), "import-reviewed-links", "--decisions", str(ledger),
            "--store", str(store.path), "--catalog", str(db), "--authority", "fixture", "--limit", "1"]
    main(args)
    first = json.loads(capsys.readouterr().out)
    assert first["other_decisions"] == 1 and not first["complete"]
    main([*args, "--offset", str(first["next_offset"])])
    imported = json.loads(capsys.readouterr().out)
    assert imported["imported_pages"] == imported["external_links"] == 1 and imported["complete"]
    main([*args, "--offset", str(first["next_offset"])])
    assert json.loads(capsys.readouterr().out)["already_imported"] == 1
    frontier = Frontier(frontier_path)
    try:
        candidate, = pending(frontier)
        assert (candidate["kind"], candidate["url"]) == ("historical_link_seed", "http://new.net/directory/")
        row = candidate["witness"]["observation"]
        assert row["observed_year"] is None and row["source_observed_year"] == 1999
        assert row["evidence_tier"] == "B_seed_only" and row["year_evidence_for_target"] is False
        assert candidate["witness"]["source_sha256"] == ref["sha256"]
        assert candidate["witness"]["source_url"] == result["actual_original"]
        assert frontier.db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 0
        frontier.export(tmp_path / "export")
        exported = json.loads((tmp_path / "export/historical_reference_seeds.jsonl").read_bytes())
        assert exported["original_url"] == "http://new.net/directory/#list"
        assert exported["observed_year"] is None and exported["source_ref"] == ref
    finally:
        frontier.close()
    for changes in ({"actual_timestamp": "20000101000000"}, {"body_sha256": "f" * 64},
                    {"state": "cached_payload_discovery"}):
        with sqlite3.connect(db) as catalog:
            catalog.execute("UPDATE results SET record=?", (json.dumps({**result, **changes}),))
        with pytest.raises(ValueError, match="mismatch"):
            main([*args, "--offset", str(first["next_offset"])])


def test_offline_reviewed_html_uses_bound_store_object(tmp_path, capsys):
    store = Store(str(tmp_path / "store"))
    source = b'<base href="http://other.example/"><a href="unbound.htm">offline</a><a href="http://real.org/a">real</a>'
    ref = store.put_bytes(source)
    decision = {"authority": "f", "validation_status": "verified_web_year", "hostname": "site.org",
                "evidence_type": "reviewed_original_material", "year": 2000, "reviewer": "r", "reason": "r",
                "rule_version": "v", "evidence_id": "id", "original_url": "http://site.org/old/",
                "record_locator": "page.htm", "date_semantics": "reviewed media edition", "source_format": "html",
                "source_ref": ref, "source_sha256": ref["sha256"]}
    ledger = tmp_path / "decisions"
    large = {"sha256": "1" * 64, "bytes": PAGE_BYTES + 1}
    ledger.write_bytes(canonical(decision) + canonical({**decision,"source_ref": large, "source_sha256": large["sha256"]})
                       + canonical({**decision, "source_format": "observations"}))
    args = ["--db", str(tmp_path / "frontier"), "import-reviewed-links", "--decisions", str(ledger),
            "--store", str(store.path), "--authority", "f"]
    main(args)
    counts = json.loads(capsys.readouterr().out)
    assert counts["external_links"] == counts["imported_pages"] == counts["oversize_pages"] == counts["no_bound_html"] == 1
    broken = {**decision, "source_sha256": "0" * 64}
    ledger.write_bytes(canonical(broken))
    with pytest.raises(ValueError, match="digest"):
        main(args)


def test_watch_advances_immutable_exports_and_retries_missing_objects(tmp_path, monkeypatch):
    from datetime import datetime, timedelta, timezone
    import hashlib
    from creeperman import reviewed_links
    from creeperman.source_watch import initialize, tick

    store = Store(str(tmp_path / "store"))
    def decision(content, evidence_id):
        return {"authority": "f", "validation_status": "verified_web_year", "hostname": "site.org",
                "evidence_type": "reviewed_original_material", "year": 2000, "reviewer": "r", "reason": "r",
                "rule_version": "v", "evidence_id": evidence_id, "original_url": "http://site.org/old/",
                "record_locator": "page.htm", "date_semantics": "reviewed media edition", "source_format": "html",
                "source_ref": {"bytes": len(content), "sha256": hashlib.sha256(content).hexdigest()},
                "source_sha256": hashlib.sha256(content).hexdigest()}

    first = b'<a href="http://one.net/">first</a>'
    second = b'<a href="http://two.net/">next</a>'
    store.put_bytes(second)
    ledger = tmp_path / "approved.jsonl"
    ledger.write_bytes(canonical(decision(first, "one")) + canonical(decision(second, "two")))
    state = tmp_path / "frontier"
    options = dict(decisions=ledger, store_root=store.path, authority="f", limit=1)
    with_store = Frontier(state)
    try:
        a = reviewed_links.watch_reviewed(with_store, **options)
        assert a["missing_pages_pending"] == 1 and a["status"] == "in_progress"
        assert a["missing"] == [{"offset": 0, "evidence_id": "one"}]
    finally:
        with_store.close()

    f = Frontier(state)
    try:
        b = reviewed_links.watch_reviewed(f, **options)
        assert b["imported_pages"] == b["missing_pages_pending"] == 1 and b["status"] == "waiting_for_local_pages"
        assert reviewed_links.watch_reviewed(f, **options)["next_offset"] == ledger.stat().st_size
        store.put_bytes(first)
        now = reviewed_links.time.time()
        monkeypatch.setattr(reviewed_links.time, "time", lambda: now + 301)
        c = reviewed_links.watch_reviewed(f, **options)
        assert c["retried_offset"] == c["missing_pages_pending"] == 0 and c["imported_pages"] == 1
        assert {x["url"] for x in pending(f)} == {"http://one.net/", "http://two.net/"}
        ledger.write_bytes(b"invalid\n")
        searches = initialize(f, {"schema":"source-frontier-v1","seeds":[
            {"provider":"ia","family":"catalog","key":"web directory"}]}, ["ia"])
        result = tick(f, searches, ["ia"], daily_budget=1, interval=3, refresh=timedelta(days=1),
                      scan_limit=3, fetch=lambda _: (200, {}, b'{"response":{"docs":[]}}'),
                      now=datetime.now(timezone.utc), reviewed=options)
        assert result["attempted"] == 1 and result["reviewed_links"]["status"] == "invalid"
        ledger.write_bytes(canonical(decision(second, "two")))
        assert reviewed_links.watch_reviewed(f, **options)["already_imported"] == 1
        assert len(pending(f)) == 2
    finally:
        f.close()
