import importlib.util
import json
from pathlib import Path

import pytest

from creeperman.d140 import annual_http, annual_queue
from creeperman.d140.common import bind, database, wire


spec = importlib.util.spec_from_file_location("annual_status",
    Path(__file__).parents[1] / "scripts/d140/annual_status.py")
status = importlib.util.module_from_spec(spec)
spec.loader.exec_module(status)


def setup_state(root):
    folder = root / "annual"
    folder.mkdir()
    with database(folder / "followup.sqlite", schema=annual_queue.DDL, write=True) as q:
        bind(q, "annual-sources-v1", ["fixture", {"id": "a"}, "query", [1998]])
        q.execute("ALTER TABLE targets ADD COLUMN priority INTEGER NOT NULL DEFAULT 0")
        q.execute("CREATE INDEX ranked_targets ON targets(state,explicit DESC,priority DESC,due,id)")
        for i, (state, explicit, weight, attempts, due, reason) in enumerate((
                ("pending", 0, 32, 1, 35, "http_error_503"),
                ("pending", 0, 8, 0, 0, None),
                ("pending", 0, 16, 0, 60, "service_wait"),
                ("pending", 1, 32, 1, 10, "http_error_503"),
                ("pending", 0, 4, 1, 35, "http_error_503"),
                ("settled", 0, 8, 1, 0, None),
                ("empty", 0, 8, 1, 0, None))):
            q.execute("""INSERT INTO targets(hostname,year,explicit,state,created,due,attempts,result,
                        first_seen,priority) VALUES(?,1998,?,?,10,?,?,?,0,?)""",
                      (f"host{i}.net", explicit, state, due, attempts, wire(dict(reason=reason)), weight))
        q.execute("INSERT INTO resolutions VALUES(6,25,'ref',?)", (wire(dict(settlement_id="paid")),))
    with database(folder / "annual.sqlite", schema=annual_http.DDL, write=True) as net:
        bind(net, "annual-network-v1", ["fixture", "a", "https://test.invalid", "query", {}])
        for i, (host, page, code) in enumerate((
                (0, "showNumPages=true", 200), (0, "page=0", 503), (2, "page=0", None),
                (3, "page=0", 503), (5, "page=0", 200))):
            meta = dict(state="received" if code == 200 else "http_error", http_status=code,
                        hops=[dict(endpoint="robots"), dict(endpoint="cdx")])
            net.execute("""INSERT INTO annual_attempt(id,frame,url,started,requests,meta)
                        VALUES(?,'query',?,'now',?,?)""",
                        (i+1, "https://test.invalid/?"+page, 2 if code else None, wire(meta) if code else None))
            net.execute("""INSERT INTO attempts VALUES(?,?,'test',?,1998,7,1000,1,?,60,?,?,?)""",
                        (str(i), i+1, f"host{host}.net", 15+i, 22+i if code else None,
                         wire(dict(requests=2, bytes=50)) if code else None, wire(dict(batch=str(i)))))
    return folder


def test_status_separates_queue_and_physical_attempts_and_keeps_keys_private(tmp_path):
    folder = setup_state(tmp_path)
    details = []
    report = status.report(tmp_path, now=50, emit=details.append)
    assert "host0.net" not in json.dumps(report)
    assert report["counts"] == dict(targets=5, scheduler_attempted=3, with_reservation=3,
                                    with_reported_charge=2, with_cdx_hop=2, with_resolution=1)
    assert report["states"] == {"pending": 3, "settled": 1, "empty": 1}
    assert report["retry_reason"] == {"http_error_503": 1}
    assert report["pending"] == {"first_due": 1, "first_backoff": 1, "retry_due": 1}
    assert report["operations"]["charged_requests"] == 6
    assert report["operations"]["cdx_hops"] == report["operations"]["robots_hops"] == 3
    assert report["responses"] == {"received_200": 2, "http_error_503": 1, "reserved": 1}
    assert report["due_retry_wait_s"]["maximum"] == 15
    assert report["pending_without_reservation_s"]["maximum"] == 40
    first = next(r for r in details if r["hostname"] == "host0.net")
    assert [e["page"] for e in first["events"]] == ["count", "page-0"]
    assert len(details) == 4
    with database(folder / "followup.sqlite") as db:
        db.execute("ATTACH DATABASE ? AS network", (str(folder / "annual.sqlite"),))
        plan = [row[3] for row in db.execute("EXPLAIN QUERY PLAN "+status.TARGETS, ("pending",))]
        assert any("ranked_targets" in p for p in plan) and any("annual_origin" in p for p in plan)
        assert not any("SCAN " in p or "TEMP B-TREE" in p for p in plan)


def test_missing_or_foreign_network_fails_closed(tmp_path):
    with pytest.raises(status.sqlite3.OperationalError):
        status.report(tmp_path)
    assert not (tmp_path / "annual").exists()
    folder = setup_state(tmp_path)
    with database(folder / "annual.sqlite", write=True) as db:
        db.execute("UPDATE identity SET value=?", (wire(["fixture", "other", "endpoint", "query"]),))
    with pytest.raises(ValueError, match="mismatch"):
        status.report(tmp_path)


def test_frozen_sample_keeps_reweighted_keys_and_separates_no_send(tmp_path):
    folder = setup_state(tmp_path)
    samples = []
    at = status.report(tmp_path, now=50, capture=samples.append)
    assert samples[0]["keys"] == [["host1.net",1998,2,8]]
    assert at["progress"] == dict(no_reservation=2, reservation_no_confirmed_charge=1,
                                  cdx_no_retained_page=2)
    with database(folder / "followup.sqlite") as db:
        db.execute("UPDATE targets SET explicit=1,priority=0 WHERE id=2")
    records = []
    after = status.report(tmp_path, now=70, cohort=samples[0], emit=records.append)
    assert after["pending_without_reservation_s"]["maximum"] == 60 and after["cohort_at"] == 50
    assert after["changes"] == dict(became_explicit=1,boost_removed=1,priority_changed=1)
    assert records[0]["hostname"] == "host1.net" and not records[0]["events"]
    assert "host1.net" not in json.dumps(after)
    with pytest.raises(ValueError, match="foreign"):
        status.report(tmp_path, cohort=dict(samples[0], identity=["other"]))
    with pytest.raises(ValueError, match="duplicate"):
        status.report(tmp_path, cohort=dict(samples[0], keys=samples[0]["keys"]*2))
    with database(folder / "followup.sqlite") as db:
        db.execute("ATTACH DATABASE ? AS network", (str(folder / "annual.sqlite"),))
        plan = [r[3] for r in db.execute("EXPLAIN QUERY PLAN "+status.BY_KEY, ("host1.net",1998))]
        assert not any("SCAN " in p or "TEMP B-TREE" in p for p in plan)


def test_real_witness_needs_origin_response_and_first_publication_for_attribution(tmp_path):
    from creeperman.d140 import annual_awards
    from test_d140_year_http import witness
    from test_d140_year_queue import planned

    settings, inbox, q, _ = planned(tmp_path)
    window, target, _ = witness(q)
    home = tmp_path / "state"
    folder = home / "annual"
    folder.mkdir(parents=True)
    sample = dict(identity=[q.kind, q.authority["id"], annual_http.cdx.QUERY_SCOPE],
                  at=q.clock(), keys=[[target[k] for k in ("hostname","year","id","priority")]])
    receipt = annual_awards.settle(inbox, settings, q, window.path, limit=5)
    assert receipt["net"] == 1
    auth = home / "consumer/authority"
    auth.mkdir(parents=True)
    (auth/"current-reviewed.json").write_bytes((inbox.root/"authority/current-reviewed.json").read_bytes())
    for source, destination in ((q.path, folder/"followup.sqlite"), (window.path, folder/"annual.sqlite"),
                                 (inbox.root/"authority/ledger.sqlite", auth/"ledger.sqlite")):
        with database(source) as db, database(destination) as copy:
            db.backup(copy)
    after = status.report(home, cohort=sample)
    assert after["first_publication"] == {"annual":1}
    assert after["annual_first_weight"] == receipt["eed"]
    assert after["progress"] == {"complete_positive":1}
    assert after["first_cdx_reservation_s"]["count"] == 1
    with database(folder/"annual.sqlite") as db:
        db.execute("UPDATE annual_attempt SET sha256='changed'")
    assert status.report(home, cohort=sample)["first_publication"] == {"annual_unlinked":1}
    with database(auth/"ledger.sqlite") as db:
        db.execute("""INSERT INTO source_reviewed_publication_batches
                   SELECT 'direct',min(revision) FROM source_reviewed_publications""")
        db.execute("""INSERT INTO discovery_reviewed_records SELECT 'direct',hostname,year,'other',
                      '{"reviewer":"D141/printed-site-v1"}' FROM discovery_seen""")
        db.execute("UPDATE discovery_seen SET first_batch='direct'")
    other = status.report(home, cohort=sample)
    assert other["first_publication"] == {"printed":1} and other["annual_first_weight"] == "0"


def test_partial_positive_waiting_on_next_page_is_not_a_completed_year(tmp_path):
    from creeperman.d140 import annual_service
    from test_d140_year_http import fake, observation
    from test_d140_year_queue import planned

    _, _, q, _ = planned(tmp_path)
    target = q.ready(1)[0]
    window, _ = fake(q, [2, [annual_http.cdx.FIELDS, observation(target)], (503,{},b"")])
    assert annual_service.run_one(q, window, target, q.current(target)) == "pending"
    sample = dict(identity=[q.kind, q.authority["id"], annual_http.cdx.QUERY_SCOPE],
                  at=q.clock(), keys=[[target[k] for k in ("hostname","year","id","priority")]])
    folder = tmp_path / "annual"
    folder.mkdir()
    for source, destination in ((q.path, folder/"followup.sqlite"), (window.path, folder/"annual.sqlite")):
        with database(source) as db, database(destination) as copy:
            db.backup(copy)
    assert status.report(tmp_path, cohort=sample)["progress"] == {"received_incomplete":1}
    actual = status.report(tmp_path, cohort=sample, replay_partial=True)
    assert actual["progress"] == {"partial_positive":1}
    assert actual["states"] == {"pending":1} and actual["annual_first_weight"] is None
    with database(folder/"annual.sqlite") as db:
        db.execute("UPDATE annual_attempt SET sha256='changed'")
    assert status.report(tmp_path, cohort=sample, replay_partial=True)["progress"] == {"unbound_partial_page":1}
