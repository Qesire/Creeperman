from contextlib import ExitStack
from pathlib import Path
import threading

import pytest

from creeperman import cdx
from creeperman.d140 import annual_service, cloud, operations
from creeperman.d140.common import database, save, sha
from test_d140_year_http import fake, observation
from test_d140_year_queue import planned
from test_d140_local import current


def test_production_roles_queue_receive_single_writer_and_scope(tmp_path):
    cfg, inbox, queue, _ = planned(tmp_path)
    pin = dict(authority=queue.authority["id"], machine=cloud.machine(), release="1"*64,
               handoff="2"*64, freeze=sha(inbox.root/"authority/frozen.json"))
    save(inbox.root/"WRITER", pin)
    save(inbox.root/"review.json", cfg["source_review"])
    settings = dict(frontier="frontier.json", baseline=str(Path(cfg["baseline"])), owner=pin,
                    status="run/status", archive="archive", deposits="spool",
                    annual="annual.sqlite", followup=queue.path.name)
    save(tmp_path/"node.json", dict(role="consumer", state=str(inbox.root), data_kind=queue.kind,
                                    consumer_id="pc", controller=settings,
                                    inbox=dict(backlog_bytes=2**20, disk_reserve=0)))
    c = cloud.Controller(tmp_path/"node.json")
    # Replay the existing cursor from the beginning, keeping the original jobs.
    with database(queue.path, write=True) as db:
        db.execute("UPDATE progress SET last=0,anchor=NULL")
    event = threading.Event()
    result = c.run("annualplan", event, once=True)
    assert result["sources"] == 1 and result["created"] == 0
    t = queue.ready(1)[0]
    source, calls = fake(queue, [1, [cdx.FIELDS, observation(t)]])
    permit = tmp_path/"run/annual-window.json"
    save(tmp_path/"discovery.json", dict(agent="Creeperman"))
    with ExitStack() as stack:
        with pytest.raises(FileNotFoundError):
            annual_service.Service(c, stack, opener=source.opener)
        save(permit, dict(schema="d140.new-leads.v1", kind=queue.kind, authority=pin["authority"],
                          endpoint=cdx.ENDPOINT, query_scope=cdx.QUERY_SCOPE,
                          source="d140.processed", priority="explicit_web_first"))
        network = annual_service.Service(c, stack, opener=source.opener)
        result = network.tick(once=True)
        assert result["witnesses"] == 1 and len(calls) == 3
        assert not current(inbox.root)
        save(permit, {"source":"other"}, replace=True)
        with pytest.raises(ValueError, match="bound"):
            network.tick(once=True)
    assert c.run("writer", event, once=True)["net"] == 1
    assert set(current(inbox.root)) == {(t["hostname"], t["year"])}
    assert c.run("writer", event, once=True)["state"] == "idle"
    from decimal import Decimal
    now = queue.clock()
    stats = operations.period(inbox.root, now, followup=queue.path)
    assert stats["keys"] == 1 and stats["settled"] == 1
    assert Decimal(stats["gap_eed"]) + Decimal(stats["gain"]) == stats["daily_target"] == 300000
    assert operations.period(inbox.root, now+86401, followup=queue.path)["gain"] == "0"


def test_reject_pointing_to_unrelated_processed_item_before_any_request(tmp_path):
    _, _, q, _ = planned(tmp_path)
    target = q.ready(1)[0]
    window, calls = fake(q, [])
    wrong = {**q.current(target), "sha256":"1"*64}
    assert annual_service.run_one(q, window, target, wrong) == "origin_review"
    assert not calls


def test_direct_review_precedes_network_once_per_turn_and_releases_on_stall(tmp_path):
    from creeperman.d140 import annual_fair, printed_schedule, printed_sites
    from creeperman.d140.common import decode, fingerprint, wire
    from test_d140_year_http import record

    _, _, q, _ = planned(tmp_path, b"Visit https://mocha.com/ and contact bob@pear.org.\n"+b" "*2200)
    site, mail = sorted(q.ready(5), key=lambda r:r["hostname"])
    loc = q.current(site)
    window, calls = fake(q, [1, [cdx.FIELDS, observation(site)]])
    home = q.printed_home = tmp_path / "edition-flow"
    home.mkdir()
    now = window.clock()
    save(home / "printed-status.json", dict(at=now,recipe=printed_sites.RECIPE))
    with database(home / "flow.sqlite", schema=printed_schedule.DDL) as db:
        db.execute("INSERT INTO printed VALUES(?,?,?,'queued',0,0,NULL,NULL)",
                   (loc["batch"],loc["version"],printed_sites.RECIPE))
    assert not annual_fair.printed_turn(q, mail, now)
    assert not annual_fair.printed_turn(q, site, now+181)
    assert not annual_fair.printed_turn(q, dict(site,year=1998), now)
    assert annual_service.run_one(q, window, site, loc) == "pending"
    delayed = record(q, site["id"])
    assert not calls and not delayed["attempts"] and delayed["due"] >= now+120
    assert decode(delayed["result"]) == dict(reason="direct_review",direct_review=loc["version"])
    with database(window.path) as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 0
    # After a restart the same stuck approval cannot consume another grace interval.
    assert not annual_fair.printed_turn(q, delayed, now+125)
    assert annual_service.run_one(q, window, delayed, loc) == "witness"
    assert len(calls) == 3
    # A submitted mixed packet only reserves its exact selected host and year.
    plan = dict(authority=q.authority["id"], batch=loc["batch"], version=loc["version"],
                spec=dict(edition_year=site["year"]), entries=[dict(selector=dict(hostname=site["hostname"]))])
    key = fingerprint(plan)
    with database(home / "flow.sqlite") as db:
        db.execute("UPDATE printed SET status='submitted',approval=?,pending=?", (key,wire(plan)))
    assert not annual_fair.printed_turn(q, mail, now)
    assert annual_fair.printed_turn(q, site, now) == key
    with database(home / "flow.sqlite") as db:
        db.execute("UPDATE printed SET pending=NULL")
    assert not annual_fair.printed_turn(q, site, now)
    approvals = home.parent / "edition-approved"
    approvals.mkdir()
    save(approvals / (key+".json"),plan)
    assert annual_fair.printed_turn(q, site, now) == key
    settled = q.root / "authority/edition-reviews" / key
    settled.mkdir(parents=True)
    save(settled / "settled.json",dict(approval=key))
    assert not annual_fair.printed_turn(q, site, now)
    with database(home / "flow.sqlite") as db:
        db.execute("UPDATE printed SET status='covered_or_unproven'")
    assert not annual_fair.printed_turn(q, site, now)
