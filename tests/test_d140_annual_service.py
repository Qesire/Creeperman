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
