"""Incremental new-lead selection. OCR dates are never year evidence."""
from pathlib import Path

import pytest

from creeperman.d140 import annual_queue as bridge, probe
from creeperman.d140.common import database, save
from test_d140_short_packet import collected


def planned(tmp_path, raw=None):
    cfg, inbox, path = collected(tmp_path, raw=raw)
    root = inbox.root
    q = bridge.Queue(root, tmp_path/"followup.sqlite")
    baseline = Path(cfg["baseline"])
    config = baseline/"baseline.json"
    save(config, dict(audit=cfg["audit"], model=cfg["model"], baseline=".", index="index",
                     authority=q.authority["id"], data_kind=q.kind))
    with probe.open_baseline(config, prepare=True) as b:
        output = q.project(b)
        assert output["blocked"] == 0 and output["reviewed"] == 1
        assert q.project(b)["state"] == "idle"
    return cfg, inbox, q, path


def test_incremental_exact_year_queue_replays_parser_and_deduplicates(tmp_path):
    cfg, inbox, q, path = planned(tmp_path)
    rows = q.ready(300)
    assert rows
    assert q.summary()["explicit"] and rows[0]["explicit"]
    assert len(rows) == len({(r["hostname"], r["year"]) for r in rows})
    item = rows[0]
    origin = q.current(item)
    e = bridge.verified_origin(inbox.root, q.authority, item, origin)
    assert e["hostname"] == item["hostname"] and e["year"] == item["year"]
    assert e["evidence_status"] == "query_hypothesis"
    with pytest.raises(ValueError):
        bridge.verified_origin(inbox.root, q.authority, item, dict(origin, sha256="0"*64))
    with database(q.path, write=True) as db:
        db.execute("UPDATE progress SET last=0,anchor=NULL")
    with probe.open_baseline(Path(cfg["baseline"])/"baseline.json") as b:
        assert q.project(b)["created"] == 0
    assert q.ready(300) == rows
    path.with_name("parser.jsonl").write_bytes(b"changed")
    with pytest.raises(ValueError):
        bridge.verified_origin(inbox.root, q.authority, item, origin)


def test_ftp_only_or_unbound_claim_cannot_schedule_and_cursor_is_bound(tmp_path):
    cfg, inbox, q, path = planned(tmp_path)
    row = q.ready(1)[0]
    loc = q.current(row)
    e = bridge.verified_origin(inbox.root, q.authority, row, loc)
    assert not bridge.eligible(dict(e, observed_url="ftp://one.com", query_url="ftp://one.com"))
    assert not bridge.eligible(dict(e, query_url="https://example.org/"))
    assert not bridge.eligible(dict(e, observed_url=None, query_assumption="estimated"))
    inbox.rereview(loc["batch"])
    assert not q.current(row)
    with database(q.path, write=True) as db:
        db.execute("UPDATE progress SET anchor='lost'")
    with probe.open_baseline(Path(cfg["baseline"])/"baseline.json") as b, pytest.raises(ValueError):
        q.project(b)
