"""Reclassify exact retained entries, never the entire document or issue."""
import hashlib
import json
import time
from copy import deepcopy
from decimal import Decimal

import pytest

from creeperman import source_review
from creeperman.d140 import edition_awards as ed, operations, local, checkpoint
from creeperman.d140.common import decode, fingerprint, save, sha
from test_d140_short_packet import collected
from test_d140_local import current


def sample(tmp_path):
    cfg, inbox, path = collected(tmp_path, "text",
        b"Directory 1999\nProject A\nPrimary-site: http://new.com/list\n"
        b"Description: see also http://other.com/\n")
    item = local._item(path)
    line, raw, record = next((i, raw, json.loads(raw)["record"]) for i, raw in enumerate(
        path.with_name("parser.jsonl").read_bytes().splitlines(keepends=True), 1)
        if json.loads(raw).get("record", {}).get("hostname") == "new.com")
    r = item["review"]
    spec = dict(id="example-directory", profile="reviewed_directory", edition_year=1999,
                reason="Designated site of the listed software", date_locator="heading at line 1",
                year_semantics="Dated directory listing", reviewer="synthetic reviewer",
                source_authority="Synthetic test publisher", entry_relation="listed_website_entry",
                source_url=item["task"]["source_url"], input_sha256=r["input"]["sha256"])
    entry = dict(line=line, selector=source_review.directory_entry_selector(record),
                 row_sha256=hashlib.sha256(raw).hexdigest(),
                 witness=dict(entry_location="line 3", listing="Project A", date_basis="1999 directory"))
    return inbox, cfg, dict(schema=ed.SCHEMA, kind=inbox.kind, trial="T6", spec=spec, entries=[entry],
            review_cost=dict(requests=0, bytes=0, wall_millis=25), batch=item["job"], version=item["version"],
            source_id=item["task"]["source_id"], parser=item["parser"]["result"], authority=r["authority"]["id"],
            policy=r["policy_sha256"], rule_version=cfg["source_review"]["rule_version"],
            freeze=sha(inbox.root/"authority/frozen.json"))


def request(tmp_path, plan):
    path = tmp_path/"approved"/(fingerprint(plan)+".json")
    save(path, plan)
    return path


def test_edition_no_cdx_exact_entry_recovery(tmp_path, monkeypatch):
    inbox, cfg, plan = sample(tmp_path)
    path = request(tmp_path, plan)
    assert not current(inbox.root)
    assert ed.next_request(inbox, path.parent) == path
    actual = ed.save

    def stop(p, *args):
        if p.name == "settled.json":
            raise InterruptedError
        return actual(p, *args)

    monkeypatch.setattr(ed, "save", stop)
    with pytest.raises(InterruptedError):
        ed.settle(inbox, cfg, path, fence=lambda: None)
    monkeypatch.setattr(ed, "save", actual)
    assert ed.settle(inbox, cfg, path, fence=lambda: None)
    assert not ed.next_request(inbox, path.parent)
    assert not ed.settle(inbox, cfg, path, fence=lambda: None)
    assert set(current(inbox.root)) == {("new.com", 1999)}
    report = operations.period(inbox.root, time.time()+1)
    assert report["keys"] == report["directory_keys"] == 1 and Decimal(report["gain"]) > 0
    assert operations.period(inbox.root, time.time()+86401)["directory_keys"] == 0
    audit = ed.paths(inbox)/fingerprint(plan)
    receipt = decode((audit/"settled.json").read_bytes())
    assert receipt["idempotent"] and receipt["new_count"] == 1
    cold = tmp_path/"backup"
    epoch = checkpoint.capture(inbox.root, cold, cfg["source_review"])
    restored = tmp_path/"restore"
    checkpoint.restore(cold, epoch["sha256"], restored)
    assert (restored/audit.relative_to(inbox.root)/"approved.json").read_bytes() == path.read_bytes()
    assert operations.period(restored, time.time())["gain"] == report["gain"]
    # A second independent judgment of the same website is never another marginal credit.
    other = deepcopy(plan)
    other["spec"]["id"] += "-again"
    assert ed.settle(inbox, cfg, request(tmp_path, other), fence=lambda: None)["net"] == 0
    assert operations.period(inbox.root, time.time())["gain"] == report["gain"]


@pytest.mark.parametrize(("key", "replacement"), [
    ("freeze", "0"*64), ("policy", "0"*64), ("authority", "other"), ("kind", "recorded"),
    ("version", "1"*64), ("source_id", "other"), ("parser", {}), ("trial", "other"),
    ("spec.edition_year", 2014), ("spec.input_sha256", "0"*64), ("spec.source_url", "https://other.com"),
    ("spec.entry_relation", "mere_mention"), ("entries.0.line", 100),
    ("entries.0.selector.reference", "http://other.com/"), ("entries.0.row_sha256", "0"*64),
    ("entries.0.witness.listing", ""), ("review_cost.requests", 1), ("review_cost.wall_millis", 0)])
def test_fail_closed(tmp_path, key, replacement):
    inbox, cfg, plan = sample(tmp_path)
    *steps, last = key.split(".")
    obj = plan
    for k in steps:
        obj = obj[int(k)] if k.isnumeric() else obj[k]
    obj[last] = replacement
    with pytest.raises(ValueError):
        ed.settle(inbox, cfg, request(tmp_path, plan), fence=lambda: None)
    assert not current(inbox.root)
