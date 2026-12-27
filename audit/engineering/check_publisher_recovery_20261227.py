"""Replay a recorded partition across three interrupted discovery commit points.

Set D140_SUPPLY_INPUTS to the private 84-page archive. All body reads and
grant charges are local replay. No external HTTP or settlement is performed.
"""
from collections import Counter
from contextlib import contextmanager
import io
import json
import os
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from unittest.mock import patch

from check_continuous_supply_20261227 import SNAPSHOT
from check_supply_handoff_20261227 import Disconnect, interrupt, selectors
from creeperman import source_review
from creeperman.d140 import evidence, publisher_directories as pd, publisher_discovery as d
from creeperman.d140.common import DEFAULT_LIMITS, MIB, database, decode, fingerprint, require
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.publisher_feed import Feed
from creeperman.d140.publisher_window import HOST
from creeperman.d140.worker import Worker


def forbidden(*args, **kwargs):
    raise ValueError("unexpected request during recovery")


def replay(root, archive):
    snapshot = decode((archive/"events.json").read_bytes())
    require(fingerprint(snapshot) == SNAPSHOT, "wrong archive")
    originals = {r["task"]["source_url"]: r["task"]["input"] for r in snapshot["tasks"]}
    shutil.copytree(archive/"search"/"print", root/"print")
    reads = Counter()
    robots = d.HOME+"robots.txt"

    @contextmanager
    def local(url, agent, timeout):
        reads[url] += 1
        if url == robots:
            status, raw = 404, b""
        else:
            status = 200
            ref, raw = d._receipt(archive/"continuation", "print", url)
            require(reads[url] == 1 and originals[url] == {k: ref[k] for k in ("sha256", "bytes")},
                    "duplicate retrieval or changed page")
        with io.BytesIO(raw) as stream:
            stream.status = status
            stream.getheaders = lambda: []
            yield stream

    hub = Frontier(root/"hub", workers={"d": ["discovery"], "w": ["html"]}, data_kind="recorded",
                   consumer_id="pc", publisher=dict(reserve_bytes=0),
                   providers={"p": dict(hosts=[HOST], window_seconds=3600, requests=80, bytes=50*MIB, interval_s=0)},
                   discovery=dict(node="d", low=1, high=2, publisher_provider="p",
                                  providers={"p": dict(requests_max=2, bytes_max=6*MIB)}))
    box = Outbox(root/"w", "w", "recorded", soft=12*MIB, hard=18*MIB, reserve=0)
    worker = Worker(box, hub, inputs=root/"print")
    inbox = Inbox(root/"pc", "pc", "recorded", disk_reserve=0, backlog_bytes=24*MIB)

    def make(opener):
        return Feed(hub, root, terms={"zh": ["开发区"]}, provider="p", shared_inputs=True,
                    max_pending=1, acquire=True, opener=opener)

    def complete():
        outcome = worker.tick()
        require(outcome["state"] == "complete" and not outcome["cost"]["requests"], "unexpected execution")
        pull = inbox.pull(hub, {"w": box})
        require(pull["acked"] == 1 and not pull["errors"], "missing durable ACK")

    boundaries = ("finish", "_publish", "_clear")
    failures = Counter()
    grants = {}
    try:
        feed = make(forbidden)
        for _ in range(8):
            require(feed.tick()["created"] == 1, "missing retained input")
            complete()
        for i in range(18):
            feed = make(local)
            boundary = boundaries[i % len(boundaries)]
            with patch.object(feed.owner, boundary, side_effect=Disconnect):
                interrupt(feed.tick)
            failures[boundary] += 1
            record = decode(feed.owner.journal.read_bytes())
            page = record["publication"]
            url = page["url"]
            aid = page["discovery_attempt"]
            require(record["phase"] == "REPORT" and aid not in grants and reads[url] == 1,
                    "unbound publication")
            with database(hub.path) as db:
                confirmed = db.execute("SELECT 1 FROM discovery_responses WHERE attempt_id=?", (aid,)).fetchone()
                require(bool(confirmed) == (boundary != "finish"), "wrong interruption point")
            visible = d.retained(root)("print", url) is not None
            require(visible == (boundary == "_clear"), "premature publication or receipt lost")
            restored = make(forbidden)
            result = restored.tick()
            require(result["created"] == 1 and result["pages"] == 9+i and not restored.owner.journal.exists()
                    and d._receipt(root, "print", url)[0] == page, "recovery did not progress")
            grants[aid] = fingerprint(url), page["sha256"], page["bytes"]
            complete()
        for _ in range(2):
            worker.tick(paused=True)
    finally:
        worker.close()

    with database(hub.path) as db:
        actual = {a: (u, h, n) for a, u, h, n in db.execute("""SELECT attempt_id,url_sha256,sha256,bytes
                   FROM discovery_attempts LEFT JOIN discovery_responses USING(attempt_id)""")}
        require(actual == grants, "grant or response mismatch")
        paid = db.execute("SELECT requests FROM providers WHERE provider='p'").fetchone()[0]
        require(paid == sum(reads.values()) == 36, "inconsistent replay charge")
        cleaned = db.execute("SELECT count(*) FROM batches WHERE state='CLEANED' AND lost IS NULL").fetchone()[0]
        require(cleaned == db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 26,
                "delivery gap or extra processing leases")

    catalog = pd.books(pd.PRINT+"/books", d.retained(root)("print", pd.PRINT+"/books"))
    rules = reads.pop(robots)
    verified = set()
    matched = 0
    for item in inbox.ready(100):
        task, manifest = item["task"], item["manifest"]
        url = task["source_url"]
        require(not item["late"] and url not in verified and task["input"] == originals[url], "wrong delivery")
        verified.add(url)
        if url in reads:
            records = evidence.records(inbox.file(manifest["batch_id"]), task, manifest, DEFAULT_LIMITS)
            accepted = selectors(records)
            entries = pd.entries(url, d.retained(root)("print", url), catalog=catalog)
            require(all(accepted[source_review._entry_selector_key(e["selector"])] == 1 for e in entries),
                    "missing or ambiguous HTML observation")
            matched += len(entries)
    require(len(verified) == 26 and set(reads) <= verified and matched == 302, "incomplete recovery")
    return dict(initial_retained=8, restarts=sum(failures.values()), before_report=failures["finish"],
                after_confirmation=failures["_publish"], after_publication=failures["_clear"],
                replay_robots=rules, replay_page_reads=sum(reads.values()), max_reads_per_page=max(reads.values()),
                replay_charges=paid, response_bindings=len(actual), matched_recovered_selectors=matched,
                acked=len(verified), cleaned=cleaned, network_requests=0, production=False, net_eed=None)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        result = replay(Path(tmp), Path(os.environ["D140_SUPPLY_INPUTS"]))
    print(json.dumps(result, indent=2, sort_keys=True))
