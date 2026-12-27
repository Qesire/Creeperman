"""Run the field interruption on the fixed Feed using recorded page inputs."""
import io
import json
import os
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from check_publisher_field_20261227 import PREFIX, load
from check_publisher_recovery_20261227 import (
    Disconnect, Feed, Frontier, Inbox, MIB, Outbox, Worker, d, database, decode,
    fingerprint, interrupt, require,
)
from creeperman.d140.common import save
from creeperman.d140.publisher_window import HOST, _store


def run(root, archive):
    _, data, order, picks, _, stale = load(archive)
    store = root/"print"
    store.mkdir()
    for url in [d.HOME, d.HOME+"books", *order[:102]]:
        if url in data:
            ref, raw = data[url]["ref"], data[url]["body"]
        else:
            ref, raw = d._receipt(archive/"search", "print", url)
        require(_store(store, raw) == ref["sha256"], "wrong retained response")
        save(store/(fingerprint(url)+".json"), ref)
    cursor = decode((archive/"next/cursor18.json").read_bytes())
    require(cursor["page_rotation"] == stale and stale["starts"] == 7, "wrong initial turn")
    latest = store/"latest.json"
    save(latest, cursor)
    now = [cursor["until"]+100]
    reads = []

    def clock():
        return now[0]

    @contextmanager
    def offline(url, agent, timeout):
        if url == d.HOME+"robots.txt":
            status, raw = 404, b""
        else:
            require(url in (order[102], order[103], order[104]), "unexpected URL")
            reads.append(url)
            status, raw = 200, data[url]["body"]
            now[0] += data[url]["ref"]["page_get_ns"]/1e9
        with io.BytesIO(raw) as stream:
            stream.status = status
            stream.getheaders = lambda: []
            yield stream

    hub = Frontier(root/"hub", workers={"d": ["discovery"], "w": ["html"]}, data_kind="recorded",
                   consumer_id="pc", publisher=dict(reserve_bytes=0), clock=clock,
                   providers={"p": dict(hosts=[HOST], window_seconds=3600, requests=6, bytes=32*MIB, interval_s=0)},
                   discovery=dict(node="d", low=1, high=3, publisher_provider="p",
                                  providers={"p": dict(requests_max=2, bytes_max=6*MIB)}))
    box = Outbox(root/"w", "w", "recorded", soft=20*MIB, hard=30*MIB, reserve=0)
    worker = Worker(box, hub, inputs=store, clock=clock)
    inbox = Inbox(root/"pc", "pc", "recorded", disk_reserve=0, backlog_bytes=128*MIB, clock=clock)

    def make():
        return Feed(hub, root, terms={"zh": list(PREFIX)}, provider="p", shared_inputs=True,
                    max_pending=6, acquire=True, opener=offline)

    def drain(count):
        for _ in range(count):
            result = worker.tick()
            require(result["state"] == "complete" and not result["cost"]["requests"], "missing local job")
        pull = inbox.pull(hub, {"w": box})
        require(pull["acked"] == count and not pull["errors"], "incomplete delivery")

    try:
        feed = make()
        for _ in range(17):
            require(feed.tick()["created"] == 6, "incomplete prefix")
            drain(6)
        with patch.object(feed.owner, "finish", side_effect=Disconnect):
            interrupt(feed.tick)
        observed = decode(feed.owner.journal.read_bytes())["publication"]
        require(observed["sha256"] == data[order[102]]["ref"]["sha256"] and reads == [order[102]],
                "failed to reproduce the recorded cut")
        checkpoint = decode(latest.read_bytes())["page_rotation"]
        require(checkpoint["starts"] == 0, "lost authorized probe")
        restored = make()
        require(restored.tick()["created"] == 1 and reads == [order[102]], "replayed GET")
        drain(1)
        now[0] += 5
        result = restored.tick()
        require(reads == [order[102], order[104]] and not result["wave"]["probes"]
                and result["created"] == 1 and decode(latest.read_bytes())["page_rotation"]["starts"] == 1,
                "unexpected second probe")
        drain(1)
        # First collect the ACK and free the file, then confirm cleanup.
        for _ in range(2):
            worker.tick(paused=True)
    finally:
        worker.close()
    with database(hub.path) as db:
        cleaned = db.execute("SELECT count(*) FROM batches WHERE state='CLEANED' AND lost IS NULL").fetchone()[0]
        grants = db.execute("SELECT count(*) FROM discovery_attempts JOIN discovery_responses USING(attempt_id)").fetchone()[0]
        require(cleaned == 104 and grants == 2, "missing receipt or cleanup")
    return dict(prefix=102, interrupted=picks[18]["pick"], observed_next=picks[19]["pick"],
                replay_next=picks[20]["pick"], replay_search_reads=len(reads), cleaned=cleaned,
                grants=grants, network_requests=0, production=False, net_eed=None)


if __name__ == "__main__":
    with TemporaryDirectory() as tmp:
        result = run(Path(tmp), Path(os.environ["D140_SUPPLY_INPUTS"]))
    print(json.dumps(result, ensure_ascii=False, sort_keys=True, indent=2))
