"""Real authenticated loopback, both discovery owners' paths, simulated HTTP sources."""
import io
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from urllib.parse import urlsplit

import pytest

pytest.importorskip("zstandard")

from d140_document_support import edition, ref, source
from d140_periodical_support import document, page
from d140_support import KIND, cdx, responses
from test_d140_catalog import HOST, _landing, _producer
from test_d140_delivery import serving
from test_d140_local import current, start
from test_d140_periodical import setup

from creeperman.d140 import (
    discover,
    feedback,
    learning,
    local,
    metrics,
    selection,
    supply,
    trial,
)
from creeperman.d140.common import MIB, Limits, database, decode, uid
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.source_transfer import Files
from creeperman.d140.transport import Client
from creeperman.d140.worker import Worker


@pytest.mark.parametrize("remote", (False, True))
def test_both_discoveries_three_concurrent_nodes_and_offline_authority(tmp_path, remote):
    limits = Limits(records=2)
    caps = {n: ["cdxj", "periodical", "text"] for n in ("azure", "aws-1", "sy2")}
    tokens = {n: uid() for n in (*caps, "seeder", "pc")}
    config = {"workers": {**caps, "seeder": ["discovery"]}, "consumer_id": "pc", "data_kind": KIND,
              "providers": {provider: {"hosts": [host], "requests": 40, "bytes": 40*MIB, "interval_s": 0,
                                        "window_seconds": 3600} for provider, host in
                            (("ia", "archive.org"), ("library", HOST))},
              "discovery": {"node": "seeder", "low": 2, "high": 4, "pull_sources": remote, "providers": {
                  p: {"requests_max": 3, "bytes_max": 3*MIB} for p in ("library", "ia")}}, "limits": limits}
    root = tmp_path / "cloud"
    control = Frontier(root / "control", **config)
    boxes = {n: Outbox(root / n, n, KIND, soft=15*MIB, hard=20*MIB, reserve=0) for n in caps}
    key = uid()+uid()
    catalog = _producer(root, catalog_key=key)
    periodical = setup(root)[0]
    reader_tokens = {n: uid() for n in caps}
    content = b"More information https://content.example.org/contact\n"
    ocr = b"Example https://other.com/\n" + b" "*2600
    _, meta = edition(root, ocr)
    pages = responses((200, {"Content-Type": "text/plain"}, b"User-agent: *\nAllow: /\n"),
                      (200, {"Content-Type": "text/html"}, _landing("source.txt", content)))
    query = responses((404, {}, b""), (200, {}, page(document())))
    fetched = []
    originals = {"/files/source.txt": content, "/metadata/issue-1999": meta,
                 "/download/issue-1999/issue_djvu.txt": ocr}

    @contextmanager
    def get(url, *args):
        path = urlsplit(url).path
        fetched.append(path)
        robots = path == "/robots.txt"
        result = io.BytesIO(b"" if robots else originals[path])
        result.status, result.getheaders = 404 if robots else 200, lambda: ()
        yield result

    def node(n, control_url):
        return Worker(boxes[n], Client(control_url, tokens[n], limits=limits), inputs=root / "inputs",
                      limits=limits, opener=get, capabilities=caps[n])

    with serving(tokens, frontier=control, limits=limits) as ctrl, ThreadPoolExecutor(3) as pool, ExitStack() as stack:
        feeds, witnesses, reader = catalog.directory, periodical.pages, None
        if remote:
            feeds, witnesses = root / "control" / "incoming", root / "control" / "pages"
            files = Files("seeder", KIND, catalog.directory, periodical.pages)
            token = uid()
            endpoint = stack.enter_context(serving({"control": token}, sources=files))
            reader = Client(endpoint, token)
        workers = [node(n, ctrl) for n in caps]
        assert all(r["state"] == "waiting" for r in pool.map(lambda worker: worker.tick(), workers))

        def owner(producer, lane, opener):
            return discover.Owner(root / "journal" / lane, Client(ctrl, tokens["seeder"], limits=limits),
                producer, node="seeder", lane=lane, kind=KIND, limits=limits, opener=opener)

        library, journal = owner(catalog, "pages", pages), owner(periodical, "periodical", query)
        assert not library.tick()["feed"]
        publications = [library.tick(), journal.tick()]
        assert all(r["feed"] for r in publications)
        feeder = supply.Supply(control, feeds, low=2, high=4, isolation="offline_fixture",
                                periodical_pages=witnesses, catalog_key=key, source_reader=reader)
        if remote:
            assert not list(feeds.iterdir()) and not witnesses.exists()
        assert feeder.tick()["created"] == 2
        delivered = feeder.received if remote else feeds
        assert len(list(delivered.glob("*.jsonl"))) == len(list(witnesses.glob("*.json"))) == 2
        # Replaying two valid sealed files under new names cannot reserve new work.
        for i, event in enumerate(publications):
            path = feeds / f"replayed-{i}.jsonl"
            path.write_bytes((delivered / event["feed"]).read_bytes())
            supply.seal(path, KIND)
        assert feeder.tick()["rows"] == {"EXISTING": 2}
        # A pinned v1 whole index competes for the same pool as the discoveries.
        raw = cdx("repeat.com") + cdx("repeat.com") + cdx("www.repeat.com")
        (root / "inputs").mkdir()
        (root / "inputs" / ref(raw)["sha256"]).write_bytes(raw)
        control.enqueue(source("cdxj", raw), provider="local", contract="fixture",
                        transport="retained", output_max_bytes=MIB)
        jobs = list(pool.map(lambda worker: worker.tick(), workers))
        assert all(job["state"] == "complete" for job in jobs), jobs
        assert len({job["task_id"] for job in jobs}) == 3
        assert Counter(fetched) == Counter({**dict.fromkeys(originals, 1), "/robots.txt": 2})
        assert not (tmp_path / "pc").exists()
        assert all(box.capacity()["used"] for box in boxes.values())

    # Restart all role instances before the unique authority comes online.
    control = Frontier(root / "control", **config)
    boxes = {n: Outbox(root / n, n, KIND, soft=15*MIB, hard=20*MIB, reserve=0) for n in caps}
    _, policy, pc = start(tmp_path, records=2)
    with serving(tokens, frontier=control, limits=limits) as ctrl, ExitStack() as services:
        client = Client(ctrl, tokens["pc"], limits=limits)
        endpoints = {n: Client(services.enter_context(serving({"pc": reader_tokens[n]}, outbox=box,
                     limits=limits)), reader_tokens[n], limits=limits) for n, box in boxes.items()}
        pending = client.list_pending("pc")["batches"]
        assert len(pending) == 4 and {entry["manifest"]["node_id"] for entry in pending} == set(caps)
        assert pc.pull(client, endpoints)["acked"] == 4
        for n in caps:
            worker = node(n, ctrl)
            assert worker.tick(paused=True)["acked"]
            assert worker.tick(paused=True)["cleaned"]
            assert boxes[n].capacity()["used"] == 0
        assert not client.list_pending("pc")["batches"]
    result = local.consume(pc, policy, processes=2)
    assert result["backup"] and len(result["batches"]) == 4
    assert set(current(pc.root)) == {("repeat.com", 1999), ("www.repeat.com", 1999)}
    restored = tmp_path / "restored"
    pc.vault.restore(restored)
    assert current(restored) == current(pc.root)
    clone = Inbox(restored, "pc", KIND, disk_reserve=0, backlog_bytes=MIB, limits=limits)
    assert not local.consume(clone, policy, processes=1)["batches"]
    outcome = tmp_path / "feedback"
    receipt = feedback.export(pc, outcome)
    model = learning.learn(control, outcome, receipt["receipt_sha256"])
    assert model["training_keys"] == 2
    report = selection.export(control, tmp_path / "discovery")
    assert report["counts"] == {"catalog": 1, "periodical": 1}
    metrics.attempts(control, tmp_path / "attempts")
    audit = trial.report(pc, tmp_path / "attempts", tmp_path / "trial")
    assert audit["acquisition"]["known_requests"] == 5 and audit["authority"]["net_keys"] == 2
    assert sum(lane["known_requests"] for lane in audit["discovery"].values()) == 4
    groups = audit["by_source"]
    assert set(groups) == {"periodical", "catalog", "other"}
    assert groups["other"]["net_eed"] == "1.2642"
    assert audit["source_union"]["qualified_weight"] == "1.2642"
    assert audit["active_ms"] == sum(g["active_ms"] for g in groups.values())
    for lane, requests in (("periodical", 3), ("catalog", 2)):
        group = groups[lane]
        assert group["known_requests"] == requests and group["discovery_requests"] == 2
        assert group["nonempty_native"] == group["unresolved_native"] == group["undated"] == 1
        assert group["net_keys"] == 0 and group["rates_withheld"] == ["unresolved_evidence"]
        assert all(rate is None for rate in group["trial_eed_per"].values())
    with database(control.path) as db:
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 3
        assert db.execute("SELECT count(*) FROM batches WHERE state='CLEANED'").fetchone()[0] == 4
        assert db.execute("SELECT sum(requests) FROM providers").fetchone()[0] == 9
        assert sum(decode(row[0])["requests"] for row in db.execute("SELECT cost FROM discovery_attempts")) == 4
