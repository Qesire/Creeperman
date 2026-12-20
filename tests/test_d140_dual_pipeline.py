"""Real authenticated loopback, both discovery owners' paths, simulated HTTP sources."""
import io
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from urllib.parse import urlsplit

import pytest

pytest.importorskip("zstandard")

from d140_document_support import ia_metadata, ref, source
from d140_periodical_support import document, page
from d140_support import KIND, cdx, responses
from test_d140_catalog import HOST, _landing_page, _producer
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


def _materials(issues, guides):
    files = {f"guide-{i}.txt": f"More information https://content{i}.example.org/contact\n".encode()
             for i in range(guides)}
    originals = {"/files/" + name: raw for name, raw in files.items()}
    docs = []
    for i in range(issues):
        item, title = f"issue-{i}", f"Weekly news {i}"
        docs.append(document(item, title=title))
        # Include valid empty publications. All other citations remain undated.
        text = f"Example https://other{i}.com/\n" if (i+1) % 4 else f"Edition {i}\n"
        ocr = text.encode() + b" "*2600
        originals["/metadata/" + item] = ia_metadata(item, title, ocr)
        originals[f"/download/{item}/issue_djvu.txt"] = ocr
    pages = responses((200, {"Content-Type": "text/plain"}, b"User-agent: *\nAllow: /\n"),
                      (200, {"Content-Type": "text/html"}, _landing_page(files)))
    return originals, pages, responses((404, {}, b""), (200, {}, page(*docs)))


def _replay(delivered, feeds):
    for i, path in enumerate(sorted(delivered.glob("*.jsonl"))):
        replay = feeds / f"replayed-{i}.jsonl"
        replay.write_bytes(path.read_bytes())
        supply.seal(replay, KIND)


@pytest.mark.parametrize("remote,issues,guides", [(False, 1, 1), (True, 1, 1), (True, 96, 20)],
                         ids=["shared", "isolated", "restart"])
def test_both_discoveries_three_concurrent_nodes_and_offline_authority(tmp_path, remote, issues, guides):
    scaled = issues > 1
    native_objects = issues + guides
    expected_batches = native_objects + 2
    limits = Limits(records=2)
    caps = {n: ["cdxj", "periodical", "text"] for n in ("azure", "aws-1", "sy2")}
    tokens = {n: uid() for n in (*caps, "seeder", "pc")}
    # Keep all synthetic costs in one provider window even if the host
    # clock crosses the hour during the multi-page run.
    started = time.monotonic()
    config = {"workers": {**caps, "seeder": ["discovery"]}, "consumer_id": "pc", "data_kind": KIND,
              "clock": lambda: 10000 + time.monotonic() - started,
              "providers": {provider: {"hosts": [host], "requests": 400, "bytes": 64*MIB, "interval_s": 0,
                                        "window_seconds": 86400} for provider, host in
                            (("ia", "archive.org"), ("library", HOST))},
              "discovery": {"node": "seeder", "low": 3, "high": 6, "pull_sources": remote, "providers": {
                  p: {"requests_max": 3, "bytes_max": 3*MIB} for p in ("library", "ia")}}, "limits": limits}
    root = tmp_path / "cloud"
    control = Frontier(root / "control", **config)

    def reopen():
        return {n: Outbox(root / n, n, KIND, soft=15*MIB, hard=20*MIB, reserve=0) for n in caps}

    boxes = reopen()
    key = uid()+uid()
    catalog = _producer(root, catalog_key=key)
    periodical = setup(root)[0]
    reader_tokens = {n: uid() for n in caps}
    originals, pages, query = _materials(issues, guides)
    fetched = []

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
                producer, node="seeder", lane=lane, kind=KIND, limits=limits, opener=opener, page=13)

        library, journal = owner(catalog, "pages", pages), owner(periodical, "periodical", query)
        assert not library.tick()["feed"]
        publications = [library.tick(), journal.tick()]
        assert all(r["feed"] for r in publications)

        def supply_reader():
            return supply.Supply(control, feeds, low=3, high=6, page=9, isolation="offline_fixture",
                                 periodical_pages=witnesses, catalog_key=key, source_reader=reader)

        feeder = supply_reader()
        if remote:
            assert not list(feeds.iterdir()) and not witnesses.exists()
        assert feeder.tick()["created"] == min(native_objects, feeder.page)
        delivered = feeder.received if remote else feeds
        assert len(list(delivered.glob("*.jsonl"))) == len(list(witnesses.glob("*.json"))) == 2
        if not scaled:
            _replay(delivered, feeds)
            assert feeder.tick()["rows"] == {"EXISTING": 2}
        # A pinned v1 whole index competes for the same pool as the discoveries.
        raw = cdx("repeat.com") + cdx("repeat.com") + cdx("www.repeat.com")
        (root / "inputs").mkdir()
        (root / "inputs" / ref(raw)["sha256"]).write_bytes(raw)
        control.enqueue(source("cdxj", raw), provider="local", contract="fixture",
                        transport="retained", output_max_bytes=MIB)
        completed, restarted = set(), False
        remaining = publications[1]["remaining"]
        for _ in range(2*native_objects if scaled else 1):
            if remaining:
                issued = journal.tick()
                if issued.get("feed"):
                    remaining -= issued["decisions"]
                    assert remaining == issued["remaining"]
            if scaled:
                feeder.tick()
            for job in pool.map(lambda worker: worker.tick(), workers):
                if scaled and job["state"] == "waiting":
                    continue
                assert job["state"] == "complete" and job["task_id"] not in completed
                completed.add(job["task_id"])
            if scaled and not restarted and len(completed) >= native_objects // 2:
                # Keep the unconsumed shelf and the old query receipt. No
                # second search response is available to the restarted owner.
                assert remaining
                boxes = reopen()
                workers = [node(n, ctrl) for n in caps]
                feeder = supply_reader()
                journal = owner(setup(root)[0], "periodical", query)
                restarted = True
            if len(completed) == native_objects + 1:
                break
        assert len(completed) == native_objects + 1 and not remaining and restarted == scaled
        if scaled:
            _replay(delivered, feeds)
            for _ in range(native_objects // feeder.page + 2):
                if feeder.tick()["state"] == "sources_exhausted":
                    break
        assert Counter(fetched) == Counter({**dict.fromkeys(originals, 1), "/robots.txt": native_objects})
        assert not (tmp_path / "pc").exists()
        assert all(box.capacity()["used"] for box in boxes.values())

    # Restart all role instances before the unique authority comes online.
    control = Frontier(root / "control", **config)
    boxes = reopen()
    _, policy, pc = start(tmp_path, records=2)
    with serving(tokens, frontier=control, limits=limits) as ctrl, ExitStack() as services:
        client = Client(ctrl, tokens["pc"], limits=limits)
        endpoints = {n: Client(services.enter_context(serving({"pc": reader_tokens[n]}, outbox=box,
                     limits=limits)), reader_tokens[n], limits=limits) for n, box in boxes.items()}
        acked = cleaned = reviewed = 0
        for _ in range(expected_batches):
            pull = pc.pull(client, endpoints)
            assert pull["acked"] and not pull["errors"]
            acked += pull["acked"]
            if not client.list_pending("pc")["batches"]:
                break
        assert acked == expected_batches and not client.list_pending("pc")["batches"]
        for n in caps:
            worker = node(n, ctrl)
            for _ in range(expected_batches + 2):
                tick = worker.tick(paused=True)
                cleaned += tick["cleaned"]
                if not tick["acked"] and not tick["cleaned"]:
                    break
            assert boxes[n].capacity()["used"] == 0
        assert cleaned == acked
    while reviewed < expected_batches:
        result = local.consume(pc, policy, processes=2, limit=32)
        assert result["backup"] and result["batches"]
        reviewed += len(result["batches"])
    assert reviewed == expected_batches and not pc.ready(1)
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
    assert report["counts"] == {"catalog": guides, "periodical": 1}
    metrics.attempts(control, tmp_path / "attempts")
    audit = trial.report(pc, tmp_path / "attempts", tmp_path / "trial")
    requests = 3*issues + 2*guides
    assert audit["acquisition"]["known_requests"] == requests and audit["authority"]["net_keys"] == 2
    assert sum(lane["known_requests"] for lane in audit["discovery"].values()) == 4
    groups = audit["by_source"]
    assert set(groups) == {"periodical", "catalog", "other"}
    assert groups["other"]["net_eed"] == "1.2642"
    assert audit["source_union"]["qualified_weight"] == "1.2642"
    assert audit["active_ms"] == sum(g["active_ms"] for g in groups.values())
    for lane, size, per_file in (("periodical", issues, 3), ("catalog", guides, 2)):
        group = groups[lane]
        assert group["known_requests"] == size * per_file and group["discovery_requests"] == 2
        empty = issues // 4 if lane == "periodical" else 0
        assert group["empty_native"] == empty
        assert group["nonempty_native"] == group["unresolved_native"] == group["undated"] == size - empty
        assert group["net_keys"] == 0 and group["rates_withheld"] == ["unresolved_evidence"]
        assert all(rate is None for rate in group["trial_eed_per"].values())
    with database(control.path) as db:
        assert supply.summary(db)["rows"] == {"ADMITTED": native_objects, "EXISTING": native_objects}
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == len(completed)
        assert {r[0] for r in db.execute("SELECT DISTINCT node_id FROM attempts")} == set(caps)
        assert db.execute("SELECT count(*) FROM batches WHERE state='CLEANED'").fetchone()[0] == expected_batches
        assert db.execute("SELECT sum(requests) FROM providers").fetchone()[0] == requests + 4
        assert sum(decode(row[0])["requests"] for row in db.execute("SELECT cost FROM discovery_attempts")) == 4
