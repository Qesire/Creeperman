import gzip
import json
import sqlite3
from contextlib import closing

import pytest

from creeperman.optical_worker import (
    DISPOSITIONS, Hub, RetryLater, SplitBatch, bind_spool, compressed_groups, send_pending,
)


def test_ack_loss_replays_exact_outbox_after_worker_restart(tmp_path):
    store = tmp_path / "pending.sqlite"
    stats = dict.fromkeys(DISPOSITIONS, 0)
    report = {"url": "https://example.org/cd/", "sha": "f" * 64, "token": "abcd",
              "result": {"state": "expanded", "error": None, "entries": [], "references": []}}
    attempts = []

    class Receiver:
        def call(self, route, payload, compressed):
            assert route == "complete" and compressed
            attempts.append(payload)
            if len(attempts) == 1:
                raise RetryLater("ACK lost after commit")
            return [{"token": "abcd", "status": "replayed"}]

    with closing(sqlite3.connect(store)) as db:
        bind_spool(db, "https://hub", "desk")
        with db:
            db.executemany("INSERT INTO outbox(payload,tokens) VALUES(?,?)", compressed_groups("desk", [report]))
        with pytest.raises(RetryLater):
            send_pending(Receiver(), db, stats)
    with closing(sqlite3.connect(store)) as db:
        with pytest.raises(ValueError, match="different hub"):
            bind_spool(db, "https://another-hub", "desk")
        bind_spool(db, "https://hub", "desk")
        send_pending(Receiver(), db, stats)
        assert db.execute("SELECT count(*) FROM outbox").fetchone()[0] == 0
    assert attempts[0] == attempts[1] and stats["replayed"] == 1


def test_worker_splits_rejected_batch_and_hands_oversize_single_back_to_local_parser():
    class Receiver:
        def call(self, route, payload, compressed):
            items = json.loads(gzip.decompress(payload))["items"]
            if len(items) > 1 or (items[0]["token"] == "huge" and items[0]["result"] is not None):
                raise SplitBatch()
            return [{"token": r["token"], "status": "deferred" if r["result"] is None else "committed"}
                    for r in items]

    stats = dict.fromkeys(DISPOSITIONS, 0)
    with closing(sqlite3.connect(":memory:")) as db:
        bind_spool(db, "https://hub", "desk")
        rows = [{"url": "https://example.org/", "sha": "a" * 64, "token": t, "result": {"k": 1}}
                for t in ("huge", "ordinary")]
        with db:
            db.executemany("INSERT INTO outbox(payload,tokens) VALUES(?,?)", compressed_groups("desk", rows))
        send_pending(Receiver(), db, stats)
        assert (stats["deferred"], stats["committed"]) == (1, 1)


@pytest.mark.parametrize("url", ["http://hub.example", "https://token@host.example",
                                 "https://example.org:443/path", "https://example.org/?token"])
def test_worker_binds_bearer_to_configured_secure_origin(url):
    with pytest.raises(ValueError):
        Hub(url, "x" * 40, {})


def test_recovery_sends_receipt_probes_and_only_reuploads_live_items():
    import random
    from creeperman.source_frontier import digest

    filler = random.Random(417).randbytes(40_000).hex()
    rows = [{"url": "https://example.org/issue/", "sha": "f" * 64, "token": token, "result": {"text": filler}}
            for token in ("acked", "expired", "live")]
    sent = []

    class Receiver:
        def call(self, route, body, compressed=False):
            data = json.loads(gzip.decompress(body) if compressed else body)
            sent.append((route, len(body), [item["token"] for item in data["items"]]))
            if route == "receipts":
                assert all(i["result_sha"] == digest({"text": filler}) and "result" not in i for i in data["items"])
                return [{"token": i["token"], "status": {"acked": "replayed", "expired": "stale", "live": "pending"}[i["token"]]}
                        for i in data["items"]]
            return [{"token": i["token"], "status": "committed"} for i in data["items"]]

    stats = dict.fromkeys(DISPOSITIONS, 0)
    with closing(sqlite3.connect(":memory:")) as db:
        bind_spool(db, "https://hub", "desk")
        with db:
            db.executemany("INSERT INTO outbox(payload,tokens) VALUES(?,?)", compressed_groups("desk", rows))
        send_pending(Receiver(), db, stats, recover=True)
    assert (stats["replayed"], stats["stale"], stats["committed"]) == (1, 1, 1)
    assert [call for call in sent if call[0] == "complete"] == [sent[-1]]
    assert sent[-1][2] == ["live"] and sent[0][1] < 1024


def test_large_parser_window_renews_all_leases_using_bounded_wire_messages(monkeypatch):
    import threading
    import time
    from creeperman import optical_worker

    renewals = []
    renewed = threading.Event()
    class Receiver:
        def __init__(self, *args):
            pass
        def call(self, route, payload):
            assert route == "renew"
            tokens = json.loads(payload)["tokens"]
            assert 1 <= len(tokens) <= 32
            renewals.extend(tokens)
            if len(renewals) == 40:
                renewed.set()
        def close(self):
            pass
    monkeypatch.setattr(optical_worker, "Hub", Receiver)
    keeper = optical_worker.LeaseKeeper("https://hub", "x" * 40, "wide", {})
    tokens = [f"{i:032x}" for i in range(40)]
    try:
        keeper.set(tokens, 5)
        with keeper.changed:
            keeper.next_due = time.monotonic()
            keeper.changed.notify()
        assert renewed.wait(3)
        assert renewals == tokens
    finally:
        keeper.close()


def test_slow_connected_worker_renews_lease_before_takeover(tmp_path, monkeypatch):
    import threading
    import time
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace

    from creeperman import optical_catalog, optical_worker
    from creeperman.optical_hub import open_server
    from creeperman.source_frontier import Frontier

    origin = "https://mirror.example.org/disc/"
    db = tmp_path / "optical.sqlite"
    with closing(Frontier(db)) as f:
        optical_catalog.initialize(f, [origin])
        with f.db:
            optical_catalog.register_lead(f, origin, snapshot=b'{"entries":[]}')
    started, release = threading.Event(), threading.Event()
    parse = optical_worker.parse_item

    def slow(item):
        started.set()
        assert release.wait(timeout=20)
        return parse(item)

    monkeypatch.setattr(optical_worker, "parse_item", slow)
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", "x" * 40)
    with open_server(db, "x" * 40, port=0, lease_seconds=5) as server:
        run_server = threading.Thread(target=server.serve_forever, daemon=True)
        run_server.start()
        args = SimpleNamespace(hub=f"http://127.0.0.1:{server.server_port}", worker_id="slow",
                               state=tmp_path / "slow", token_file=None, slots=1, batch=1,
                               max_bytes=1024, idle_seconds=1, stop_file=None, drain=True)
        try:
            with ThreadPoolExecutor(1) as executor:
                worker = executor.submit(optical_worker.work, args)
                try:
                    assert started.wait(timeout=10)
                    with closing(sqlite3.connect(db)) as reader:
                        issued = reader.execute("SELECT issued FROM optical_parse_leases").fetchone()[0]
                        time.sleep(max(0, issued + 5.15 - time.time()))
                        expires = reader.execute("SELECT expires FROM optical_parse_leases").fetchone()[0]
                        assert expires > time.time()
                finally:
                    release.set()
                assert worker.result(timeout=10)["committed"] == 1
        finally:
            server.shutdown()
            run_server.join(5)
