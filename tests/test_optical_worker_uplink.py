import hashlib
from contextlib import closing
import json
import threading

import pytest

from creeperman import optical_catalog, optical_hints, optical_pack, optical_worker
from creeperman.optical_cache import OpticalCache
from creeperman.optical_hub import _Handler, open_server
from creeperman.source_frontier import Frontier


def test_stale_local_inventory_repairs_under_current_lease_and_preserves_distinct_evidence(tmp_path):
    body = b"Visit https://historical.example.org/software"
    sha = hashlib.sha256(body).hexdigest()
    tasks = [dict(token=f"{i:032x}", url=f"https://mirror.example.org/{i}/doc.txt",
                  root=f"https://mirror.example.org/{i}/", kind="member", depth=1, sha=sha,
                  content_type="text/plain", size=len(body)) for i in range(2)]

    class Hub:
        def call(self, route, payload, *, pack_headers):
            assert route == "bodies" and pack_headers["Accept"] == optical_pack.MEDIA_TYPE
            requests = json.loads(payload)["items"]
            assert [i["token"] for i in requests] == [i["token"] for i in tasks]
            # Same bytes, distinct URL leases. Only the second task is still active.
            return [tasks[1]], {sha: body}

    local = tmp_path / "retained.txt"
    local.write_bytes(body)
    stats = dict(local_body_bytes=0, transferred_body_bytes=0, stale=0)
    with OpticalCache(tmp_path / "worker") as cache:
        cache.import_file(local)
        assert sha in cache.hints()
        local.write_bytes(b"x" * len(body))
        live = optical_worker.resolve_bodies(Hub(), "edge", tasks, {}, cache,
                                             {"Accept": optical_pack.MEDIA_TYPE}, stats)
        assert [i["url"] for i in live] == [tasks[1]["url"]]
        assert live[0]["body"] == body and stats == dict(local_body_bytes=0, transferred_body_bytes=len(body), stale=1)
        reused = optical_worker.resolve_bodies(None, "edge", tasks, {}, cache, {}, stats)
        assert len(reused) == 2 and stats["local_body_bytes"] == len(body)
        assert [optical_worker.parse_item(i)["url"] for i in reused] == [i["url"] for i in tasks]


def test_new_worker_negotiates_legacy_json_from_existing_hubs(tmp_path, monkeypatch, capsys):
    origin = "https://mirror.example.org/public/"
    db = tmp_path / "optical.sqlite"
    with closing(Frontier(db)) as f:
        optical_catalog.initialize(f, [origin])
        with f.db:
            optical_catalog.register_lead(f, origin, snapshot=b'{"entries":[]}')
    monkeypatch.setattr(_Handler, "_packed", lambda self: False)
    token = "o" * 40
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", token)
    with open_server(db, token, port=0) as server:
        activity = server.activity
        def old_status():
            result = activity()
            result.pop("limits", None)
            return result
        monkeypatch.setattr(server, "activity", old_status)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            optical_worker.main(["--hub", f"http://127.0.0.1:{server.server_port}", "--worker-id", "disk",
                                 "--state", str(tmp_path / "disk"), "--drain"])
        finally:
            server.shutdown()
            thread.join(5)
    result = json.loads(capsys.readouterr().out)
    assert result["committed"] == 1 and result["capacity"]["hub_inflight_items"] == 32


def test_invalid_repair_response_does_not_attach_another_lease(tmp_path):
    body = b"body"
    sha = hashlib.sha256(body).hexdigest()
    task = dict(token="1"*32, url="https://mirror.example.org/cd/file", root="https://mirror.example.org/cd/",
                kind="member", depth=1, sha=sha, content_type="text/plain", size=len(body))
    class Wrong:
        def call(self, *args, **kwargs):
            return [{**task, "url":"https://mirror.example.org/other/"}], {sha:body}
    with OpticalCache(tmp_path / "worker") as cache, pytest.raises(ValueError, match="lease"):
        optical_worker.resolve_bodies(Wrong(), "n1", [task], {}, cache, {}, dict(stale=0, local_body_bytes=0))


def test_cache_prefix_header_bound():
    digests = [hashlib.sha256(str(i).encode()).hexdigest() for i in range(64)]
    wire = optical_hints.encode_prefixes(digests)
    assert len(wire) <= 684
    assert optical_hints.decode_prefixes(wire) == {sha[:16] for sha in digests}


def test_streamed_claims_publish_and_refill_while_an_earlier_parse_is_blocked(tmp_path, monkeypatch):
    import sqlite3
    import time
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace
    from creeperman.optical_hub import open_server

    root = "https://mirror.example.org/disc/"
    db = tmp_path / "hub.sqlite"
    with closing(Frontier(db)) as f:
        optical_catalog.initialize(f, [root])
        with f.db:
            for name in "abc":
                optical_catalog.register_lead(f, root + name + "/", snapshot=b'{"entries":[]}')
    release = threading.Event()
    started = threading.Event()
    parse = optical_worker.parse_item

    def gated(item):
        if item["url"] == root + "a/":
            started.set()
            assert release.wait(15)
        return parse(item)

    monkeypatch.setattr(optical_worker, "parse_item", gated)
    monkeypatch.setattr(optical_worker, "ProcessPoolExecutor", lambda slots, **_: ThreadPoolExecutor(slots))
    token = "v" * 40
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", token)
    with open_server(db, token, port=0) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        args = SimpleNamespace(hub=f"http://127.0.0.1:{server.server_port}", worker_id="desk",
                               state=tmp_path / "disk", token_file=None, slots=2, batch=2,
                               max_bytes=40, idle_seconds=0.1, stop_file=None, drain=True)
        try:
            with ThreadPoolExecutor(1) as executor:
                job = executor.submit(optical_worker.work, args)
                try:
                    assert started.wait(5)
                    with closing(sqlite3.connect(db)) as reader:
                        deadline = time.monotonic() + 5
                        while time.monotonic() < deadline:
                            states = dict(reader.execute("SELECT url,state FROM optical_tasks"))
                            if states.get(root + "c/") == "expanded":
                                break
                            time.sleep(0.01)
                    # C comes from a subsequent pull. Both B and C must publish before A is released.
                    assert [states[root + x + "/"] for x in "abc"] == ["saved", "expanded", "expanded"]
                finally:
                    release.set()
                result = job.result(timeout=10)
                assert result["committed"] == 3
        finally:
            server.shutdown()
            thread.join(5)


def test_midstream_disconnect_spools_every_remaining_report(tmp_path, monkeypatch):
    import gzip
    import sqlite3
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace

    release = threading.Event()
    def parse(item):
        if item["token"] == "late":
            assert release.wait(5)
        return {"url": item["url"], "token": item["token"], "sha": item["sha"], "result": {}}
    monkeypatch.setattr(optical_worker, "parse_item", parse)
    class Receiver:
        lease_seconds = 120
        def call(self, *args, **kwargs):
            release.set()
            raise optical_worker.RetryLater("interrupted acknowledgement")
    claims = SimpleNamespace(hub=Receiver(), keeper=SimpleNamespace(set=lambda *a: None))
    args = SimpleNamespace(worker_id="desk", stop_file=None, max_bytes=1024, idle_seconds=1)
    items = [dict(token=x, url=x, sha="1" * 64, body=b"x") for x in ("early", "late")]
    with closing(sqlite3.connect(tmp_path / "outbox")) as db, ThreadPoolExecutor(2) as pool:
        optical_worker.bind_spool(db, "https://hub", "desk")
        with pytest.raises(optical_worker.RetryLater):
            optical_worker.stream_claims(items, pool, 2, args, claims, db, {}, 2)
        groups = [json.loads(gzip.decompress(row[0]))["items"] for row in db.execute("SELECT payload FROM outbox")]
        assert [[item["token"] for item in group] for group in groups] == [["early"], ["late"]]


def test_auto_codec_follows_measured_read_rate_and_explicit_overrides(monkeypatch):
    monkeypatch.setattr(optical_pack, "available_codecs", lambda: ("zstd", "gzip", "identity"))
    assert optical_worker.request_codec("auto", 100 * 1024) == "zstd-dense"
    assert optical_worker.request_codec("auto", 10 * 1024**2) == "gzip"
    assert optical_worker.request_codec("gzip", 100 * 1024) == "gzip"
    monkeypatch.setattr(optical_pack, "available_codecs", lambda: ("gzip", "identity"))
    assert optical_worker.pack_headers(optical_worker.request_codec("auto", 1), "missing")["Accept-Encoding"] == "gzip, identity"


def test_default_pulls_unadvertised_original_from_verified_local_index(tmp_path, monkeypatch, capsys):
    from creeperman.optical_hub import open_server

    root = "https://mirror.example.org/edition/"
    db = tmp_path / "frontier.sqlite"
    state = tmp_path / "worker"
    body = b'{"entries":[{"href":"new/","type":"directory"}]}'
    with closing(Frontier(db)) as f:
        optical_catalog.initialize(f, [root])
        with f.db:
            optical_catalog.register_lead(f, root, snapshot=body)
    original = tmp_path / "original"
    original.write_bytes(body)
    with OpticalCache(state, 0) as cache:
        cache.import_file(original)
        for i in range(65):
            path = tmp_path / str(i)
            path.write_bytes(str(i).encode())
            cache.import_file(path)
        assert hashlib.sha256(body).hexdigest() not in cache.hints()
    token = "r" * 48
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", token)
    with open_server(db, token, port=0) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            optical_worker.main(["--hub", f"http://127.0.0.1:{server.server_port}", "--worker-id", "disk",
                                 "--state", str(state), "--drain"])
            assert server.transport_stats()["bodies"]["requests"] == 0
        finally:
            server.shutdown()
            thread.join(5)
    stats = json.loads(capsys.readouterr().out)
    assert (stats["committed"], stats["local_body_bytes"], stats["transferred_body_bytes"]) == (1, len(body), 0)


@pytest.mark.parametrize("inflight_bytes,expected_parallel", [(4096, 40), (280, 20)])
def test_parser_window_crosses_claim_boundaries_and_honors_total_byte_backpressure(tmp_path, monkeypatch,
                                                                                inflight_bytes, expected_parallel):
    import sqlite3
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace

    root = "https://mirror.example.org/parallel/"
    database = tmp_path / "hub.sqlite"
    with closing(Frontier(database)) as frontier:
        optical_catalog.initialize(frontier, [root])
        with frontier.db:
            for i in range(40):
                optical_catalog.register_lead(frontier, root + str(i) + "/", snapshot=b'{"entries":[]}')
    release, filled = threading.Event(), threading.Event()
    lock = threading.Lock()
    started = set()
    parse = optical_worker.parse_item

    def blocked(item):
        with lock:
            started.add(item["token"])
            if len(started) == expected_parallel:
                filled.set()
        assert release.wait(15)
        return parse(item)

    monkeypatch.setattr(optical_worker, "parse_item", blocked)
    monkeypatch.setattr(optical_worker, "ProcessPoolExecutor", lambda slots, **_: ThreadPoolExecutor(slots))
    token = "p" * 40
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", token)
    with open_server(database, token, port=0) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        args = SimpleNamespace(hub=f"http://127.0.0.1:{server.server_port}", worker_id="wide",
                               state=tmp_path / "worker", token_file=None, slots=40, batch=16,
                               max_bytes=256, max_inflight_bytes=inflight_bytes, idle_seconds=0.1,
                               stop_file=None, drain=True, heartbeat=tmp_path / "worker.json")
        try:
            with ThreadPoolExecutor(1) as executor:
                job = executor.submit(optical_worker.work, args)
                try:
                    assert filled.wait(10)
                    with closing(sqlite3.connect(database)) as reader:
                        leased = reader.execute("SELECT count(*) FROM optical_parse_leases WHERE expires>strftime('%s','now')").fetchone()[0]
                    assert leased == expected_parallel
                    assert len(started) == expected_parallel
                finally:
                    release.set()
                result = job.result(15)
                assert result["committed"] == 40
                assert result["capacity"]["parser_slots"] == 40
                assert result["capacity"]["hub_inflight_items"] is None
        finally:
            server.shutdown()
            thread.join(5)
    heartbeat = json.loads((tmp_path / "worker.json").read_bytes())
    assert heartbeat["state"] == "stopped" and not heartbeat["work_active"]
    assert heartbeat["counters"]["committed"] == 40
