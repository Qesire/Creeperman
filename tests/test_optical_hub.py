import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import gzip
import http.client
import json
import socket
import threading

import pytest

from creeperman import optical_catalog
from creeperman.optical_hub import decode_entity, encode_entity, load_token, open_server
from creeperman.source_frontier import Frontier


TOKEN = "1234567890abcdef" * 2
ROOT = "http://cd.textfiles.com/fixtures/"
RAW = (b"<title>Index of /fixtures</title><h1>Index of /fixtures</h1>"
       b'<a href="AmigaReport/">AmigaReport</a>' + b" " * 1000)


@contextmanager
def serving(path, **options):
    with open_server(path, TOKEN, port=0, **options) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield server.server_address[:2]
        finally:
            server.shutdown()
            thread.join(5)


def request(address, route, data=None, *, token=TOKEN, headers=None, raw=None):
    conn = http.client.HTTPConnection(*address, timeout=5)
    method = "GET" if raw is None and data is None else "POST"
    entity = raw if data is None else encode_entity(data, True)[0]
    fields = {"Content-Type":"application/json", "Accept-Encoding":"gzip", "Authorization":"Bearer " + token}
    if data is not None and entity.startswith(b"\x1f\x8b"):
        fields["Content-Encoding"] = "gzip"
    try:
        conn.request(method, "/v1/" + route, body=entity, headers={**fields, **(headers or {})})
        response = conn.getresponse()
        body = response.read()
        return response.status, decode_entity(body, response.getheader("Content-Encoding", "")) if body else None
    finally:
        conn.close()


def test_authenticated_microbatches_with_separate_clients_and_hub_restart(tmp_path):
    path = tmp_path / "frontier.sqlite"
    f = Frontier(path)
    optical_catalog.initialize(f, [ROOT])
    with f.db:
        for index in range(4):
            optical_catalog.register_lead(f, ROOT + f"disc-{index}/", snapshot=RAW)
    f.close()
    with serving(path) as address:
        assert request(address, "claim", {"worker":"a","count":8,"max_bytes":2**20}, token="x")[0] == 401
        assert request(address, "status", token="x")[0] == 401
        with ThreadPoolExecutor(2) as pool:
            replies = list(pool.map(lambda name: request(
                address, "claim", {"worker":name,"count":2,"max_bytes":2**20,"pull_id":name*32}), ["a", "b"]))
        assert all(status == 200 for status, _ in replies)
        batches = [r["items"] for _, r in replies]
        assert [len(batch) for batch in batches] == [2, 2]
        retry = request(address, "claim", {"worker":"a","count":2,"max_bytes":2**20,"pull_id":"a"*32})
        assert retry[1]["items"] == batches[0]
        assert len({item["url"] for batch in batches for item in batch}) == 4
        assert all(base64.b64decode(item["body_b64"], validate=True) == RAW for batch in batches for item in batch)
        a = batches[0][0]
        renewed = request(address, "renew", {"worker":"a","tokens":[a["token"]]})[1]
        assert renewed["items"][0]["status"] == "renewed" and renewed["lease_seconds"] == 120
        report = {k:a[k] for k in ("url", "token", "sha")}
        report["result"] = optical_catalog.parse_payload(a, RAW)
        assert request(address, "complete", {"worker":"b", "items":[report]})[1]["items"][0]["status"] == "stale"
        assert request(address, "complete", {"worker":"a", "items":[report]})[1]["items"][0]["status"] == "committed"
        status = request(address, "status")[1]
        assert (status["leased"], status["committed"], status["claimable"]) == (3, 1, 0)
        assert status["transport"]["claim"]["requests"] == 3
        assert 0 < status["transport"]["claim"]["response_bytes"] < 4 * len(RAW)
    with serving(path) as address:
        assert request(address, "complete", {"worker":"a","items":[report]})[1]["items"][0]["status"] == "replayed"


def test_bad_encoding_size_range_and_request_limit(tmp_path):
    path = tmp_path / "frontier.sqlite"
    with serving(path) as address:
        assert request(address, "claim", raw=gzip.compress(b" " * 8193),
                       headers={"Content-Encoding":"gzip"})[0] == 413
        assert request(address, "claim", raw=gzip.compress(b"{}") + gzip.compress(b"{}"),
                       headers={"Content-Encoding":"gzip"})[0] == 400
        assert request(address, "claim", raw=gzip.compress(b"{}")[:-1],
                       headers={"Content-Encoding":"gzip"})[0] == 400
        assert request(address, "claim", raw=b"{}", headers={"Content-Type":"text/plain"})[0] == 415
        assert request(address, "claim", {"worker":"a","count":33,"max_bytes":1})[0] == 400
        assert request(address, "claim", {"worker":"a","count":1,"max_bytes":-1})[0] == 400
        assert request(address, "claim", {"worker":"a","count":True,"max_bytes":1})[0] == 400
        assert request(address, "complete", {"worker":"a","items":[]})[0] == 400
        assert request(address, "fetch", {"url":ROOT})[0] == 404

    with serving(path, concurrency=1) as address, socket.create_connection(address, timeout=3) as slow:
        slow.sendall(("POST /v1/claim HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer " + TOKEN
                      + "\r\nContent-Type: application/json\r\nContent-Length: 80\r\n"
                        "Expect: 100-continue\r\n\r\n").encode())
        assert b"100 Continue" in slow.recv(500)
        # A slow batch occupies its slot but a peer can still inspect the hub.
        assert request(address, "status")[0] == 200
        assert request(address, "claim", {"worker":"a","count":1,"max_bytes":10})[0] == 503
        slow.sendall(b"{}" + b" " * 78)
        assert b"400" in slow.recv(500)


def test_endpoint_binding_and_credentials(tmp_path, monkeypatch):
    path = tmp_path / "token"
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)
    assert load_token() == TOKEN
    path.write_text(TOKEN + "\n")
    assert load_token(path) == TOKEN
    with pytest.raises(ValueError, match="loopback"):
        open_server(tmp_path / "test.sqlite", TOKEN, host="0.0.0.0")
    with pytest.raises(ValueError, match="bearer"):
        open_server(tmp_path / "test.sqlite", "short")
    with pytest.raises(ValueError):
        decode_entity(b"{}", "br")


def test_reconnecting_outbox_checks_receipts_without_sending_results(tmp_path):
    from creeperman.source_frontier import digest

    path = tmp_path / "receipts.sqlite"
    f = Frontier(path)
    optical_catalog.initialize(f, [ROOT])
    with f.db:
        for i in range(3):
            optical_catalog.register_lead(f, ROOT + f"{i}/", snapshot=RAW)
    f.close()
    with serving(path) as address:
        claimed = request(address, "claim", {"worker":"a", "count":3, "max_bytes":8192})[1]["items"]
        reports, manifest = [], []
        for i, task in enumerate(claimed):
            binding = {key:task[key] for key in ("url", "sha", "token")}
            result = None if i == 1 else optical_catalog.parse_payload(task, RAW)
            reports.append({**binding, "result":result})
            manifest.append({**binding, "result_sha":None if result is None else digest(result)})
        assert [r["status"] for r in request(address, "complete", {"worker":"a", "items":reports[:2]})[1]["items"]] == [
            "committed", "deferred"]
        def states(worker, items):
            code, reply = request(address, "receipts", {"worker":worker, "items":items})
            assert code == 200
            return [r["status"] for r in reply["items"]]
        before = request(address, "status")[1]
        assert states("a", manifest) == ["replayed", "deferred", "pending"]
        assert states("b", manifest) == ["stale", "stale", "stale"]
        assert states("a", [{**manifest[0], "result_sha":"0"*64}, {**manifest[0], "url":ROOT},
                            {**manifest[0], "sha":"0"*64}, {**manifest[1], "result_sha":"0"*64}]) == [
                                "conflict", "stale", "stale", "stale"]
        assert request(address, "receipts", {"worker":"a", "items":[manifest[0]]*33})[0] == 400
        assert request(address, "receipts", raw=gzip.compress(b" " * (192 * 1024 + 1)),
                       headers={"Content-Encoding":"gzip"})[0] == 413
        assert request(address, "receipts", {"worker":"a", "items":manifest}, token="x")[0] == 401
        after = request(address, "status")[1]
        assert before["transport"]["complete"] == after["transport"]["complete"]
        assert (before["leased"], before["committed"]) == (after["leased"], after["committed"])


def test_hub_cli_claims_only_snapshots_above_configured_hybrid_floor(tmp_path, monkeypatch):
    from creeperman import optical_hub

    path = tmp_path / "hybrid.sqlite"
    config = tmp_path / "optical.json"
    config.write_text(json.dumps({"roots":[ROOT], "parse_mode":"hybrid", "remote_min_bytes":len(RAW)}))
    recovered = "https://mirror.example.org/recovered-edition/"
    closed = "https://mirror.example.org/closed-edition/"
    seeds = tmp_path / "seeds.json"
    seeds.write_text(json.dumps({"research_assets": "assets.json"}))
    (tmp_path / "assets.json").write_text(json.dumps({"schema": "historical-source-assets-v1", "assets": [
        {"id": "historical", "family": "optical", "citations": [recovered], "operations": [
            {"kind": "optical_inventory", "status": state, "url": url, "operator": "list-v1", "scope": "one-edition"}
            for state, url in (("open", recovered), ("closed", closed))]}]}))
    f = Frontier(path)
    optical_catalog.initialize(f, [ROOT, recovered, closed])
    with f.db:
        optical_catalog.register_lead(f, ROOT + "short/", snapshot=RAW[:-1])
        optical_catalog.register_lead(f, ROOT + "at-threshold/", snapshot=RAW)
        optical_catalog.register_lead(f, recovered, snapshot=RAW)
        optical_catalog.register_lead(f, closed, snapshot=RAW)
    f.close()
    monkeypatch.setenv("CREEPERMAN_WORKER_TOKEN", TOKEN)

    def serve_one_claim(hub):
        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(request, hub.server_address[:2], "claim",
                                 {"worker":"laptop", "count":8, "max_bytes":8192})
            hub.handle_request()
            status, reply = future.result(3)
        assert status == 200
        assert {task["url"] for task in reply["items"]} == {ROOT + "at-threshold/", recovered}

    monkeypatch.setattr(optical_hub._Hub, "serve_forever", serve_one_claim)
    optical_hub.main(["--db", str(path), "--config", str(config), "--research-seeds", str(seeds), "--port", "0"])
