import hashlib
import http.client
import json
import threading
from contextlib import closing, contextmanager

import pytest

from creeperman import optical_catalog as catalog, optical_leases as leases, optical_pack as pack
from creeperman.optical_hub import open_server
from creeperman.source_frontier import Frontier

ROOT = "http://cd.textfiles.com/library/"
TOKEN = "hub-uplink-" * 4


def seed(f, root, name, body):
    with f.db:
        catalog.register_lead(f, root + name + "/", snapshot=body)


@contextmanager
def hub(path):
    with open_server(path, TOKEN, port=0) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield server.server_address[:2]
        finally:
            server.shutdown()
            thread.join(5)


def post(addr, route, value, headers=None):
    with closing(http.client.HTTPConnection(*addr, timeout=5)) as conn:
        conn.request("POST", "/v1/" + route, body=json.dumps(value).encode(),
                     headers={"Content-Type": "application/json", "Authorization": "Bearer " + TOKEN,
                              "Accept": pack.MEDIA_TYPE, "Accept-Encoding": "gzip", **(headers or {})})
        response = conn.getresponse()
        data = response.read()
        if response.getheader("Content-Type") == pack.MEDIA_TYPE:
            return response.status, pack.decode_pack(data, response.getheader("Content-Encoding", "identity"))
        return response.status, data


def test_metadata_first_exact_and_repair_are_fenced_on_real_http(tmp_path):
    path = tmp_path / "optical.sqlite"
    cold, hot = b"retained guide" * 40, b"prior edition" * 50
    digest = hashlib.sha256(hot).hexdigest()
    with closing(Frontier(path)) as f:
        catalog.initialize(f, [ROOT])
        for name, body in [("A", cold), ("B", hot), ("C", cold)]:
            seed(f, ROOT, name, body)
    request = {"worker": "workstation", "count": 3, "max_bytes": 4 * 1024, "pull_id": "a" * 32}
    with hub(path) as address:
        code, (items, bodies, _) = post(address, "claim", request, {"X-Creeperman-Have": digest})
        assert code == 200 and len(items) == 3 and list(bodies.values()) == [cold]
        code, (again, nothing, _) = post(address, "claim", request, {"X-Creeperman-Body-Mode": "manifest"})
        assert again == items and not nothing
        bindings = [{k: t[k] for k in ("url", "sha", "token")} for t in items]
        repair = {"worker": "workstation", "items": bindings}
        code, (full, repaired, _) = post(address, "bodies", repair)
        assert code == 200 and full == items and set(repaired.values()) == {hot, cold}
        assert post(address, "bodies", {**repair, "worker": "other"})[1][:2] == ([], {})
        assert post(address, "bodies", {**repair, "items": [{**bindings[0], "url": ROOT}]})[1][:2] == ([], {})
        assert post(address, "bodies", {**repair, "items": [{**bindings[0], "sha": digest}]})[1][:2] == ([], {})
        assert post(address, "bodies", {**repair, "items": bindings * 2})[0] == 400
        assert post(address, "bodies", repair, {"Accept": "application/json"})[0] == 406
        assert post(address, "bodies", repair, {"Authorization": "Bearer " + "z" * 32})[0] == 401
        assert post(address, "claim", request, {"X-Creeperman-Have": ",".join([digest] * 65)})[0] == 400
        assert post(address, "claim", request, {"X-Creeperman-Body-Mode": "unsafe"})[0] == 400
        assert post(address, "claim", request, {"X-Creeperman-Have": "x"})[0] == 400
        with closing(Frontier(path)) as f:
            seed(f, ROOT, "B", b"replacement")
        _, (live, repaired, _) = post(address, "bodies", repair)
        assert live == [items[0], items[2]] and list(repaired.values()) == [cold]


def test_cache_affinity_preserves_head_and_replay_and_avoids_blob_reads(tmp_path):
    path = tmp_path / "optical.sqlite"
    body = b"already on worker"
    digest = hashlib.sha256(body).hexdigest()
    options = dict(limit=2, max_bytes=8 * 1024, min_bytes=0, lease_seconds=60,
                   roots=[ROOT], pull_id="b" * 32, now=100)
    with closing(Frontier(path)) as f:
        catalog.initialize(f, [ROOT])
        leases.initialize(f)
        for key in "abcdefghi":
            seed(f, ROOT, key, body if key in "dhi" else key.encode())
        statements = []
        f.db.set_trace_callback(statements.append)
        selected, contents = leases.packed_claim(f, "edge", have=[digest], **options)
        assert [s["url"] for s in selected] == [ROOT + "a/", ROOT + "d/"]
        assert list(contents.values()) == [b"a"]
        selects = [s for s in statements if "SELECT sha,bytes FROM bodies" in s]
        assert len(selects) == 1 and digest not in selects[0]
        statements.clear()
        replay, contents = leases.packed_claim(f, "edge", have=[], manifest_only=True, **options)
        assert selected == replay and contents == {}
        assert not any("SELECT sha,bytes FROM bodies" in s for s in statements)
        bindings = [{k: x[k] for k in ("url", "sha", "token")} for x in selected]
        for args in ({"now": 160}, {"roots": [], "now": 101}):
            rows, contents = leases.missing_bodies(f, "edge", bindings, **args)
            assert rows == [] and contents == {}
        f.db.set_trace_callback(None)


def test_compact_hint_collision_repairs_by_full_sha_under_same_lease(tmp_path):
    from creeperman.optical_hints import decode_prefixes, encode_prefixes

    raw = b"immutable source" * 200
    sha = hashlib.sha256(raw).hexdigest()
    # A hypothetical unrelated cached digest shares the first eight bytes.
    other = sha[:16] + "0" * 48
    assert other != sha
    hint = encode_prefixes([other])
    assert decode_prefixes(hint) == {sha[:16]}
    assert len(encode_prefixes([hashlib.sha256(bytes([i])).hexdigest() for i in range(64)])) == 684
    path = tmp_path / "compact.sqlite"
    with closing(Frontier(path)) as f:
        catalog.initialize(f, [ROOT])
        seed(f, ROOT, "guide", raw)
    request = {"worker": "edge", "count": 1, "max_bytes": 8192, "pull_id": "f" * 32}
    with hub(path) as address:
        for invalid in ("-" * 8, "YQ==", "A" * 685):
            assert post(address, "claim", request, {"X-Creeperman-Cache": invalid})[0] == 400
        assert post(address, "claim", request, {"X-Creeperman-Cache": hint, "X-Creeperman-Have": other})[0] == 400
        code, ([task], omitted, _) = post(address, "claim", request, {"X-Creeperman-Cache": hint})
        assert code == 200 and not omitted and task["sha"] == sha
        binding = {k: task[k] for k in ("url", "token", "sha")}
        code, ([again], repaired, _) = post(address, "bodies", {"worker": "edge", "items": [binding]})
        assert code == 200 and again == task and repaired == {sha: raw}
        bad = {**binding, "sha": other}
        assert post(address, "bodies", {"worker": "edge", "items": [bad]})[1][:2] == ([], {})


def test_dense_preference_requires_negotiated_zstd(tmp_path, monkeypatch):
    path = tmp_path / "levels.sqlite"
    with closing(Frontier(path)) as f:
        catalog.initialize(f, [ROOT])
        seed(f, ROOT, "edition", b"example " * 400)

    encode = pack.encode_pack
    selected = []

    def record(items, bodies, lease_seconds, codec):
        selected.append(codec)
        return encode(items, bodies, lease_seconds, codec)

    monkeypatch.setattr(pack, "encode_pack", record)
    request = {"worker": "edge", "count": 1, "max_bytes": 8192, "pull_id": "e" * 32}
    with hub(path) as address:
        assert post(address, "claim", request, {"X-Creeperman-Zstd-Level": "9"})[0] == 200
        assert selected.pop() == "gzip"
        code, payload = post(address, "claim", request, {"Accept-Encoding": "zstd,gzip"})
        assert code == 200
        assert selected.pop() == ("zstd" if pack.ZSTD_AVAILABLE else "gzip")
        code, payload = post(address, "claim", request, {"Accept-Encoding": "zstd,gzip", "X-Creeperman-Zstd-Level": "9"})
        assert code == 200 and payload[1]
        assert selected.pop() == ("zstd-dense" if pack.ZSTD_AVAILABLE else "gzip")
