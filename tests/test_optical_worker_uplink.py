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
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            optical_worker.main(["--hub", f"http://127.0.0.1:{server.server_port}", "--worker-id", "disk",
                                 "--state", str(tmp_path / "disk"), "--drain"])
        finally:
            server.shutdown()
            thread.join(5)
    assert json.loads(capsys.readouterr().out)["committed"] == 1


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
