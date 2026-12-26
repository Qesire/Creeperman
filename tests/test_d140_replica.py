import threading

import pytest

pytest.importorskip("zstandard")

from d140_support import cdx
from test_d140_direct import TOKEN
from test_d140_local import start, receive, current
from creeperman.d140 import checkpoint, local, replica, transport


def test_authenticated_incremental_mirror_and_restore(tmp_path, monkeypatch):
    monkeypatch.setattr(replica, "PART", 1024*16)
    f, cfg, inbox = start(tmp_path, cold=False)
    parent = None
    store, mirror = tmp_path / "hub", tmp_path / "remote"
    key = "z" * 40
    api = replica.Endpoint(store, "127.0.0.1", key)
    assert not api.permits("127.0.0.2", ["Bearer " + key])
    with transport.Server(("127.0.0.1", 0), TOKEN, frontier=f.central, limits=f.limits, backup=api) as server:
        thread = threading.Thread(target=server.serve_forever, args=(.03,))
        thread.start()
        try:
            url = "http://127.0.0.1:" + str(server.server_port)
            client = transport.Client(url, key)
            intruder = transport.Client(url, TOKEN["w"])
            with pytest.raises(transport.RemoteError) as exc:
                intruder._rpc(replica.ROOT + "head")
            assert exc.value.status == 403
            with pytest.raises(transport.RemoteError):
                client.list_pending("pc")
            for i in range(2):
                receive(f, inbox, cdx("item" + str(i) + ".org"), str(i))
                local.consume(inbox, cfg, processes=1)
                report = checkpoint.capture(inbox.root, store, cfg["source_review"], previous=parent)
                key_id = report["sha256"]
                replica.advance(store, report, parent["sha256"] if parent else None)
                opts = dict(authority=report["authority"], kind=inbox.kind, reserve=0)
                result = replica.pull(client, mirror, **opts)
                assert result["objects"] == 1 and result["head"]["sha256"] == key_id
                assert (store / "confirmed" / (key_id + ".json")).is_file()
                assert replica.pull(client, mirror, **opts)["bytes"] == 0
                # A matching HEAD still belongs to its pinned authority.
                with pytest.raises(ValueError, match="untrusted checkpoint"):
                    replica.pull(client, mirror, **{**opts, "authority": "0" * 64})
                with pytest.raises(ValueError):
                    replica.advance(store, report, expected=None)
                parent = report
            checkpoint.restore(mirror, parent["sha256"], tmp_path / "offline")
            assert current(inbox.root) == current(tmp_path / "offline")
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("stage", ["part", "torn-block", "complete", "published"])
def test_mirror_restart_reserves_only_missing_archive_bytes(tmp_path, monkeypatch, stage):
    from contextlib import contextmanager
    from io import BytesIO
    from types import SimpleNamespace
    from creeperman.d140.common import decode, wire

    f, cfg, inbox = start(tmp_path, cold=False)
    local.consume(inbox, cfg, processes=1)
    hub, mirror = tmp_path / "hub", tmp_path / "mirror"
    report = checkpoint.capture(inbox.root, hub, cfg["source_review"])
    replica.advance(hub, report, None)
    endpoint = replica.Endpoint(hub, "127.0.0.1", "x" * 40)
    fetched = []

    class Peer:
        context = None

        def _rpc(self, path, body=None):
            data = wire(body) if body else b""
            return decode(endpoint.request(path.removeprefix(replica.ROOT), "POST" if body else "GET",
                                           BytesIO(data), len(data)))

        @contextmanager
        def _request(self, path):
            fetched.append(int(path.rsplit("/", 1)[-1]))
            data = endpoint.request(path.removeprefix(replica.ROOT), "GET", None, 0)
            with BytesIO(data) as response:
                response.length = len(data)
                yield response

    key, size = report["sha256"], report["size"]
    monkeypatch.setattr(replica, "PART", size // 4)
    mirror.mkdir()
    raw = (hub / (key + ".zst")).read_bytes()
    retained = {"part": replica.PART, "torn-block": replica.PART * 3 // 2}.get(stage, size)
    path = mirror / (key + ".zst")
    staged = path if stage == "published" else path.with_suffix(".part")
    staged.write_bytes(raw[:retained])
    reserve = 1024
    available = reserve + size - retained

    def usage(folder):
        # Truncation frees the torn suffix. Keep the committed prefix even
        # if the remaining space still falls short of the reserve.
        current = path if path.exists() else staged
        return SimpleNamespace(free=available + retained - current.stat().st_size)

    monkeypatch.setattr(replica, "shutil", SimpleNamespace(disk_usage=usage))
    opts = dict(authority=report["authority"], kind=inbox.kind, reserve=reserve)
    with pytest.raises(ValueError, match="insufficient mirror space"):
        replica.pull(Peer(), mirror, **opts)
    assert not fetched and replica.head(mirror) is None
    assert staged.read_bytes() == raw[:replica.PART if retained < size else size]
    available += 1
    assert replica.pull(Peer(), mirror, **opts)["head"]["sha256"] == key
    assert fetched == (list(range(1, (size + replica.PART - 1) // replica.PART)) if retained < size else [])
    assert path.read_bytes() == raw
    assert (hub / "confirmed" / (key + ".json")).is_file()
