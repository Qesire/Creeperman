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
                with pytest.raises(ValueError):
                    replica.advance(store, report, expected=None)
                parent = report
            checkpoint.restore(mirror, parent["sha256"], tmp_path / "offline")
            assert current(inbox.root) == current(tmp_path / "offline")
        finally:
            server.shutdown()
            thread.join()
