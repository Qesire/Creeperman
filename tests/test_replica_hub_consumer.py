from argparse import Namespace
import http.client
from pathlib import Path
from time import monotonic, sleep
import json
import threading

from creeperman import optical_hub, replica_inbox, source_hub
from test_replica_transfer import cdx, put, site


def test_service_auto_imports_received_packet_after_http_ack(tmp_path, site):
    disk, config, _ = site
    state = Path(config["state"])
    state.mkdir(exist_ok=True)
    node = state / "node.json"
    node.write_text(json.dumps(config))
    inbox = state / "incoming"
    settings = Namespace(db=state / "frontier.sqlite", replica_inbox=inbox, replica_config=None,
                         replica_out=None, receive_only=False)
    assert optical_hub.admission_config(settings) == config
    settings.receive_only = True
    assert optical_hub.admission_config(settings) is None
    body = tmp_path / "packet.gz"
    meta = put(tmp_path, cdx(1998, "example-a-replica.org"), disk, out=body.name)
    with optical_hub.open_server(settings.db, "a"*32, port=0, replica_inbox=inbox) as server:
        with optical_hub.consume_inbox(server, config):
            running = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
            running.start()
            try:
                response = replica_inbox.deliver(f"http://127.0.0.1:{server.server_port}", body, "a"*32)
                assert response["uploaded"] == 1
                expected = state / "replica-review" / meta["packet_sha256"]
                until = monotonic() + 12
                while not list(expected.glob("*/receipt.json")) and monotonic() < until:
                    sleep(.05)
                receipt, = expected.glob("*/receipt.json")
                assert json.loads(receipt.read_bytes())["pending_rows"] == 1
            finally:
                server.shutdown()
                running.join()


def test_source_and_optical_hub_share_a_verified_replica_upload(tmp_path, site):
    disk, config, _ = site
    state = Path(config["state"])
    incoming = state / "incoming"
    body = tmp_path / "packet.gz"
    meta = put(tmp_path, cdx(1998, "example-a-replica.org"), disk, out=body.name)
    token = "a" * 32
    with source_hub.open_server(state / "frontier.sqlite", state / "source-hub", token,
                                port=0, replica_inbox=incoming) as source:
        with optical_hub.open_server(state / "optical.sqlite", token, port=0, replica_inbox=incoming) as optical:
            with replica_inbox.consume_inbox(source, config):
                listeners = (source, optical)
                threads = [threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02}) for server in listeners]
                for thread in threads:
                    thread.start()
                try:
                    route = "/v1/replica/" + meta["packet_sha256"]
                    rejected = http.client.HTTPConnection("127.0.0.1", source.server_port)
                    try:
                        rejected.request("HEAD", route)
                        assert rejected.getresponse().status == 401
                    finally:
                        rejected.close()
                    first = replica_inbox.deliver(f"http://127.0.0.1:{source.server_port}", body, token)
                    replay = replica_inbox.deliver(f"http://127.0.0.1:{optical.server_port}", body, token)
                    assert first["uploaded"] == 1 and replay["uploaded"] == 0 and replay["skipped"] == 1
                    assert len(list(incoming.glob("*.cdxr.gz"))) == 1
                    expected = state / "replica-review" / meta["packet_sha256"]
                    until = monotonic() + 12
                    while not list(expected.glob("*/receipt.json")) and monotonic() < until:
                        sleep(.05)
                    receipt, = expected.glob("*/receipt.json")
                    assert json.loads(receipt.read_bytes())["pending_rows"] == 1
                finally:
                    for server, thread in zip(listeners, threads):
                        server.shutdown()
                        thread.join()
