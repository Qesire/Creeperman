from argparse import Namespace
from pathlib import Path
from time import monotonic, sleep
import json
import threading

from creeperman import optical_hub, replica_inbox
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
