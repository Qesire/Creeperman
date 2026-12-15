"""Exercise source-hub shutdown over local HTTP/1.1 sockets."""
from contextlib import closing
import hashlib
from http.client import HTTPConnection
import io
import json
import threading

import pytest

from creeperman.source_hub import SourceHandler, open_server


TOKEN = "drain-fixture-" + "a" * 32
HEADERS = {"Authorization": "Bearer " + TOKEN}


@pytest.fixture
def live_hub(tmp_path):
    with open_server(None, tmp_path / "hub", TOKEN, port=0) as server:
        thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
        thread.start()
        try:
            with closing(HTTPConnection(*server.server_address[:2], timeout=5)) as client:
                yield server, client
        finally:
            if thread.is_alive():
                server.shutdown()
            thread.join()


def test_drain_retires_poll_connection_after_returning_complete_reply(live_hub, monkeypatch):
    server, client = live_hub
    client.connect()
    original = client.sock
    for _ in range(2):
        client.request("GET", "/v1/status", headers=HEADERS)
        response = client.getresponse()
        assert response.status == 200 and json.loads(response.read())["ready"]
        assert client.sock is original

    entered, release = threading.Event(), threading.Event()

    def last_status():
        entered.set()
        assert release.wait(5)
        return {"final": True}

    monkeypatch.setattr(server, "activity", last_status)
    client.request("GET", "/v1/status", headers=HEADERS)
    try:
        assert entered.wait(5)
        server.shutdown()
    finally:
        release.set()
    response = client.getresponse()
    assert response.status == 200 and json.loads(response.read()) == {"final": True}
    assert response.getheader("Connection") == "close"
    assert client.sock is None


def test_drain_after_headers_finishes_original_and_closes_without_another_poll(live_hub, monkeypatch):
    server, client = live_hub
    data = b"original bytes" * 100_000
    digest = hashlib.sha256(data).hexdigest()
    release = threading.Event()

    class PausedBody(io.BytesIO):
        def read(self, size):
            assert release.wait(5)
            return super().read(size)

    def stream(handler):
        handler._stream_original(PausedBody(data), digest, len(data))

    monkeypatch.setattr(SourceHandler, "do_GET", stream)
    client.request("GET", "/v1/objects/" + digest, headers=HEADERS)
    try:
        response = client.getresponse()
        assert response.status == 200 and not response.will_close
        server.shutdown()
    finally:
        release.set()
    assert response.read() == data
    # The peer must retire the socket even though shutdown came too late
    # to advertise Connection: close in this response.
    assert client.sock.recv(1) == b""
