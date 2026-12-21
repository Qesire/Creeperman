"""One send per small RPC. Leave streamed updates incremental."""
import http.client
import pytest
from creeperman.d140.transport import _ControlTLS


@pytest.mark.parametrize("size", [1, 743, 8192, 8193])
def test_control_frames_and_body_unchanged(monkeypatch, size):
    buf = []
    monkeypatch.setattr(http.client.HTTPSConnection, "send", lambda _, data: buf.append(bytes(data)))
    payload = b'x' * size
    kwargs = dict(body=payload, headers={"Content-Type": "application/json"})
    http.client.HTTPSConnection("local.invalid").request("POST", "/v1/claim_batch", **kwargs)
    expected = b"".join(buf)
    buf.clear()
    _ControlTLS("local.invalid").request("POST", "/v1/claim_batch", **kwargs)
    assert b"".join(buf) == expected
    assert len(buf) == (1 if size <= 8192 else 2)


def test_evidence_never_buffered(monkeypatch):
    buf = []
    monkeypatch.setattr(http.client.HTTPSConnection, "send", lambda _, data: buf.append(bytes(data)))
    def stream():
        for i in range(3):
            assert len(buf) == 1+i
            yield b"x"
    _ControlTLS("local.invalid").request("POST", "/v1/submit_batch", body=stream(), headers={"Content-Length": "3"})
    assert buf[1:] == [b"x"]*3
