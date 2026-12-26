"""Long-poll hints must fit the actual claim envelope without changing the journal."""
import http.client
from dataclasses import replace

import pytest

pytest.importorskip("zstandard")

from test_d140_claim_groups import pack, setup
from test_d140_direct import server

from creeperman.d140 import claim_groups, transport
from creeperman.d140.common import database, uid, wire


@pytest.mark.parametrize("slots", [1, 6])
def test_claim_at_rpc_limit_replays_without_wait_or_truncation(tmp_path, slots, monkeypatch):
    f, intake, _, _ = setup(tmp_path, 0)
    f.limits = f.central.limits = replace(f.limits, rpc=8192)
    claims = [f.claim(stream=dict(slot=i, unlinked=[])) for i in range(slots)]
    peers = [(None, claim) for claim in claims]
    message = claims[0] if slots == 1 else pack(peers)
    # Opaque extension bytes make the boundary independent of disk size,
    # generated IDs and optional fields added by future worker releases.
    claims[0]["extension"] = ""
    claims[0]["extension"] = "x" * (f.limits.rpc - len(wire(message)))
    original = wire(message)
    assert len(original) == f.limits.rpc
    seen = []
    send = http.client.HTTPConnection.request

    def capture(self, method, path, *, body, headers):
        seen.append(body)
        return send(self, method, path, body=body, headers=headers)

    monkeypatch.setattr(http.client.HTTPConnection, "request", capture)
    with server(f, intake) as client:
        def submit():
            if slots == 1:
                return client.claim_batch("w", claims[0])
            tickets = [claim_groups._Ticket(client, claim) for claim in claims]
            assert list(claim_groups._pages(tickets, f.limits)) == [tickets]
            return client.claim_slots([(client, claim) for claim in claims])

        first = submit()
        assert first == submit()
        assert seen == [original, original] and wire(message) == original
        claims[0]["extension"] += "x"
        with pytest.raises(ValueError, match="RPC request too large"):
            if slots == 1:
                client.claim_batch("w", claims[0])
            else:
                client.claim_slots([(client, claim) for claim in claims])
        assert len(seen) == 2
    with database(f.central.path) as db:
        assert db.execute("SELECT count(*) FROM operations WHERE method='claim_batch'").fetchone()[0] == slots


@pytest.mark.parametrize("slots", [1, 6])
@pytest.mark.parametrize("control", ["input_offer", "unlinked"])
def test_control_work_skips_optional_wait_for_entire_page(tmp_path, monkeypatch, slots, control):
    f, _, _, _ = setup(tmp_path, 0)
    claims = [f.claim(stream=dict(slot=i, unlinked=[])) for i in range(slots)]
    if control == "input_offer":
        claims[-1]["input_offer"] = uid()
    else:
        claims[-1]["stream"]["unlinked"].append(dict(batch_id="a"*64, attempt_id=uid(), sha256="b"*64))
    client = transport.Client("http://127.0.0.1", uid(), limits=f.limits)
    peers = [(client, claim) for claim in claims]
    original = wire(claims[0] if slots == 1 else pack(peers))

    def capture(self, method, path, *, body, headers):
        assert body == original
        raise ConnectionError("captured before send")

    monkeypatch.setattr(http.client.HTTPConnection, "request", capture)
    with pytest.raises(ConnectionError, match="captured"):
        if slots == 1:
            client.claim_batch("w", claims[0])
        else:
            client.claim_slots(peers)
