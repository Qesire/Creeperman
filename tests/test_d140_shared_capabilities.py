"""The last claim of a parallel node cannot hide an unrelated decoder."""
from d140_support import KIND, Fleet
from test_d140_elastic import PIN, record, offer

from creeperman.d140 import gate, native, registry
from creeperman.d140.common import MIB, database
from creeperman.d140.frontier import Frontier


def test_specialized_lane_cannot_replace_general_lane_or_add_memory(tmp_path):
    f = Fleet(tmp_path)
    c = Frontier(tmp_path/"ctrl", workers={}, consumer_id="pc", data_kind=KIND, clock=f.clock,
                 elastic={"releases": [PIN]}, publisher={"reserve_bytes": 0, "claimants": ["spot1"]})
    registry.change(c, "spot1", 0, record=record(capabilities=["text", "periodical"]))

    def send(slot, *formats, limit=1, free=2*MIB):
        body = offer(f, capabilities=list(formats), adapters=native.versions(formats),
                     limit=limit, available_outbox_bytes=free, stream=dict(slot=slot, unlinked=[]))
        assert not c.claim_batch("spot1", body)["tasks"]

    def online(*caps, output=1):
        with database(c.path) as db:
            return gate.online(c, db, f.now, caps=set(caps), output=output)

    send(0, "text", "periodical")
    send(1, "periodical", free=MIB)
    nodes, rooms = online("text")
    assert nodes == {"spot1": {"text"}}
    assert rooms["spot1"]["capacity"] == MIB
    assert not online("text", output=MIB+1)[0]
    assert online("periodical")[0] == {"spot1": {"periodical"}}
    f.now += 301
    send(1, "periodical")
    assert online("text")[0]
    f.now += 300
    assert not online("text")[0] and online("periodical")[0]
    send(0, "text", "periodical")
    send(0, "periodical")
    assert not online("text")[0]
    send(2, "text")
    send(1, "periodical", limit=0)
    assert not online("periodical", "text")[0]
    send(1, "periodical")
    assert not online("text")[0]
    send(2, "text")
    registry.change(c, "spot1", 1, state="draining")
    assert not online("text")[0]
