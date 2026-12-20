"""Exact six-year lookup, three-wire comparison, fallback and canonical ACK identity."""

from pathlib import Path

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, Fleet, cdx, config
from test_d140_delivery import serving

from creeperman.core import audit_binding
from creeperman.d140 import compact, probe
from creeperman.d140.common import MIB, database, decode, save, uid
from creeperman.d140.inbox import Inbox
from creeperman.d140.transport import Client, RemoteError


@pytest.fixture
def frozen(tmp_path):
    settings = config(tmp_path)
    authority = audit_binding(Path(settings["audit"]), Path(settings["model"]))[0]["id"]
    cfg = {k: settings[k] for k in ("baseline", "audit", "model", "data_kind")}
    path = tmp_path / "frozen.json"
    save(path, dict(cfg, authority=authority, index="sparse"))
    with probe.open_baseline(path, prepare=True) as f:
        assert f.index.metrics["years_built"] == 6
    with probe.open_baseline(path) as f:
        assert f.index.metrics["years_reused"] == 6
        yield f


def frames(tmp_path):
    f = Fleet(tmp_path)
    raw = b"".join(cdx("same.org", digest=f"test{i}") for i in range(650))
    raw += cdx("new.org").replace(b"\n", b"\r\n") + b"damaged\r" + cdx("same.org", "garbage").rstrip()
    f.enqueue(raw)
    assert f.worker.tick()["state"] == "complete"
    (e,) = f.pending()
    m = e["manifest"]
    with f.box.reader(m["batch_id"]) as (stream, _):
        task, lines = compact.read(stream, m, f.limits)
    assert len(lines) == 653 and lines[-2] == "damaged\r" and not lines[-1].endswith("\n")
    return f, task, m, lines


def test_exact_keys_version_year_and_no_lookup_of_undated(tmp_path, frozen):
    _, task, m, lines = frames(tmp_path)
    names = [
        (1996, "example.com"),
        (1996, "www.example.com"),
        (1998, "example.com"),
        (1998, "www.example.com"),
        (1997, "example.com"),
    ] + [None] * 648
    query = probe.request(m, names, frozen.authority, KIND)
    reply = frozen.probe(query)
    proof = probe.receipt(query, reply, names)
    assert proof["matched_rows"] == 3 and proof["dated"] == 5 and proof["unique"] == 5
    for wrong in (
        dict(authority="0" * 64),
        dict(data_kind="recorded"),
        dict(keys=[[1999, "http://site.com"]]),
        dict(keys=[[1999, "same.org"]] * 2),
        dict(physical=6),
        dict(keys=[[2002, "same.org"]]),
    ):
        with pytest.raises(ValueError):
            frozen.probe({**query, **wrong})
    with pytest.raises(ValueError):
        probe.receipt(query, {**reply, "hits": "ff"}, names)
    with pytest.raises(ValueError):
        probe.receipt(query, {**reply, "query": "0" * 64}, names)


def test_bit_identical_rebuild_three_routes_and_no_undated_loss(tmp_path, frozen):
    f, task, m, lines = frames(tmp_path)
    original = f.box.file(m["batch_id"]).read_bytes()
    plain = compact.compact(m, lines, f.limits)
    replay = tmp_path / "plain"
    compact.restore(plain, replay, task, m, f.limits)
    assert replay.read_bytes() == original
    mixed, info = compact.variants(
        m, task, lines, f.limits, service=frozen, authority=frozen.authority, compare=True
    )
    assert info["proof"]["matched_rows"] == 650 and info["proof"]["physical"] == 653
    assert info["proof"]["dated"] == 651 and info["probe_total"] < len(original)
    path = tmp_path / "restored"
    compact.restore(mixed, path, task, m, f.limits, authority=frozen.authority)
    assert path.read_bytes() == original
    with pytest.raises(ValueError):
        compact.restore(mixed, tmp_path / "invalid", task, m, f.limits, authority="0" * 64)
    with pytest.raises(compact.ERRORS):
        compact.restore(plain + b"extra", tmp_path / "extra", task, m, f.limits)
    broken = compact.compact(m, lines[:-1], f.limits)
    with pytest.raises(ValueError):
        compact.restore(broken, tmp_path / "short", task, m, f.limits)
    body, info = compact.variants(
        m, task, lines, f.limits, service=frozen, authority=frozen.authority, overhead=len(original)
    )
    assert body is None and not info["probe_requested"]


@pytest.mark.parametrize("mode", ["probe", "physical", "error", "corrupt"])
def test_optional_delivery_one_canonical_receipt(tmp_path, frozen, mode):
    f, task, m, lines = frames(tmp_path)
    token = uid()

    class Broken(compact.Transfer):
        def offer(self, *args):
            return b"unreadable"

    with serving({"allowed": token}, probe=frozen) as probe_url:
        service = Client(probe_url, token if mode != "error" else uid())
        with pytest.raises(RemoteError):
            service.list_pending("pc")
        events = []
        wire = compact.Transfer(service=service, authority=frozen.authority, observe=events.append)
        if mode == "physical":
            wire = compact.Transfer()
        if mode == "corrupt":
            wire = Broken()
        pc = Inbox(
            tmp_path / "pc",
            "pc",
            KIND,
            backlog_bytes=4 * MIB,
            disk_reserve=0,
            allow_compact=True,
            probe_authority=frozen.authority,
        )
        uid_key = uid()
        with serving({"pc": uid_key}, outbox=f.box, transfer=wire) as address:
            result = pc.pull(f.central, {"w": Client(address, uid_key)})
        assert result["acked"] == 1 and f.pending() == []
        bid = m["batch_id"]
        assert pc.file(bid).read_bytes() == f.box.file(bid).read_bytes()
        with database(pc.path) as db:
            row = db.execute("SELECT state,receipt FROM wire_receipts").fetchone()
            spent = db.execute("SELECT transfer_bytes FROM incoming").fetchone()[0]
        if mode == "corrupt":
            assert row["state"] == "fallback" and spent > m["compressed_bytes"]
        elif mode == "error":
            assert not row and spent == m["compressed_bytes"]
            assert [event["event"] for event in events] == [
                "probe_attempt",
                "probe_unconfirmed",
                "transfer_fallback",
            ]
            assert events[0]["call"] == events[1]["call"]
        else:
            assert row["state"] == "verified" and spent < m["compressed_bytes"]
            assert (decode(row["receipt"])["probe"] is not None) == (mode == "probe")
            if mode == "probe":
                assert events[2]["proof"] == decode(row["receipt"])["probe"]
                assert events[0]["encoded_request_bytes"] == events[2]["proof"]["request_bytes"]
                assert events[1]["encoded_response_bytes"] == events[2]["proof"]["response_bytes"]
                assert "same.org" not in str(events)


def test_optional_negotiation_timeout_sticks_to_canonical_on_reconnect(tmp_path):
    f, task, m, lines = frames(tmp_path)

    class Peer:
        attempted = canonical = 0

        def compact_reader(self, bid):
            self.attempted += 1
            raise TimeoutError("pre-header timeout")

        def reader(self, bid):
            self.canonical += 1
            if self.canonical == 1:
                raise TimeoutError("busy")
            return f.box.reader(bid)

    peer = Peer()

    def receiver():
        return Inbox(
            tmp_path / "pc",
            "pc",
            KIND,
            backlog_bytes=4 * MIB,
            disk_reserve=0,
            clock=f.clock,
            allow_compact=True,
        )

    pc = receiver()
    assert pc.pull(f.central, {"w": peer})["errors"]
    assert peer.attempted == peer.canonical == 1 and f.pending()
    f.now += 31
    assert receiver().pull(f.central, {"w": peer})["acked"] == 1
    assert peer.attempted == 1 and peer.canonical == 2
    assert pc.file(m["batch_id"]).read_bytes() == f.box.file(m["batch_id"]).read_bytes()
