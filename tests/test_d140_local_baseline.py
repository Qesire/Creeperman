"""Controller counters are physical, replayable and never a qualification or a deletion decision."""
import ipaddress
import tarfile
import time
from contextlib import closing
from pathlib import Path

import pytest

zstd = pytest.importorskip("zstandard")

from d140_support import KIND, Fleet, cdx, config, lose_once
from d140_document_support import Documents, edition, source
from test_d140_elastic import certificate, site, record, running

from creeperman.core import YEARS, audit_binding, sha
from creeperman.d140 import baseline_bundle as bundle, local_baseline as b, probe, registry
from creeperman.d140.common import database, decode, save, uid
from creeperman.d140.frontier import Frontier
from creeperman.d140.transport import Client, RemoteError, Server


def baseline(tmp_path):
    cfg = config(tmp_path)
    authority = audit_binding(Path(cfg["audit"]), Path(cfg["model"]))[0]["id"]
    obj = {k: cfg[k] for k in ("baseline", "audit", "model", "data_kind")}
    save(tmp_path / "baseline.json", dict(obj, authority=authority, index="sparse"))
    with probe.open_baseline(tmp_path / "baseline.json", prepare=True):
        pass
    return dict(authority=authority, nodes=["w"], canaries=[
        dict(id="direct", origin_family=KIND, contract="fixture", provider="provider", format="cdxj")])


def enable(f, cfg):
    c = f.central
    f.central = Frontier(c.path.parent, workers=c.workers, data_kind=KIND, providers=c.providers,
                         clock=f.clock, consumer_id="pc", baseline=cfg, lease_seconds=60)


def summary(f):
    with database(f.central.path) as db:
        return b.report(db, f.central.baseline["authority"])


def test_physical_funnel_exact_duplicate_lost_receipt(tmp_path, monkeypatch):
    cfg = baseline(tmp_path)
    f = Fleet(tmp_path)
    enable(f, cfg)
    raw = (cdx("same.org") * 2 + cdx("example.com", "19960101000000") + cdx("www.example.com", "19980101000000")
           + cdx("www.example.com", "19980101000000") + cdx("new.com", "bad") + b"invalid\n")
    f.enqueue(raw)
    seen = lose_once(monkeypatch, f.central, "report_batch")
    with closing(f.restart(baseline_index=tmp_path)) as w:
        with pytest.raises(ConnectionError):
            w.tick()
    with closing(f.restart(baseline_index=tmp_path)) as w:
        w.tick()
    assert len(seen) == 2 and seen[0] == seen[1]
    r = summary(f)
    assert not r["pauses"] and not r["faults"]
    g, = r["groups"]
    assert [g[k] for k in b.METRICS[:-1]] == [7, 5, 2, 1, 1]
    assert g["novel_rate"] == .4 and g["samples"] == 1
    assert f.pending()[0]["manifest"]["record_count"] == 7
    with pytest.raises(ValueError):
        f.restart(baseline_index=tmp_path, baseline_authority="0" * 64)
    with pytest.raises(ValueError):
        b.Local(tmp_path, "recorded")


@pytest.mark.parametrize("raw,reason", [
    (cdx("same.org"), "all_dated_in_b"),
    (cdx("www.example.com", "x"), "missing_capture_years"),
    (b"garbled\n", None),
    (cdx("new.com"), None),
])
def test_only_declared_trial_can_pause_and_clear_by_trigger(tmp_path, raw, reason):
    f = Fleet(tmp_path)
    enable(f, baseline(tmp_path))
    f.enqueue(raw, priority=3)
    f.enqueue(cdx("second.org"), name="second")
    with closing(f.restart(baseline_index=tmp_path)) as worker:
        assert worker.tick()["state"] == "complete"
    pauses = summary(f)["pauses"]
    if not reason:
        assert not pauses
        return
    entry, = pauses
    assert entry["reason"] == reason and not f.central.claim_batch("peer", f.claim("peer"))["tasks"]
    with pytest.raises(ValueError):
        b.clear(f.central, "direct", uid())
    assert b.clear(f.central, "direct", entry["attempt_id"])["released"] == 1
    assert f.central.claim_batch("peer", f.claim("peer"))["tasks"]


def test_b_failure_preserves_receipt_and_no_false_decision(tmp_path, monkeypatch):
    f = Fleet(tmp_path)
    enable(f, baseline(tmp_path))
    f.enqueue(cdx("same.org"))
    with closing(f.restart(baseline_index=tmp_path)) as worker:
        def broken():
            raise ValueError("local B corrupted")
        with monkeypatch.context() as scoped:
            scoped.setattr(worker.baseline.frozen.index, "verify_sources", broken)
            assert worker.tick()["state"] == "complete"
    r = summary(f)
    assert not r["groups"] and not r["pauses"] and len(f.pending()) == 1
    assert r["faults"] == [dict(node_id="w", fault="ValueError", samples=1)]


def test_wrong_funnel_cannot_partially_publish(tmp_path, monkeypatch):
    f = Fleet(tmp_path)
    enable(f, baseline(tmp_path))
    f.enqueue()
    valid = f.central.report_batch
    def attack(node, body):
        for patch in (dict(novel_vs_b_count=2), dict(lookup_ns=True), dict(manifests="0"*64),
                      dict(y_null_count=1), dict(authority="1"*64)):
            with pytest.raises(ValueError):
                valid(node, {**body, "baseline": {**body["baseline"], **patch}})
            assert not f.pending()
        return valid(node, body)
    monkeypatch.setattr(f.central, "report_batch", attack)
    with closing(f.restart(baseline_index=tmp_path)) as w:
        assert w.tick()["state"] == "complete"


def test_no_starvation_or_carrier_year_for_native_periodical(tmp_path):
    f = Documents(tmp_path)
    cfg = baseline(tmp_path)
    for fmt in ("periodical", "text", "pdf", "html"):
        with pytest.raises(ValueError):
            b.configuration({**cfg, "canaries": [dict(cfg["canaries"][0], format=fmt)]})
    with pytest.raises(ValueError):
        b.configuration({**cfg, "canaries": [dict(cfg["canaries"][0], contract="member-range-v1")]})
    policy = dict(f.central.providers["provider"], adaptive={"initial_s": .001})
    f.central = Frontier(tmp_path/"active", workers=f.central.workers, consumer_id="pc", data_kind=KIND,
                         providers={"provider": policy}, clock=f.clock, lease_seconds=60, baseline=cfg)
    text = b"Web: http://www.site1.com/"
    for i in range(3):
        task = source("text", text + str(i).encode(), source_id="fixture:doc"+str(i),
                      source_url=f"https://archive.example.org/{i}.txt")
        f.submit(task, contract="source-execution-v1", priority=16)
    raw = b"Before https://one.com/ after two.net\n" + b" " * 2200
    task, meta = edition(tmp_path, raw)
    key = f.submit(task, contract="source-execution-v1", priority=0)["task_id"]
    assert f.collect(text + b"0", baseline_index=tmp_path)["state"] == "complete"
    f.now += 5
    outcome = f.collect(meta, raw, baseline_index=tmp_path)
    assert outcome["task_id"] == key and outcome["state"] == "complete"
    r = summary(f)
    assert not r["faults"] and not r["pauses"]
    assert {g["format"] for g in r["groups"]} == {"periodical", "text"}
    assert all(g["novel_rate"] is None and g["y_null_count"] > 0 for g in r["groups"])


def package(tmp_path):
    cfg = baseline(tmp_path)
    settings = decode((tmp_path / "baseline.json").read_bytes())
    path = tmp_path / "bundle.zst"
    members = {}
    with path.open("xb") as out, zstd.ZstdCompressor().stream_writer(out) as stream:
        with tarfile.open(fileobj=stream, mode="w|") as archive:
            for name in sorted(bundle.FILES):
                src = Path(settings["baseline"]) / name if name.endswith(".txt") else Path(settings[name[:-5]])
                archive.add(src, arcname=name)
                members[name] = dict(bytes=src.stat().st_size, sha256=sha(src))
    return path, dict(schema="d140.b.distribution.v1", members=members, authority=cfg["authority"],
                      sha256=sha(path), bytes=path.stat().st_size, keys=9, data_kind=KIND)


def test_verified_bundle_derived_index_and_tampering(tmp_path):
    path, plan = package(tmp_path)
    invalid = dict(plan, members={**plan["members"], "../extra": {}})
    with pytest.raises(ValueError):
        bundle.install(path, invalid, tmp_path / "bad")
    assert not (tmp_path / "bad").exists()
    result = bundle.install(path, plan, tmp_path/"frozen")
    assert result["reopen"]["years_reused"] == len(YEARS)
    with closing(b.Local(tmp_path / "frozen", KIND)) as local:
        assert local.frozen.index.contains(1998, "example.com")
        assert not local.frozen.index.contains(1998, "www.example.com")
    for p in (tmp_path / "frozen").rglob("*"):
        p.chmod(0o700)
    (tmp_path / "frozen").chmod(0o700)
    path.write_bytes(b"changed")
    with pytest.raises(ValueError):
        bundle.install(path, plan, tmp_path / "damaged")


def test_tls_registered_stop_only_resumption_and_expiry(tmp_path, monkeypatch):
    pem, key = certificate(tmp_path)
    path, plan = package(tmp_path)
    monkeypatch.setattr(bundle, "PART", 128)
    monkeypatch.setattr(registry, "TAILNET", (ipaddress.ip_network("127.0.0.0/8"),))
    f = site(tmp_path)
    f.now = time.time()
    c = f.central
    c.baseline = b.configuration(dict(authority=plan["authority"], nodes=["spot1"]))
    tokens = {n: uid() for n in ("w", "peer", "pc")}
    bundlefile = bundle.Archive(c, path, dict(plan, expires=f.now+600))
    with pytest.raises(ValueError):
        Server(("127.0.0.1", 0), tokens, frontier=c, archive=bundlefile)
    with running(Server(("127.0.0.1", 0), tokens, frontier=c, archive=bundlefile,
                        cert_file=pem, key_file=key)) as address:
        token = uid()
        reg = record(address="127.0.0.1", expires_at=f.now+3600, worker_token_sha256=registry.secret_hash(token))
        registry.change(c, "spot1", 0, record=reg)
        client = Client(address, token, ca_file=pem)
        out = tmp_path / "download"
        out.write_bytes(path.read_bytes()[:157])
        bundle.download(client, plan, out)
        assert out.read_bytes() == path.read_bytes()
        for who, err in ((tokens["w"], 403), (tokens["pc"], 403), (uid(), 403)):
            with pytest.raises(RemoteError) as exc:
                bundle.download(Client(address, who, ca_file=pem), plan, tmp_path / uid())
            assert exc.value.status == err
        with pytest.raises(RemoteError) as exc:
            bundle.download(client, dict(plan, sha256="0" * 64), tmp_path / "wrong")
        assert exc.value.status == 404
        registry.change(c, "spot1", 1, state="draining")
        with pytest.raises(RemoteError):
            bundle.download(client, plan, tmp_path / uid())
        registry.change(c, "spot1", 2, record=reg)
        f.now += 601
        with pytest.raises(RemoteError):
            bundle.download(client, plan, tmp_path / uid())
