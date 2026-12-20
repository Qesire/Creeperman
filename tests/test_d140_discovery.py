"""Two native discovery paths, one request budget, no consumer needed to produce."""
import io
from contextlib import contextmanager

import pytest

pytest.importorskip("zstandard")

from d140_document_support import ROBOTS, Documents, edition, source
from d140_periodical_support import document, page
from d140_support import KIND, responses
from test_d140_catalog import ROUTE, _landing, _producer
from test_d140_periodical import OPTIONS, setup

from creeperman.d140 import discover, native, supply
from creeperman.d140.common import MIB, database, decode, uid


def factory(root, lane="periodical", *, opener=None, workers=None):
    workers = workers or {"w": list(native.FORMATS), "peer": ["cdxj"]}
    rules = {"node": "seeder", "low": 1, "high": 2, "providers": {
        "provider": {"requests_max": 3, "bytes_max": 3*MIB}}}
    fleet = Documents(root, workers={**workers, "seeder": ["discovery"]}, discovery=rules)
    if lane == "periodical":
        producer = setup(root, options={**OPTIONS, "provider": "provider"})[0]
        extra = {"periodical_pages": producer.pages}
    else:
        producer = _producer(root, route={**ROUTE, "provider": "provider"})
        extra = {"catalog_db": producer.path}
    owner = discover.Owner(root / "journal", fleet.central, producer, node="seeder", kind=KIND,
                           lane=lane, opener=opener or responses(), clock=fleet.clock)
    feeder = supply.Supply(fleet.central, producer.directory, low=1, high=2, isolation="offline_fixture", **extra)
    return fleet, owner, feeder


def test_cloud_periodicals_no_consumer_and_no_double_debit(tmp_path):
    raw = b"New issue http://www.new.org/ now\n" + b" " * 2500
    _, metadata = edition(tmp_path, raw)
    query = page(document())
    fleet, owner, feeder = factory(tmp_path, opener=responses(ROBOTS, (200, {}, query)))
    assert owner.tick()["state"] == "no_online_capacity"
    fleet.worker.tick()
    result = owner.tick()
    assert result["feed"] and result["decisions"] == 1, result
    assert owner.tick()["state"] == "awaiting_supply"
    assert feeder.tick()["created"] == 1
    assert owner.tick()["state"] == "buffered"
    assert fleet.collect(metadata, raw)["state"] == "complete"
    assert len(fleet.pending()) == 1 and not (tmp_path / "pc").exists()
    assert owner.tick()["state"] == "cooldown"
    with database(fleet.central.path) as db:
        row, = db.execute("SELECT * FROM discovery_attempts")
        assert decode(row["cost"])["requests"] == 2
        assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (
            5, len(query)+len(metadata)+len(raw))
        assert db.execute("SELECT count(*) FROM document_receipts").fetchone()[0] == 1
    assert not owner.journal.exists()


def test_pages_to_supply_and_ready_document(tmp_path):
    raw = b"One http://new.com/ and https://two.example.org/\n"
    metadata = _landing("source.txt", raw)
    fleet, owner, feeder = factory(tmp_path, "pages", opener=responses(
        (200, {"Content-Type": "text/plain"}, b"User-agent: *\nAllow: /\n"),
        (200, {"Content-Type": "text/html"}, metadata)))
    fleet.worker.tick()
    assert not owner.tick()["feed"]
    published = owner.tick()
    assert published["feed"], published
    assert feeder.tick()["created"] == 1
    assert fleet.collect(raw)["state"] == "complete"
    item, = fleet.pending()
    assert item["task"]["lineage"]["producer"] == "catalog"
    from test_d140_documents import unpack
    assert sorted(row["record_type"] for row in unpack(fleet)) == [
        "observation", "observation", "source_link", "source_link"]
    with database(fleet.central.path) as db:
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 4


def test_worker_capacity_and_expiration_fence_discovery(tmp_path):
    fleet, owner, _ = factory(tmp_path)
    fleet.worker.tick()
    fleet.worker.tick(paused=True)
    assert owner.tick()["state"] == "no_online_capacity"
    fleet.worker.tick()
    fleet.now += 601
    assert owner.tick()["state"] == "no_online_capacity"
    fleet, owner, _ = factory(tmp_path / "other", workers={"w": ["text"]})
    fleet.worker.tick()
    assert owner.tick()["state"] == "no_online_capacity"


def test_shared_backoff_unknown_or_no_grant_never_marks_a_search(tmp_path):
    fleet, owner, _ = factory(tmp_path, workers={"w": ["periodical"], "peer": ["text"]})
    fleet.worker.tick()
    fleet.submit(source("text"))
    request = {**fleet.claim("peer"), "capabilities": ["text"], "adapters": native.versions(["text"]),
               "available_scratch_bytes": 200*MIB, "available_outbox_bytes": 8*MIB}
    lease, = fleet.central.claim_batch("peer", request)["tasks"]
    assert owner.tick()["state"] == "provider_wait"
    with database(owner.producer.path) as db:
        assert not db.execute("SELECT 1 FROM searches").fetchone()
    fleet.now = lease["lease_until"] + 1
    owner.opener = responses((429, {"Retry-After": "180"}, b""))
    with pytest.raises(OSError, match="service_backoff"):
        owner.tick()
    fleet.now += 179
    next_claim = {**request, "request_id": uid()}
    assert not fleet.central.claim_batch("peer", next_claim)["tasks"]
    fleet.now += 2
    assert fleet.central.claim_batch("peer", {**request, "request_id": uid()})["tasks"]


def test_crash_after_predebit_retains_exclusive_owner_and_full_cost(tmp_path):
    @contextmanager
    def crash(*_):
        raise KeyboardInterrupt
        yield

    fleet, owner, _ = factory(tmp_path, opener=crash)
    fleet.worker.tick()
    with pytest.raises(KeyboardInterrupt):
        owner.tick()
    owner.recover()
    with database(fleet.central.path) as db:
        row, = db.execute("SELECT * FROM discovery_attempts")
        assert decode(row["cost"])["unknown"]
        assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (3, 3*MIB)
    fleet.submit(source("text"))
    assert fleet.worker.tick()["state"] == "waiting"
    fleet.now += 61
    assert fleet.collect(b"One https://hello.com/").get("state") == "complete"


def test_report_replay_after_lost_response_and_untrusted_hosts(tmp_path, monkeypatch):
    count = []

    @contextmanager
    def opener(url, *args):
        count.append(url)
        data = io.BytesIO(page(document()) if len(count) == 2 else b"")
        data.status, data.getheaders = (404 if len(count) == 1 else 200), lambda: ()
        yield data

    fleet, owner, feeder = factory(tmp_path, opener=opener)
    fleet.worker.tick()
    report = fleet.central.report_batch

    def timeout(*args):
        report(*args)
        raise TimeoutError

    with monkeypatch.context() as patch:
        patch.setattr(fleet.central, "report_batch", timeout)
        with pytest.raises(TimeoutError):
            owner.tick()
    owner.recover()
    assert not owner.journal.exists() and len(count) == 2
    assert feeder.tick()["created"] == 1
    assert owner.tick()["state"] == "buffered"
    with database(fleet.central.path) as db:
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 2
    request = owner._request("https://foreign.example.net/")
    request["discovery"].update(lane="pages", formats=["text"])
    request["discovery"].pop("feed", None)
    with pytest.raises(ValueError, match="unauthorized"):
        fleet.central.claim_batch("w", {**request, "node_id": "w"})
    other, _, _ = factory(tmp_path / "fresh")
    other.worker.tick()
    with pytest.raises(ValueError, match="outside grant"):
        other.central.claim_batch("seeder", request)
