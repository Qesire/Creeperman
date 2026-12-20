"""Offline, authenticated transfers with separate producer and Frontier disks."""
from contextlib import contextmanager

import pytest

pytest.importorskip("zstandard")
from d140_document_support import ROBOTS
from d140_periodical_support import document, page
from d140_support import KIND, responses
from test_d140_catalog import ROUTE, _landing, _producer
from test_d140_delivery import serving
from test_d140_discovery import factory

from creeperman.d140 import discover, source_transfer, supply
from creeperman.d140.common import database, decode, uid
from creeperman.d140.transport import Client, RemoteError


def setup(root):
    query = page(document("issue-first"), document("issue-next"))
    fleet, owner, _ = factory(root, opener=responses(ROBOTS, (200, {}, query)))
    fleet.central.discovery["pull_sources"] = True
    fleet.worker.tick()
    owner.page = 1
    files = source_transfer.Files("seeder", KIND, owner.producer.directory, owner.producer.pages)
    return fleet, owner, files


def test_interrupted_witness_does_not_block_another_lane_or_repeat_get(tmp_path):
    fleet, owner, files = setup(tmp_path)
    key = "dc"*32
    catalog = _producer(tmp_path / "catalog", directory=files.directory, catalog_key=key,
                        route={**ROUTE, "provider": "provider"})
    library = discover.Owner(tmp_path / "pages-journal", fleet.central, catalog, node="seeder", kind=KIND,
        lane="pages", clock=fleet.clock, opener=responses(
            (200, {"Content-Type": "text/plain"}, b"User-agent: *\nAllow: /\n"),
            (200, {"Content-Type": "text/html"}, _landing("source.txt", b"abc"))))
    first = owner.tick()["feed"]
    assert not library.tick()["feed"]
    published = library.tick()
    assert published["feed"], published
    paths, unavailable = [], True

    class Reader:
        @contextmanager
        def source_reader(self, name):
            paths.append(name)
            if unavailable and name.endswith(".json") and not name.endswith(".receipt.json"):
                raise TimeoutError
            with files.reader(name) as result:
                yield result

    def feeder():
        return supply.Supply(fleet.central, tmp_path / "dest", low=4, high=4, isolation="offline_fixture",
                             periodical_pages=tmp_path / "witnesses", catalog_key=key, source_reader=Reader())

    assert feeder().tick()["created"] == 1
    assert not (tmp_path / "dest" / "received" / (first + supply.SUFFIX)).exists()
    with database(fleet.central.path) as db:
        assert supply.summary(db)["file_errors"] == {"transfer_unavailable": 1}
    assert owner.tick()["state"] == "awaiting_supply"
    unavailable = False
    assert feeder().tick()["created"] == 1
    assert paths.count(first) == 1 and sum(p.endswith(".receipt.json") for p in paths) == 1
    # A second chunk carries the same witness. No further provider request or
    # transfer of that proof is necessary after admission of the first.
    fleet.central.discovery.update(low=4, high=4)
    assert owner.tick()["feed"] and feeder().tick()["created"] == 1
    assert sum(p.endswith(".json") for p in paths) == 3
    assert not list((tmp_path / "witnesses").glob("*.part"))
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 3
        assert supply.summary(db)["files"] == {"DONE": 3}
        assert not db.execute("SELECT 1 FROM attempts").fetchone()


def test_unannounced_files_credentials_and_malformed_refs_never_transfer(tmp_path):
    fleet, owner, files = setup(tmp_path)
    name = owner.tick()["feed"]
    token = uid()
    with serving({"control": token}, sources=files) as url:
        reader = Client(url, token)
        with reader.source_reader(name) as (stream, length):
            assert len(stream.read()) == length
        for private in ("seed.json", "reserved.gz", "discovery.sqlite", name+".part"):
            with pytest.raises(RemoteError), reader.source_reader(private):
                pytest.fail("private file exposed")
        with pytest.raises(RemoteError), Client(url, uid()).source_reader(name):
            pytest.fail("bad token accepted")
    req = owner._request()
    req["discovery"]["feed"]["name"] = "../secret"
    with pytest.raises(ValueError, match="wrong source transfer lane"):
        fleet.central.claim_batch("seeder", req)
    req = owner._request()
    req["discovery"]["feed"]["bytes"] += 1
    with pytest.raises(ValueError, match="conflicting"):
        fleet.central.claim_batch("seeder", req)
    (files.directory / name).write_bytes(b"wrong digest")
    files.source_reader = files.reader
    target = tmp_path / "transfer"
    feeder = supply.Supply(fleet.central, target, low=1, high=2, source_reader=files, isolation="offline_fixture",
                           periodical_pages=tmp_path / "witnesses")
    assert not feeder.tick()["created"]
    with database(fleet.central.path) as db:
        assert supply.summary(db)["files"] == {"QUARANTINED": 1}
        assert not db.execute("SELECT 1 FROM tasks").fetchone()
    assert not list(feeder.received.iterdir())


def test_crash_at_publisher_cursor_preserves_announcement(tmp_path, monkeypatch):
    fleet, owner, files = setup(tmp_path)
    sealed = owner.sealed

    def interrupt(name, receipt):
        sealed(name, receipt)
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(owner, "sealed", interrupt)
        with pytest.raises(KeyboardInterrupt):
            owner.tick()
    previous = decode(owner.previous.read_bytes())
    assert owner.tick()["state"] == "awaiting_supply"
    with database(owner.producer.path) as db:
        assert not db.execute("SELECT sent FROM searches").fetchone()[0]
    files.source_reader = files.reader
    feeder = supply.Supply(fleet.central, tmp_path / "transfer", low=2, high=2, source_reader=files,
                           isolation="offline_fixture", periodical_pages=tmp_path / "witnesses")
    assert feeder.tick()["created"] == 1
    fleet.central.discovery.update(low=2)
    assert owner.tick()["feed"] == previous["name"]
    assert not feeder.tick()["created"]
    assert owner.tick()["feed"] != previous["name"]
    assert feeder.tick()["created"] == 1
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1
        assert supply.summary(db)["rows"] == {"ADMITTED": 2}
