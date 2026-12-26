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
    # The 8 MiB reservation left under 8 MiB. Only a fresh worker
    # observation proves that the actual compressed packet was smaller.
    assert owner.tick()["state"] == "no_online_capacity"
    fleet.worker.tick()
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


@pytest.mark.parametrize("lane", ["pages", "catalog"])
def test_local_candidate_backlog_reaches_supply_without_network_sleeps(tmp_path, lane):
    from contextlib import closing
    from d140_support import cdx
    from creeperman import source_frontier
    from creeperman.d140 import cli, publication
    from test_d140_catalog import HOST
    from test_source_intake import import_files

    fleet, owner, feeder = factory(tmp_path, lane)
    front = fleet.central
    front.publisher = publication.configure(front, dict(reserve_bytes=0))
    with database(front.path, write=True, schema=publication.DDL) as db:
        publication.initialize(db)
    fleet.worker.tick()
    producer = owner.producer
    producer.page = 2
    with closing(source_frontier.Frontier(producer.path)) as ledger:
        for page_no in (0, 1):
            import_files(ledger, *[dict(url=f"https://{HOST}/files/part-{page_no}-{i}.warc.gz") for i in range(2)])
        import_files(ledger, dict(url=f"https://{HOST}/files/guide.cdx"))
        import_files(ledger, *[dict(url=f"https://{HOST}/files/last-{i}.warc.gz") for i in range(2)])
        positions = [r[0] for r in ledger.db.execute("SELECT seq FROM source_file_changes ORDER BY seq")]
    assert len(positions) == 7
    for through in (positions[1], positions[3]):
        local = owner.tick()
        assert local["counts"] == {"defer": 2} and not local["feed"] and not local["requested"]
        assert decode(producer.cursor.read_bytes())["after"] == through
        assert cli._delay("discover", local) == 0
    released = owner.tick()
    assert released["feed"] and released["counts"] == {"consume": 1, "defer": 1}
    assert "poll_after_s" not in released
    assert owner.tick()["state"] == "awaiting_supply"
    assert feeder.tick()["rows"] == {"ADMITTED": 1}
    with database(front.path) as db:
        assert db.execute("SELECT count(*) FROM published").fetchone()[0] == 1
        assert not db.execute("SELECT 1 FROM discovery_attempts").fetchone()
        assert not db.execute("SELECT 1 FROM attempts").fetchone()
    fleet.central.discovery.update(low=2, high=3)
    last = owner.tick()
    assert last["counts"] == {"defer": 1} and "poll_after_s" not in last
    assert len(list(producer.directory.glob("*.receipt.json"))) == 1
    raw = cdx()
    result = fleet.collect(raw)
    assert result["state"] == "complete" and result["cost"]["input_verified_bytes"] == len(raw)


def test_candidate_backlog_preserves_http_pacing_and_rechecks_worker_demand(tmp_path):
    from creeperman.d140 import cli
    from test_d140_catalog import _landing_page

    listing = _landing_page({f"archive-{i}.warc.gz": None for i in range(3)})
    fleet, owner, _ = factory(tmp_path, "pages", opener=responses(
        (200, {}, b"User-agent: *\nAllow: /\n"), (200, {"Content-Type": "text/html"}, listing)))
    fleet.worker.tick()
    owner.producer.page = 1
    assert owner.tick()["requested"]  # robots
    fetched = owner.tick()
    assert fetched["requested"] and fetched["counts"] == {"defer": 1}
    assert cli._delay("discover", fetched) >= 1
    assert cli._delay("discover", owner.tick()) == 0
    cursor = owner.producer.cursor.read_bytes()
    fleet.worker.tick(paused=True)
    assert owner.tick()["state"] == "no_online_capacity"
    assert owner.producer.cursor.read_bytes() == cursor
    fleet.worker.tick()
    final = owner.tick()
    assert final["counts"] == {"defer": 1} and not final["requested"] and "poll_after_s" not in final
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 2


@pytest.mark.parametrize("lane", ["pages", "catalog"])
@pytest.mark.parametrize("interval", [12, 120])
def test_idle_publisher_observes_the_native_metadata_interval_after_restart(tmp_path, lane, interval):
    from creeperman.d140 import catalog, cli, publication
    from creeperman.d140.common import save

    fleet, _, _ = factory(tmp_path)
    front = fleet.central
    front.publisher = publication.configure(front, dict(reserve_bytes=0))
    with database(front.path, write=True, schema=publication.DDL) as db:
        publication.initialize(db)
    fleet.worker.tick()
    route = dict(ROUTE, provider="provider")
    seeds = tmp_path / "search.json"
    save(seeds, dict(schema="source-frontier-v1", research_assets=False, seeds=[
        dict(provider="ia", family="directories", key=k) for k in ("Internet directories", "Networks 2000")]))

    def restart(*replies):
        if lane == "pages":
            producer = _producer(tmp_path / "metadata", route=route, interval=interval)
        else:
            producer = catalog.Producer(tmp_path / "metadata", tmp_path / "feed", data_kind=KIND,
                seeds=seeds, providers=["ia"], detail_providers=[], routes={"archive.org": route}, interval=interval)
        return discover.Owner(tmp_path / "metadata-journal", front, producer, node="seeder", kind=KIND,
                              lane=lane, clock=fleet.clock, opener=responses(*replies))

    data = (b"User-agent: *\nAllow: /\n" if lane == "pages"
            else b'{"response":{"docs":[],"numFound":0,"start":0}}')
    assert restart((200, {}, data)).tick()["requested"]
    idle = restart().tick()
    assert not idle["requested"] and not idle["decisions"]
    delay = cli._delay("discover", idle)
    if interval < 30:
        assert idle["state"] == "cooldown" and 0 < idle["retry_after_s"] <= interval
        assert idle["retry_after_s"] <= delay <= interval + 1
    else:
        assert idle["state"] == "metadata" and 30 <= delay <= 40
    with database(front.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 1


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


def test_missing_witness_rotates_without_spending_cursor_or_blocking_other_lane(tmp_path):
    from test_d140_catalog import example_catalog

    fleet, owner, feeder = factory(tmp_path, opener=responses(ROBOTS, (200, {}, page(document()))))
    producer = example_catalog(tmp_path, route={**ROUTE, "provider": "provider"})
    feeder.catalog_db = tmp_path / "catalog-transfer.sqlite"
    fleet.worker.tick()
    assert owner.tick()["feed"]
    staged, = owner.producer.pages.glob("*.receipt.json")
    delayed = staged.with_suffix(".part")
    staged.rename(delayed)
    waiting = feeder.tick()
    assert waiting["state"] == "awaiting_witness" and waiting["rows"] == {"WAITING": 2}
    with database(fleet.central.path) as db:
        assert not db.execute("SELECT 1 FROM supply_files WHERE line OR position").fetchone()
    delayed.rename(staged)
    restarted = supply.Supply(fleet.central, producer.directory, low=3, high=3,
        isolation="offline_fixture", periodical_pages=owner.producer.pages, catalog_db=feeder.catalog_db)
    assert restarted.tick()["rows"] == {"WAITING": 1, "ADMITTED": 1}
    restarted.catalog_db = producer.path
    assert restarted.tick()["rows"] == {"ADMITTED": 1}
    assert restarted.tick()["state"] == "sources_exhausted"
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM supply_files WHERE line=1 AND error IS NULL").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 2
        assert not db.execute("SELECT 1 FROM attempts").fetchone()


def test_discovery_closes_when_last_claim_reserves_soft_capacity(tmp_path):
    fleet, owner, _ = factory(tmp_path)
    fleet.submit(source("text"))
    request = {**fleet.claim("w"), "capabilities": ["text", "periodical"],
               "adapters": native.versions(["text", "periodical"]),
               "available_scratch_bytes": 200*MIB, "available_outbox_bytes": 12*MIB,
               "available_volume_bytes": 300*MIB, "soft_remaining_bytes": 4*MIB}
    assert fleet.central.claim_batch("w", request)["tasks"]
    assert owner.tick()["state"] == "no_online_capacity"


def test_page_waits_for_corresponding_immutable_grant_report(tmp_path, monkeypatch):
    fleet, owner, feeder = factory(tmp_path, opener=responses(ROBOTS, (200, {}, page(document()))))
    fleet.worker.tick()
    with monkeypatch.context() as patch:
        patch.setattr(fleet.central, "report_batch", lambda *_: (_ for _ in ()).throw(TimeoutError()))
        with pytest.raises(TimeoutError):
            owner.tick()
    feeder.page = 1
    assert feeder.tick()["state"] == "awaiting_witness"
    feed, = feeder.directory.glob("*.jsonl")
    direct = decode(feed.read_bytes())
    with pytest.raises(supply.WitnessPending, match="awaiting_query_report"):
        fleet.central.enqueue(**direct, periodical_pages=owner.producer.pages)
    with database(fleet.central.path) as db:
        db.execute("PRAGMA query_only=ON")
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 0
        assert not feeder.changed(db)
        fleet.central.claim_batch("peer", fleet.claim("peer", limit=0))
        assert not feeder.changed(db)  # a peer ACK poll cannot confirm a discovery page
        owner.recover()
        assert feeder.changed(db)  # no extra directory edit after a lost report
        assert not feeder.changed(db) and not db.in_transaction
        assert not db.execute("SELECT 1 FROM supply_receipts").fetchone()
    assert owner.tick()["state"] == "awaiting_supply"
    assert feeder.tick()["rows"] == {"ADMITTED": 1}
    assert not fleet.central.enqueue(**direct, periodical_pages=owner.producer.pages)["created"]
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_responses").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1


@pytest.mark.parametrize("inspect", [False, True])
def test_scoped_catalog_transfer_matches_snapshot_without_copying_discovery_db(tmp_path, inspect):
    from contextlib import closing

    from test_d140_catalog import HOST
    from test_d140_supply import put
    from test_source_intake import import_files

    from creeperman.source_frontier import Frontier

    key = "ef"*32
    fleet = Documents(tmp_path)
    producer = _producer(tmp_path / "cloud", route={**ROUTE, "provider": "provider"}, catalog_key=key)
    with closing(Frontier(producer.path)) as ledger:
        import_files(ledger, {"url": f"https://{HOST}/files/a.cdxj", "description": "Historical web archive"},
                     coverage=None if inspect else "1998/1999")
        result = producer.project(ledger.db)
    payload = (producer.directory / result["feed"]).read_bytes()
    assert key.encode() not in payload and str(producer.path).encode() not in payload
    entry = decode(payload)
    item = {k: v for k, v in entry.items() if k not in ("tag", "approval")}
    with producer.snapshot() as db:
        local = supply.prepare(fleet.central, item, "offline_fixture", discovery=db)
    assert local[0]["action"] == ("inspect" if inspect else "consume")
    assert local == supply.prepare(fleet.central, entry, "offline_fixture", catalog_key=bytes.fromhex(key))
    with pytest.raises(ValueError, match="authentication failed"):
        supply.prepare(fleet.central, entry, "offline_fixture", catalog_key=b"x"*32)
    destination = tmp_path / "cloud" / "other"
    bad = {**entry, "source": {**item["source"], "source_url": "https://library.example.org/other"}}
    put(destination, "feed", [bad, {**entry, "priority": -15}, item, entry, entry])
    supply_lane = supply.Supply(fleet.central, destination, low=1, high=3,
                                isolation="offline_fixture", catalog_key=key)
    assert supply_lane.tick()["rows"] == {"ADMITTED": 1, "EXISTING": 1, "REJECTED": 3}

    # One-shot imports need the same private witness and route authentication.
    from creeperman.d140.cli import main
    from creeperman.d140.common import save
    (tmp_path / "key").write_text(key, encoding="ascii")
    config = tmp_path / "frontier.json"
    save(config, {"role": "frontier", "data_kind": KIND, "state": "frontier",
                  "isolation": "offline_fixture", "supply": {"catalog_key_file": "key"},
                  "frontier": {"consumer_id": "pc", "providers": fleet.central.providers,
                               "workers": {n: sorted(v) for n, v in fleet.central.workers.items()}}})
    command = ["--config", str(config), "enqueue"]
    assert main([*command, str(producer.directory / result["feed"])]) == 0
    save(tmp_path / "edited", bad)
    assert main([*command, str(tmp_path / "edited")]) == 1
    save(tmp_path / "plain", item)
    assert main([*command, str(tmp_path / "plain")]) == 1
    local_config = decode(config.read_bytes())
    local_config["supply"] = {"catalog_db": str(producer.path)}
    save(config, local_config, replace=True)
    assert main([*command, str(tmp_path / "plain")]) == 0
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1


@pytest.mark.parametrize("change", ["locator", "license", "limit", "uncertain", "version", "durability"])
def test_another_witness_locator_does_not_spend_another_acquisition(tmp_path, change):
    from contextlib import closing

    from d140_document_support import ref
    from d140_support import cdx
    from test_d140_catalog import HOST
    from test_source_intake import import_files

    from creeperman.source_frontier import Frontier

    key = "d9"*32
    directory = tmp_path / "catalog-feeds"
    raw = cdx()
    fleet = Documents(tmp_path)
    feeder = supply.Supply(fleet.central, directory, low=2, high=3, isolation="offline_fixture", catalog_key=key)
    for index in range(2):
        route = {**ROUTE, "provider": "provider"}
        record = {"url": f"https://{HOST}/files/a.cdxj"}
        if change in ("license", "uncertain"):
            record["license_hint"] = ("initial", "updated")[index]
            if change == "license":
                record["declared_sha256"] = ref(raw)["sha256"]
        elif change == "version":
            record["version"] = "v" + str(index)
        elif change == "limit":
            route["bytes_max"] += index * MIB
        elif change == "durability" and index:
            route["durability"] = "offsite-durable"
        producer = _producer(tmp_path / str(index), directory=directory, route=route, catalog_key=key)
        with closing(Frontier(producer.path)) as ledger:
            ignored = [{"url": "https://other.example.org/omitted.iso"}] * index
            import_files(ledger, *ignored, record)
            assert producer.project(ledger.db)["feed"]
        result = feeder.tick()
        if not index:
            assert result["rows"] == {"ADMITTED": 1}
            assert fleet.collect(raw)["state"] == "complete"
    distinct = change in ("uncertain", "version")
    expected = "ADMITTED" if distinct else "REJECTED" if change == "durability" else "EXISTING"
    assert result["rows"] == {expected: 1}
    peer = {**fleet.claim("peer"), "adapters": native.versions(["cdxj"]), "available_scratch_bytes": 128*MIB}
    assert len(fleet.central.claim_batch("peer", peer)["tasks"]) == int(distinct)
    with database(fleet.central.path) as db:
        witnesses = {decode(r[0])["source_locator"] for r in db.execute("SELECT body FROM source_witnesses")}
        assert len(witnesses) == (1 if change == "durability" else 2)
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == 1 + int(distinct)
        assert db.execute("SELECT count(*) FROM attempts").fetchone()[0] == 1 + int(distinct)
        first = db.execute("SELECT bytes_max,description FROM tasks WHERE state='PRODUCED'").fetchone()
        assert first["bytes_max"] == MIB and decode(first["description"])["durability"] == "local-durable"
        if not distinct:
            assert db.execute("SELECT requests FROM providers").fetchone()[0] == 2


@pytest.mark.parametrize("raw", [b"rate limit exceeded", b"{}", page(document(collection=[{}]))])
def test_discovery_error_page_is_charged_and_keeps_the_service_alive(tmp_path, raw):
    fleet, owner, feeder = factory(tmp_path, opener=responses(ROBOTS, (200, {}, raw)))
    fleet.worker.tick()
    result = owner.tick()
    assert result["state"] == "invalid_response" and result["retry_after_s"] >= 60
    assert owner.tick()["state"] == "cooldown"
    assert feeder.tick()["state"] == "sources_exhausted"
    assert not owner.journal.exists() and not owner.previous.exists()
    with database(fleet.central.path) as db:
        event, = db.execute("SELECT * FROM discovery_attempts")
        assert event["reported"] and decode(event["cost"])["bytes"] == len(raw)
        if raw.startswith(b"rate limit"):
            assert event["reason"] == "catalogue_provider_throttle"
            assert db.execute("SELECT next_epoch FROM providers").fetchone()[0] >= fleet.clock()+60


def test_ready_counts_share_work_evenly_among_only_compatible_nodes(tmp_path):
    fleet = Documents(tmp_path, workers={"azure": ["text"], "sy2": ["text"], "aws": ["cdxj"]})
    for i in range(2):
        fleet.submit(source("text", source_url=f"https://archive.example.org/t{i}.txt"))
    raw = b'org,new)/ 19990101000000 {"url":"https://new.org/"}\n'
    fleet.submit(source("cdxj", raw), online=False, node_id="aws")
    feeder = supply.Supply(fleet.central, tmp_path / "feeds", low=1, high=4, isolation="offline_fixture")
    ready = feeder.tick()
    assert ready["assigned"] == {"azure": 1, "sy2": 1, "aws": 1}
    assert ready["state"] == "buffered" and not ready["shared"]


def test_ready_but_oversized_task_cannot_hide_demand_for_smaller_original(tmp_path):
    fleet, owner, feeder = factory(tmp_path, lane="pages")
    fleet.submit(source("text"), output_max_bytes=12*MIB)
    request = {**fleet.claim("w"), "capabilities": ["text"], "adapters": native.versions(["text"]),
               "available_scratch_bytes": 96*MIB, "available_outbox_bytes": 5*MIB,
               "available_volume_bytes": 128*MIB}
    assert not fleet.central.claim_batch("w", request)["tasks"]
    observed = fleet.central.claim_batch("seeder", owner._request())
    assert observed["state"] == "needed" and observed["demand"] == 2
    assert feeder.tick()["state"] == "sources_exhausted"


def test_cli_exports_only_the_actual_bounded_stock_and_reports_staged_pages(tmp_path, capsys):
    from creeperman.d140.cli import main
    from creeperman.d140.common import save

    fleet, owner, feeder = factory(tmp_path, opener=responses(ROBOTS, (200, {}, page(
        document(), document("later", date="1999-06-02")))))
    config = tmp_path / "frontier.json"
    save(config, {"role": "frontier", "data_kind": KIND, "state": "frontier", "frontier": {"consumer_id": "pc"}})
    discovery = tmp_path / "discovery.json"
    # Use an independent state folder and ensure status doesn't initialize any lane.
    save(discovery, {"role": "discovery", "data_kind": KIND, "state": "new-state",
                     "catalog": {}, "periodical": {}})
    assert main(["--config", str(discovery), "status"]) == 0
    state = decode(capsys.readouterr().out)
    assert all(not row["initialized"] for row in state["lanes"].values())
    assert not (tmp_path / "new-state").exists()
    fleet.worker.tick()
    owner.page = 1
    assert owner.tick()["remaining"] == 1
    assert feeder.tick()["created"] == 1
    path = tmp_path / "stock"
    assert main(["--config", str(config), "periodical-stock", str(path)]) == 0
    receipt = decode(capsys.readouterr().out)
    stock = decode(path.read_bytes())
    assert receipt["series"] == receipt["tasks"] == 1 and stock == {"fixture-news": 1}
    with database(fleet.central.path) as db:
        from creeperman.d140.gate import stock as live_stock
        assert stock == live_stock(db, fleet.central.limits)
        assert not db.execute("SELECT 1 FROM attempts").fetchone()
    # The synthetic helper names its folder "state". Move the closed
    # fixture to the CLI's directory layout and verify the read-only report.
    owner.producer.root.rename(tmp_path / "periodical")
    from test_d140_catalog import example_catalog
    example_catalog(tmp_path)
    save(discovery, {"role": "discovery", "data_kind": KIND, "state": ".",
                     "catalog": {}, "periodical": {}}, replace=True)
    assert main(["--config", str(discovery), "status"]) == 0
    shown = capsys.readouterr().out
    state = decode(shown)["lanes"]
    assert state["periodical"]["remaining"] == 1
    assert state["periodical"]["catalogue"]["editions"] == 2
    assert state["pages"]["tasks"] and state["catalog"]["initialized"]
    assert "fixture-news" not in shown and "issue-1999" not in shown


@pytest.mark.parametrize("lane", ["pages", "periodical"])
def test_same_discovery_lane_retries_only_at_its_verified_service_opening(tmp_path, lane, monkeypatch):
    from functools import partial

    from creeperman.d140 import cli

    pace = {"X-Rate-Limit-Interval": "6s", "X-Rate-Limit-Limit": "2"}
    if lane == "periodical":
        replies = (ROBOTS, (200, pace, page()), ROBOTS, (200, {}, page(document())))
    else:
        replies = ((200, {**pace, "Content-Type": "text/plain"}, b"User-agent: *\nAllow: /\n"),
                   (200, {"Content-Type": "text/html"}, _landing("file.txt", b"body")))
    fleet, owner, _ = factory(tmp_path, lane=lane, opener=responses(*replies))
    waits = []

    def advance(delay):
        waits.append(delay)
        fleet.now += delay

    monkeypatch.setattr(discover, "Acquisition", partial(discover.Acquisition, sleep=advance))
    if lane == "periodical":
        owner.producer.clock = fleet.clock
    fleet.worker.tick()
    assert not owner.tick()["feed"]
    fleet.now += 1
    waiting = owner.tick()
    assert waiting["state"] == "cooldown" and waiting["retry_after_s"] == 2, waiting
    assert 2 <= cli._delay("discover", waiting) <= 3
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 1
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == (2 if lane == "periodical" else 1)
    if lane == "periodical":
        with database(owner.producer.path) as db:
            assert db.execute("SELECT count(*) FROM searches").fetchone()[0] == 1
    fleet.now += 2
    assert owner.tick()["feed"]
    assert waits == ([3] if lane == "periodical" else [])  # next robots to query interval
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM discovery_attempts").fetchone()[0] == 2


@pytest.mark.parametrize("retained", [False, True])
def test_moved_query_proof_needs_local_grant_only_for_new_requests(tmp_path, retained):
    from d140_document_support import ref
    from test_d140_supply import put

    # Keep the old query reference and page intact, but start with a separate
    # control ledger. A retained replay has the original and metadata locally.
    old, owner, _ = factory(tmp_path / "old", opener=responses(ROBOTS, (200, {}, page(document()))))
    old.worker.tick()
    feed = owner.tick()["feed"]
    job = decode((owner.producer.directory / feed).read_bytes())
    assert job["source"]["edition"]["query_attempt"]
    fleet = Documents(tmp_path / "moved")
    if retained:
        raw = b"https://www.example.org/\n" + b" " * 2500
        _, metadata = edition(tmp_path / "moved", raw)
        fleet.retain(metadata, raw)
        job.update(transport="retained", requests_max=0, bytes_max=0)
        job["source"].update(input=ref(raw), metadata=ref(metadata))
    feeds = tmp_path / "inbound"
    put(feeds, "copy", [job])
    pages = owner.producer.pages
    scheduled = supply.Supply(fleet.central, feeds, low=1, high=2, isolation="offline_fixture",
                              periodical_pages=pages).tick()
    if retained:
        assert scheduled["rows"] == {"ADMITTED": 1} and scheduled["created"] == 1
        assert not fleet.central.enqueue(**job, periodical_pages=pages)["created"]
        assert fleet.worker.tick()["state"] == "complete"
    else:
        assert scheduled["rows"] == {"REJECTED": 1} and not scheduled["created"]
        with pytest.raises(ValueError, match="foreign discovery grant"):
            fleet.central.enqueue(**job, periodical_pages=pages)
    with database(fleet.central.path) as db:
        assert db.execute("SELECT count(*) FROM tasks").fetchone()[0] == int(retained)
        assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (0, 0)
