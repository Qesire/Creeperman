"""Operator entry points, snapshot integrity and historical overlap."""
import subprocess
import sys
from contextlib import closing

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, Fleet, cdx, config

from creeperman import source_network
from creeperman.core import canonical, jsonl
from creeperman.d140 import history, metrics
from creeperman.d140.cli import Node, main
from creeperman.d140.common import MIB, database, decode, save
from creeperman.d140.protocol import admitted
from creeperman.source_execution import SCHEMA, parse_to_file
from creeperman.source_queue import SourceQueue


def roles(root):
    settings = config(root, prior=[("prior.com", 1999)])
    save(root / "review.json", {**settings, "state": "must-not-exist", "baseline_index": "elsewhere"})
    consumer = {"role": "consumer", "consumer_id": "pc", "state": "local",
                "inbox": {"disk_reserve": 0, "backlog_bytes": MIB}, "data_kind": KIND,
                "review_config": "review.json", "isolation": "retained_only",
                "limits": {"records": 1, "page": 2}, "consume": {"processes": 1},
                "vault": {"root": "cold", "reserve": 0, "quota": 100*MIB, "vault_id": "test"}}
    control = {"role": "frontier", "state": "central", "data_kind": KIND,
               "frontier": {"workers": {"w": ["cdxj"]}, "consumer_id": "pc"}}
    save(root / "pc.json", consumer)
    save(root / "frontier.json", control)
    return root / "pc.json", root / "frontier.json"


def run(path, *args):
    return main(["--config", str(path), *map(str, args)])


def original(fleet, *rows):
    return {"source": fleet.source(b"".join(rows)), "provider": "provider", "contract": SCHEMA,
            "transport": "retained", "output_max_bytes": MIB}


def test_isolated_offline_comparison_multiple_pages_and_historical_overlap(tmp_path):
    settings, _ = roles(tmp_path)
    fleet = Fleet(tmp_path)
    entry = original(fleet, cdx(), cdx("prior.com"), cdx("same.org"), cdx("www.new.com"), cdx())
    job = tmp_path / "admission.json"
    save(job, entry)
    dest = tmp_path / "replay"
    source = fleet.inputs / entry["source"]["input"]["sha256"]
    check = subprocess.run([sys.executable, "-m", "creeperman.d140", "--config", str(settings),
                            "replay", str(dest), "--admission", str(job), "--original", str(source)],
                           capture_output=True, timeout=90, check=False)
    assert check.returncode == 0, check.stderr
    report = decode(check.stdout)
    assert report == decode((dest / "comparison.json").read_bytes())
    assert report["compared_delta_keys"] == 2 and report["compared_delta_eed"] == "1.2642"
    assert report["qualified_keys"] == 4 and report["batches"] == 5
    assert report["production_contribution"] == "0" and not (tmp_path / "local").exists()
    assert not (tmp_path / "must-not-exist").exists()
    assert run(settings, "replay", dest, "--admission", job, "--original", source) == 1


def test_offline_comparison_refuses_mismatched_review_binding(tmp_path):
    settings, _ = roles(tmp_path)
    fleet = Fleet(tmp_path)
    entry = original(fleet, cdx())
    ref = entry["source"]["input"]["sha256"]
    policy = decode((tmp_path / "review.json").read_bytes())
    policy["source_review"]["rules"][0]["input_sha256"] = ref
    save(tmp_path / "review.json", policy, replace=True)
    save(tmp_path / "single.json", entry)
    assert run(settings, "replay", tmp_path / "attempt", "--admission", tmp_path / "single.json",
               "--original", fleet.inputs / ref) == 1
    assert not (tmp_path / "attempt/comparison.json").exists()


def test_migration_exact_whole_completed_job_only(tmp_path):
    fleet = Fleet(tmp_path)
    entry = original(fleet, cdx())
    source = entry["source"]
    path = fleet.inputs / source["input"]["sha256"]
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        queue.enqueue(source)
        job, = queue.claim("old", 1, ["cdxj"], "request")["items"]
        output = tmp_path / "parsed.jsonl"
        manifest = parse_to_file({**job["task"], "input": source["input"]}, path, output)
        queue.upload_path(job["token"], manifest["result"]["sha256"], "old").write_bytes(output.read_bytes())
        reply = queue.complete("old", job["token"], manifest, {**source["input"], "worker": "old", "path": str(path)})
        assert reply["status"] == "committed"
        captured = tmp_path / "inventory"
        report = history.inventory(captured, {"queue": queue.path}, assets={"original": path})
        assert report["missing"].get("source_network_permits") == "missing_table"
        assert report["files"]["source_leases"]["records"] == 1
    # A one-shot import must use the same configured queue as Supply.
    cfg, data = tmp_path / "control.json", tmp_path / "manual.jsonl"
    save(cfg, {"data_kind": KIND, "state": "manual", "role": "frontier",
               "frontier": {"workers": {"w": ["cdxj"]}, "consumer_id": "pc"},
               "supply": {"directory": "feeds", "low": 1, "high": 3, "history": "inventory"}})
    save(data, entry)
    assert run(cfg, "enqueue", data) == 0
    with database(Node(cfg).frontier().path) as manual:
        done, = manual.execute("SELECT state,prior FROM tasks")
        assert done["state"] == "TERMINAL" and decode(done["prior"])["job"] == job["id"]
    with database(captured / "queue.sqlite") as db:
        earlier = fleet.central.enqueue(**entry, history_db=db)
        assert earlier["reason"] == "historical_scope_complete" and earlier["prior"]["job"] == job["id"]
        assert fleet.central.enqueue(**entry, history_db=db, end=2)["state"] == "READY"
        assert fleet.central.enqueue(**{**entry, "contract": "new"}, history_db=db)["state"] == "READY"
        task = admitted(source, contract=SCHEMA, provider="provider", data_kind=KIND, transport="retained")
        db.execute("UPDATE source_jobs SET manifest=json_set(manifest,'$.partial',1)")
        assert history.prior_scope(db, task) is None
        db.execute("UPDATE source_jobs SET manifest=json_set(manifest,'$.partial',0,'$.parser_code','older')")
        assert history.prior_scope(db, task) is None
        db.execute("UPDATE source_jobs SET manifest=?,result_sha='unexpected'", (canonical(manifest).decode(),))
        with pytest.raises(ValueError, match="receipt conflict"):
            history.prior_scope(db, task)


@pytest.mark.parametrize("unknown", [True, False])
def test_seed_old_permits_and_cooldowns_once(tmp_path, unknown):
    fleet = Fleet(tmp_path)
    key = "archive.example.org"
    with database(tmp_path / "legacy", write=True, schema=source_network.DDL) as db:
        db.execute("INSERT INTO source_network_hosts VALUES(?,?,?,?)", (key, 9700, 10020, 1.5))
        db.execute("INSERT INTO source_network_job_backoff VALUES('job',?,2,10040)", (key,))
        db.execute("""INSERT INTO source_network_permits(id,worker,token_hash,url,host,kind,started,ended,bytes)
                      VALUES('1','test','hash','url',?,'source',9999,?,?)""",
                   (key, None if unknown else 10000, None if unknown else 100))
        history.seed_provider_history(fleet.central, db, "a"*64)
        history.seed_provider_history(fleet.central, db, "a"*64)
        with pytest.raises(ValueError, match="different history"):
            history.seed_provider_history(fleet.central, db, "b"*64)
    with database(fleet.central.path) as db:
        p = db.execute("SELECT * FROM providers").fetchone()
        assert (p["requests"], p["bytes"]) == ((12, 4*MIB) if unknown else (1, 100))
        assert p["next_epoch"] == 10040 and p["interval"] == 1.5
    fleet.enqueue(online=True)
    assert not fleet.central.claim_batch("w", fleet.claim())["tasks"]
    fleet.now += 41
    assert bool(fleet.central.claim_batch("w", fleet.claim())["tasks"]) is not unknown


def test_local_commands_and_counters(tmp_path):
    settings, control = roles(tmp_path)
    fleet = Fleet(tmp_path)
    (tmp_path / "cold").mkdir()
    assert run(settings, "init-vault") == run(settings, "freeze") == 0
    assert run(settings, "freeze") == 1
    assert run(control, "freeze") == 1
    entry = original(fleet, cdx(), cdx(stamp="unknown"))
    job = tmp_path / "accepted.jsonl"
    save(job, entry)
    assert run(control, "enqueue", job) == 0
    center = Node(control).frontier()
    fleet.worker.frontier = center
    result = fleet.worker.tick()
    assert result["state"] == "complete"
    consumer = Node(settings).inbox()
    with pytest.raises(ValueError, match="limit"):
        consumer.pull(center, {"w": fleet.box})
    assert center.list_pending("pc")["batches"]
    pc = decode(settings.read_bytes())
    pc["limits"]["records"] = 2
    save(settings, pc, replace=True)
    consumer = Node(settings).inbox()
    assert consumer.pull(center, {"w": fleet.box})["acked"] == 1
    assert run(settings, "consume") == 0
    for value in (settings, control):
        assert run(value, "status") == 0
    assert run(control, "attempts", tmp_path / "cost.jsonl") == 0
    row, = [r for _, r in jsonl(tmp_path / "cost.jsonl")]
    assert row["cost"]["lines_read"] == 2 and row["cost"]["requests"] == 0
    assert row["batches"][0]["state"] == "RECEIVED"
    assert run(settings, "funnel", tmp_path / "funnel.jsonl") == 0
    summary, = [r for _, r in jsonl(tmp_path / "funnel.jsonl")]
    assert summary["new_count"] == 1 and summary["undated"] == 1
    assert run(settings, "workplan", tmp_path / "plan") == 0
    assert run(settings, "restore", tmp_path / "restored") == 0
    assert run(settings, "rereview", summary["batch_id"]) == 0
    assert run(settings, "consume") == 0
    assert metrics.status("frontier", center.path.parent)["transfer"]["records"] == 2
    assert metrics.status("worker", fleet.box.root)["files"] == {"REPORTED": 1}
    assert metrics.status("consumer", consumer.root)["inbox"] == {"PROCESSED": 1}


def test_use_frozen_document_role_from_source_database_not_queue(tmp_path):
    _, control = roles(tmp_path)
    fleet = Fleet(tmp_path)
    entry = original(fleet, cdx())
    source = entry["source"]
    source["source_document_id"] = "frozen-document"
    with database(tmp_path / "discovery.sqlite", write=True) as db:
        db.execute("CREATE TABLE documents(id,sha,source_url,format)")
        db.execute("INSERT INTO documents VALUES(?,?,?,'cdxj')",
                   ("frozen-document", source["input"]["sha256"], source["source_url"]))
        db.execute("CREATE TABLE source_document_roles(document_id,role,basis,scope)")
        db.execute("INSERT INTO source_document_roles VALUES(?,'original','witness',?)",
                   ("frozen-document", canonical({"source_semantics": source.pop("source_semantics")})))
    with closing(SourceQueue(tmp_path / "queue")) as queue:
        directory = tmp_path / "prior"
        history.inventory(directory, {"source": tmp_path / "discovery.sqlite", "queue": queue.path})
    job = tmp_path / "one.jsonl"
    save(job, entry)
    assert run(control, "enqueue", job) == 1
    assert run(control, "enqueue", job, "--history", directory) == 0
    with database(Node(control).frontier().path) as db:
        task = decode(db.execute("SELECT description FROM tasks").fetchone()[0])
        assert task["provenance"]["source_document_id"] == "frozen-document"
    with (directory / "source.sqlite").open("ab") as altered:
        altered.write(b"untrusted")
    assert run(control, "enqueue", job, "--history", directory) == 1


def test_inventory_never_relabels_fixture_as_recorded(tmp_path):
    fleet = Fleet(tmp_path)
    history.inventory(tmp_path / "review", {"source": fleet.central.path}, data_kind=KIND)
    with pytest.raises(ValueError, match="kind"), history.inventory_databases(tmp_path / "review", kind="recorded"):
        pytest.fail("untrusted fixture")
    with pytest.raises(ValueError, match="duplicate"):
        history.inventory(tmp_path / "duplicate", {"example": fleet.central.path},
                          assets={"example": fleet.central.path})


def test_idle_poll_does_not_reopen_settlement_but_new_work_does(tmp_path, monkeypatch):
    from creeperman.d140 import local

    settings, _ = roles(tmp_path)
    node = Node(settings)
    node.vault().root.mkdir()
    node.vault().initialize()
    assert run(settings, "freeze") == 0
    opened = []
    coordinator = local.Coordinator

    def count(*args, **kwargs):
        opened.append(True)
        return coordinator(*args, **kwargs)

    monkeypatch.setattr(local, "Coordinator", count)
    poll = node.job("consume")
    assert poll()["backup"]
    assert poll()["state"] == "idle" and len(opened) == 1
    fleet = Fleet(tmp_path)
    fleet.enqueue()
    fleet.worker.tick()
    assert node.inbox().pull(fleet.central, {"w": fleet.box})["acked"] == 1
    assert poll()["state"] == "consumed" and len(opened) == 2
    assert poll()["state"] == "idle" and len(opened) == 2
    assert node.job("consume")()["state"] == "idle" and len(opened) == 3


def test_verified_remote_completion_blocks_only_the_same_unpinned_acquisition(tmp_path):
    from d140_document_support import Documents, ref, source

    from creeperman.source_identity import acquisition_identity

    fleet = Documents(tmp_path)
    raw = b"Read https://history.example.org/ for details"
    path = tmp_path / "raw"
    path.write_bytes(raw)
    url = "https://archive.example.org/files/volume.txt"
    version = {"version": "edition-1"}
    key = acquisition_identity(url, len(raw), {}, version)
    origin = source("text", source_url=url, expected_bytes=len(raw), acquisition_key=key,
                    acquisition_qualifiers=version)
    with closing(SourceQueue(tmp_path / "old")) as queue:
        queue.enqueue(origin)
        job, = queue.claim("old", 1, ["text"], "request")["items"]
        parsed = tmp_path / "old.jsonl"
        manifest = parse_to_file({**job["task"], "input": ref(raw)}, path, parsed)
        queue.upload_path(job["token"], manifest["result"]["sha256"], "old").write_bytes(parsed.read_bytes())
        assert queue.complete("old", job["token"], manifest, {**ref(raw), "worker": "old", "path": str(path)})[
            "status"] == "committed"
        history.inventory(tmp_path / "snapshot", {"queue": queue.path})
    with database(tmp_path / "snapshot" / "queue.sqlite") as db:
        result = fleet.submit(origin, history_db=db, contract=SCHEMA)
        assert result["reason"] == "historical_scope_complete" and result["prior"]["input"] == ref(raw)
        assert result["prior"]["acquisition_key"] == key
        assert fleet.worker.tick()["state"] == "waiting"
        changed = {**origin, "acquisition_qualifiers": {"version": "edition-2"}}
        assert fleet.submit(changed, history_db=db, contract=SCHEMA)["state"] == "READY"
        task = admitted(origin, provider="provider", contract=SCHEMA, data_kind=KIND, transport="https")
        db.execute("UPDATE source_jobs SET manifest=json_set(manifest,'$.partial',1)")
        assert history.prior_scope(db, task) is None
        db.execute("UPDATE source_jobs SET manifest=?,task=json_remove(task,'$.acquisition_key')",
                   (canonical(manifest).decode(),))
        assert history.prior_scope(db, task) is None
    with database(fleet.central.path) as db:
        assert not db.execute("SELECT 1 FROM attempts").fetchone()
        assert tuple(db.execute("SELECT requests,bytes FROM providers").fetchone()) == (0, 0)


def test_runbook_cloud_roles_initialize_offline_with_matching_capabilities(tmp_path):
    """Validate the documented JSON with actual CLI readers, without any remote services."""
    import re
    from pathlib import Path

    from d140_periodical_support import inputs

    from creeperman.d140 import native
    from creeperman.d140.common import uid

    repo = Path(__file__).resolve().parents[1]
    book = (repo / "docs/operations/D140_RUNBOOK.md").read_text(encoding="utf-8")
    roles = {row["role"]: row for raw in re.findall(r"\x60{3}json\n(.*?)\n\x60{3}", book, flags=re.DOTALL)
             if (row := decode(raw)).get("role")}
    assert set(roles) == {"discovery", "frontier", "worker", "consumer"}
    cloud, discovery = roles["frontier"], roles["discovery"]
    policies = cloud["frontier"]["workers"]
    assert set(policies) | {"pc"} == set(cloud["listen"]["token_files"])
    assert cloud["supply"]["source_reader"]["token_file"] == discovery["listen"]["token_files"]["control"]
    assert cloud["supply"]["catalog_key_file"] == discovery["catalog"]["catalog_key_file"]
    private = tmp_path / "private"
    inputs(private)
    for name in ("seeds", "scopes"):
        filename = Path(discovery["catalog"][name]).name
        (private / filename).write_bytes((repo / "config" / filename).read_bytes())
    (private / "catalog.hex").write_text(uid()+uid(), encoding="ascii")
    # Use synthetic tokens and local addresses. No private CA or service required.
    for role in roles.values():
        role["data_kind"] = KIND
        for name in role.get("listen", {}).get("token_files", {}).values():
            (tmp_path / name).write_text(uid(), encoding="ascii")
    for client in (cloud["supply"]["source_reader"], discovery["control"]):
        client.pop("ca_file")
        client["origin"] = "http://127.0.0.1:1"
    for name, body in (("cloud", cloud), ("discovery", discovery)):
        save(tmp_path / name, body)
    assert Node(tmp_path / "cloud").frontier().discovery["pull_sources"]
    assert run(tmp_path / "cloud", "supply") == 0
    seed = Node(tmp_path / "discovery")
    for lane in ("catalog", "pages", "periodical"):
        assert seed.discovery(lane).lane == lane
    for name in ("azure", "aws-1", "sy2"):
        worker = {**roles["worker"], "node_id": name, "capabilities": policies[name], "state": "state/" + name,
                  "control": {"origin": "http://127.0.0.1:1", "token_file": cloud["listen"]["token_files"][name]}}
        save(tmp_path / name, worker)
        tick = Node(tmp_path / name).job("work")
        assert tick.__self__.capabilities == set(native.FORMATS)
    consumer = roles["consumer"]
    save(tmp_path / "consumer", consumer)
    assert Node(tmp_path / "consumer").inbox().consumer == cloud["frontier"]["consumer_id"]


@pytest.mark.parametrize("outcome", ["measured", "pending", "reissued"])
def test_ia_legacy_debt_follows_provider_not_the_new_item_server(tmp_path, outcome):
    from d140_document_support import Documents

    explicit, old = "ia601000.us.archive.org", "ia801001.us.archive.org"
    fleet = Documents(tmp_path, item_servers=True, hosts=["archive.org", explicit])
    with database(tmp_path / "legacy-ia", write=True, schema=source_network.DDL) as db:
        db.execute("INSERT INTO source_network_hosts VALUES(?,?,?,?)", ("archive.org", 9999, 10001, 2))
        db.execute("INSERT INTO source_network_hosts VALUES(?,?,?,?)", (old, 9980, 9990, 15))
        db.execute("INSERT INTO source_network_job_backoff VALUES('job',?,2,10040)", (old,))
        db.execute("INSERT INTO source_network_job_backoff VALUES('job',?,2,11000)", (old + ".example.org",))
        for number, name in enumerate(("archive.org", explicit, old, "notarchive.org", old + ".example.org")):
            unknown = name == old and outcome == "pending"
            db.execute("""INSERT INTO source_network_permits(id,worker,token_hash,url,host,kind,started,ended,bytes)
                          VALUES(?,'w','hash','url',?,'source',9999,?,?)""",
                       (str(number), name, None if unknown else 10000, None if unknown else 101))
        if outcome == "reissued":
            db.execute("INSERT INTO source_network_grants VALUES(1,'2',9999,1)")
        history.seed_provider_history(fleet.central, db, "b"*64)
        history.seed_provider_history(fleet.central, db, "b"*64)
    with database(fleet.central.path) as db:
        row, = db.execute("SELECT * FROM providers")
        assert row["next_epoch"] == 10040 and row["interval"] == 15
        assert (row["requests"], row["bytes"]) == ((3, 303) if outcome == "measured" else (40, 50*MIB))


def test_admission_benchmark_keeps_identities_across_discovery_grants(tmp_path):
    import runpy
    from pathlib import Path

    harness = Path(__file__).resolve().parents[1] / "scripts" / "benchmark_d140_supply.py"
    benchmark = runpy.run_path(str(harness))["benchmark"]
    reports = []
    for confirmed in (False, True):
        root = tmp_path / str(confirmed)
        root.mkdir()
        reports.append(benchmark(root, 5, 3, confirmed=confirmed))
    sealed, authorized = reports
    assert "confirmed_tasks" not in sealed
    assert authorized["confirmed_tasks"] == 5 and authorized["discovery_requests"] == 2
    assert sealed["tasks_sha256"] == authorized["tasks_sha256"]
    assert sealed["commits"] == authorized["commits"] and sealed["ticks"] == authorized["ticks"] == 2


def test_runbook_legacy_fixture_through_subprocesses_and_restore(tmp_path):
    from pathlib import Path

    example = Path(__file__).resolve().parents[1] / "examples" / "d140_fixture.py"
    root = tmp_path / "demo"
    result = subprocess.run([sys.executable, str(example), str(root), "--run"],
                            timeout=300, capture_output=True, check=False)
    assert result.returncode == 0, result.stderr
    report = decode((root / "trial.json").read_bytes())
    assert report["data_kind"] == KIND and report["production_contribution"] == "0"
    assert report["acked"] == report["cleaned"] == 4
    assert report["deduplicated_submissions"] == 2 and report["training_keys"] == 0
    assert report["compared_delta_keys"] == 2 and report["compared_delta_eed"] == "1.2642"
    replay = decode((root / "replay" / "comparison.json").read_bytes())
    assert replay["retained_undated_references"] == 1 and replay["physical_lines"] == 7
    assert replay["rejections"] == 0
