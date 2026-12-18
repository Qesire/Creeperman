from contextlib import closing
import json
from pathlib import Path
import sqlite3

import pytest

from creeperman import hub_migration as migration


def plan(**roots):
    return {"schema": migration.SCHEMA, "path_policy": "preserve_absolute_paths",
            "roots": {key: {"path": str(value), "mode": "copy"} for key, value in roots.items()}}


def snapshot(value, destination):
    return migration.snapshot(value, destination, writers_stopped=True, dependencies_reviewed=True)


def test_snapshot_includes_committed_wal_and_holds_all_database_write_fences(tmp_path, monkeypatch):
    authority = tmp_path / "authority"
    authority.mkdir()
    first, second = authority / "queue.sqlite3", authority / "frontier.sqlite"
    connections = []
    try:
        for path in (first, second):
            db = sqlite3.connect(path)
            connections.append(db)
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("CREATE TABLE facts(id TEXT PRIMARY KEY, value INTEGER)")
            db.execute("INSERT INTO facts VALUES('same-token-and-deadline', 42)")
            db.commit()
            assert Path(str(path) + "-wal").stat().st_size
        receipt = authority / "result.jsonl"
        receipt.write_text('{"schema":"synthetic_fixture","source":"preserved"}\n')
        original_digest = migration._digest
        fenced = []

        def observe_fences(path):
            if ".hub-migration-" in str(path) and not fenced:
                for source in (first, second):
                    with closing(sqlite3.connect(source, timeout=0)) as writer:
                        with pytest.raises(sqlite3.OperationalError, match="locked"):
                            writer.execute("UPDATE facts SET value=99")
                fenced.append(True)
            return original_digest(path)

        monkeypatch.setattr(migration, "_digest", observe_fences)
        bundle = tmp_path / "bundle"
        report = snapshot(plan(authority=authority), bundle)
        assert report["databases"] == 2 and report["files"] == 3 and fenced
        manifest = json.loads((bundle / "manifest.json").read_bytes())
        assert not any(row["path"].endswith(("-wal", "-shm")) for row in manifest["files"])
        for row in manifest["files"]:
            if row["kind"] == "sqlite":
                with closing(sqlite3.connect(bundle / row["object"])) as db:
                    assert db.execute("SELECT * FROM facts").fetchall() == [("same-token-and-deadline", 42)]
        assert migration.verify(bundle)["verified_files"] == 3
        for db in connections:
            db.execute("UPDATE facts SET value=43"); db.commit()
    finally:
        for db in connections:
            db.close()


def test_inventory_only_skips_sidecars_of_known_databases(tmp_path, monkeypatch):
    database = tmp_path / "facts"
    with closing(sqlite3.connect(database)) as db:
        db.execute("CREATE TABLE entries(value)")
    sidecars = [tmp_path / ("facts" + suffix) for suffix in ("-wal", "-shm", "-journal")]
    for item in sidecars:
        item.write_bytes(b"locked")
    ordinary = [tmp_path / name for name in ("facts.txt", "facts.txt-shm", "orphan-wal")]
    for item in ordinary:
        item.write_bytes(b"retained")
    original = migration._sqlite

    def probe(path):
        assert path not in sidecars
        return original(path)

    monkeypatch.setattr(migration, "_sqlite", probe)
    files, databases = migration._files(plan(first=sidecars[1], directory=tmp_path))
    assert set(files) == {database, *ordinary}
    assert databases == {database}


def test_snapshot_requires_stopped_writers_and_reviewed_inventory(tmp_path):
    source = tmp_path / "receipt"
    source.write_text("synthetic")
    for stopped, reviewed in ((False, True), (True, False)):
        with pytest.raises(ValueError, match="stopped writers"):
            migration.snapshot(plan(receipt=source), tmp_path / "bundle", writers_stopped=stopped,
                               dependencies_reviewed=reviewed)
    assert not (tmp_path / "bundle").exists()


def test_snapshot_detects_non_database_writer_and_removes_partial_bundle(tmp_path, monkeypatch):
    source = tmp_path / "receipt"
    source.write_text("before")
    copy = migration.shutil.copyfile

    def changed(a, b):
        result = copy(a, b)
        Path(a).write_text("changed during snapshot")
        return result

    monkeypatch.setattr(migration.shutil, "copyfile", changed)
    with pytest.raises(ValueError, match="changed while snapshotting"):
        snapshot(plan(receipt=source), tmp_path / "bundle")
    assert not (tmp_path / "bundle").exists()
    assert not list(tmp_path.glob(".hub-migration-*"))


def test_existing_immutable_assets_are_verified_at_destination_and_stage_never_overwrites(tmp_path):
    source = tmp_path / "receipt"
    baseline = tmp_path / "baseline.txt"
    source.write_text("durable receipt")
    baseline.write_text("synthetic baseline")
    value = plan(receipt=source, baseline=baseline)
    value["roots"]["baseline"]["mode"] = "existing"
    bundle, destination = tmp_path / "bundle", tmp_path / "stage"
    snapshot(value, bundle)
    assert migration.verify(bundle) == {"verified_files": 1, "external_assets_pending": 1,
                                        "activation": "not_performed"}
    migration.stage(bundle, destination)
    with pytest.raises(ValueError, match="identity mismatch"):
        migration.verify(bundle, installed_root=destination)
    staged_baseline = destination / baseline.relative_to(baseline.anchor)
    staged_baseline.parent.mkdir(parents=True, exist_ok=True)
    staged_baseline.write_bytes(baseline.read_bytes())
    assert migration.verify(bundle, installed_root=destination)["verified_files"] == 2
    with pytest.raises(FileExistsError):
        migration.stage(bundle, destination)
    assert staged_baseline.read_text() == "synthetic baseline"


def test_mutated_bundle_is_rejected_before_staging(tmp_path):
    source = tmp_path / "receipt"
    source.write_text("receipt")
    bundle = tmp_path / "bundle"
    snapshot(plan(receipt=source), bundle)
    (bundle / "objects/0").write_text("corrupted")
    with pytest.raises(ValueError, match="identity mismatch"):
        migration.stage(bundle, tmp_path / "stage")
    assert not (tmp_path / "stage").exists()


def test_manifest_cannot_escape_bundle_or_destination(tmp_path):
    source = tmp_path / "receipt"
    source.write_text("receipt")
    bundle = tmp_path / "bundle"
    snapshot(plan(receipt=source), bundle)
    manifest_path = bundle / "manifest.json"
    manifest = json.loads(manifest_path.read_bytes())
    manifest["files"][0]["object"] = "../receipt"
    manifest_path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="object path"):
        migration.verify(bundle)


def test_database_cannot_be_implicitly_reused(tmp_path):
    database = tmp_path / "queue.sqlite3"
    with closing(sqlite3.connect(database)) as db:
        db.execute("CREATE TABLE facts(id)")
    value = plan(db=database)
    value["roots"]["db"]["mode"] = "existing"
    with pytest.raises(ValueError, match="SQLite state must be snapshotted"):
        snapshot(value, tmp_path / "bundle")


def test_inventory_keeps_worker_custody_and_publication_boundaries_explicit(tmp_path):
    state = tmp_path / "node"
    state.mkdir()
    for name in ("source-hub", "source-settlement", "source-evidence", "baseline-index"):
        (state / name).mkdir()
    ledger = tmp_path / "reviewed-original.jsonl"
    ledger.write_text("")
    pointer = tmp_path / "current-reviewed.json"
    pointer.write_text(json.dumps({"ledger": ledger.name}))
    config = {"state": str(state), "source_hub": {"token_file": "private-token"},
              "source_discovery": {"seeds": "seeds.json"}, "source_pages": {},
              "source_settlement": {}, "source_evidence": {},
              "source_worker": {"worker_id": "synthetic-azure"}, "reviewed_pointer": pointer.name}
    path = tmp_path / "node.json"
    path.write_text(json.dumps(config))
    value = migration.inventory(path)
    assert set(value["writer_roles"]) == {"source-hub", "catalog", "pages", "source-settlement", "source-evidence"}
    assert value["custody_roots"] == [str(state / "source-worker/objects")]
    selected = {entry["path"] for entry in value["roots"].values()}
    assert str(ledger) in selected and str(pointer) in selected
    assert str(tmp_path) not in selected and str(state / "source-worker") not in selected
    assert str(state / "source-settlement") in selected and str(state / "source-evidence") in selected
    assert str(state / "baseline-index") in selected


def test_inventory_disabled_optional_roles_do_not_select_their_state(tmp_path):
    state = tmp_path / "authority"
    for name in ("source-settlement", "source-evidence"):
        (state / name).mkdir(parents=True)
    path = tmp_path / "node.json"
    path.write_text(json.dumps({"state": str(state), "source_hub": {"token_file": "token"},
                               "source_settlement": {"enabled": False}, "source_evidence": {"enabled": False}}))
    value = migration.inventory(path)
    assert "settlement_state" not in value["roots"] and "evidence_state" not in value["roots"]
    assert value["writer_roles"] == ["source-hub"]


def test_target_config_pins_defaults_before_changing_supervisor_and_removes_controller_worker(tmp_path):
    from creeperman.local_node import runtime_plan

    old = tmp_path / "old-authority"
    source = tmp_path / "node.json"
    package = Path(__file__).resolve().parents[1]
    config = {"runtime": "crawler", "node_role": "controller", "state": str(old),
              "source_hub": {"token_file": "tokens/source.txt"},
              "source_worker": {"worker_id": "synthetic-azure"},
              "source_settlement": {}, "source_evidence": {},
              "component_release_roots": {"source-hub": str(package), "source-consumer": str(package)},
              "audit": "assets/audit.json", "model": "assets/model.json", "baseline": "assets/baseline.txt"}
    source.write_text(json.dumps(config))
    assert "source-consumer" in {item["role"] for item in runtime_plan(config, source)["components"]}
    destination = tmp_path / "gcp-authority.json"
    report = migration.target_config(source, destination, supervisor_state=tmp_path / "gcp-supervisor",
                                     hub_host="100.64.0.2")
    actual = json.loads(destination.read_bytes())
    assert json.loads(source.read_bytes()) == config
    assert actual["state"] == str(tmp_path / "gcp-supervisor") and actual["node_role"] == "controller"
    assert "source_worker" not in actual and "source-consumer" not in actual["component_release_roots"]
    assert actual["source_db"] == str(old / "source-frontier.sqlite")
    assert actual["source_hub"]["state"] == str(old / "source-hub")
    assert actual["source_settlement"]["state"] == str(old / "source-settlement")
    assert actual["source_evidence"]["state"] == str(old / "source-evidence")
    assert actual["baseline_index"] == str(old / "baseline-index")
    assert actual["audit"] == config["audit"]  # Same config directory preserves the relative asset binding.
    by_role = {item["role"]: item["argv"] for item in report["runtime_plan"]["components"]}
    assert set(by_role) == {"source-hub", "source-settlement", "source-evidence"}
    for role in by_role:
        argv = by_role[role]
        assert argv[argv.index("--source-db") + 1] == str(old / "source-frontier.sqlite")
        flag = "--state" if role == "source-hub" else "--queue-state"
        assert argv[argv.index(flag) + 1] == str(old / "source-hub")
    assert report["custody_review_required"] == [str(old / "source-worker/objects")]
    assert not old.exists() and not (tmp_path / "gcp-supervisor").exists()


def test_target_config_preserves_explicit_paths_and_embedded_replica_review_identity(tmp_path):
    source = tmp_path / "node.json"
    config = {"runtime": "crawler", "state": str(tmp_path / "old-authority"),
              "source_db": "shared/frontier.sqlite", "baseline_index": "shared/index",
              "source_hub": {"token_file": "private-token", "state": "old-hub", "replica_inbox": "inbox"},
              "source_settlement": {"state": "settlement", "queue_state": "old-hub", "capture_state": "capture"},
              "source_evidence": {"state": "capture", "exact_capture_intent": "assets/intent.json"},
              "component_release_roots": {"source-consumer": "no-longer-installed-worker-release"},
              "source_worker": {"worker_id": "synthetic-azure"}}
    source.write_text(json.dumps(config))
    target_python = tmp_path / "gcp-python"
    report = migration.target_config(source, tmp_path / "gcp-authority.json",
        supervisor_state=tmp_path / "new-management", hub_host="100.64.0.2",
        release_root=Path(__file__).resolve().parents[1], python=target_python)
    target = json.loads(Path(report["config"]).read_bytes())
    assert target["source_db"] == str(tmp_path / "shared/frontier.sqlite")
    assert target["baseline_index"] == str(tmp_path / "shared/index")
    assert target["source_hub"]["state"] == str(tmp_path / "old-hub")
    assert target["source_settlement"]["state"] == str(tmp_path / "settlement")
    assert target["source_evidence"]["state"] == str(tmp_path / "capture")
    assert target["source_evidence"]["exact_capture_intent"] == "assets/intent.json"
    assert target["source_hub"]["replica_config"] == str(source)
    assert set(target["component_release_roots"]) == {"source-hub", "source-settlement", "source-evidence"}
    assert all(item["argv"][0] == str(target_python) for item in report["runtime_plan"]["components"])


@pytest.mark.parametrize("failure", ["config_directory", "overlap", "occupied", "standalone_replica"])
def test_target_config_refuses_ambiguous_or_shared_state_before_writing(tmp_path, failure):
    source = tmp_path / "node.json"
    config = {"runtime": "crawler", "state": str(tmp_path / "old"), "source_hub": {"token_file": "token"}}
    destination, management = tmp_path / "target.json", tmp_path / "management"
    if failure == "config_directory":
        destination = tmp_path / "different-base/target.json"
    elif failure == "overlap":
        management = tmp_path / "old/another-supervisor"
    elif failure == "occupied":
        management.mkdir()
        (management / "binding.json").write_text("existing GCP worker")
    elif failure == "standalone_replica":
        config["replica_hub"] = {"directory": "inbox"}
    source.write_text(json.dumps(config))
    with pytest.raises(ValueError):
        migration.target_config(source, destination, supervisor_state=management, hub_host="100.64.0.2")
    assert not destination.exists()


def test_snapshot_refuses_authority_root_that_would_copy_worker_custody(tmp_path):
    root = tmp_path / "mixed-state"
    objects = root / "worker/objects"
    objects.mkdir(parents=True)
    (objects / "unfinished-original").write_text("retained worker bytes")
    value = plan(hub=root)
    value["custody_roots"] = [str(objects)]
    with pytest.raises(ValueError, match="overlaps worker custody"):
        snapshot(value, tmp_path / "bundle")
    assert not (tmp_path / "bundle").exists()
    assert (objects / "unfinished-original").read_text() == "retained worker bytes"


def test_overlapping_roots_are_deduplicated_and_conflicting_modes_fail(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    receipt = root / "receipt"
    receipt.write_text("synthetic")
    value = plan(root=root, receipt=receipt)
    assert snapshot(value, tmp_path / "bundle")["files"] == 1
    value["roots"]["receipt"]["mode"] = "existing"
    with pytest.raises(ValueError, match="overlapping roots"):
        snapshot(value, tmp_path / "other")


def test_proxy_units_preserve_worker_url_and_forward_bytes_without_proxy_protocol(tmp_path):
    root = tmp_path / "units"
    report = migration.proxy_units("http://100.64.0.1:8790", "http://100.64.0.2:8790",
                                   "/usr/lib/systemd/systemd-socket-proxyd", root)
    assert report["worker_hub_url"] == "http://100.64.0.1:8790"
    socket = (root / "creeperman-hub-forward.socket").read_text()
    service = (root / "creeperman-hub-forward.service").read_text()
    assert "ListenStream=100.64.0.1:8790\nAccept=no" in socket
    assert "systemd-socket-proxyd 100.64.0.2:8790\n" in service
    assert "FreeBind=yes\n" in socket
    assert "PrivateNetwork" not in service and "--proxy-protocol" not in service


def test_proxy_keeps_the_original_azure_loopback_worker_binding(tmp_path):
    root = tmp_path / "units"
    migration.proxy_units("http://100.64.0.1:8790", "http://100.64.0.2:8790",
        "/usr/lib/systemd/systemd-socket-proxyd", root,
        additional_listen_urls=("http://127.0.0.1:8790", "http://[::1]:8790"))
    socket = (root / "creeperman-hub-forward.socket").read_text()
    assert "ListenStream=127.0.0.1:8790\n" in socket and "ListenStream=[::1]:8790\n" in socket
    assert socket.count("ListenStream=") == 3 and "FreeBind=yes\n" in socket


@pytest.mark.parametrize("listen,target", [
    ("http://100.64.0.1:8790", "http://100.64.0.1:8790"),
    ("http://example.org:8790", "http://100.64.0.2:8790"),
    ("http://100.64.0.1:8790", "http://name%H:8790"),
    ("http://100.64.0.1:8790", "http://100.64.0.2:8790/path"),
])
def test_proxy_units_reject_ambiguous_or_looping_routes(tmp_path, listen, target):
    with pytest.raises(ValueError):
        migration.proxy_units(listen, target, "/usr/lib/systemd/systemd-socket-proxyd", tmp_path / "units")
    assert not (tmp_path / "units").exists()
