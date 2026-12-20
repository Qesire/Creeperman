"""Offline cross-checks against the existing source review and official delta path."""
import sqlite3
from contextlib import closing
from copy import deepcopy
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("zstandard")

from d140_support import KIND, Fleet, cdx, config

from creeperman.core import canonical, jsonl, sha
from creeperman.d140 import history, local
from creeperman.d140.common import MIB, Limits, database, decode
from creeperman.d140.inbox import Inbox
from creeperman.d140.vault import Vault
from creeperman.locking import CollectorBusy, collector_lock
from creeperman.settle import settle
from creeperman.source_execution import parse_to_file
from creeperman.source_review import close_contexts, review_to_file


def start(tmp_path, *, prior=(), cold=True, records=2):
    fleet = Fleet(tmp_path, limits=Limits(records=records))
    settings = config(tmp_path, prior=prior)
    vault = None
    if cold:
        vault = Vault(tmp_path / "offsite", "test", KIND, reserve=0, quota=64*MIB)
        vault.root.mkdir()
        vault.initialize()
    inbox = Inbox(tmp_path / "pc", "pc", KIND, disk_reserve=0, backlog_bytes=MIB, vault=vault,
                  limits=fleet.limits, clock=fleet.clock)
    history.freeze(inbox.root, settings, isolation="retained_only")
    return fleet, settings, inbox


def receive(fleet, inbox, raw, name="index"):
    fleet.enqueue(raw, name)
    result = fleet.worker.tick()
    assert result["state"] == "complete"
    for _ in range(3):
        inbox.pull(fleet.central, {"w": fleet.box})
        if not fleet.pending():
            break
    assert not fleet.pending()
    return result["accepted"]


def current(root):
    pointer = decode((root / "authority/current-reviewed.json").read_bytes())
    ledger = root / "authority" / pointer["ledger"]
    assert sha(ledger) == pointer["sha256"]
    return {(row["hostname"], row["year"]): row for _, row in jsonl(ledger)}


def reference(root, settings, source, original):
    """D139 parser, sidecar and settle --reviewed on exactly the same bytes."""
    task = {**source, "schema": "source-execution-v1"}
    parsed = root / "reference.jsonl"
    sidecar = root / "reference-review.jsonl"
    manifest = parse_to_file(task, original, parsed)
    try:
        review_to_file(task, manifest, parsed, original, sidecar, worker="reference", config=settings)
    finally:
        close_contexts()
    decisions = root / "reference-decisions.jsonl"
    with decisions.open("wb") as out:
        for _, row in jsonl(sidecar):
            if row.get("decision"):
                out.write(canonical({**row["decision"], "source_path": str(original)}))
    report = settle(*[Path(settings[k]) for k in ("baseline", "audit", "model")], decisions,
                    root / "delta", reviewed=root / "original.jsonl", rule_version="fixture-v1")
    return report, {(row["hostname"], row["year"]): row["record_locator"] for _, row in jsonl(decisions)}


def test_same_keys_locators_and_decimal_delta_as_legacy(tmp_path):
    fleet, settings, inbox = start(tmp_path, prior=[("prior.com", 1999)])
    raw = cdx("new.com") + cdx("same.org") + cdx("www.new.com") + cdx("prior.com") + cdx("new.com", "20000201000000")
    source = fleet.source(raw)
    expected, locators = reference(tmp_path, settings, source, fleet.inputs / source["input"]["sha256"])
    receive(fleet, inbox, raw)
    results = local.consume(inbox, settings, processes=2)
    assert len(results["batches"]) == 3
    assert sum(r["new_count"] for r in results["batches"]) == 3
    assert sum(Decimal(r["net_eed"]) for r in results["batches"]) == Decimal(
        expected["local_reviewed_new_eed"]) == Decimal("1.8963")
    actual = current(inbox.root)
    assert set(actual) == set(locators) - {("same.org", 1999)}
    for key in actual.keys() - {("prior.com", 1999)}:
        assert actual[key]["record_locator"] == locators[key]
    assert len(current(inbox.root)) == 4
    assert not local.consume(inbox, settings, processes=1)["batches"]
    assert len(list(jsonl(tmp_path / "original.jsonl"))) == 1


def test_same_key_different_witnesses_and_evidence_gaps(tmp_path):
    fleet, settings, inbox = start(tmp_path, cold=False, records=50)
    raw = (cdx() + cdx("undated.com", "copyright-1999") + cdx("other.com", timestamp="20000101000000")
           + cdx("wrong.com", status="403") + cdx("invalid.com", url="http://trunc ated.org")
           + cdx("bad-extension.com", mime="application/octet-stream"))
    ids = receive(fleet, inbox, raw)
    ids += receive(fleet, inbox, cdx("new.com", "19990801000000", status="200"), "secondary")
    result = local.consume(inbox, settings, processes=1)
    assert sum(r["new_count"] for r in result["batches"]) == 1
    assert set(current(inbox.root)) == {("new.com", 1999)}
    assert sum(r["gaps"] for r in result["batches"]) == 4
    assert sum(r["undated"] for r in result["batches"]) == 2
    assert sum(r["rejected"] for r in result["batches"]) == 1
    assert len({row["record"]["source_record_id"] for p in inbox.root.glob("reviews/*/*/parser.jsonl")
                for _, row in jsonl(p) if row["record"].get("hostname") == "new.com"}) == 2
    assert all((inbox.root / "evidence" / (bid + ".ndjson.zst")).exists() for bid in ids)
    assert local.workplan(inbox, tmp_path / "plan")["counts"]["gap_rows"] == 4
    assert not list(inbox.incoming.glob("*.zst"))


def test_rereview_and_replay_preserve_prior_versions(tmp_path):
    fleet, settings, inbox = start(tmp_path, cold=False)
    bid, = receive(fleet, inbox, cdx())
    unapproved = deepcopy(settings)
    unapproved["source_review"]["rules"] = []
    first = local.consume(inbox, unapproved, processes=1)["batches"][0]
    assert first["state"] == "review_pending" and first["new_count"] == 0
    inbox.rereview(bid)
    accepted = local.consume(inbox, settings, processes=1)["batches"][0]
    assert accepted["new_count"] == 1 and accepted["state"] == "settled"
    inbox.rereview(bid)
    replay = local.consume(inbox, settings, processes=1)["batches"][0]
    assert replay["settlement_id"] == accepted["settlement_id"]
    assert replay["idempotent"] and replay["new_count"] == 0 and replay["net_eed"] == "0"
    assert replay["receipt_count"] == 1 and replay["receipt_eed"] == accepted["net_eed"]
    with database(inbox.path) as db:
        assert db.execute("SELECT count(*) FROM reviews").fetchone()[0] == 2
    with database(inbox.root / "authority/ledger.sqlite") as db:
        assert db.execute("SELECT count(*) FROM discovery_seen").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM discovery_batches WHERE prior=0").fetchone()[0] == 1


def test_writer_recovery_after_committed_award_before_pointer(tmp_path, monkeypatch):
    fleet, settings, inbox = start(tmp_path)
    receive(fleet, inbox, cdx())
    with monkeypatch.context() as patch:
        def stop(*args):
            raise KeyboardInterrupt
        patch.setattr(local.Coordinator, "publish_reviewed", stop)
        with pytest.raises(KeyboardInterrupt):
            local.consume(inbox, settings, processes=1)
    assert not current(inbox.root)
    result = local.consume(inbox, settings, processes=1)
    assert result["backup"] and len(current(inbox.root)) == 1
    with database(inbox.root / "authority/ledger.sqlite") as db:
        assert db.execute("SELECT sum(new_count) FROM discovery_batches").fetchone()[0] == 1


def test_reject_changed_policy_sidecar_or_authority(tmp_path, monkeypatch):
    fleet, settings, inbox = start(tmp_path, cold=False)
    receive(fleet, inbox, cdx())
    with collector_lock(inbox.root / "settlement"), pytest.raises(CollectorBusy):
        local.consume(inbox, settings, processes=1)
    with pytest.raises(ValueError):
        local.consume(inbox, {**settings, "data_kind": "recorded"}, processes=1)
    original = local._prepare_many

    def tamper(*args):
        paths = original(*args)
        (paths[0].parent / "review.jsonl").write_bytes(b"{}\n")
        return paths

    monkeypatch.setattr(local, "_prepare_many", tamper)
    with pytest.raises(ValueError):
        local.consume(inbox, settings, processes=1)
    assert not current(inbox.root)
    assert inbox.ready(1)


def test_versioned_cold_restore_checks_whole_chain_and_cannot_overwrite(tmp_path):
    fleet, settings, inbox = start(tmp_path)
    receive(fleet, inbox, cdx())
    first = local.consume(inbox, settings, processes=1)["backup"]
    receive(fleet, inbox, cdx("new.org"), name="two")
    second = local.consume(inbox, settings, processes=1)["backup"]
    assert second["previous"] == first["version"]
    dest = tmp_path / "recovered"
    assert inbox.vault.restore(dest)["chain_length"] == 2
    assert current(inbox.root) == current(dest)
    assert len(list((dest / "evidence").glob("*.zst"))) == 2
    with pytest.raises(ValueError, match="replace"):
        inbox.vault.restore(inbox.root)
    restored = Inbox(dest, "pc", KIND, disk_reserve=0, backlog_bytes=MIB)
    assert local.consume(restored, settings, processes=1)["state"] == "idle"
    unit = inbox.vault._read(first["version"])
    old = next(ref for name, ref in unit["files"].items() if name.startswith("evidence/"))
    inbox.vault._object(old["sha256"]).write_bytes(b"bad")
    with pytest.raises(ValueError, match="copy mismatch"):
        inbox.vault.restore(tmp_path / "bad")
    assert not (tmp_path / "bad").exists()


def test_failed_backup_is_retried_without_reaward(tmp_path):
    fleet, settings, inbox = start(tmp_path)
    receive(fleet, inbox, cdx())
    inbox.vault.quota = 1
    with pytest.raises(ValueError, match="quota"):
        local.consume(inbox, settings, processes=1)
    assert len(current(inbox.root)) == 1 and not inbox.vault.head.exists()
    inbox.vault.quota = 64*MIB
    result = local.consume(inbox, settings, processes=1)
    assert result["backup"] and not result["batches"]


def test_freeze_refuses_incomplete_prior_and_snapshots_wal(tmp_path):
    fleet, settings, inbox = start(tmp_path, prior=[("prior.com", 1999)])
    receive(fleet, inbox, cdx())
    local.consume(inbox, settings, processes=1)
    with pytest.raises(ValueError, match="cumulative A"):
        history.freeze(tmp_path / "incomplete", settings, isolation="old_provider_paused",
                       prior_db=inbox.root / "authority/ledger.sqlite")
    with pytest.raises(ValueError, match="initialized"):
        history.freeze(inbox.root, settings, isolation="old_provider_paused")
    path = tmp_path / "active.sqlite"
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("CREATE TABLE rows(key)")
        db.execute("INSERT INTO rows VALUES(1)")
        db.commit()
        snapshot = tmp_path / "historical"
        report = history.inventory(snapshot, {"prior": path, "missing": tmp_path / "absent"})
        assert "missing" in report["missing"] and not (tmp_path / "absent").exists()
        with closing(sqlite3.connect(snapshot / "prior.sqlite")) as prior:
            assert prior.execute("SELECT key FROM rows").fetchone()[0] == 1


def test_lost_ledger_cannot_silently_reinitialize(tmp_path):
    fleet, settings, inbox = start(tmp_path)
    receive(fleet, inbox, cdx())
    local.consume(inbox, settings, processes=1)
    db = inbox.root / "authority/ledger.sqlite"
    db.rename(db.with_suffix(".unavailable"))
    with pytest.raises(ValueError, match="settlement database"):
        local.consume(inbox, settings, processes=1)
    assert not db.exists() and len(current(inbox.root)) == 1


def test_bad_receipt_or_missing_payload_cannot_enter_recovery_chain(tmp_path):
    fleet, settings, inbox = start(tmp_path, cold=False)
    bid, = receive(fleet, inbox, cdx())
    local.consume(inbox, settings, processes=1)
    inbox.vault = Vault(tmp_path / "cold", "example", KIND, reserve=0, quota=32*MIB)
    inbox.vault.root.mkdir()
    inbox.vault.initialize()
    path = inbox.receipt_path(bid)
    initial = path.read_bytes()
    altered = decode(initial)
    altered["receipt"]["sha256"] = "0"*64
    path.write_bytes(canonical(altered))
    with pytest.raises(ValueError, match="receipt"):
        local.consume(inbox, settings, processes=1)
    path.write_bytes(initial)
    evidence = inbox.root / "evidence" / (bid + ".ndjson.zst")
    evidence.write_bytes(b"corrupted")
    with pytest.raises(ValueError, match="digest mismatch"):
        local.consume(inbox, settings, processes=1)
    assert not inbox.vault.head.exists()


def test_checkpoint_initial_a_without_new_evidence(tmp_path):
    _, settings, inbox = start(tmp_path, prior=[("prior.org", 1998)])
    initial = local.consume(inbox, settings, processes=1)
    assert initial["backup"] and not initial["batches"]
    assert local.consume(inbox, settings, processes=1)["backup"] is None
    dest = tmp_path / "first"
    inbox.vault.restore(dest)
    assert set(current(dest)) == {("prior.org", 1998)}


def test_live_prior_receipts_and_delta_preserved_on_migration(tmp_path):
    from creeperman.a_sync import delta_name
    fleet, settings, inbox = start(tmp_path, prior=[("prior.com", 1999)])
    receive(fleet, inbox, cdx())
    local.consume(inbox, settings, processes=1)
    old = inbox.root / "authority"
    settings = {**settings, "reviewed_pointer": str(old / "current-reviewed.json")}
    target = Inbox(tmp_path / "isolated", "pc", KIND, disk_reserve=0, backlog_bytes=MIB)
    frozen = history.freeze(target.root, settings, prior_db=old / "ledger.sqlite",
                            isolation="old_provider_paused")
    assert frozen["host_years"] == 2 and not frozen["missing"]
    assert frozen["prior_assets"]["prior-witnesses.jsonl"]["records"] == 2
    assert frozen["prior_assets"]["prior-receipts.jsonl"]["records"] == 2
    target.vault = Vault(tmp_path / "isolated-cold", "isolated", KIND, reserve=0, quota=32*MIB)
    target.vault.root.mkdir()
    target.vault.initialize()
    local.consume(target, settings, processes=1)
    restored = tmp_path / "checked"
    target.vault.restore(restored)
    pointer = decode((restored / "authority/current-reviewed.json").read_bytes())
    delta = restored / "authority" / delta_name(pointer["revision"], pointer["delta_sha256"])
    assert decode(delta.read_bytes())["base_revision"] == -1
    assert current(restored) == current(inbox.root)


def test_freeze_checks_baseline_membership_and_kind(tmp_path):
    settings = config(tmp_path, prior=[("same.org", 1999)])
    with pytest.raises(ValueError, match="baseline"):
        history.freeze(tmp_path / "overlap", settings, isolation="retained_only")
    relabeled = {**settings, "data_kind": "recorded",
                 "source_review": {**settings["source_review"], "data_kind": "recorded"}}
    with pytest.raises(ValueError, match="synthetic"):
        history.freeze(tmp_path / "fake-recorded", relabeled, isolation="retained_only")


def test_recover_whole_round_even_if_batch_limit_or_policy_changes(tmp_path, monkeypatch):
    fleet, settings, inbox = start(tmp_path, records=1)
    receive(fleet, inbox, cdx() + cdx("another.org"))
    with monkeypatch.context() as patch:
        def stop(*args):
            raise KeyboardInterrupt
        patch.setattr(inbox, "finish_round", stop)
        with pytest.raises(KeyboardInterrupt):
            local.consume(inbox, settings, processes=1, limit=2)
    assert len(current(inbox.root)) == 2
    changed = deepcopy(settings)
    changed["source_review"]["rules"] = []
    with pytest.raises(ValueError, match="original policy"):
        local.consume(inbox, changed, processes=1, limit=1)
    result = local.consume(inbox, settings, processes=1, limit=1)
    assert len(result["batches"]) == 2 and not inbox.ready(1)
    assert all(b["idempotent"] and b["new_count"] == 0 for b in result["batches"])
    assert result["backup"] and sum(b["receipt_count"] for b in result["batches"]) == 2
    dest = tmp_path / "verify-round"
    inbox.vault.restore(dest)
    assert current(dest) == current(inbox.root)
    assert len(list((dest / "evidence").glob("*.zst"))) == 2


def test_resolve_original_line_by_payload_digest_after_relocation(tmp_path):
    fleet, settings, inbox = start(tmp_path, records=1)
    receive(fleet, inbox, cdx() + cdx("other.org"))
    local.consume(inbox, settings, processes=1)
    decision = current(inbox.root)[("other.org", 1999)]
    assert decision["original_location"]["worker"] == "pc"
    ref = decision["source_ref"]["sha256"]
    target = tmp_path / "restore"
    inbox.vault.restore(target)
    restored = Inbox(target, "pc", KIND, disk_reserve=0, backlog_bytes=MIB)
    located = restored.locate(ref, line=2)
    assert located["record"]["raw"].encode() == cdx("other.org")
    assert located["manifest"]["node_id"] == "w"
    assert located["consumer_id"] == "pc" and (target / located["file"]).is_file()
    assert located["record"]["locator"] == decision["record_locator"]
    with pytest.raises(ValueError):
        restored.locate(ref, line=1)


def test_compact_checkpoint_checks_both_stored_and_unpacked_digests(tmp_path):
    from creeperman.d140.vault import _restore_object

    fleet, settings, inbox = start(tmp_path)
    receive(fleet, inbox, cdx() + cdx("www.new.com"))
    result = local.consume(inbox, settings, processes=1)
    assert result["backup"]["bytes"] < result["backup"]["unpacked_bytes"]
    unit = inbox.vault.latest()
    stored = unit["files"]["authority/ledger.sqlite"]
    assert stored["encoding"] == "zstd"
    obj = inbox.vault._object(stored["sha256"])
    changed = {**stored, "original": {**stored["original"], "sha256": "0"*64}}
    with pytest.raises(ValueError, match="uncompressed digest"):
        _restore_object(obj, tmp_path / "bad.sqlite", changed)
    target = tmp_path / "restored"
    inbox.vault.restore(target)
    assert current(target) == current(inbox.root)
    assert sha(target / "authority/ledger.sqlite") == stored["original"]["sha256"]


@pytest.mark.parametrize("initial", [True, False])
def test_resume_only_own_published_cold_copy(tmp_path, monkeypatch, initial):
    from creeperman.d140.common import fingerprint
    fleet, settings, inbox = start(tmp_path)
    if not initial:
        receive(fleet, inbox, cdx())
    commit = inbox.vault.commit
    published = []

    def crash(*args, **kwargs):
        published.append(commit(*args, **kwargs))
        raise KeyboardInterrupt

    with monkeypatch.context() as patch:
        patch.setattr(inbox.vault, "commit", crash)
        with pytest.raises(KeyboardInterrupt):
            local.consume(inbox, settings, processes=1)
    assert inbox.needs_consumption()
    with database(inbox.path) as db:
        version, request = db.execute("SELECT version,request FROM cold_checkpoint").fetchone()
        assert version is None and request == published[0]["metadata"]["request_id"]
    result = local.consume(inbox, settings, processes=1)
    assert result["backup"]["version"] == fingerprint(published[0])
    assert not result["batches"] and not inbox.needs_consumption()
    assert len(list((inbox.vault.root / "versions").glob("*.json"))) == 1
    dest = tmp_path / "recovered"
    inbox.vault.restore(dest)
    restored = Inbox(dest, "pc", KIND, disk_reserve=0, backlog_bytes=MIB, vault=inbox.vault,
                     limits=fleet.limits, clock=fleet.clock)
    receive(fleet, restored, cdx("second.com"), name="second")
    next_round = local.consume(restored, settings, processes=1)
    assert next_round["backup"]["previous"] == result["backup"]["version"]
    assert next_round["batches"][0]["new_count"] == 1
    assert len(current(dest)) == (1 if initial else 2)


def test_reject_stale_cold_pointer_and_stale_restored_writer_before_award(tmp_path):
    from creeperman.d140.common import save
    fleet, settings, inbox = start(tmp_path)
    initial = local.consume(inbox, settings, processes=1)["backup"]
    receive(fleet, inbox, cdx())
    latest = local.consume(inbox, settings, processes=1)["backup"]
    receive(fleet, inbox, cdx("other.com"), name="next")
    save(inbox.vault.head, {"version": initial["version"]}, replace=True)
    with pytest.raises(ValueError, match="checkpoint diverged"):
        local.consume(inbox, settings, processes=1)
    assert len(current(inbox.root)) == 1 and len(inbox.ready(1)) == 1
    save(inbox.vault.head, {"version": latest["version"]}, replace=True)
    stale = tmp_path / "stale"
    inbox.vault.restore(stale, version=initial["version"])
    restored = Inbox(stale, "pc", KIND, disk_reserve=0, backlog_bytes=MIB, vault=inbox.vault)
    with pytest.raises(ValueError, match="checkpoint diverged"):
        local.consume(restored, settings, processes=1)
    assert not current(stale)
    final = local.consume(inbox, settings, processes=1)
    assert final["backup"]["previous"] == latest["version"]
    assert len(current(inbox.root)) == 2


def test_trial_summary_exact_union_and_costs_after_rereview(tmp_path):
    from creeperman.d140 import metrics, trial
    fleet, settings, inbox = start(tmp_path, prior=[("prior.com", 1999)])
    raw = (cdx("new.com") + cdx("same.org") + cdx("new.com", "19990201112233") +
           cdx("prior.com") + cdx("undated.org", "copyright-1999") + b"malformed\n")
    packets = receive(fleet, inbox, raw)
    unapproved = deepcopy(settings)
    unapproved["source_review"]["rules"] = []
    local.consume(inbox, unapproved, processes=1)
    for bid in packets:
        inbox.rereview(bid)
    local.consume(inbox, settings, processes=1)
    output, export = tmp_path / "audit.json", tmp_path / "export.jsonl"
    receipt = metrics.attempts(fleet.central, export)
    result = trial.report(inbox, export, output, elapsed_seconds=86400, online_seconds=3600)
    assert result == decode(output.read_bytes()) and result["export"] == receipt
    assert result["production_contribution"] == "0" and len(result["review_versions"]) == 2
    assert result["acquisition"]["attempts"] == 1 and result["delivery"] == {"RECEIVED": 3}
    assert result["authority"]["net_keys"] == 1 and result["authority"]["prior_keys"] == 1
    assert result["authority"]["net_eed"] == "0.6321" and result["authority"]["cumulative_eed"] == "1.2642"
    assert not result["rates_withheld"]
    rates = result["trial_eed_per"]
    assert rates["day"] == rates["online_hour"] == "0.6321"
    assert rates["request"] is None and rates["response_gib"] is None
    assert Decimal(rates["verified_input_gib"]) == Decimal("0.6321") * 1024*MIB / len(raw)
    funnel = result["funnel"]
    assert funnel["record_count"] == 6 and funnel["rejected"] == 1
    assert funnel["unique_hosts"] == 4 and funnel["unique_observations"] == 5
    assert funnel["undated"] == 1 and funnel["dated_keys"] == 3 and funnel["outside_baseline"] == 2
    assert funnel["qualified_keys"] == 3 and funnel["qualified_outside_baseline"] == 2
    group = result["by_source"]["other"]
    assert group["reviews"] == 6 and group["net_keys"] == 1
    assert group["qualified_weight"] == "1.2642" and group["net_eed"] == "0.6321"
    assert group["rates_withheld"] == ["unresolved_evidence"]


def test_trial_report_withholds_unfinished_and_detects_truncated_export(tmp_path):
    from creeperman.d140 import metrics, trial
    fleet, settings, inbox = start(tmp_path)
    receive(fleet, inbox, cdx())
    local.consume(inbox, settings, processes=1)
    fleet.enqueue(name="delayed")
    fleet.worker.tick()
    fleet.enqueue(name="unreported")
    fleet.central.claim_batch("w", fleet.claim())
    export = tmp_path / "export.jsonl"
    metrics.attempts(fleet.central, export)
    result = trial.report(inbox, export, tmp_path / "report.json", elapsed_seconds=3600)
    assert result["unprocessed_batches"] == 1 and result["acquisition"]["uncertain_attempts"] == 1
    assert {"unreconciled_delivery", "uncertain_cost", "open_or_empty_workload"} == set(result["rates_withheld"])
    assert all(rate is None for rate in result["trial_eed_per"].values())
    group = result["by_source"]["other"]
    assert group["uncertain_attempts"] == 1
    assert all(rate is None for rate in group["trial_eed_per"].values())
    with pytest.raises(ValueError):
        trial.report(inbox, export, tmp_path / "wrong.json", elapsed_seconds=10, online_seconds=11)
    export.write_bytes(b"".join(export.read_bytes().splitlines(keepends=True)[:-1]))
    with pytest.raises(ValueError, match="attempt export"):
        trial.report(inbox, export, tmp_path / "tampered.json")
    assert not (tmp_path / "tampered.json").exists()


def test_trial_summary_rechecks_weights_and_export_origin(tmp_path):
    from creeperman.d140 import metrics, trial
    fleet, settings, inbox = start(tmp_path)
    receive(fleet, inbox, cdx())
    local.consume(inbox, settings, processes=1)
    output = tmp_path / "invalid.json"
    other = Fleet(tmp_path / "other")
    other.enqueue()
    other.worker.tick()
    metrics.attempts(other.central, tmp_path / "foreign.jsonl")
    with pytest.raises(ValueError, match="mismatched delivery"):
        trial.report(inbox, tmp_path / "foreign.jsonl", output)
    metrics.attempts(fleet.central, tmp_path / "attempts.jsonl")
    with database(inbox.root / "authority" / "ledger.sqlite", write=True) as db:
        db.execute("UPDATE discovery_seen SET weight='9999'")
    with pytest.raises(ValueError, match="weight mismatch"):
        trial.report(inbox, tmp_path / "attempts.jsonl", output)
    assert not output.exists()


def test_warm_review_processes_take_new_snapshot_then_release_on_idle(tmp_path, monkeypatch):
    fleet, settings, inbox = start(tmp_path, cold=False, records=1)
    receive(fleet, inbox, cdx("one.com") + cdx("two.com") + cdx("three.com") + cdx("four.com"))
    monkeypatch.setattr(local, "parser_slots", lambda: 2)
    monkeypatch.setattr(local, "available_memory", lambda: 1024*MIB)
    with closing(local.ReviewPool()) as pool:
        first = local.consume(inbox, settings, pool=pool, processes=2, limit=2)
        owner = pool.executor
        assert owner and pool.width == 2
        second = local.consume(inbox, settings, pool=pool, processes=2, limit=2)
        assert owner is pool.executor
        assert {b["reviewed_sha256"] for b in second["batches"]} == {first["published_sha256"]}
        assert len(current(inbox.root)) == 4
        assert local.consume(inbox, settings, pool=pool)["state"] == "idle"
        assert pool.executor is None


def test_trial_overlapping_catalog_and_retained_credit_only_the_first_settlement(tmp_path):
    from d140_document_support import Documents
    from test_d140_catalog import HOST, ROUTE, example_catalog

    from creeperman.d140 import metrics, trial
    from creeperman.d140.supply import Supply

    _, settings, inbox = start(tmp_path)
    rule, = settings["source_review"]["rules"]
    settings["source_review"]["rules"].append({
        **rule, "id": "catalog", "origin_family": "institutional-guide",
        "trusted_scope": {"origin": f"https://{HOST}", "path_prefix": "/files/"}})
    fleet = Documents(tmp_path / "collection", limits=inbox.limits)
    receive(fleet, inbox, cdx("overlap.com"))
    local.consume(inbox, settings, processes=1)
    producer = example_catalog(tmp_path / "pages", route={**ROUTE, "provider": "provider"}, filename="source.cdxj")
    feeder = Supply(fleet.central, producer.directory, low=1, high=3,
                    catalog_db=producer.path, isolation="offline_fixture")
    assert feeder.tick()["created"] == 1
    raw = cdx("overlap.com") + cdx("new.com") + cdx("overlap.com", "19990102030405")
    assert fleet.collect(raw)["state"] == "complete"
    assert inbox.pull(fleet.central, {"w": fleet.box})["acked"] == 2
    local.consume(inbox, settings, processes=1)
    export = tmp_path / "export.jsonl"
    metrics.attempts(fleet.central, export)
    result = trial.report(inbox, export, tmp_path / "trial")
    assert result["source_union"] == {"qualified_outside_baseline": 2, "qualified_weight": "1.2642",
                                      "shared_qualified_outside_baseline": 1, "shared_weight": "0.6321"}
    catalog, other = (result["by_source"][name] for name in ("catalog", "other"))
    assert catalog["net_keys"] == other["net_keys"] == 1
    assert catalog["qualified_weight"] == "1.2642" and other["qualified_weight"] == "0.6321"
    assert catalog["native_objects"] == catalog["nonempty_native"] == 1
    assert catalog["net_eed"] == other["net_eed"] == "0.6321"
    assert Decimal(catalog["trial_eed_per"]["request"]) == Decimal("0.31605")
    assert other["trial_eed_per"]["request"] is None
    # A consistent export checksum cannot substitute for the actual task witness.
    rows = [row for _, row in jsonl(export)]
    catalog_row, = (row for row in rows if "discovery" in row)
    del catalog_row["discovery"]
    export.write_bytes(b"".join(canonical(row) for row in rows))
    receipt = Path(str(export) + ".receipt.json")
    receipt.write_bytes(canonical({**decode(receipt.read_bytes()), "sha256": sha(export),
                                   "bytes": export.stat().st_size}))
    with pytest.raises(ValueError, match="mismatched delivery"):
        trial.report(inbox, export, tmp_path / "forged")


@pytest.mark.parametrize("periodical", [True, False])
def test_workplan_uses_full_original_ordinals_and_only_observed_ocr_urls(tmp_path, periodical):
    from d140_document_support import Documents, edition, source

    from creeperman.core import YEARS

    _, settings, inbox = start(tmp_path, records=1)
    root = tmp_path / "cloud"
    fleet = Documents(root, limits=inbox.limits)
    raw = b"News https://first.com/a and http://www.second.com/b then noscheme.com\n" + b" " * 2700
    if periodical:
        task, meta = edition(root, raw)
        fleet.submit(task)
        done = fleet.collect(meta, raw)
    else:
        fleet.submit(source("text"))
        done = fleet.collect(raw)
    assert done["state"] == "complete" and len(done["accepted"]) >= 2
    assert inbox.pull(fleet.central, {"w": fleet.box})["acked"] == len(done["accepted"])
    settings["source_review"]["rules"] = []
    local.consume(inbox, settings, processes=1)
    dest = tmp_path / "plan"
    report = local.workplan(inbox, dest)
    assert not report["blockers"], report
    # Text emits an additional source_link after each observation. It has
    # its own ordinal but is not a second unresolved website witness.
    gaps = 3 if periodical else 2
    assert report["counts"]["verified_sources"] == report["counts"]["gap_rows"] == gaps
    origins = [row for _, row in jsonl(dest / "capture-origins.jsonl")]
    assert {r["parser_record_line"] for r in origins} == ({1, 2} if periodical else {1, 3})
    batches = [row for _, row in jsonl(dest / "review-batches.jsonl")]
    assert len(batches) == gaps
    assert all(r["module"] == "creeperman.d140" and r["job_arguments"] == ["rereview", *r["jobs"]]
               and r["jobs"][0] in done["accepted"] for r in batches)
    assert {r["query_url"] for r in origins} == {"https://first.com/a", "http://www.second.com/b"}
    assert all(r["observed_url"] == r["query_url"] and r["evidence_status"] == "query_hypothesis" for r in origins)
    assert {r["year"] for r in origins} == set(YEARS)
    assert report["counts"]["capture_host_year_hypotheses"] == len(YEARS) * 2
    if periodical:
        assert all(r["edition"]["id"] == task["edition"]["id"] for r in origins)
        assert all(r["edition"]["query_sha256"] == task["edition"]["query_sha256"] for r in origins)
        assert len(done["accepted"]) == 3
    assert not current(inbox.root)
    assert decode((dest / "summary.json").read_bytes()) == report
    assert all(r["worker"] == inbox.consumer and "source_worker" not in r["entrance"]
               for _, r in jsonl(dest / "source-conditions.jsonl"))

    # A changed segment must roll back even actions already indexed for it.
    target = origins[0]["job"]
    prepared, = (inbox.root / "reviews" / target).glob("*/prepared.json")
    parser = prepared.parent / "parser.jsonl"
    parser.write_bytes(parser.read_bytes() + b" ")
    failed = tmp_path / "plan-corrupt"
    blocked = local.workplan(inbox, failed)
    assert blocked["counts"]["blocked_sources"] == 1
    assert blocked["counts"]["capture_host_year_hypotheses"] == len(YEARS)
    for name in ("capture-origins", "source-condition-origins", "source-conditions"):
        assert all(r["job"] != target for _, r in jsonl(failed / (name + ".jsonl")))

    # Do not accept otherwise valid artifacts from a different policy/version.
    prepared.write_bytes(canonical({**decode(prepared.read_bytes()), "version": "0"*64}))
    with pytest.raises(ValueError, match="selected D140 review"):
        local.workplan(inbox, tmp_path / "plan-mismatched")
    assert not (tmp_path / "plan-mismatched/summary.json").exists()
