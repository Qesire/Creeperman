"""Adopt only a scoped, independently exercised Parser Factory companion."""
import pytest

pytest.importorskip("zstandard")
pytest.importorskip("re2")

from d140_document_support import Documents, source
from d140_support import KIND
from test_d140_documents import unpack
from test_d140_learning import finish, update
from test_d140_local import start
from test_text_factory_flow import fixtures

from creeperman.core import sha
from creeperman.d140 import agent, native, text_release
from creeperman.d140.cli import Node, main
from creeperman.d140.common import database, decode, save


def test_untrusted_source_cannot_author_or_bind_a_rule(tmp_path):
    fleet = Documents(tmp_path)
    for key in ("text_rule", "text_rule_release"):
        with pytest.raises(ValueError, match="Parser Factory release"):
            fleet.submit(source("text", **{key: {}}))


def test_feedback_to_frozen_text_release_only_changes_future_scope(tmp_path):
    spec, corpus, originals = fixtures(tmp_path / "cases")
    fleet = Documents(tmp_path / "cloud")
    _, policy, inbox = start(tmp_path, records=64)
    family = spec["scope"]["origin_family"]
    original = source("text", origin_family=family)
    first = fleet.submit(original)
    assert fleet.collect(originals["train"])["state"] == "complete"
    finish(fleet, policy, inbox)
    update(fleet, inbox, tmp_path / "rewards")
    with database(fleet.central.path) as db:
        before = db.execute("SELECT description FROM tasks").fetchone()[0]
    plan, definition = tmp_path / "plan", tmp_path / "spec"
    proposals = agent.plan(fleet.central, plan)
    ticket, = [t for t in proposals["tickets"] if t["kind"] == "parser_factory"]
    assert ticket["observed"]["task_id"] == first["task_id"]
    assert b"example.org" not in plan.read_bytes()
    save(definition, spec)
    cfg = {"role": "frontier", "data_kind": KIND, "state": "cloud/frontier", "isolation": "offline_fixture",
           "frontier": {"workers": {"w": list(native.FORMATS), "peer": ["cdxj"]},
                        "consumer_id": "pc", "providers": fleet.central.providers}}
    config = tmp_path / "node.json"
    save(config, cfg)
    package = tmp_path / "release"
    options = ["--config", str(config), "approve-text-rule", str(package), "--spec", str(definition),
               "--plan", str(plan), "--ticket", ticket["ticket"], "--train", str(corpus["train"]),
               "--holdout", str(corpus["holdout"]), "--author", "research"]
    assert main([*options, "--reviewer", "Research"]) == 1 and not package.exists()
    assert main([*options, "--reviewer", "qa"]) == 0
    artifact = decode(package.read_bytes())
    assert artifact["qa"]["passed"] and artifact["qa"]["performance"]["engine"] == "re2"
    with pytest.raises(ValueError, match="untrusted"):
        text_release.load(package, "0"*64, KIND)
    with pytest.raises(ValueError, match="wrong release"):
        text_release.load(package, sha(package), "recorded")

    pin = {"path": "release", "sha256": sha(package)}
    cfg["frontier"]["text_releases"] = [pin]
    save(config, cfg, replace=True)
    fleet.central = Node(config).frontier()
    assert fleet.submit(original)["existing"] == [first["task_id"]]
    with database(fleet.central.path) as db:
        assert db.execute("SELECT description FROM tasks").fetchone()[0] == before
    future = source("text", origin_family=family, source_url="https://archive.example.org/indexes/later.txt")
    result = fleet.submit(future)
    # Ordinary text support alone must never claim a companion rule.
    claim = fleet.claim("w", capabilities=["text"], adapters={"text": native.version("text")},
                        available_outbox_bytes=8*1024**2, available_scratch_bytes=128*1024**2)
    assert fleet.central.claim_batch("w", claim)["tasks"] == []
    report = fleet.collect(b"1998-01-02 https://fresh.org/path\n")
    assert report["state"] == "complete", report
    record, = [r["record"] for r in unpack(fleet) if r["record"].get("kind") == "text_rule_reference"]
    assert record["hostname"] == "fresh.org" and record["dates"][0]["year"] == 1998
    assert record["observed_year"] is None and not record["year_evidence_for_target"]
    task = fleet.pending()[0]["task"]
    assert task["options"]["text_rule_release"]["revision"] == artifact["qa"]["revision"]
    assert task["parser_version"] == native.text_adapter()
    assert fleet.submit(future)["existing"] == [result["task_id"]]
    pinned = b"1998-01-02 https://pinned.org/path\n"
    fleet.retain(pinned)
    fleet.submit(source("text", pinned, origin_family=family,
                        source_url="https://archive.example.org/indexes/pinned.txt"), online=False, node_id="w")
    assert fleet.restart().tick()["state"] == "complete"
    task, = [e["task"] for e in fleet.pending() if e["task"]["transport"] == "retained"]
    assert task["options"]["text_rule_release"]["input"] == task["input"]
    # Removing a pin is a prospective rollback, never an implicit reassignment.
    cfg["frontier"].pop("text_releases")
    save(config, cfg, replace=True)
    fleet.central = Node(config).frontier()
    assert fleet.submit(future)["existing"] == [result["task_id"]]
    assert fleet.submit(source("text", origin_family=family, source_url="https://archive.example.org/other"))["created"]
    with database(fleet.central.path) as db:
        assert not decode(db.execute("SELECT description FROM tasks ORDER BY rowid DESC LIMIT 1").fetchone()[0])[
            "options"].get("text_rule")


def test_frozen_rsi_campaign_replays_actual_diagnostic_before_independent_adoption(tmp_path):
    import os
    import sys
    from copy import deepcopy
    from pathlib import Path

    from creeperman.parser_factory import research

    reference = Path(os.getenv("RSIFORME_ROOT", Path(__file__).resolve().parents[1] / "work/rsiforme-reference"))
    if os.name != "posix" or not (reference / "src/rsiforme/research.py").is_file():
        pytest.skip("fixed POSIX RSIforme checkout required")
    spec, corpus, inputs = fixtures(tmp_path / "cases")
    fleet = Documents(tmp_path / "cloud")
    _, policy, inbox = start(tmp_path, records=64)
    fleet.submit(source("text", origin_family=spec["scope"]["origin_family"]))
    assert fleet.collect(inputs["train"])["state"] == "complete"
    finish(fleet, policy, inbox)
    update(fleet, inbox, tmp_path / "feedback")
    plan = tmp_path / "plan"
    tickets = agent.plan(fleet.central, plan)["tickets"]
    item, = [r for r in tickets if r["kind"] == "parser_factory"]
    assert item["observed"]["input_sha256"] == sha(tmp_path / "cases/train.txt")
    node = tmp_path / "node"
    save(node, {"role": "frontier", "data_kind": KIND, "state": "cloud/frontier", "isolation": "offline_fixture",
                "frontier": {"workers": {"w": list(native.FORMATS), "peer": ["cdxj"]},
                             "consumer_id": "pc", "providers": fleet.central.providers}})
    initial = deepcopy(spec)
    initial["channel"]["fields"]["url"]["pattern"] = r"(http://\S+)"
    save(tmp_path / "initial", initial)
    worker = tmp_path / "fixture_worker.py"
    worker.write_text(r'''from pathlib import Path
import json,sys
handoff = json.loads(Path(sys.argv[1]).read_bytes())
source = Path("candidate_rule.json")
spec = json.loads(source.read_bytes())
spec["channel"]["fields"]["url"]["pattern"] = r"(https?://\S+)"
source.write_text(json.dumps(spec), encoding="utf-8")
Path(sys.argv[2]).write_text(json.dumps({"decision":"evaluate",
 "hypothesis":"The labeled training URL uses HTTPS", "change_summary":"Permit both HTTP schemes",
 "evidence_used":[handoff["parent_evaluation"]["id"], "profile.authoring_packet"],
 "next_direction":"Validate against the separate release materials"}), encoding="utf-8")
''', encoding="utf-8")
    save(tmp_path / "program", {"worker": {"argv": [sys.executable, "-I", "-B", str(worker),
                                                   "{handoff}", "{proposal}"]},
        "budgets": {"max_trials": 1, "max_evaluations": 3, "walltime_seconds": 180, "worker_timeout_seconds": 45}})
    out = tmp_path / "research"
    common = ["--plan", str(plan), "--ticket", item["ticket"], "--train", str(corpus["train"]),
              "--rsiforme-root", str(reference)]
    prepare = ["--config", str(node), "prepare-text-research", str(out), *common, "--spec", str(tmp_path / "initial"),
               "--program", str(tmp_path / "program")]
    original = tmp_path / "cases/train.txt"
    original.write_bytes(b"unrelated original")
    assert main(prepare) == 1 and not out.exists()
    original.write_bytes(inputs["train"])
    holdout = corpus["holdout"].read_bytes()
    corpus["holdout"].write_bytes(b"unavailable")
    assert main(prepare) == 0
    report = decode((out / "research.json").read_bytes())
    assert report["task_id"] == "d140-" + item["ticket"]
    assert report["baseline_metrics"]["exact_cases"] == 0
    assert not report["holdout_read"] and not report["worker_launches"]
    _, Archive, Controller = research._rsi(reference)
    controller = Controller(Archive(out / "store"))
    package = tmp_path / "approved"
    save(tmp_path / "candidate", spec)
    approve = ["--config", str(node), "approve-text-rule", str(package), *common, "--spec", str(tmp_path / "candidate"),
               "--rsi-store", str(out / "store"), "--holdout", str(corpus["holdout"]),
               "--author", "research", "--reviewer", "qa"]
    assert main(approve) == 1 and not package.exists()
    controller.run(max_new_trials=0)
    final = controller.finalize()
    assert final["phase"] == "promoted" and not package.exists()
    assert main(approve) == 1 and not package.exists()
    corpus["holdout"].write_bytes(holdout)
    save(tmp_path / "candidate", {**spec, "version": 2}, replace=True)
    assert main(approve) == 1 and not package.exists()
    save(tmp_path / "candidate", spec, replace=True)
    assert main(approve) == 0
    release = text_release.load(package, sha(package), KIND)
    receipt = release["research"]
    assert receipt["release"] == final["release_id"] and receipt["confirmation"] == final["evaluation_id"]
    assert receipt["ticket"] == item["ticket"] and receipt["search"] != receipt["confirmation"]
    assert release["qa"]["passed"] and str(tmp_path) not in package.read_text(encoding="utf-8")
