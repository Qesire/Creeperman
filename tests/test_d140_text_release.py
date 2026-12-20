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
