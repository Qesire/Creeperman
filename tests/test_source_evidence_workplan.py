"""Read-only workplans exercise the accepted review/parser contracts."""
from contextlib import closing
from copy import deepcopy
import json
from pathlib import Path
import socket

import pytest

from creeperman import source_evidence_workplan as plan
from creeperman.core import canonical
from creeperman.source_review_status import queue_items
from creeperman.source_settlement import Coordinator
from test_source_evidence_routing import arc_parts, directory_config, install_review, native_config
from test_source_review import parsed, review
from test_source_review_status import retained  # noqa: F401
from test_source_settlement import configured  # noqa: F401


def rows(out, filename):
    return [json.loads(line) for line in (out / filename).read_text().splitlines()]


def build(items, config, out, **kwargs):
    return plan.build_workplan(items, model=config["model"], out=out, data_kind="synthetic_fixture", **kwargs)


def test_deduplicates_actual_host_years_and_source_conditions_without_original_io(retained, configured, tmp_path, monkeypatch):
    config, _, _ = configured
    items = list(queue_items(retained["state"]))
    second = deepcopy(items[0])
    second["job"] = "second-synthetic-source"
    before = (retained["state"] / "queue.sqlite3").read_bytes()
    raw_open = Path.open
    def protected(path, *args, **kwargs):
        assert path != retained["original"], "planner must never open originals"
        return raw_open(path, *args, **kwargs)
    monkeypatch.setattr(Path, "open", protected)
    monkeypatch.setattr(socket, "create_connection", lambda *a, **kw: pytest.fail("offline plan attempted network"))
    out = tmp_path / "plan"
    result = build([items[0], items[0], second], config, out, batch_size=1)
    assert result["counts"]["sources"] == result["counts"]["verified_sources"] == 2
    assert result["counts"]["duplicate_input_records"] == 1
    assert result["counts"]["gap_rows"] == 134
    assert result["counts"]["source_conditions"] == 2
    assert result["counts"]["capture_host_year_hypotheses"] == 1
    hypothesis, = rows(out, "capture-hypotheses.jsonl")
    assert (hypothesis["hostname"], hypothesis["year"], hypothesis["origin_count"]) == ("new.com", 1999, 132)
    assert hypothesis["qualified"] is False
    assert len(rows(out, "review-batches.jsonl")) == 2
    assert all(len(row["jobs"]) == 1 for row in rows(out, "review-batches.jsonl"))
    assert result["http_requests"] == result["original_bytes_read"] == result["writes_to_source_state"] == 0
    assert result["qualified_new_eed"] is None
    assert (retained["state"] / "queue.sqlite3").read_bytes() == before
    assert not list(out.glob("*.sqlite3")) and not list(out.glob("evidence-workplan-*"))


def test_remaining_years_reuse_existing_coverage_without_new_qualification(configured, tmp_path):
    config, _, _ = configured
    parts = arc_parts(tmp_path / "source")
    checked, _ = review(parts, native_config(config))
    with closing(Coordinator(config)) as coordinator:
        install_review(coordinator, parts, checked)
    out = tmp_path / "plan"
    result = build(queue_items(config["source_hub"]["state"]), config, out)
    assert result["counts"]["verified_sources"] == 1
    assert [(row["hostname"], row["year"]) for row in rows(out, "capture-hypotheses.jsonl")] == [("new.com", 1999)]
    assert result["qualified_new_host_years"] is None


def test_scoring_wait_has_no_capture_and_keeps_authority_condition(configured, tmp_path):
    config, _, _ = configured
    parts = parsed(tmp_path / "source", b"www.new.com/catalog\n", "text", source_semantics={"core_years": [1996]})
    checked, _ = review(parts, directory_config(parts))
    with closing(Coordinator(config)) as coordinator:
        install_review(coordinator, parts, checked)
    out = tmp_path / "plan"
    result = build(queue_items(config["source_hub"]["state"]), config, out)
    assert result["verified_routes"] == {"scoring_wait": 1}
    assert result["counts"]["capture_host_year_hypotheses"] == 0
    action, = rows(out, "source-conditions.jsonl")
    assert action["action"] == "bind_scoring_authority_and_rule_version"


def test_literal_www_keeps_exact_host_and_lookup_scheme_as_assumption(configured, tmp_path):
    config, _, _ = configured
    parts = parsed(tmp_path / "source", b"www.new.com/catalog\n", "text", source_semantics={"core_years": [1996]})
    checked, _ = review(parts, {"source_review": {"data_kind": "synthetic_fixture", "rules": []}})
    with closing(Coordinator(config)) as coordinator:
        install_review(coordinator, parts, checked)
    out = tmp_path / "plan"
    result = build(queue_items(config["source_hub"]["state"]), config, out)
    assert result["counts"]["capture_host_year_hypotheses"] == 1
    hypothesis, = rows(out, "capture-hypotheses.jsonl")
    origin, = rows(out, "capture-origins.jsonl")
    assert hypothesis["hostname"] == "www.new.com" and hypothesis["year"] == 1996
    assert origin["observed_url"] is None
    assert origin["query_url"] == "http://www.new.com/catalog"
    assert origin["query_assumption"] == "http_scheme_for_literal_www_lookup"


@pytest.mark.parametrize("artifact", ["parser", "sidecar"])
def test_late_corruption_discards_all_staged_hypotheses_and_conditions(retained, configured, tmp_path, artifact):
    config, _, _ = configured
    item, = queue_items(retained["state"])
    path = Path(item["parser_cache"]["path"] if artifact == "parser" else item["sidecar_path"])
    path.write_bytes(path.read_bytes() + b"{}\n")
    out = tmp_path / "plan"
    result = build([item], config, out)
    assert result["counts"]["blocked_sources"] == 1
    assert result["counts"]["verified_sources"] == 0
    assert result["counts"]["source_conditions"] == result["counts"]["capture_host_year_hypotheses"] == 0
    assert rows(out, "sources.jsonl")[0]["status"] == "blocked"


def test_custom_sidecar_absolute_path_and_missing_explicit_path(retained, configured, tmp_path):
    config, _, _ = configured
    item, = queue_items(retained["state"])
    path = tmp_path / "selected-worker-sidecar.jsonl"
    path.write_bytes(Path(item["sidecar_path"]).read_bytes())
    item["sidecar_path"] = path.resolve()
    result = build([item], config, tmp_path / "custom")
    assert result["counts"]["verified_sources"] == 1
    path.unlink()
    result = build([item], config, tmp_path / "missing")
    assert result["counts"]["blocked_sources"] == 1
    # The valid default Hub file still exists; missing explicit paths must not
    # silently select a different artifact.
    assert result["counts"]["capture_host_year_hypotheses"] == 0


def test_remote_parser_is_reported_without_probing_its_producer_path(retained, configured, tmp_path, monkeypatch):
    config, _, _ = configured
    item, = queue_items(retained["state"])
    item["parser_local"] = False
    monkeypatch.setattr(plan, "identity", lambda p: (_ for _ in ()).throw(AssertionError("probed remote parser"))
                        if p == Path(item["parser_cache"]["path"]) else original_identity(p))
    result = build([item], config, tmp_path / "plan")
    assert result["counts"]["blocked_sources"] == 1
    assert rows(tmp_path / "plan", "sources.jsonl")[0]["blocker"] == "retained_parser_required_on_this_machine"


original_identity = plan.identity


def test_conflicting_versions_and_mixed_data_kinds_do_not_publish_summary(retained, configured, tmp_path):
    config, _, _ = configured
    item, = queue_items(retained["state"])
    changed = deepcopy(item)
    changed["review"]["policy_sha256"] = "0" * 64
    with pytest.raises(ValueError, match="multiple retained versions"):
        build([item, changed], config, tmp_path / "conflict")
    assert not (tmp_path / "conflict" / "summary.json").exists()
    with pytest.raises(ValueError, match="data_kind"):
        plan.build_workplan([item], model=config["model"], out=tmp_path / "mixed")
    assert not (tmp_path / "mixed" / "summary.json").exists()


def test_cli_uses_existing_readonly_snapshot_and_refuses_overwrite(retained, configured, tmp_path, capsys):
    config, _, _ = configured
    out = tmp_path / "plan"
    args = ["--queue-state", str(retained["state"]), "--model", config["model"],
            "--out", str(out), "--data-kind", "synthetic_fixture", "--job", retained["item"]["id"]]
    assert plan.main(args) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["counts"]["sources"] == 1
    with pytest.raises(FileExistsError):
        plan.main(args)


def test_empty_input_keeps_zero_counts_and_valid_summary(configured, tmp_path):
    config, _, _ = configured
    result = build([], config, tmp_path / "plan")
    assert result["counts"]["sources"] == result["counts"]["blocked_sources"] == 0
    assert result["counts"]["capture_host_year_hypotheses"] == 0
    assert (tmp_path / "plan" / "summary.json").is_file()


def test_cli_does_not_count_unparsed_queue_as_missing_year_reviews(retained, configured, tmp_path, monkeypatch, capsys):
    config, _, _ = configured
    item, = queue_items(retained["state"])
    pending = {"job": "still-downloading", "review": {}, "parser": {}, "task": {}, "job_state": "leased"}
    monkeypatch.setattr(plan, "queue_items", lambda *a, **kw: iter((pending, item)))
    assert plan.main(["--queue-state", str(retained["state"]), "--model", config["model"],
                      "--out", str(tmp_path / "selected"), "--data-kind", "synthetic_fixture"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["counts"]["sources"] == result["counts"]["verified_sources"] == 1
