"""Release oracles, training/holdout separation and generated entry points."""
import importlib.util
import json
from contextlib import closing
from pathlib import Path

import pytest

from creeperman.parser_factory.runtime import oracle_result
from creeperman.parser_factory.workbench import (CORPUS_SCHEMA, compile_rule, evaluate,
                                                main, prepare, prepare_repair)
from creeperman.source_frontier import resource


URL = "https://catalog.example.org/catalog/captures"


def rule():
    return {"schema": "creeperman-parser-rule-v1", "id": "capture-index", "version": "1",
        "host": "catalog.example.org", "page_type": "captures", "path_prefix": "/catalog",
        "channels": [{"id": "next-data", "source": "json_script", "script_id": "__NEXT_DATA__",
            "kind": "file_descriptor", "items": "/entries/*", "fields": {
                "url": {"path": "/url", "required": True},
                "title": {"path": "/title", "required": True},
                "temporalCoverage": {"path": "/coverage", "required": True},
                "metadata_date": {"path": "/published", "required": True}}}]}


def dump(path, value):
    Path(path).write_text(json.dumps(value), encoding="utf-8")


def case(root, name, split, *, group=None, coverage="1998"):
    values = {"url": "https://archive.example.org/" + name + ".cdx",
              "title": "Web capture index " + name, "coverage": coverage, "published": "2026-12-07"}
    raw = '<script id="__NEXT_DATA__" type="application/json">' + json.dumps({"entries": [values]}) + '</script>'
    (root / (name + ".html")).write_text(raw, encoding="utf-8")
    # Independently written, exact field and evidence expectations. No runtime
    # result is used to manufacture its own oracle.
    evidence = {name: {"locator": "json:script:0/entries/0/" + source, "raw_value": values[source]}
            for name, source in (("url", "url"), ("title", "title"), ("temporalCoverage", "coverage"),
                                 ("metadata_date", "published"))}
    row = resource("file_descriptor", values["url"], url=values["url"], title=values["title"],
        temporalCoverage=coverage, metadata_date="2026-12-07", file_name=name + ".cdx",
        metadata_locator="json:script:0/entries/0", metadata_source_url=URL,
        parser_evidence=evidence, parser_locator="json:script:0/entries/0", parser_source_url=URL)
    expected = oracle_result({"status": "ok", "records": [row]})
    dump(root / (name + ".expected.json"), expected)
    return {"id": name, "group": group or name, "split": split, "input": name + ".html",
            "expected": name + ".expected.json", "source_url": URL}


def corpus(root, *, separate=False):
    train = case(root, "training", "train")
    holdout = case(root, "hidden", "holdout", coverage="1999/2000")
    manifest = root / "corpus.json"
    base = {"schema": CORPUS_SCHEMA, "corpus_kind": "synthetic_fixture", "labeler": "fixture-author"}
    dump(manifest, {**base, "cases": [train] if separate else [train, holdout]})
    if separate:
        private = root / "private.json"
        dump(private, {**base, "labeler": "independent-labeler", "cases": [holdout]})
        return manifest, private
    return manifest


def test_exact_labels_and_private_evaluator_corpus(tmp_path):
    manifest, private = corpus(tmp_path, separate=True)
    report = evaluate(rule(), manifest, holdout=private)
    assert report["passed"] is True
    assert report["counts"] == {"train": 1, "holdout": 1}
    assert report["case_groups"] == {"train": ["training"], "holdout": ["hidden"]}
    assert report["duplicate_inputs"] == 0
    assert report["corpus_kind"] == "synthetic_fixture"
    assert report["independence"] == "split_and_group_checked"
    assert len(report["corpus_digest"]) == 64
    assert all(item["passed"] for item in report["comparisons"])
    # Evaluator reports do not reveal hidden extracted rows or page text.
    assert "https://archive.example.org" not in json.dumps(report)
    assert "1999/2000" not in json.dumps(report)
    assert report == evaluate(rule(), manifest, holdout=private)


def test_schema_valid_but_wrong_date_fails_exact_oracle_and_compilation(tmp_path):
    manifest = corpus(tmp_path)
    path = tmp_path / "hidden.expected.json"
    expected = json.loads(path.read_text())
    expected["records"][0]["temporalCoverage"] = "2001"
    dump(path, expected)
    report = evaluate(rule(), manifest)
    assert report["passed"] is False
    assert [item["reason"] for item in report["comparisons"]] == ["exact_match", "output_mismatch"]
    output = tmp_path / "build"
    result = compile_rule(rule(), manifest, output)
    assert result["compiled"] is False and not output.exists()


def test_evidence_locator_is_part_of_oracle(tmp_path):
    manifest = corpus(tmp_path)
    path = tmp_path / "hidden.expected.json"
    expected = json.loads(path.read_text())
    expected["records"][0]["parser_evidence"]["temporalCoverage"]["locator"] = "json:script:0/entries/1/coverage"
    dump(path, expected)
    assert evaluate(rule(), manifest)["passed"] is False


def test_exact_oracle_does_not_coerce_boolean_and_number_types(tmp_path):
    manifest = corpus(tmp_path)
    path = tmp_path / "hidden.expected.json"
    expected = json.loads(path.read_text())
    expected["records"][0]["historical_year_verified"] = 0
    dump(path, expected)
    assert evaluate(rule(), manifest)["passed"] is False


def test_prepare_never_reads_or_discloses_holdout_and_keeps_json_and_footer(tmp_path):
    train = {"id": "training", "group": "template-a", "split": "train", "input": "training.html",
             "source_url": URL, "expected": "training.expected.json"}
    hidden = {"id": "never-reveal", "group": "private-group", "split": "holdout",
              "input": "missing-secret.html", "expected": "missing-answer.json", "source_url": "https://private.example.org/x"}
    raw = ('<html><head><script type="application/ld+json">{"datePublished":"1997","auth":{"access_token":"json-secret"}}</script>'
           '<script id="__NEXT_DATA__">{"entries":[],"session":"session-secret"}</script><style>.remove{color:red}</style>'
           '<script>window.doNotExecute=true;</script></head><body><svg><path/></svg>'
           '<input name="password" value="form-secret"><textarea>text-secret</textarea>'
           '<p data-secret="attribute-secret">Kept</p><style>ignored</style>Edition 1999'
           '<footer>Directory edition: 1998</footer></body></html>')
    (tmp_path / "training.html").write_text(raw)
    dump(tmp_path / "training.expected.json", {"status": "empty", "records": []})
    manifest = tmp_path / "corpus.json"
    dump(manifest, {"schema": CORPUS_SCHEMA, "corpus_kind": "synthetic_fixture", "labeler": "author",
                    "cases": [train, hidden]})
    output = tmp_path / "task.json"
    summary = prepare(manifest, output)
    packet = json.loads(output.read_text())
    assert summary["holdout_included"] is False and summary["samples"] == 1
    snapshot, = packet["snapshots"]
    assert [item["value"] for item in snapshot["embedded_data"]] == [
        {"datePublished": "1997", "auth": {"access_token": "[REDACTED]"}},
        {"entries": [], "session": "[REDACTED]"}]
    assert "Directory edition: 1998" in snapshot["dom"]
    assert "Edition 1999" in snapshot["dom"]
    assert len(snapshot["redactions"]) == 5
    assert all(word not in snapshot["dom"] for word in ("<script", "<style", "<svg", "doNotExecute"))
    assert all(word not in output.read_text() for word in ("never-reveal", "private-group", "missing-secret", "private.example.org"))
    assert all(word not in output.read_text() for word in
               ("json-secret", "session-secret", "form-secret", "text-secret", "attribute-secret"))


@pytest.mark.parametrize("failure", ["groups", "bytes", "no_holdout", "path_escape"])
def test_split_leakage_and_bad_corpus_are_rejected(tmp_path, failure):
    manifest = corpus(tmp_path)
    meta = json.loads(manifest.read_text())
    if failure == "groups":
        meta["cases"][1]["group"] = meta["cases"][0]["group"]
    elif failure == "bytes":
        (tmp_path / "hidden.html").write_bytes((tmp_path / "training.html").read_bytes())
    elif failure == "no_holdout":
        meta["cases"] = meta["cases"][:1]
    else:
        meta["cases"][0]["input"] = "../outside.html"
    dump(manifest, meta)
    with pytest.raises(ValueError):
        evaluate(rule(), manifest)


def test_compile_is_immutable_reproducible_and_generated_python_runs(tmp_path):
    manifest = corpus(tmp_path)
    first = compile_rule(rule(), manifest, tmp_path / "build")
    assert first["compiled"] is True
    assert compile_rule(rule(), manifest, tmp_path / "build") == first
    spec = importlib.util.spec_from_file_location("compiled_fixture_parser", first["parser"])
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    result = module.parse((tmp_path / "hidden.html").read_bytes(), URL)
    assert oracle_result(result) == json.loads((tmp_path / "hidden.expected.json").read_text())
    assert module.REVISION == first["receipt"]["revision"]
    Path(first["parser"]).write_text("invalid changed file")
    with pytest.raises(ValueError, match="immutable"):
        compile_rule(rule(), manifest, tmp_path / "build")


def test_compiled_parser_rejects_engine_change_after_release(tmp_path, monkeypatch):
    from creeperman.parser_factory import runtime
    manifest = corpus(tmp_path)
    build = compile_rule(rule(), manifest, tmp_path / "build")
    spec = importlib.util.spec_from_file_location("compiled_version_fixture", build["parser"])
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    raw = (tmp_path / "hidden.html").read_bytes()
    assert module.parse(raw, URL)["revision"] == module.REVISION
    monkeypatch.setattr(runtime, "ENGINE_VERSION", runtime.ENGINE_VERSION + "-changed")
    assert runtime.rule_revision(module.RULE) != module.REVISION
    with pytest.raises(ValueError, match="reevaluate and recompile"):
        module.parse(raw, URL)


@pytest.mark.parametrize("training_field,holdout_field", [
    ("input", "input"), ("input", "expected"), ("expected", "input"), ("expected", "expected")])
def test_prepare_rejects_all_cross_split_path_aliases_before_reading(tmp_path, monkeypatch,
                                                                  training_field, holdout_field):
    from creeperman.parser_factory import workbench
    manifest = corpus(tmp_path)
    data = json.loads(manifest.read_text())
    data["cases"][0][training_field] = data["cases"][1][holdout_field]
    dump(manifest, data)
    original_read = workbench._read_bytes
    def only_manifest(path, limit):
        assert Path(path).resolve() == manifest.resolve(), "an example was read before the leakage gate"
        return original_read(path, limit)
    monkeypatch.setattr(workbench, "_read_bytes", only_manifest)
    output = tmp_path / "task.json"
    with pytest.raises(ValueError, match="file paths overlap"):
        prepare(manifest, output)
    assert not output.exists()


def test_authoring_limits_do_not_write_a_truncated_packet(tmp_path):
    manifest = corpus(tmp_path)
    out = tmp_path / "task.json"
    with pytest.raises(ValueError, match="max_package_bytes"):
        prepare(manifest, out, max_package_bytes=10)
    assert not out.exists()


def test_cli_exit_codes_and_receipt(tmp_path, capsys):
    manifest = corpus(tmp_path)
    spec = tmp_path / "rule.json"
    receipt = tmp_path / "qa.json"
    dump(spec, rule())
    assert main(["evaluate", "--rule", str(spec), "--corpus", str(manifest), "--out", str(receipt)]) == 0
    assert json.loads(receipt.read_text())["passed"] is True
    capsys.readouterr()
    expected = tmp_path / "hidden.expected.json"
    values = json.loads(expected.read_text())
    values["records"][0]["title"] = "A different field that must not pass"
    dump(expected, values)
    assert main(["evaluate", "--rule", str(spec), "--corpus", str(manifest)]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["passed"] is False
    assert main(["status", "--state", str(tmp_path / "missing.sqlite")]) == 2
    assert not (tmp_path / "missing.sqlite").exists()


def test_cli_repairs_accepts_a_json_list_result(tmp_path, capsys):
    from creeperman.source_frontier import Frontier
    state = tmp_path / "frontier.sqlite"
    with closing(Frontier(state)):
        pass
    assert main(["repairs", "--state", str(state)]) == 0
    assert json.loads(capsys.readouterr().out) == []


def repair_state(root):
    from creeperman.parser_factory import store
    from creeperman.source_frontier import Frontier
    manifest = corpus(root)
    frontier = Frontier(root / "frontier.sqlite")
    store.install(frontier, rule(), evaluate(rule(), manifest))
    good = (root / "training.html").read_bytes()
    bad = (b'<html><script id="__NEXT_DATA__">{"entries":[{"url":"/lost.cdx",'
           b'"title":"Web capture index","published":"2026-12-07"}]}</script>'
           b'<footer>Directory edition: 1997</footer></html>')
    with frontier.db:
        old = frontier.import_document_bytes(good, "html", URL + "/old", "synthetic")
        new = frontier.import_document_bytes(bad, "html", URL + "/changed", "synthetic")
        # Same bytes at another page are one authoring sample, not two.
        frontier.import_document_bytes(bad, "html", URL + "/duplicate", "synthetic")
    return frontier, old, new


def test_prepare_repair_joins_old_and_failed_snapshots_without_labels_or_raw_copy(tmp_path, monkeypatch):
    from creeperman import source_frontier
    def forbidden(*args, **kwargs):
        raise AssertionError("repair preparation must not fetch any page")
    monkeypatch.setattr(source_frontier, "http_fetcher", forbidden)
    frontier, old, new = repair_state(tmp_path)
    with closing(frontier):
        output = tmp_path / "repair.json"
        report = prepare_repair(frontier, "capture-index", output)
        packet = json.loads(output.read_text())
        assert report["network_requests"] == 0 and report["evaluation_ready"] is False
        assert report["samples"] == report["retained"] == 2
        assert {sample["role"] for sample in packet["snapshots"]} == {"failure", "previous_success"}
        failed = next(sample for sample in packet["snapshots"] if sample["role"] == "failure")
        assert failed["embedded_data"][0]["value"]["entries"][0]["url"] == "/lost.cdx"
        assert "Directory edition: 1997" in failed["dom"]
        assert "<script" not in failed["dom"]
        assert packet["holdout_included"] is False
        assert all("expected" not in sample for sample in packet["snapshots"])


def test_prepare_repair_reports_released_bodies_as_unavailable(tmp_path):
    frontier, old, new = repair_state(tmp_path)
    with closing(frontier), frontier.db:
        frontier.db.execute("DELETE FROM bodies WHERE sha=(SELECT sha FROM documents WHERE id=?)", (new,))
        output = tmp_path / "repair.json"
        report = prepare_repair(frontier, "capture-index", output)
        packet = json.loads(output.read_text())
        assert report["unavailable"] >= 1 and report["retained"] == 1
        assert all("dom" not in sample for sample in packet["snapshots"] if sample["role"] == "failure")
        assert all(sample["reason"] == "retained_body_unavailable" for sample in packet["snapshots"]
                   if sample["availability"] == "unavailable")


def test_prepare_repair_enforces_snapshot_budget_before_loading_and_caps_count(tmp_path):
    frontier, old, new = repair_state(tmp_path)
    with closing(frontier):
        output = tmp_path / "repair.json"
        report = prepare_repair(frontier, "capture-index", output, max_snapshot_bytes=20)
        packet = json.loads(output.read_text())
        assert report["excluded"] == 2 and report["retained"] == 0
        assert all(sample["reason"] == "snapshot_byte_limit" and "dom" not in sample for sample in packet["snapshots"])
        with pytest.raises(ValueError, match="one to five"):
            prepare_repair(frontier, "capture-index", output, max_samples=6)
