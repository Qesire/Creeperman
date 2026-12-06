"""Produce normal source reviews from transported, completed parser results."""
from copy import deepcopy
import json
import os
from pathlib import Path
import stat
from zipfile import ZIP_DEFLATED, ZipFile

import pytest

from creeperman import source_retained_review as retained_review, source_review
from creeperman.core import canonical, sha
from test_source_directory_rules import export_bundle, retained, specification
from test_source_pdf import review_pdf


@pytest.fixture(autouse=True)
def isolated_contexts():
    source_review.close_contexts()
    yield
    source_review.close_contexts()


def bundle_fixture(tmp_path, *, membership):
    data = retained(tmp_path, review_pdf(printed="www.new.com and http://same.org/", uri="MENU.PDF"), "pdf")
    archive, spec_path = tmp_path / "retained.zip", tmp_path / "edition.json"
    prefix = export_bundle(archive, data)
    with ZipFile(archive, "a", compression=ZIP_DEFLATED) as bundle:
        bundle.writestr(prefix + "review.jsonl", data["initial"].read_bytes())
    spec_path.write_bytes(canonical(specification(data)))
    config_path = tmp_path / "settings" / "node.json"
    config_path.parent.mkdir()
    config = deepcopy(data["config"])
    if not membership:
        config.pop("baseline")
        config.pop("reviewed_pointer")
    for field in ("audit", "model", "baseline", "reviewed_pointer"):
        if field in config:
            config[field] = os.path.relpath(config[field], config_path.parent)
    config["state"] = str(tmp_path / "production-state-not-to-write")
    config["baseline_index"] = str(tmp_path / "production-index-not-to-write")
    config_path.write_bytes(canonical(config))
    data["parsed"].unlink()
    data["initial"].unlink()
    return data, archive, prefix, spec_path, config_path, config


def track_temporary_files(monkeypatch, config_path):
    directories, configurations = [], []
    directory, configuration = retained_review.TemporaryDirectory, retained_review.NamedTemporaryFile

    def temporary_directory(*args, **kwargs):
        result = directory(*args, **kwargs)
        directories.append(Path(result.name))
        return result

    def temporary_configuration(*args, **kwargs):
        result = configuration(*args, **kwargs)
        path = Path(result.name)
        configurations.append(path)
        assert path.parent == config_path.parent
        if os.name != "nt":
            assert stat.S_IMODE(path.stat().st_mode) == 0o600
        return result

    monkeypatch.setattr(retained_review, "TemporaryDirectory", temporary_directory)
    monkeypatch.setattr(retained_review, "NamedTemporaryFile", temporary_configuration)
    return directories, configurations


@pytest.mark.parametrize("with_spec,membership", [(True, True), (True, False), (False, False)])
def test_retained_review_is_portable_and_keeps_missing_membership_unknown(tmp_path, monkeypatch, capsys,
                                                                         with_spec, membership):
    data, archive, prefix, spec, config_path, config = bundle_fixture(tmp_path, membership=membership)
    before = {path: sha(path) for path in (archive, data["job_path"], config_path)}
    directories, configurations = track_temporary_files(monkeypatch, config_path)
    opened, zip_open, path_open = [], ZipFile.open, Path.open

    def open_member(bundle, name, *args, **kwargs):
        opened.append(name)
        return zip_open(bundle, name, *args, **kwargs)

    def no_producer_read(path, *args, **kwargs):
        assert path not in (data["original"], data["parsed"], data["initial"])
        return path_open(path, *args, **kwargs)

    monkeypatch.setattr(ZipFile, "open", open_member)
    monkeypatch.setattr(Path, "open", no_producer_read)
    output = tmp_path / "reviewed-output"
    args = ["--retained-bundle", str(archive), "--job", data["job"]["id"],
            "--config", str(config_path), "--out", str(output)]
    if with_spec:
        args.extend(["--spec", str(spec)])
    assert retained_review.main(args) == 0
    report = json.loads(capsys.readouterr().out)
    assert report == json.loads((output / "report.json").read_bytes())
    assert opened.count(prefix + "result.jsonl") == opened.count(prefix + "review.jsonl") == 1
    assert report["retained_bundle"]["producer"] == {
        "worker": "fixture-worker", "result_path": str(data["parsed"])}
    assert report["original_bytes_read"] == report["http_requests"] == report["writes_to_production_state"] == 0
    assert report["qualified_new_host_years"] is report["qualified_new_eed"] is None
    assert report["temporary_parser_retained"] is report["temporary_initial_review_retained"] is False
    assert report["temporary_configuration_retained"] is False
    assert not any("authority_unavailable" in value for value in report["diagnostics"])
    assert len(directories) == len(configurations) == 1
    assert not any(path.exists() for path in directories + configurations)
    assert all(sha(path) == digest for path, digest in before.items())
    assert not Path(config["state"]).exists() and not Path(config["baseline_index"]).exists()
    assert not any(path.exists() for path in (data["original"], data["parsed"], data["initial"]))
    assert not (tmp_path / prefix).exists()
    expected_files = {"review.jsonl", "review.manifest.json", "report.json"}
    if with_spec:
        expected_files.add("rule-build.json")
    assert {path.name for path in output.iterdir()} == expected_files
    review_manifest = json.loads((output / "review.manifest.json").read_bytes())["manifest"]
    checked = source_review.validate_review_manifest(data["job"]["task"], data["manifest"],
                                                    review_manifest, output / "review.jsonl")
    assert checked["stats"] == report["stats"]
    assert review_manifest["original_location"] == data["job"]["outbox"]["body"]["raw_cache"]
    assert review_manifest["original_availability"]["state"] == "not_retained"
    rows = [json.loads(raw) for raw in (output / "review.jsonl").read_bytes().splitlines()]
    if with_spec:
        assert report["policy_source"] == "compiled_directory_rule"
        assert report["stats"]["source_reviewable_keys"] == 2
        assert {(row["hostname"], row["year"]) for row in rows} == {
            ("www.new.com", 1996), ("same.org", 1996)}
        assert all(row["decision"]["validation_status"] == "verified_web_year" for row in rows)
        if membership:
            assert report["stats"]["baseline_keys"] == report["stats"]["local_new_keys"] == 1
            assert report["local_settlement"] is not None
        else:
            assert all(row["membership"] == {"baseline": None, "reviewed": None} for row in rows)
            assert report["stats"]["local_new_keys"] == 0
            assert report["local_settlement"] is None
    else:
        assert report["policy_source"] == "existing_configuration"
        assert report["files"]["rule_build"] is report["rule_id"] is report["binding"] is None
        assert report["stats"]["source_reviewable_keys"] == report["stats"]["unique_host_years"] == 0
        assert report["stats"]["undated_records"] == 2
        assert report["local_settlement"] is None


def test_failed_retained_review_removes_temporary_parser_and_configuration(tmp_path, monkeypatch):
    data, archive, _, spec, config_path, _ = bundle_fixture(tmp_path, membership=False)
    before = {path: sha(path) for path in (archive, data["job_path"], config_path)}
    directories, configurations = track_temporary_files(monkeypatch, config_path)

    def unavailable(*args, **kwargs):
        assert Path(args[2]).is_file() and kwargs["initial_review_path"].is_file()
        assert Path(kwargs["config"]).is_file()
        raise ValueError("review fixture failure")

    monkeypatch.setattr(retained_review, "review_to_file", unavailable)
    output = tmp_path / "failed-output"
    with pytest.raises(ValueError, match="review fixture failure"):
        retained_review.review_bundle(retained_bundle=archive, job=data["job"]["id"], spec=spec,
                                      config=config_path, out=output)
    assert len(directories) == len(configurations) == 1
    assert not any(path.exists() for path in directories + configurations)
    assert all(sha(path) == digest for path, digest in before.items())
    assert not (output / "report.json").exists()
