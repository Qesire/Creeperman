"""Review one completed source from an exported worker ZIP, without reacquiring it.

The selected parser and original review sidecar are staged only for the existing
review engine. Producer receipts are unchanged; temporary parser/configuration
copies and review caches are removed after use. This writes source evidence,
not a Hub submission or a global net-EED settlement.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import shutil
from tempfile import NamedTemporaryFile, TemporaryDirectory
from zipfile import ZipFile

from .core import canonical
from .source_directory_rules import _read, build_rule, install_rule, load_source
from .source_review import close_contexts, review_to_file


def review_bundle(*, retained_bundle, job, config, out, spec=None):
    config, out = Path(config).resolve(), Path(out)
    item = load_source(job=job, retained_bundle=retained_bundle)
    exported = item["retained_bundle"]
    committed = item["committed_source"]
    body = committed["outbox"]["body"]
    original = body["raw_cache"]["path"]
    initial_member = exported["job_member"].rsplit("/", 1)[0] + "/review.jsonl"
    with TemporaryDirectory(prefix="creeperman-retained-review-") as temporary:
        stage = Path(temporary)
        parsed, initial = stage / "result.jsonl", stage / "initial-review.jsonl"
        # Decompress each selected payload once. Both compilation and review
        # reuse this parser; no other source or original is copied.
        with ZipFile(retained_bundle) as bundle:
            for member, destination in ((exported["parser_member"], parsed), (initial_member, initial)):
                with bundle.open(member) as source, destination.open("wb") as target:
                    shutil.copyfileobj(source, target, 1024 * 1024)
        built, configured = None, _read(config)
        if spec is not None:
            staged_item = {key: value for key, value in item.items() if key != "retained_bundle"}
            staged_item["parser_cache"] = {**item["parser_cache"], "path": str(parsed)}
            built = build_rule(staged_item, _read(spec))
            built["retained_bundle"] = exported
            configured = install_rule(configured, built["rule"])
        # This is a disposable cache location, not an input asset path. It
        # prevents the review engine from writing a producer's node state.
        configured["baseline_index"] = str(stage / "baseline-index")
        out.mkdir(parents=True, exist_ok=False)
        if built is not None:
            (out / "rule-build.json").write_bytes(canonical(built))
        temporary_config = None
        try:
            # Keep the original directory so relative audit/model/B/A paths
            # retain their exact meaning. NamedTemporaryFile restricts access.
            with NamedTemporaryFile("wb", prefix=".creeperman-retained-review-", suffix=".json",
                                    dir=config.parent, delete=False) as target:
                temporary_config = Path(target.name)
                target.write(canonical(configured))
            task = {**item["task"], "schema": "source-execution-v1", "input": item["parser"]["input"]}
            reviewed = review_to_file(task, item["parser"], parsed, original, out / "review.jsonl",
                worker=item["worker"], config=temporary_config, cache=stage / "review-cache",
                committed_source=committed, initial_review_path=initial)
        finally:
            close_contexts()
            if temporary_config is not None:
                temporary_config.unlink(missing_ok=True)
    report = {"schema": "source-retained-review-v1", "job": job, "source_url": item["task"]["source_url"],
        "retained_bundle": exported, "rule_id": built["rule"]["id"] if built else None,
        "binding": built["binding"] if built else None,
        "policy_source": "compiled_directory_rule" if built else "existing_configuration",
        "files": {"rule_build": "rule-build.json" if built else None,
                  "review": {"path": "review.jsonl", **reviewed["result"]},
                  "review_manifest": "review.manifest.json"},
        "stats": reviewed["stats"], "baseline_snapshot": reviewed["baseline_snapshot"],
        "reviewed_snapshot": reviewed["reviewed_snapshot"], "local_settlement": reviewed["local_settlement"],
        "diagnostics": reviewed["diagnostics"], "original_bytes_read": 0, "http_requests": 0,
        "writes_to_production_state": 0, "temporary_parser_retained": False,
        "temporary_initial_review_retained": False, "temporary_configuration_retained": False,
        "scope": "source evidence review; no Hub submission or global settlement",
        "qualified_new_host_years": None, "qualified_new_eed": None}
    (out / "report.json").write_bytes(canonical(report))
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--retained-bundle", type=Path, required=True)
    parser.add_argument("--job", required=True, help="actual completed job ID, not the export directory name")
    parser.add_argument("--spec", type=Path, help="optional reviewed edition specification; omit to retain existing rules")
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True, help="new output directory")
    args = parser.parse_args(argv)
    print(json.dumps(review_bundle(**vars(args)), ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
