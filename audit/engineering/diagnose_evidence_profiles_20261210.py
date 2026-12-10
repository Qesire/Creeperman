"""Reproduce 13 synthetic, offline evidence-profile observations.

The directly exercised source modules are frozen to revision
e5bc750ae57b78be0ec987da3251531f6b2bc87e by SHA-256 before import. A checkout
with later documentation changes is supported; changed implementation bytes
are rejected rather than being mislabeled as the frozen baseline.

This probes local route predicates only. It does not validate a complete
source contract, source authority, retained original, qualification decision,
or settlement. It accesses neither production state nor real candidates and
performs no network requests. HTTP 200 + HTML + a 32-character digest is the
current local auto-capture profile, not the competition's universal rule.

Run from the repository root:
    python audit/engineering/diagnose_evidence_profiles_20261210.py

The default result is temporary, under work/. Use --output to select another
destination. The result contains relative source paths only.
"""
from __future__ import annotations

import argparse
import hashlib
import importlib
import json
from pathlib import Path
import sys
from types import SimpleNamespace


REPO = Path(__file__).resolve().parents[2]
FROZEN_REVISION = "e5bc750ae57b78be0ec987da3251531f6b2bc87e"
FROZEN_MODULES = {
    "creeperman.source_review": (
        "src/creeperman/source_review.py",
        "d7d54c6c6a2f90f20fd579369d477f4d9f204028813042a362a288d799e3cb3b",
    ),
    "creeperman.source_settlement": (
        "src/creeperman/source_settlement.py",
        "75ff3d6100990b6ba9ec5b307ea9c6c10e8036360ef88cb578e0c6bc8fe6ad91",
    ),
    "creeperman.core": (
        "src/creeperman/core.py",
        "41f88fb6aecc84b0298268c9785f180596471c35460fcf76dc402a532a0942ac",
    ),
    "creeperman.archive_derivatives": (
        "src/creeperman/archive_derivatives.py",
        "e80eff1bc926affba761ec3f8d6e6903330002168fbc631ec82880dd20ad2710",
    ),
}
DEFAULT_OUTPUT = Path("work/evidence_profile_baseline_20261210.json")


def _implementation():
    """Verify the directly exercised modules and import this checkout only."""
    verified = {}
    for relative, expected in FROZEN_MODULES.values():
        actual = hashlib.sha256((REPO / relative).read_bytes()).hexdigest()
        if actual != expected:
            raise ValueError(
                f"frozen source mismatch: {relative}; expected {FROZEN_REVISION} bytes"
            )
        verified[relative] = actual
    sys.dont_write_bytecode = True
    sys.path.insert(0, str(REPO / "src"))
    modules = {}
    for name, (relative, _) in FROZEN_MODULES.items():
        module = importlib.import_module(name)
        if Path(module.__file__).resolve() != (REPO / relative).resolve():
            raise ValueError(f"unexpected implementation import: {name}")
        modules[name] = module
    return modules, verified


def diagnose():
    modules, verified = _implementation()
    source_review = modules["creeperman.source_review"]
    coordinator = modules["creeperman.source_settlement"].Coordinator
    source_sha = "a" * 64
    common = {
        "hostname": "example.com",
        "observed_year": 1998,
        "original_url": "http://example.com/",
        "record_locator": "cdx:1",
        "capture_timestamp": "19980506123456",
        "capture_status": 200,
        "capture_mimetype": "text/html",
        "kind": "capture_index_hint",
        "index_format": "cdx",
    }
    task = {
        "format": "cdx",
        "source_url": "https://archive.example.org/index.cdx",
        "input": {"sha256": source_sha, "bytes": 1},
    }
    rule = {
        "profile": "capture_index",
        "date_semantics": "archive_capture_timestamp",
    }
    auto_base = {
        "hostname": "example.com",
        "year": 1998,
        "original_url": "http://example.com/",
        "timestamp": "19980506123456",
        "capture_status": 200,
        "capture_mimetype": "text/html",
        "review_evidence_type": "original_archive_record",
        "date_semantics": "archive_capture_timestamp",
        "authority": "synthetic-test",
        "index_record": {"digest": "A" * 32},
    }
    context = SimpleNamespace(
        binding={"id": "synthetic-test"}, rule_version="synthetic-test-v1"
    )
    rows = []
    changes_by_case = (
        ("html_200", {}),
        ("xhtml_200", {"capture_mimetype": "application/xhtml+xml"}),
        ("redirect_301", {"capture_status": 301}),
        ("missing_mime", {"capture_mimetype": None}),
        ("wrong_exact_host", {"hostname": "www.example.com"}),
    )
    for case, changes in changes_by_case:
        record = {**common, **changes}
        evidence = {**auto_base, **changes}
        rows.append({
            "case": case,
            "source_review_qualified": (
                source_review._qualification(task, record, rule) is not None
            ),
            "auto_capture_qualified": (
                coordinator._auto_capture_decision(
                    context, evidence, "synthetic-test-reviewer"
                ) is not None
            ),
        })
    rows.append({
        "case": "html_200_no_record_digest",
        "source_review_qualified": (
            source_review._qualification(task, common, rule) is not None
        ),
        "auto_capture_qualified": (
            coordinator._auto_capture_decision(
                context, {**auto_base, "index_record": {}}, "synthetic-test-reviewer"
            ) is not None
        ),
    })
    directory_rule = {
        "profile": "dated_directory",
        "date_semantics": "reviewed_directory_edition",
        "edition_sha256": source_sha,
        "date_locator": "synthetic edition statement",
        "edition_year": 1998,
    }
    directory_record = {
        "kind": "directory_url_undated",
        "observed_year": None,
        "hostname": "example.com",
        "original_url": "http://example.com/",
        "record_locator": "entry:1",
    }
    rows.append({
        "case": "dmoz_directory_profile",
        "qualified": source_review._qualification(
            {**task, "format": "dmoz-rdf"}, directory_record, directory_rule
        ) is not None,
    })
    rows.append({
        "case": "html_directory_same_semantics_no_profile",
        "qualified": source_review._qualification(
            {**task, "format": "html"},
            {**directory_record, "kind": "text_url"},
            directory_rule,
        ) is not None,
    })
    tlds = SimpleNamespace(tlds={"com", "org"}, historical_tlds={})
    for hostname in (
        "example.com", "www.example.com", "www.com",
        "x.example.org.example.org", "example.unknownzz",
    ):
        rows.append({
            "case": "host_integrity",
            "hostname": hostname,
            "reason": source_review._integrity(hostname, 1998, tlds),
        })
    if len(rows) != 13:
        raise ValueError("the frozen diagnostic must contain exactly 13 cases")
    return {
        "code_revision": FROZEN_REVISION,
        "kind": "synthetic_function_probe",
        "scope": "local route predicates only; not complete evidence qualification or settlement",
        "limitations": [
            "No complete source binding, source authority, artifact, or review decision verification.",
            "No central B/A membership, scoring, settlement, or production diagnosis.",
            "Frozen hashes cover the directly exercised source modules, not all transitive dependencies.",
            "200 HTML plus a 32-character digest is a local auto-capture profile, not a universal competition rule.",
        ],
        "frozen_source_verification": {
            "status": "matched",
            "sha256_by_relative_path": verified,
        },
        "network_requests": 0,
        "production_accessed": False,
        "case_count": len(rows),
        "qualification_cases": rows,
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args(argv)
    result = diagnose()
    output = args.output if args.output.is_absolute() else REPO / args.output
    output.parent.mkdir(parents=True, exist_ok=True)
    body = json.dumps(result, indent=2) + "\n"
    output.write_text(body, encoding="utf-8")
    print(body, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
