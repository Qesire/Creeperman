"""Diagnose 16 synthetic extraction cases at the frozen e5bc750 baseline.

Run from a checkout with the project's existing dependencies available::

    python audit/engineering/diagnose_extraction_contract_20261210.py
    python audit/engineering/diagnose_extraction_contract_20261210.py \
        --output work/extraction-diagnostic/result.json

The default output is work/extraction_contract_20261210.json in the checkout.
No tracked report is overwritten unless explicitly selected with --output.
The source-code guard permits documentation-only commits after the baseline,
but refuses tracked source differences and untracked Python source files.

This records existing behavior, including defects. It is not post-fix
acceptance, a throughput benchmark, production validation or an EED result.
All payloads are synthetic example.org fixtures; no originals are downloaded.
"""

import argparse
import hashlib
import io
import json
from pathlib import Path
import platform
import subprocess
import sys


BASELINE_REVISION = "e5bc750ae57b78be0ec987da3251531f6b2bc87e"
ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = "audit/engineering/diagnose_extraction_contract_20261210.py"
DEFAULT_OUTPUT = "work/extraction_contract_20261210.json"
DIRECT_MODULES = (
    "extract.py",
    "source_execution.py",
    "source_native_trial.py",
    "source_frontier.py",
)

# Full inputs, including line breaks and the read-boundary padding, are defined
# here rather than read from any local corpus. Every intended URL is example.org.
CASES = (
    ("html_href", "html", '<html><body><a href="https://target.example.org/path">entry</a></body></html>', "utf-8"),
    ("html_visible_http", "html", "<html><body>https://target.example.org/path</body></html>", "utf-8"),
    ("html_visible_www", "html", "<html><body>www.target.example.org/path</body></html>", "utf-8"),
    ("text_http", "text", "https://target.example.org/path", "utf-8"),
    ("text_www", "text", "www.target.example.org/path", "utf-8"),
    ("text_split_hostname", "text", "https://split.example.\norg/path", "utf-8"),
    ("html_split_hostname", "html", "<html><body>https://split.example.\norg/path</body></html>", "utf-8"),
    ("text_uppercase_scheme", "text", "HTTPS://target.example.org/path", "utf-8"),
    ("text_incomplete_eof", "text", "https://split.example.org.", "utf-8"),
    ("text_scheme_missing_after_www", "text", "www.target.example.org/path and https://other.example.org/", "utf-8"),
    ("text_chunk_boundary", "text", " " * 65510 + "https://www.complete.example.org/path", "utf-8"),
    ("html_nonvisible_script", "html", '<html><body><script>var x="https://script.example.org/path";</script></body></html>', "utf-8"),
    ("html_inline_url", "html", "<html><body>https://www.<em>joined</em>.example.org/path</body></html>", "utf-8"),
    ("text_utf16_bom", "text", "Directory https://target.example.org/path", "utf-16"),
    ("text_cp1252", "text", "Répertoire https://target.example.org/path", "windows-1252"),
    ("text_macroman", "text", "Répertoire https://target.example.org/path", "mac_roman"),
)


def git(*args):
    result = subprocess.run(
        ["git", *args], cwd=ROOT, text=True, capture_output=True, check=False,
    )
    if result.returncode:
        # Do not copy environment-specific paths from Git diagnostics into a
        # public artifact or suggest a baseline identity after a failed guard.
        raise RuntimeError("Git identity check failed; the frozen baseline must be available in this checkout")
    return result.stdout.strip()


def source_identity():
    actual_revision = git("rev-parse", "HEAD")
    baseline_tree = git("rev-parse", f"{BASELINE_REVISION}:src/creeperman")
    changes = git("diff", "--name-only", "--no-renames", BASELINE_REVISION, "--", "src/creeperman")
    untracked_python = [
        path for path in git("ls-files", "--others", "--exclude-standard", "--", "src/creeperman").splitlines()
        if path.endswith(".py")
    ]
    if changes or untracked_python:
        raise RuntimeError(
            "Frozen-baseline guard refused: src/creeperman differs from "
            f"{BASELINE_REVISION}, or contains untracked Python source. "
            "This diagnostic intentionally has no baseline-override switch."
        )
    return {
        "baseline_revision": BASELINE_REVISION,
        "actual_repository_head": actual_revision,
        "baseline_source_tree": baseline_tree,
        "guard": {
            "status": "passed",
            "scope": "all tracked src/creeperman files and untracked Python source",
            "tracked_source_matches_baseline": True,
            "untracked_python_source_count": 0,
            "documentation_only_head_changes_allowed": True,
            "source_override_allowed": False,
        },
        "direct_module_sha256": {
            f"src/creeperman/{name}": hashlib.sha256((ROOT / "src/creeperman" / name).read_bytes()).hexdigest()
            for name in DIRECT_MODULES
        },
    }


def diagnose():
    identity = source_identity()
    # Import this checkout's guarded package, not a separately installed copy.
    sys.path.insert(0, str(ROOT / "src"))
    from creeperman.extract import text_clues
    from creeperman.source_execution import parse_bytes
    from creeperman.source_frontier import document_links
    from creeperman.source_native_trial import inspect

    results = []
    for name, fmt, text, charset in CASES:
        raw = text.encode(charset)
        task = {
            "schema": "source-execution-v1",
            "source_id": "synthetic-fixture",
            "origin_family": "synthetic-fixture",
            "source_url": "https://source.example.org/original",
            "format": fmt,
            "charset": charset,
            "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)},
        }
        manifest, body = parse_bytes(task, raw)
        rows = [json.loads(line) for line in body.splitlines()]
        diagnostic = inspect(io.BytesIO(raw), task)
        plain = list(text_clues(text, None, "fixture")) if fmt == "text" else []
        results.append({
            "case": name,
            "format": fmt,
            "charset": charset,
            "input_bytes": len(raw),
            "input_sha256": task["input"]["sha256"],
            "formal_stats": manifest["stats"],
            "formal_observations": [r["record"] for r in rows if r["record_type"] == "observation"],
            "formal_source_links": [r["record"] for r in rows if r["record_type"] == "source_link"],
            "formal_rejections": [r["record"] for r in rows if r["record_type"] == "rejection"],
            "inspect_state": diagnostic["state"],
            "inspect_coverage_gaps": diagnostic["coverage_gaps"],
            "inspect_hosts": sorted(r["hostname"] for r in diagnostic["content_probe"]["leads"]),
            "inspect_urls": sorted(r["url"] for r in diagnostic["content_probe"]["leads"]),
            "legacy_text_clues": [
                {"hostname": r["hostname"], "original_url": r["original_url"], "kind": r["kind"]}
                for r in plain
            ],
            "catalog_links": [r["url"] for r in document_links(raw, fmt, task["source_url"])],
            "qualified_new_eed": manifest["qualified_new_eed"],
        })
    return {
        "schema": "extraction-contract-diagnostic-v1",
        "purpose": "current_behavior_diagnostic_not_post_fix_acceptance",
        "post_fix_acceptance": False,
        "fixture_revision": "synthetic-extraction-20261210-v1",
        "script": SCRIPT_PATH,
        "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "source_identity": identity,
        "runtime": {"python_version": platform.python_version(), "python_implementation": platform.python_implementation()},
        "scope": {
            "synthetic_fixture_only": True,
            "intended_url_domain": "example.org",
            "network_requests": 0,
            "production_accessed": False,
            "original_payload_bytes_read": 0,
            "baseline_or_settlement_data_loaded": False,
        },
        "interpretation": [
            "Observed defects are recorded, not asserted to be corrected.",
            "A root dot at natural EOF can be valid; the EOF case is not proof of truncation.",
            "A budget boundary and a natural EOF must not be treated as equivalent in a future contract.",
            "MacRoman text decoding and classic Mac HFS filesystem support are distinct concerns.",
            "Source links, host observations and qualified EED are separate outputs.",
        ],
        "case_count": len(results),
        "cases": results,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--output", type=Path, help=f"JSON destination; default: repository {DEFAULT_OUTPUT}")
    args = parser.parse_args()
    try:
        report = diagnose()
    except RuntimeError as error:
        parser.exit(2, f"{error}\n")
    output = args.output if args.output is not None else ROOT / DEFAULT_OUTPUT
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({
        "purpose": report["purpose"],
        "case_count": report["case_count"],
        "baseline_revision": BASELINE_REVISION,
        "actual_repository_head": report["source_identity"]["actual_repository_head"],
        "source_guard": report["source_identity"]["guard"]["status"],
    }, ensure_ascii=False))
    for case in report["cases"]:
        print(json.dumps({
            "case": case["case"],
            "formal_stats": case["formal_stats"],
            "formal_hosts": [r["hostname"] for r in case["formal_observations"]],
            "formal_links": [r["url"] for r in case["formal_source_links"]],
            "inspect_hosts": case["inspect_hosts"],
            "formal_rejection_count": len(case["formal_rejections"]),
            "inspect_coverage_gaps": case["inspect_coverage_gaps"],
        }, ensure_ascii=False))


if __name__ == "__main__":
    main()
