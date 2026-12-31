from __future__ import annotations

import hashlib
import json
import sqlite3
from decimal import Decimal
from pathlib import Path
from typing import Any

from .scoring import MODEL_NAME, model_digest

CORE_YEARS = tuple(range(1996, 2002))


def _connect_readonly(db_path: str | Path) -> sqlite3.Connection:
    uri = Path(db_path).resolve().as_uri() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only=ON")
    return connection


def _read_database(db_path: str | Path) -> dict[str, Any]:
    connection = _connect_readonly(db_path)
    try:
        connection.execute("BEGIN")
        metadata = {
            row["key"]: row["value"]
            for row in connection.execute("SELECT key, value FROM metadata ORDER BY key")
        }
        annual = [
            dict(row)
            for row in connection.execute("SELECT * FROM annual ORDER BY host, year")
        ]
        evidence = [
            dict(row)
            for row in connection.execute("SELECT * FROM evidence ORDER BY evidence_ref")
        ]
        links = [
            dict(row)
            for row in connection.execute(
                "SELECT * FROM annual_evidence ORDER BY host, year, evidence_ref"
            )
        ]
        requests = [
            dict(row)
            for row in connection.execute("SELECT * FROM requests ORDER BY request_id")
        ]
        return {
            "metadata": metadata,
            "annual": annual,
            "evidence": evidence,
            "links": links,
            "requests": requests,
        }
    finally:
        connection.close()


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, indent=2) + "\n"


def _jsonl(records: list[dict[str, Any]]) -> str:
    return "".join(
        json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
        for record in records
    )


def _loaded(row: dict[str, Any], key: str) -> Any:
    return json.loads(row[key])


def _evidence_public(row: dict[str, Any]) -> dict[str, Any]:
    source = _loaded(row, "source_json")
    return {
        "evidence_ref": row["evidence_ref"],
        "verdict_id": row["verdict_id"],
        "raw": row["raw"],
        "host": row["host"],
        "years": _loaded(row, "years_json"),
        "scope": row["scope"],
        "missing": _loaded(row, "missing_json"),
        "reason": row["reason"],
        "normalization": _loaded(row, "normalization_json"),
        "source": source,
        "source_id": source["id"],
        "source_version": source["version"],
        "source_file": row["source_file"],
        "location": _loaded(row, "location_json"),
        "evidence": _loaded(row, "evidence_json"),
        "evidence_version": row["evidence_version"],
        "channel": row["channel"],
        "extraction_method": row["extraction_method"],
        "state": row["state"],
        "revision": row["revision"],
        "observed_at": row["observed_at"],
    }


def _annual_evidence_public(
    evidence: dict[str, Any], link: dict[str, Any], annual: dict[str, Any]
) -> dict[str, Any]:
    record = _evidence_public(evidence)
    record.update(
        {
            "year": annual["year"],
            "relation": link["relation"],
            "ledger": annual["ledger"],
            "annual_state": annual["state"],
            "first_published_at": annual["first_published_at"],
            "first_revision": annual["first_revision"],
            "first_weight": annual["original_weight"],
            "first_eed": annual["original_eed"],
            "attribution": annual["attribution"],
            "original_evidence_ref": annual["original_evidence_ref"],
            "current_evidence_ref": annual["current_evidence_ref"],
            "model_digest": annual["model_digest"],
        }
    )
    return record


def _candidate_groups(
    evidence_by_ref: dict[str, dict[str, Any]], channel: str
) -> dict[str, list[dict[str, Any]]]:
    groups: dict[str, list[dict[str, Any]]] = {}
    for ref, row in evidence_by_ref.items():
        if row["kind"] != "candidate" or row["channel"] != channel or not row["host"]:
            continue
        groups.setdefault(row["host"], []).append(_evidence_public(row))
    for records in groups.values():
        records.sort(key=lambda record: record["evidence_ref"])
    return dict(sorted(groups.items()))


def _snapshot_files(data: dict[str, Any]) -> dict[str, str]:
    annual_rows = data["annual"]
    annual_by_key = {(row["host"], row["year"]): row for row in annual_rows}
    evidence_by_ref = {row["evidence_ref"]: row for row in data["evidence"]}
    files: dict[str, str] = {}

    annual_hosts: dict[int, set[str]] = {}
    for row in annual_rows:
        if row["state"] == "current":
            annual_hosts.setdefault(row["year"], set()).add(row["host"])
    for year in CORE_YEARS:
        hosts = sorted(annual_hosts.get(year, set()))
        files[f"{year}.txt"] = "".join(host + "\n" for host in hosts)
    for year in sorted(set(annual_hosts) - set(CORE_YEARS)):
        files[f"extended_years/{year}.txt"] = "".join(
            host + "\n" for host in sorted(annual_hosts[year])
        )

    accepted_hosts = {row["host"] for row in annual_rows if row["state"] == "current"}
    ordinary = _candidate_groups(evidence_by_ref, "ordinary")
    active_hosts = sorted(
        host
        for host, records in ordinary.items()
        if host not in accepted_hosts
        and any(record["state"] == "current" for record in records)
    )
    files["candidate_pool.txt"] = "".join(host + "\n" for host in active_hosts)
    files["candidate_evidence.jsonl"] = _jsonl(
        [{"host": host, "evidence": ordinary[host]} for host in active_hosts]
    )

    isc = _candidate_groups(evidence_by_ref, "isc")
    files["isc_survey_hostnames.txt"] = "".join(host + "\n" for host in sorted(isc))
    common = _candidate_groups(evidence_by_ref, "common_crawl")
    files["common_crawl_review.jsonl"] = _jsonl(
        [{"host": host, "evidence": records} for host, records in common.items()]
    )

    annual_evidence: list[dict[str, Any]] = []
    for link in data["links"]:
        key = (link["host"], link["year"])
        if key not in annual_by_key or link["evidence_ref"] not in evidence_by_ref:
            continue
        annual_evidence.append(
            _annual_evidence_public(
                evidence_by_ref[link["evidence_ref"]], link, annual_by_key[key]
            )
        )
    annual_evidence.sort(
        key=lambda record: (record["host"], record["year"], record["evidence_ref"])
    )
    files["evidence.jsonl"] = _jsonl(annual_evidence)

    exclusions: list[dict[str, Any]] = []
    for row in data["evidence"]:
        if row["kind"] != "exclusion":
            continue
        record = _evidence_public(row)
        years = record["years"]
        exclusions.append(
            {
                "raw": record["raw"],
                "host": record["host"],
                "year_or_scope": years if years else record["scope"],
                "source_file": record["source_file"],
                "location": record["location"],
                "normalization": record["normalization"],
                "reason": record["reason"],
                "evidence_ref": record["evidence_ref"],
                "verdict_id": record["verdict_id"],
                "source_id": record["source_id"],
                "source_version": record["source_version"],
                "evidence": record["evidence"],
                "state": record["state"],
            }
        )
    exclusions.sort(key=lambda record: record["evidence_ref"])
    files["exclusions.jsonl"] = _jsonl(exclusions)

    original_total = sum(
        (Decimal(row["original_eed"]) for row in annual_rows if row["ledger"] == "A"),
        Decimal("0"),
    )
    current_total = sum(
        (
            Decimal(row["original_eed"])
            for row in annual_rows
            if row["ledger"] == "A" and row["state"] == "current"
        ),
        Decimal("0"),
    )
    entries = [
        {
            "host": row["host"],
            "year": row["year"],
            "ledger": row["ledger"],
            "state": row["state"],
            "first_weight": row["original_weight"],
            "first_eed": row["original_eed"],
            "first_published_at": row["first_published_at"],
            "first_revision": row["first_revision"],
            "attribution": row["attribution"],
            "evidence_version": row["evidence_version"],
        }
        for row in annual_rows
    ]
    eed_summary = {
        "model": {"name": MODEL_NAME, "sha256": model_digest()},
        "original_eed_total": format(original_total, "f"),
        "current_eed_total": format(current_total, "f"),
        "isolated_eed": format(original_total - current_total, "f"),
        "accepted_a_records": sum(row["ledger"] == "A" for row in annual_rows),
        "frozen_b_records": sum(row["ledger"] == "B" for row in annual_rows),
        "entries": entries,
    }
    files["eed_summary.json"] = _json(eed_summary)

    revisions = sorted(
        {row["first_revision"] for row in annual_rows}
        | {row["revision"] for row in data["evidence"]}
    )
    manifest = {
        "schema": "creeperman.snapshot.v1",
        "status": "generated",
        "submitted": False,
        "revision": max(revisions, default=0),
        "revisions": revisions,
        "model": {
            "name": MODEL_NAME,
            "sha256": model_digest(),
            "weight": "eng perc_of_tld / 100, right-most TLD, Decimal",
        },
        "first_publications": entries,
        "counts": {
            "annual_keys": len(annual_rows),
            "annual_evidence": len(annual_evidence),
            "active_candidates": len(active_hosts),
            "exclusions": len(exclusions),
        },
        "files": {
            path: {
                "sha256": hashlib.sha256(content.encode("utf-8")).hexdigest(),
                "bytes": len(content.encode("utf-8")),
            }
            for path, content in sorted(files.items())
        },
    }
    files["manifest.json"] = _json(manifest)
    return files


def export_snapshot(db_path: str | Path, out_dir: str | Path) -> dict[str, Any]:
    data = _read_database(db_path)
    files = _snapshot_files(data)
    destination = Path(out_dir)
    destination.mkdir(parents=True, exist_ok=True)
    (destination / "extended_years").mkdir(parents=True, exist_ok=True)
    for relative, content in files.items():
        path = destination / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content.encode("utf-8"))
    # Generation is not complete until every artifact, including the manifest, re-reads exactly.
    for relative, content in files.items():
        actual = (destination / relative).read_bytes()
        if actual != content.encode("utf-8"):
            raise OSError(f"export read-back mismatch: {relative}")
    return {
        "status": "generated",
        "submitted": False,
        "out_dir": str(destination),
        "read_back": True,
        "files": sorted(files),
        "manifest": json.loads(files["manifest.json"]),
        "eed_summary": json.loads(files["eed_summary.json"]),
    }


def _read_json(path: Path, differences: list[dict[str, Any]]) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        differences.append({"path": path.name, "error": str(error)})
        return None


def _read_jsonl(path: Path, differences: list[dict[str, Any]]) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
    try:
        lines = path.read_text(encoding="utf-8").splitlines()
    except (OSError, UnicodeError) as error:
        differences.append({"path": path.name, "error": str(error)})
        return records
    for number, line in enumerate(lines, 1):
        try:
            value = json.loads(line)
            if not isinstance(value, dict):
                raise ValueError("JSONL record is not an object")
            records.append(value)
        except (json.JSONDecodeError, ValueError) as error:
            differences.append({"path": path.name, "line": number, "error": str(error)})
    return records


def replay(db_path: str | Path, frozen_dir: str | Path) -> dict[str, Any]:
    """Read-only semantic and byte replay. Differences are reported, never repaired."""
    data = _read_database(db_path)
    expected = _snapshot_files(data)
    root = Path(frozen_dir)
    differences: list[dict[str, Any]] = []

    for relative, content in sorted(expected.items()):
        path = root / relative
        try:
            actual = path.read_bytes()
        except OSError as error:
            differences.append({"path": relative, "error": str(error)})
            continue
        wanted = content.encode("utf-8")
        if actual != wanted:
            differences.append(
                {
                    "path": relative,
                    "difference": "content",
                    "expected_sha256": hashlib.sha256(wanted).hexdigest(),
                    "actual_sha256": hashlib.sha256(actual).hexdigest(),
                }
            )
    if root.exists():
        for path in sorted(item for item in root.rglob("*") if item.is_file()):
            relative = path.relative_to(root).as_posix()
            if relative not in expected:
                differences.append({"path": relative, "difference": "unexpected_file"})

    manifest = _read_json(root / "manifest.json", differences)
    if isinstance(manifest, dict):
        if manifest.get("status") != "generated" or manifest.get("submitted") is not False:
            differences.append({"path": "manifest.json", "field": "status", "actual": manifest.get("status")})
        if manifest.get("model", {}).get("sha256") != model_digest():
            differences.append({"path": "manifest.json", "field": "model.sha256"})

    records = _read_jsonl(root / "evidence.jsonl", differences)
    grouped: dict[tuple[str, int], list[dict[str, Any]]] = {}
    for record in records:
        host, year = record.get("host"), record.get("year")
        if isinstance(host, str) and type(year) is int:
            grouped.setdefault((host, year), []).append(record)
    evidence_by_ref = {row["evidence_ref"]: row for row in data["evidence"]}

    for annual in data["annual"]:
        key = (annual["host"], annual["year"])
        year = annual["year"]
        relative = f"{year}.txt" if year in CORE_YEARS else f"extended_years/{year}.txt"
        try:
            hosts = set((root / relative).read_text(encoding="utf-8").splitlines())
        except (OSError, UnicodeError):
            hosts = set()
        should_be_present = annual["state"] == "current"
        if (annual["host"] in hosts) != should_be_present:
            differences.append(
                {
                    "key": {"host": annual["host"], "year": year},
                    "field": "annual_membership",
                    "expected": should_be_present,
                }
            )
        matching = [
            record
            for record in grouped.get(key, [])
            if record.get("evidence_ref") == annual["original_evidence_ref"]
        ]
        if not matching:
            differences.append(
                {"key": {"host": annual["host"], "year": year}, "field": "original_evidence", "actual": "missing"}
            )
            continue
        record = matching[0]
        original = evidence_by_ref[annual["original_evidence_ref"]]
        source = _loaded(original, "source_json")
        expected_fields = {
            "source_file": original["source_file"],
            "source_id": source["id"],
            "source_version": source["version"],
            "location": _loaded(original, "location_json"),
            "year": year,
            "first_weight": annual["original_weight"],
            "first_eed": annual["original_eed"],
            "evidence_version": original["evidence_version"],
            "first_published_at": annual["first_published_at"],
        }
        for field, wanted in expected_fields.items():
            if record.get(field) != wanted:
                differences.append(
                    {
                        "key": {"host": annual["host"], "year": year},
                        "field": field,
                        "expected": wanted,
                        "actual": record.get(field),
                    }
                )
    known_keys = {(row["host"], row["year"]) for row in data["annual"]}
    for key in sorted(set(grouped) - known_keys):
        differences.append({"key": {"host": key[0], "year": key[1]}, "field": "unknown_annual_key"})

    summary = _read_json(root / "eed_summary.json", differences)
    if isinstance(summary, dict):
        wanted_summary = json.loads(expected["eed_summary.json"])
        for field in ("original_eed_total", "current_eed_total", "isolated_eed"):
            if summary.get(field) != wanted_summary[field]:
                differences.append(
                    {
                        "path": "eed_summary.json",
                        "field": field,
                        "expected": wanted_summary[field],
                        "actual": summary.get(field),
                    }
                )

    # Parse the remaining required artifacts even when their byte comparison already failed.
    _read_jsonl(root / "candidate_evidence.jsonl", differences)
    _read_jsonl(root / "common_crawl_review.jsonl", differences)
    _read_jsonl(root / "exclusions.jsonl", differences)
    for year in CORE_YEARS:
        try:
            (root / f"{year}.txt").read_text(encoding="utf-8")
        except (OSError, UnicodeError) as error:
            if not any(item.get("path") == f"{year}.txt" for item in differences):
                differences.append({"path": f"{year}.txt", "error": str(error)})

    return {
        "ok": not differences,
        "status": "verified" if not differences else "differences",
        "differences": differences,
        "checked": {
            "annual_keys": len(data["annual"]),
            "evidence_records": len(records),
            "files": len(expected),
            "requests": len(data["requests"]),
        },
    }
