"""Stage local competition records and their provenance without touching settlement."""
from collections import Counter
from contextlib import closing
from copy import deepcopy
from decimal import Decimal
import hashlib
from pathlib import Path
import re
import sqlite3
import tempfile
from urllib.parse import urlsplit

from .baseline_index import BaselineIndex
from .core import YEARS, audit_binding, canonical, host, jsonl, sha, url_host, weights, write_json
from .source_candidates import common_source_url
from .source_review import ReviewContext, _config, _integrity


def _source_excluded(row):
    for field in ("origin_family", "source_id", "provider", "discovery_origin"):
        value = re.sub(r"[^a-z0-9]", "", str(row.get(field, "")).lower())
        if "commoncrawl" in value or value.startswith("ccmain"):
            return True
    for field in ("source_url", "archive_url", "request_url"):
        value = row.get(field)
        if isinstance(value, str):
            try:
                if common_source_url(urlsplit(value)):
                    return True
            except ValueError:
                continue
    return False


def _reference_issue(row, *, originals=None, root=None):
    """Validate a declared reference, and local bytes whenever an original path was supplied."""
    ref = row.get("source_ref")
    if ref is not None and (not isinstance(ref, dict) or ref.get("sha256") != row.get("source_sha256")):
        return "original_reference_mismatch"
    if not (ref or row.get("source_path") or row.get("source_url") or row.get("original_location")):
        return "original_reference_required"
    if row.get("source_path") and root is not None:
        try:
            source = (root / row["source_path"]).resolve()
            if source not in originals:
                originals[source] = sha(source)
            if originals[source] != row["source_sha256"]:
                return "original_material_changed"
        except (OSError, ValueError, TypeError):
            return "original_material_missing"
    return None


def _classify(row, authority, tlds, *, policy_sha256=None, replay=None, originals=None, root=None):
    if _source_excluded(row):
        return "excluded", "common_crawl_corpus_excluded"
    hostname, year = row.get("hostname"), row.get("year")
    if year is not None and (type(year) is not int or not 1 <= year <= 9999):
        return "excluded", "invalid_target_year"
    if reason := _integrity(hostname, year, tlds):
        return ("candidate" if reason == "predates_tld_delegation" else "excluded"), reason
    # A standalone station overlay can run on an older review runtime.
    from .d140.directory_pattern import predates_delegation
    if predates_delegation(hostname, year):
        return "candidate", "predates_tld_delegation"
    if row.get("original_url"):
        try:
            if url_host(row["original_url"]) != hostname:
                return "excluded", "exact_hostname_mismatch"
        except (TypeError, ValueError, AttributeError):
            return "excluded", "invalid_original_url"
    evidence = row.get("evidence")
    if (row.get("year_evidence_for_target") is False
            or isinstance(evidence, dict) and evidence.get("year_evidence_for_target") is False):
        return "candidate", "target_year_evidence_missing"
    if row.get("validation_status") != "verified_web_year":
        return "candidate", "website_year_review_required"
    if row.get("authority") != authority:
        return "candidate", "review_authority_mismatch"
    if policy_sha256 is not None:
        if not row.get("review_policy_sha256"):
            return "candidate", "review_policy_fingerprint_required"
        if row["review_policy_sha256"] != policy_sha256:
            return "candidate", "review_policy_mismatch"
    if year is None or not all(row.get(k) for k in ("reviewer", "rule_version", "reason", "evidence_id")):
        return "candidate", "incomplete_review_decision"
    if policy_sha256 is not None and getattr(tlds, "rule_version", None) and row["rule_version"] != tlds.rule_version:
        return "candidate", "review_rule_version_mismatch"
    if row.get("evidence_type") == "archive_replay":
        from .competition_replay import valid_locator
        if not valid_locator(row):
            return "candidate", "invalid_archive_replay_locator"
        if replay is None:
            return "candidate", "archive_replay_assets_required"
        if reason := replay.reason(row):
            return ("excluded" if reason == "common_crawl_corpus_excluded" else "candidate"), reason
        located = True
    else:
        located = (row.get("evidence_type") in {"historical_directory", "historical_graph",
                    "original_archive_record", "reviewed_original_material"}
                   and row.get("record_locator") and row.get("date_semantics")
                   and re.fullmatch(r"[0-9a-f]{64}", str(row.get("source_sha256", ""))))
        if (located and policy_sha256 is not None
                and (reason := _reference_issue(row, originals=originals, root=root))):
            return "candidate", reason
    if not located:
        return "candidate", "missing_qualified_evidence_locator"
    return ("main" if year in YEARS else "extended"), None


def _quarantine(path, fingerprints, *, policy_sha256=None):
    """A frozen reconciliation covers exactly one immutable ledger, never a blend."""
    if path is None:
        return None, {}, {}
    from .d140.common import decode
    digest = sha(path)
    report = decode(path.read_bytes())
    if len(fingerprints) != 1 or report.get("ledger_sha256") != next(iter(fingerprints.values())):
        raise ValueError("quarantine ledger mismatch")
    if policy_sha256 is not None and report.get("policy_sha256") != policy_sha256:
        raise ValueError("quarantine review policy mismatch")
    held, locations = {}, {}
    if not isinstance(report.get("quarantine"), list):
        raise ValueError("invalid quarantine list")
    for item in report["quarantine"]:
        if not isinstance(item, dict):
            raise ValueError("invalid quarantine row")
        hostname, year, reasons = item.get("host"), item.get("year"), item.get("reasons")
        if (not isinstance(hostname, str) or host(hostname, candidate=False) != hostname
                or type(year) is not int or not 1 <= year <= 9999 or not isinstance(reasons, list)
                or not reasons or not all(isinstance(s, str) and s.strip() for s in reasons)):
            raise ValueError("invalid quarantine identity or reasons")
        held.setdefault((hostname, year), set()).update(reasons)
        locations.setdefault((hostname, year), []).append(item)
    return digest, held, locations


def export(inputs, baseline, audit, model, out, *, baseline_index=None, accepted=None, review_config=None,
           db_path=None, store=None, quarantine_path=None):
    """Export reviewed records outside frozen B and retain every routing decision.

    Extension years have no comparison baseline in this interface. Their distinct
    host-year counts and gross weights are reported with null net increment.
    An optional existing source-review config supplies the same dated historical
    TLD policy used by the reviewer; the default remains the pinned IANA list.
    When supplied, every decision must carry the matching full review-policy
    fingerprint. Missing or different bindings remain in the candidate lane;
    default exports still support legacy decisions without that fingerprint.
    Archive replay decisions always require the catalog and original objects.
    A quarantine report applies only to its exact input ledger.
    """
    from .competition_replay import ReplayAudit
    if out.exists():
        raise FileExistsError(out)
    authority, baseline_rows = audit_binding(audit, model)
    if baseline.name != authority["baseline_id"]:
        raise ValueError("baseline name mismatch")
    config_path = Path(review_config).resolve() if review_config is not None and not isinstance(review_config, dict) else None
    config_sha256 = sha(config_path) if config_path is not None else None
    node, config_root, diagnostics = _config(review_config)
    if diagnostics:
        raise ValueError("; ".join(diagnostics))
    if config_path is not None and sha(config_path) != config_sha256:
        raise ValueError("review config changed while loading")
    # Reuse the review policy compiler without opening another baseline index
    # or scanning A. A caller's mutable config cannot change this export's policy.
    node = deepcopy(node)
    weight = weights(model)
    fingerprints = {path: sha(path) for path in inputs}
    accepted_sha = sha(accepted) if accepted is not None else None
    if not fingerprints:
        raise ValueError("at least one input is required")
    quarantine_path = Path(quarantine_path) if quarantine_path is not None else None
    out.parent.mkdir(parents=True, exist_ok=True)
    counts, overlaps, accepted_overlaps = Counter(), Counter(), Counter()
    cache = baseline_index if baseline_index is not None else out.parent / ".creeperman-cache" / "baseline"
    with tempfile.TemporaryDirectory(dir=out.parent, prefix=".competition-") as tmp, closing(
            ReviewContext({**node, "baseline": None}, config_root, Path(tmp) / "review-policy")) as tlds:
        if not tlds.tlds or "invalid source_review config" in tlds.diagnostics:
            raise ValueError("hostname review policy unavailable: " + "; ".join(tlds.diagnostics))
        if any(item.startswith("authority_unavailable") for item in tlds.diagnostics):
            raise ValueError("review config authority unavailable: " + "; ".join(tlds.diagnostics))
        if tlds.binding is not None and tlds.binding != authority:
            raise ValueError("review config authority mismatch")
        policy_sha256 = tlds.policy_sha256 if review_config is not None else None
        quarantine_sha, held, locations = _quarantine(quarantine_path, fingerprints, policy_sha256=policy_sha256)
        matched, originals = set(), {}
        stage = Path(tmp) / "export"
        for directory in ("main", "extended_years", "candidate", "evidence"):
            (stage / directory).mkdir(parents=True)
        with closing(sqlite3.connect(Path(tmp) / "keys.sqlite")) as db, BaselineIndex(
                baseline, baseline_rows, cache) as index, closing(
                ReplayAudit(Path(tmp) / "replayed.sqlite", db_path, store)) as replay:
            db.execute("CREATE TABLE keys (year INTEGER, host TEXT, PRIMARY KEY(year,host)) WITHOUT ROWID")
            db.execute("CREATE INDEX keys_host ON keys(host)")
            db.execute("CREATE TABLE accepted (year INTEGER, host TEXT, PRIMARY KEY(host,year)) WITHOUT ROWID")
            db.execute("CREATE TABLE leads (host TEXT PRIMARY KEY) WITHOUT ROWID")
            if accepted is not None:
                for line, row in jsonl(accepted):
                    # A supplies accepted membership. Historic provenance fields
                    # need not match the review contract for new annual proposals.
                    if not isinstance(row, dict):
                        raise ValueError(f"invalid accepted record at line {line}")
                    hostname, year = row.get("hostname"), row.get("year")
                    try:
                        canonical_hostname = isinstance(hostname, str) and host(hostname, candidate=False) == hostname
                    except ValueError:
                        canonical_hostname = False
                    if (not canonical_hostname or type(year) is not int or not 1 <= year <= 9999
                            or row.get("authority") != authority["id"]
                            or row.get("validation_status") != "verified_web_year"):
                        raise ValueError(f"invalid accepted record at line {line}")
                    db.execute("INSERT OR IGNORE INTO accepted VALUES (?,?)", (year, hostname))
            with (stage / "evidence" / "records.jsonl").open("wb") as evidence, (
                    stage / "extended_years" / "evidence.jsonl").open("wb") as extended, (
                    stage / "candidate" / "records.jsonl").open("wb") as candidate:
                for seq, (path, fingerprint) in enumerate(fingerprints.items(), 1):
                    for line, row in jsonl(path):
                        if not isinstance(row, dict):
                            raise ValueError(f"input {seq} line {line} is not an object")
                        lane, reason = _classify(row, authority["id"], tlds, policy_sha256=policy_sha256, replay=replay,
                                                 originals=originals, root=path.parent)
                        key = row.get("hostname"), row.get("year")
                        holds = held.get(key) if held and isinstance(key[0], str) and type(key[1]) is int else None
                        if holds:
                            record_sha = hashlib.sha256(canonical(row)).hexdigest()
                            if any(q.get("record_sha256", record_sha) != record_sha for q in locations[key]):
                                raise ValueError("quarantine decision mismatch")
                            matched.add(key)
                        if holds and lane in {"main", "extended"}:
                            lane, reason = "candidate", "frozen_reconciliation_quarantine"
                        if lane == "main" and index.contains(row["year"], row["hostname"]):
                            overlaps[row["year"]] += 1
                            lane, reason = "evidence", "present_in_core_baseline"
                        if lane in {"main", "extended"} and db.execute(
                                "SELECT 1 FROM accepted WHERE host=? AND year=?",
                                (row["hostname"], row["year"])).fetchone():
                            accepted_overlaps[row["year"]] += 1
                            lane, reason = "evidence", "present_in_accepted_ledger"
                        if lane in {"main", "extended"}:
                            db.execute("INSERT OR IGNORE INTO keys VALUES (?,?)", (row["year"], row["hostname"]))
                        raw = canonical({"input": seq, "input_sha256": fingerprint, "input_line": line,
                                         "lane": lane, "reason": reason, "record": row,
                                         **({"quarantine_reasons": sorted(holds),
                                             "quarantine_locations": locations[key]} if holds else {})})
                        evidence.write(raw)
                        if lane == "extended":
                            extended.write(raw)
                        elif lane == "candidate":
                            candidate.write(raw)
                            db.execute("INSERT OR IGNORE INTO leads VALUES (?)", (row["hostname"],))
                        counts[lane] += 1
            candidate_counts = Counter()
            with (stage / "candidate" / "hostnames.txt").open("w", encoding="ascii", newline="\n") as f:
                for hostname, known in db.execute("""
                    SELECT leads.host, EXISTS(SELECT 1 FROM keys WHERE keys.host=leads.host)
                        OR EXISTS(SELECT 1 FROM accepted WHERE accepted.host=leads.host)
                    FROM leads ORDER BY leads.host
                """):
                    if known:
                        candidate_counts["known_in_reviewed_input_or_accepted"] += 1
                    elif any(index.contains(year, hostname) for year in YEARS):
                        candidate_counts["known_in_core_baseline"] += 1
                    else:
                        f.write(hostname + "\n")
                        candidate_counts["listed"] += 1
            by_year = {}
            years = sorted(set(YEARS) | {y for y, in db.execute("SELECT DISTINCT year FROM keys")})
            for year in years:
                core = year in YEARS
                count, eed = 0, Decimal(0)
                with (stage / ("main" if core else "extended_years") / f"{year:04}.txt").open("w", encoding="ascii", newline="\n") as f:
                    for hostname, in db.execute("SELECT host FROM keys WHERE year=? ORDER BY host", (year,)):
                        f.write(hostname + "\n")
                        count += 1
                        eed += weight.get(hostname.rsplit(".", 1)[-1], Decimal(0))
                by_year[str(year)] = {"host_years": count, "listed_eed": str(eed),
                                      "core_baseline_overlap_records": overlaps[year] if core else None,
                                       "accepted_overlap_records": accepted_overlaps[year] if accepted is not None else None,
                                      "local_net_eed": str(eed) if core else None}
        if matched != held.keys():
            raise ValueError("quarantine key absent from ledger")
        if any(sha(path) != digest for path, digest in originals.items()):
            raise ValueError("original material changed during export")
        if (any(sha(path) != digest for path, digest in fingerprints.items())
                or accepted is not None and sha(accepted) != accepted_sha):
            raise ValueError("input ledger changed during export")
        if quarantine_path is not None and sha(quarantine_path) != quarantine_sha:
            raise ValueError("quarantine report changed during export")
        if audit_binding(audit, model)[0] != authority:
            raise ValueError("competition authority changed during export")
        if not tlds.unchanged() or config_path is not None and sha(config_path) != config_sha256:
            raise ValueError("review policy changed during export")
        report = {"schema": "competition-working-export-v1", "authority": authority,
                  "input_sha256": list(fingerprints.values()), "tld_snapshot_sha256": tlds.policy["tlds"]["sha256"],
                  "hostname_policy": {key: tlds.policy[key] for key in ("tlds", "historical_tlds")},
                  "review_policy_sha256": tlds.policy_sha256, "review_config_sha256": config_sha256,
                  "hostname_policy_diagnostics": tlds.diagnostics,
                  "route_counts": dict(counts), "by_year": by_year,
                  "quarantine_sha256": quarantine_sha, "quarantine_keys": len(held),
                  "accepted_sha256": accepted_sha,
                  "candidate_hostnames": {key: candidate_counts[key] for key in (
                      "listed", "known_in_core_baseline", "known_in_reviewed_input_or_accepted")},
                  "extended_baseline_comparison": "unavailable",
                  "files": {path.relative_to(stage).as_posix(): sha(path)
                            for path in sorted(stage.rglob("*")) if path.is_file()}}
        write_json(stage / "report.json", report)
        stage.rename(out)
    return report
