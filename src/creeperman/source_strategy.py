"""Run a source-first screening pass over a retained CDX or CDXJ shard."""

from contextlib import closing
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from .core import YEARS, audit_binding, canonical, host, jsonl, sha, weights
from .parquet_difference import load_reviewed, load_target_hits
from .source_candidates import common_source_url
from .source_frontier import safe_url
from .source_precheck import new_output
from .sources import records

HTML = {"text/html", "application/xhtml+xml"}
PRIORITY = ("page_capture", "missing_response_fields", "redirect", "other")


def _root(hostname, roots):
    while hostname:
        if hostname in roots:
            return hostname
        hostname = hostname.partition(".")[2]
    return None


def _capture_class(row):
    status = str(row["capture_status"] or "").strip()
    mime = str(row["capture_mimetype"] or "").partition(";")[0].strip().lower()
    if status in ("200", "", "-"):
        if status == "200" and mime in HTML:
            return "page_capture"
        if mime in HTML | {"", "-"}:
            return "missing_response_fields"
    if len(status) == 3 and status.isdigit() and status.startswith("3"):
        return "redirect"
    return "other"


def _scan(path, fmt, roots, years, db, rejected):
    import pyarrow as pa

    rows, parsed, in_scope, rejected_count = [], 0, 0, 0
    for line, row, error in records(path, fmt):
        if error is not None:
            rejected.write(canonical({"line": line, "reason": error}))
            rejected_count += 1
            continue
        parsed += 1
        if row["observed_year"] not in years or common_source_url(urlsplit(row["original_url"])):
            continue
        cohort = _root(row["hostname"], roots)
        if cohort is None:
            continue
        kind = _capture_class(row)
        rows.append({"year": row["observed_year"], "hostname": row["hostname"], "cohort": cohort,
                     "priority": PRIORITY.index(kind), "line": line})
        in_scope += 1
        if len(rows) == 8192:
            db.from_arrow(pa.Table.from_pylist(rows)).insert_into("captures")
            rows.clear()
    if rows:
        db.from_arrow(pa.Table.from_pylist(rows)).insert_into("captures")
    return {"parsed_rows": parsed, "in_scope_rows": in_scope, "malformed_rows": rejected_count}


def _summarize(db, roots, years, model_weights):
    groups = {(root, year): {"platform": root, "year": year, "exact_hosts": 0, "baseline_hits": 0,
                             "already_reviewed": 0, "residual_hosts": 0,
                             "capture_classes": dict.fromkeys(PRIORITY, 0),
                             "capture_weight": dict.fromkeys(PRIORITY, Decimal(0))}
              for root in roots for year in years}
    cursor = db.execute("""SELECT k.cohort,k.year,k.priority,
        h.hostname IS NOT NULL AS baseline_hit, a.hostname IS NOT NULL AS reviewed,
        split_part(k.hostname,'.',-1) AS tld, count(*)
        FROM chosen k LEFT JOIN hits h USING(year,hostname) LEFT JOIN reviewed a USING(year,hostname)
        GROUP BY ALL""")
    for root, year, priority, baseline_hit, reviewed, tld, count in cursor.fetchall():
        group = groups[root, year]
        group["exact_hosts"] += count
        if baseline_hit:
            group["baseline_hits"] += count
        elif reviewed:
            group["already_reviewed"] += count
        else:
            group["residual_hosts"] += count
            group["capture_classes"][PRIORITY[priority]] += count
            group["capture_weight"][PRIORITY[priority]] += count * model_weights.get(tld, Decimal(0))
    ordered = sorted(groups.values(), key=lambda g: (
        -g["capture_weight"]["page_capture"], -g["capture_weight"]["missing_response_fields"],
        -g["capture_weight"]["redirect"], g["platform"], g["year"]))
    for group in ordered:
        group["capture_weight"] = {kind: str(value) for kind, value in group["capture_weight"].items()}
    return ordered


def _retain_prior_decisions(db, decisions, index_sha, expected_index_sha, authority):
    if decisions is None:
        if expected_index_sha is not None:
            raise ValueError("a prior-decisions file is required for the supplied index digest")
        return None, 0
    if expected_index_sha != index_sha:
        raise ValueError("prior decisions must bind the exact retained index SHA-256")
    content_sha = sha(decisions)
    blocked = set()
    for line, row in jsonl(decisions):
        hostname, year = row["hostname"], row["year"]
        if row.get("authority") != authority or host(hostname) != hostname or year not in YEARS:
            raise ValueError(f"prior decision {line} has an incompatible host, year, or authority")
        if row.get("validation_status") in ("pending_review", "needs_additional_evidence", "excluded"):
            blocked.add((year, hostname))
    if sha(decisions) != content_sha:
        raise ValueError("prior decisions changed during source screening")
    if not blocked:
        return content_sha, 0
    db.execute("CREATE TEMP TABLE prior_pending(year INTEGER,hostname VARCHAR)")
    db.executemany("INSERT INTO prior_pending VALUES (?,?)", sorted(blocked))
    dropped = db.execute("""UPDATE chosen k SET priority=3 FROM prior_pending d
        WHERE k.year=d.year AND k.hostname=d.hostname AND k.priority=0
        AND NOT EXISTS (SELECT 1 FROM hits h WHERE h.year=k.year AND h.hostname=k.hostname)
        AND NOT EXISTS (SELECT 1 FROM reviewed a WHERE a.year=k.year AND a.hostname=k.hostname)
        RETURNING k.hostname""").fetchall()
    return content_sha, len(dropped)


def run(path, fmt, *, source_url, roots, years, baseline, reviewed, audit, model, out, baseline_index=None,
        prior_decisions=None, prior_decisions_index_sha256=None):
    """Screen exact observed host-years and export representative original rows.

    A local file is a retained shard; its EOF says nothing about completeness
    of the custodian's platform-year inventory. Results are review inputs.
    """
    import duckdb

    path, out = Path(path), Path(out)
    roots, years = {host(root) for root in roots}, set(years)
    if fmt not in ("cdx", "cdxj") or not roots or not years or not years <= set(YEARS):
        raise ValueError("explicit capture format, platform and core years are required")
    if (not safe_url(source_url) or urlsplit(source_url).scheme not in ("http", "https")
            or common_source_url(urlsplit(source_url))):
        raise ValueError("public index source URL is required")
    if any(common_source_url(urlsplit("https://" + root)) for root in roots):
        raise ValueError("excluded crawl corpus")
    authority, annual = audit_binding(audit, model)
    original_sha = sha(path)
    with new_output(out) as stage, TemporaryDirectory(dir=stage.parent) as tmp:
        db_path = Path(tmp) / "strategy.duckdb"
        with closing(duckdb.connect(str(db_path))) as db:
            db.execute("SET memory_limit='450MB'")
            db.execute("SET threads=2")
            db.execute("CREATE TABLE captures(year INTEGER,hostname VARCHAR,cohort VARCHAR,priority INTEGER,line BIGINT)")
            with (stage / "rejected.jsonl").open("wb") as rejected:
                counts = _scan(path, fmt, roots, years, db, rejected)
            db.execute("""CREATE TABLE chosen AS SELECT year,hostname,cohort,min(priority) AS priority,
                arg_min(line, (priority,line)) AS line FROM captures GROUP BY year,hostname,cohort""")
            db.execute("DROP TABLE captures")
            db.execute("CREATE VIEW targets AS SELECT year,hostname FROM chosen")
            db.execute("CREATE TEMP TABLE reviewed_raw(year INTEGER,hostname VARCHAR)")
            reviewed_sha = load_reviewed(db, reviewed, authority["id"])
            db.execute("CREATE TEMP TABLE hits(year INTEGER,hostname VARCHAR)")
            load_target_hits(db, baseline, annual, baseline_index)
            decisions_sha, retained_pending = _retain_prior_decisions(
                db, prior_decisions, original_sha, prior_decisions_index_sha256, authority["id"])
            cohorts = _summarize(db, roots, years, weights(model))
            selected = db.execute("""SELECT k.line,k.cohort,k.priority FROM chosen k
                ANTI JOIN hits USING(year,hostname) ANTI JOIN reviewed USING(year,hostname)
                WHERE k.priority < 3 ORDER BY k.line""")
            with (stage / "review-input.jsonl").open("wb") as stream:
                wanted = selected.fetchone()
                emitted = 0
                if wanted:
                    for line, row, error in records(path, fmt):
                        if wanted is None:
                            break
                        if line != wanted[0]:
                            continue
                        if error is not None:
                            raise ValueError("selected index row became unreadable")
                        stream.write(canonical({**row, "source_sha256": original_sha,
                            "source_url": source_url, "source_platform": wanted[1], "screening_class": PRIORITY[wanted[2]]}))
                        emitted += 1
                        wanted = selected.fetchone()
                if wanted is not None:
                    raise ValueError("selected index row was not found")
            with (stage / "annual-frame.jsonl").open("wb") as stream:
                followup_count = 0
                for cohort in cohorts:
                    missing = cohort["capture_classes"]["missing_response_fields"]
                    redirects = cohort["capture_classes"]["redirect"]
                    if not (missing or redirects):
                        continue
                    cursor = db.execute("""SELECT k.hostname,k.year,k.line,k.priority FROM chosen k
                        ANTI JOIN hits USING(year,hostname) ANTI JOIN reviewed USING(year,hostname)
                        WHERE k.cohort=? AND k.year=? AND k.priority IN (1,2)
                        ORDER BY k.priority,k.hostname""", (cohort["platform"], cohort["year"]))
                    while chunk := cursor.fetchmany(8192):
                        for hostname, year, line, priority in chunk:
                            stream.write(canonical({"hostname": hostname, "year": year,
                                "baseline_mask": 0, "local_qualified_mask": 0,
                                "membership_scope": "target_year", "source_sha256": original_sha,
                                "source_locator": f"{source_url} CDX source {original_sha} line {line}",
                                "screening_class": PRIORITY[priority]}))
                        followup_count += len(chunk)
        if sha(path) != original_sha or sha(reviewed) != reviewed_sha:
            raise ValueError("input changed during source screening")
        report = {"schema": "source-strategy-index-v1", "authority": authority["id"], "input_sha256": original_sha,
                  "source_url": source_url, "reviewed_sha256": reviewed_sha, "observed_scope": "retained_shard",
                  "provider_inventory_complete": None, "qualified_new_eed": None, "network_requests": 0,
                  "prior_decisions_sha256": decisions_sha, "previously_deferred_page_captures": retained_pending,
                  "review_input_rows": emitted, "annual_frame_keys": followup_count, **counts, "cohorts": cohorts,
                  "outputs": {name: sha(stage / name) for name in ("review-input.jsonl", "annual-frame.jsonl", "rejected.jsonl")}}
        (stage / "report.json").write_bytes(canonical(report))
    return report


def arguments(parser):
    parser.add_argument("--index", type=Path, required=True)
    parser.add_argument("--source-url", required=True)
    parser.add_argument("--format", choices=("cdx", "cdxj"), required=True)
    parser.add_argument("--platform", action="append", required=True)
    parser.add_argument("--year", type=int, action="append", choices=YEARS, required=True)
    for name in ("baseline", "reviewed", "audit", "model", "out"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--baseline-index", type=Path)
    parser.add_argument("--prior-decisions", type=Path,
                        help="prior adjudication of this retained shard")
    parser.add_argument("--prior-decisions-index-sha256",
                        help="exact digest of the CDX shard previously adjudicated")


def execute(args):
    return run(args.index, args.format, source_url=args.source_url, roots=args.platform, years=args.year, baseline=args.baseline,
               reviewed=args.reviewed, audit=args.audit, model=args.model, out=args.out,
               baseline_index=args.baseline_index, prior_decisions=args.prior_decisions,
               prior_decisions_index_sha256=args.prior_decisions_index_sha256)
