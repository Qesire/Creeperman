"""Group an immutable review export for navigation. Row decisions belong to settlement."""
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3
import tempfile

from .core import canonical, host, url_host
from .store import publish_new_file


def group_key(row):
    original = row.get("original_url") or row.get("actual_original") or row.get("original")
    declared = row.get("hostname")
    hostname = None
    flags = row.get("quality_flags") or []
    if not isinstance(flags, list) or any(not isinstance(flag, str) for flag in flags):
        raise ValueError("expected a list of quality flags")
    issues = list(flags)
    if original or declared:
        try:
            hostname = url_host(original) if original else host(declared)
            if declared and hostname != host(declared):
                issues.append("original_hostname_mismatch")
        except (TypeError, ValueError, AttributeError):
            issues.append("invalid_hostname")
    else:
        issues.append("missing_hostname")

    year = row.get("year", row.get("observed_year"))
    if year is None:
        issues.append("unresolved_year")
    for field in ("query_incomplete_reason", "reason", "error"):
        if row.get(field):
            issues.append(str(row[field]))
    ref = row.get("source_ref") or row.get("response_ref") or {}
    source_sha = ref.get("sha256") or row.get("source_sha256")
    if not source_sha:
        issues.append("missing_source_ref")
    elif row.get("source_sha256") and row["source_sha256"] != source_sha:
        issues.append("source_digest_mismatch")
    return {
        "authority": row.get("authority"), "provider": row.get("provider"),
        "source_id": row.get("source_id"), "origin_family": row.get("origin_family"),
        "source_binding": row.get("source_binding"), "source_sha256": source_sha,
        "hostname": hostname, "year": year,
        "evidence_type": row.get("review_evidence_type") or row.get("kind"),
        "validation_status": row.get("validation_status"), "record_state": row.get("state"),
        "capture_status": row.get("capture_status"), "capture_mimetype": row.get("capture_mimetype"),
        "date_semantics": row.get("date_semantics"), "graph_role": row.get("graph_role"),
        "query_scope_complete": row.get("query_scope_complete"), "issues": sorted(set(issues)),
    }


def _platform_key(exact_json, domains):
    exact = json.loads(exact_json)
    suffix = exact["hostname"] or ""
    while suffix and suffix not in domains:
        _, _, suffix = suffix.partition(".")
    if not suffix:
        return None
    coarse = dict(exact, platform_domain=suffix)
    del coarse["hostname"], coarse["source_sha256"]
    if coarse["provider"] or coarse["origin_family"]:
        del coarse["source_id"]
    return canonical(coarse).decode().rstrip("\n")


def group_review_export(source, out, *, platform_domains=()):
    """Write group sizes and 1-based physical source lines, bounded in memory."""
    source, out = Path(source), Path(out)
    domains = {host(name.strip().removesuffix("."), candidate=False) for name in platform_domains}
    if out.exists():
        raise FileExistsError(out)
    out.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    physical = records = 0
    with tempfile.TemporaryDirectory(prefix=".review-groups-", dir=out.parent) as temp:
        stage = Path(temp) / "groups.jsonl"
        with closing(sqlite3.connect(Path(temp) / "groups.sqlite")) as db:
            db.execute("CREATE TABLE members(group_key TEXT, line INTEGER, PRIMARY KEY(group_key,line)) WITHOUT ROWID")
            with source.open("rb") as stream, db:
                for physical, raw in enumerate(stream, 1):
                    digest.update(raw)
                    if not raw.strip():
                        continue
                    try:
                        row = json.loads(raw)
                        if not isinstance(row, dict):
                            raise ValueError("expected a JSON object")
                        key = canonical(group_key(row)).decode().rstrip("\n")
                    except (ValueError, AttributeError, TypeError) as exc:
                        raise ValueError(f"invalid review record on line {physical}: {exc}") from exc
                    db.execute("INSERT INTO members VALUES(?,?)", (key, physical))
                    records += 1
            info = {"schema": "review-groups-v1", "export_sha256": digest.hexdigest(),
                    "physical_lines": physical, "review_rows": records}
            if domains:
                db.create_function("platform_key", 1, lambda key: _platform_key(key, domains), deterministic=True)
                db.execute("""CREATE TABLE leaves AS SELECT group_key, count(*) AS rows,
                              platform_key(group_key) AS platform_key FROM members GROUP BY group_key""")
                db.execute("""CREATE TABLE platforms AS SELECT platform_key,
                              row_number() OVER (ORDER BY platform_key) AS id,
                              sum(rows) AS rows, count(*) AS exact_groups FROM leaves
                              WHERE platform_key IS NOT NULL GROUP BY platform_key""")
                info.update(schema="review-groups-v2", platform_domains=sorted(domains),
                            platform_groups=db.execute("SELECT count(*) FROM platforms").fetchone()[0])
                info["groups"] = db.execute("SELECT count(*) FROM leaves").fetchone()[0]
                counts = db.execute("""SELECT leaves.group_key, leaves.rows, platforms.id FROM leaves
                                       LEFT JOIN platforms USING(platform_key) ORDER BY leaves.group_key""")
            else:
                info["groups"] = db.execute("SELECT count(DISTINCT group_key) FROM members").fetchone()[0]
                counts = db.execute("SELECT group_key,count(*),NULL FROM members GROUP BY group_key ORDER BY group_key")
            with stage.open("wb") as file:
                file.write(canonical({"type": "report", **info}))
                if domains:
                    for key, pid, size, leaves in db.execute("SELECT platform_key,id,rows,exact_groups FROM platforms ORDER BY id"):
                        file.write(canonical({"type": "platform", "platform_id": pid, "rows": size,
                                              "exact_groups": leaves, "key": json.loads(key)}))
                for number, (key, size, pid) in enumerate(counts, 1):
                    group = {"type": "group", "group_id": number, "rows": size, "key": json.loads(key)}
                    if pid is not None:
                        group["platform_id"] = pid
                    file.write(canonical(group))
                    pointers = db.execute("SELECT line FROM members WHERE group_key=? ORDER BY line", (key,))
                    while chunk := pointers.fetchmany(512):
                        file.write(canonical({"type": "members", "group_id": number, "export_lines": [r[0] for r in chunk]}))
        publish_new_file(stage, out)
    return info
