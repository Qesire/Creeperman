"""Idempotent import of immutable batch manifests into a local result catalog.

Potential witnesses are NOT adjudicated evidence. This catalog records
attempts separately and can export the unique candidate/witness inventory.
"""
from __future__ import annotations
import json
import sqlite3
import tempfile
from pathlib import Path
from .core import ALL, RULE, bit, canonical, host, jsonl, timestamp_year, url_host
from .cdx import LEGACY_QUERY_SCOPE
from .jobs import RESULT_SCHEMA, job_id, job_query_scope, validate_job

SCHEMA = """
CREATE TABLE IF NOT EXISTS manifests(
  hash TEXT PRIMARY KEY, job_id TEXT NOT NULL, operation TEXT NOT NULL,
  authority TEXT, manifest TEXT NOT NULL
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS results(
  manifest_hash TEXT, ordinal INTEGER, record TEXT NOT NULL,
  PRIMARY KEY(manifest_hash,ordinal)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS witnesses(
  authority TEXT, hostname TEXT, year INTEGER, timestamp TEXT, original TEXT,
  provider TEXT, digest TEXT, manifest_hash TEXT, ordinal INTEGER,
  PRIMARY KEY(authority,hostname,timestamp,original,provider,digest)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS discovered(
  hostname TEXT PRIMARY KEY
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS online_attempts(
  manifest_hash TEXT, ordinal INTEGER, authority TEXT NOT NULL, provider TEXT NOT NULL,
  action TEXT NOT NULL, hostname TEXT, timestamp TEXT, original TEXT, item TEXT,
  state TEXT NOT NULL, requests INTEGER NOT NULL,
  PRIMARY KEY(manifest_hash,ordinal)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS attempts_lookup ON online_attempts(authority,provider,action,hostname);
CREATE INDEX IF NOT EXISTS attempts_replay ON online_attempts(authority,provider,action,hostname,timestamp,original);
CREATE INDEX IF NOT EXISTS attempts_item ON online_attempts(authority,action,item);
"""


def _check_query_scope(value, expected, label):
    """Bind declared query semantics to the immutable job, including old jobs."""
    if expected is None:
        if "query_scope" in value:
            raise ValueError(f"{label} query scope is not supported by this job")
    elif "query_scope" in value:
        if value["query_scope"] != expected:
            raise ValueError(f"{label} query scope does not match its job")
    elif expected != LEGACY_QUERY_SCOPE:
        raise ValueError(f"{label} query scope is required by this job")


def ingest(store, db_path: Path, refs):
    db_path.parent.mkdir(parents=True,exist_ok=True)
    db=sqlite3.connect(db_path)
    try:
        db.executescript(SCHEMA)
        for ref in refs:
            if db.execute("SELECT 1 FROM manifests WHERE hash=?",(ref["sha256"],)).fetchone():
                continue
            m=store.get_json(ref)
            if m["schema"]!=RESULT_SCHEMA or m["policy"]!=RULE:
                raise ValueError("incompatible result manifest")
            job=store.get_json(m["job_ref"])
            if job_id(job)!=m["job_id"] or job.get("authority")!=m["authority"] or job["operation"]!=m["operation"]:
                raise ValueError("result/job binding mismatch")
            validate_job(job,job["provider"] if m["operation"]=="online" else
                         "ia" if m["operation"]=="verify" else "compute")
            query_scope = job_query_scope(job)
            _check_query_scope(m, query_scope, "manifest")
            with tempfile.TemporaryDirectory() as t:
                p=Path(t)
                inp=store.materialize(job["input"],p/"input")
                targets={}
                if m["operation"]=="verify":
                    from .cdx import query_params
                    for n,row in jsonl(inp):
                        query_params(row, query_scope=query_scope)
                        if n in targets or len(targets)>=job["max_requests"]:
                            raise ValueError("invalid target inventory")
                        targets[n]=row
                elif m["operation"]=="online":
                    from .online import validate_rows
                    for n,row in jsonl(inp):
                        if n>job["max_requests"]:raise ValueError("oversized online input")
                        targets[n]=row
                    validate_rows(job["provider"],job["action"],list(targets.values()))
                    if len(targets)!=job["max_requests"]:raise ValueError("online input count mismatch")
                output=store.materialize(m["result"],p/"results")
                seen=set()
                with db:
                    db.execute("INSERT OR IGNORE INTO manifests VALUES(?,?,?,?,?)",
                               (ref["sha256"],m["job_id"],m["operation"],m["authority"],canonical(m).decode()))
                    for n,r in jsonl(output):
                        _check_query_scope(r, query_scope, "record")
                        db.execute("INSERT INTO results VALUES(?,?,?)",(ref["sha256"],n,canonical(r).decode()))
                        if m["operation"]=="discover":
                            if r["state"]=="candidate":
                                h=host(r["hostname"])
                                if h!=r["hostname"] or (r.get("original_url") and url_host(r["original_url"])!=h):
                                    raise ValueError("invalid discovered identity")
                                db.execute("INSERT OR IGNORE INTO discovered VALUES(?)",(h,))
                            continue
                        ordinal=r["record_line"]
                        target=targets[ordinal]
                        if m["operation"]=="online":
                            if ordinal in seen or r["request_input"]!=target or r["provider"]!=job["provider"] or r["action"]!=job["action"]:
                                raise ValueError("online result target mismatch")
                            seen.add(ordinal)
                            for k in ("response_ref","references_ref","cached_payload_ref"):
                                if r.get(k):store.check_ref(r[k])
                            if type(r["requests"]) is not int or not 0<=r["requests"]<=1:
                                raise ValueError("invalid request count")
                            db.execute("INSERT INTO online_attempts VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                                (ref["sha256"],n,m["authority"],r["provider"],r["action"],
                                 target.get("hostname"),target.get("timestamp"),target.get("original"),
                                 target.get("item"),r["state"],r["requests"]))
                            if r["action"]=="lookup":
                                for w in r["potential_witnesses"]:
                                    y=timestamp_year(w["timestamp"]);h=url_host(w["original"])
                                    if (h!=target["hostname"] or not bit(y)&target["target_mask"] or
                                        type(w.get("statuscode")) not in (str,int) or
                                        not isinstance(w.get("mimetype"),str) or not r.get("response_ref")):
                                        raise ValueError("invalid online lookup witness")
                                    db.execute("INSERT OR IGNORE INTO witnesses VALUES(?,?,?,?,?,?,?,?,?)",
                                        (m["authority"],h,y,w["timestamp"],w["original"],r["provider"],
                                         str(w.get("digest") or ""),ref["sha256"],n))
                            elif r["action"]=="search":
                                for o in r.get("observations",[]):
                                    h=url_host(o["original_url"])
                                    if h!=o["hostname"]:raise ValueError("invalid search observation")
                                    db.execute("INSERT OR IGNORE INTO discovered VALUES(?)",(h,))
                            continue
                        if ordinal in seen or r["hostname"]!=target["hostname"] or r["target_mask"]!=target["target_mask"]:
                            raise ValueError("result target mismatch")
                        seen.add(ordinal)
                        if r.get("response_ref"):
                            # Raw responses remain in content store; readers
                            # verify their SHA/size upon materialization.
                            store.check_ref(r["response_ref"])
                        for w in r["potential_witnesses"]:
                            y=timestamp_year(w["timestamp"])
                            h=url_host(w["original"])
                            if (h!=target["hostname"] or not bit(y)&target["target_mask"]
                                or type(w.get("statuscode")) not in (str,int) or not isinstance(w.get("mimetype"),str)
                                or r["provider"]!="ia-cdx" or not r.get("response_ref")):
                                raise ValueError("witness not supported by target")
                            db.execute("INSERT OR IGNORE INTO witnesses VALUES(?,?,?,?,?,?,?,?,?)",
                                (m["authority"],h,y,w["timestamp"],w["original"],r["provider"],
                                 str(w.get("digest") or ""),ref["sha256"],n))
                    if m["operation"] in ("verify","online") and seen!=set(targets):
                        raise ValueError("verification batch missing target outcomes")
        return summary(db)
    finally:
        db.close()


def summary(db):
    return {
        "imported_manifests":db.execute("SELECT count(*) FROM manifests").fetchone()[0],
        "unique_discovery_hosts":db.execute("SELECT count(*) FROM discovered").fetchone()[0],
        "result_records_including_attempts":db.execute("SELECT count(*) FROM results").fetchone()[0],
        "potential_witness_records":db.execute("SELECT count(*) FROM witnesses").fetchone()[0],
        "potential_host_years_by_authority":dict(db.execute(
            "SELECT authority,count(*) FROM (SELECT DISTINCT authority,hostname,year FROM witnesses) GROUP BY authority")),
        "online_attempt_records":db.execute("SELECT count(*) FROM online_attempts").fetchone()[0],
        "qualified_new_eed":None,
    }


def _retained_replay_references(store, record, directory):
    """Reproject a direct, verified response without changing its old receipt."""
    from .extract import decode_body, html_clues
    from .online import MAX_RESPONSE, replay_result

    ref = record.get("response_ref")
    if not ref:
        raise ValueError("retained replay references: missing response_ref")
    store.check_ref(ref)
    if ref["bytes"] > MAX_RESPONSE:
        raise ValueError("retained replay references: response exceeds replay limit")
    path = Path(directory) / "retained-replay.html"
    try:
        store.materialize(ref, path)
        body = path.read_bytes()
    except FileNotFoundError as exc:
        raise ValueError("retained replay references: response object unavailable") from exc
    except (OSError, ValueError) as exc:
        raise ValueError("retained replay references: response object invalid") from exc
    finally:
        path.unlink(missing_ok=True)
    try:
        metadata = {key: record[key] for key in ("headers", "http_status", "requested_url",
                    "retrieved_at", "requests", "truncated") if key in record}
        checked = replay_result(record["provider"], record["request_input"], body,
                                {**metadata, "state": "received"})
        if (checked["state"] != "replay_review" or checked.get("http_status") != 200
                or checked.get("archive_digest_matches_received_body") is False
                or any(checked.get(key) != record.get(key) for key in (
                    "hostname", "year", "original", "requested_timestamp", "actual_original",
                    "actual_timestamp", "body_sha256", "archive_digest"))):
            raise ValueError("retained replay identity, date or bytes differ")
    except (KeyError, TypeError, AttributeError, ValueError, OverflowError) as exc:
        raise ValueError("retained replay references: identity/date/bytes verification failed") from exc
    for clue in html_clues(decode_body(body), checked["actual_original"], checked["year"],
                           checked["actual_timestamp"]):
        yield {**clue, "year_evidence_for_target": False,
               "source_date_semantics": "returned_capture_context",
               "source_response_ref": ref,
               "reference_projection": "retained-replay-references-v1"}


def export_observations(store,db_path:Path,out:Path):
    """Stream original observations and replay-discovered references.
    Output is a new candidate source, not an evidence ledger.
    """
    db=sqlite3.connect(db_path)
    try:
        with out.open("xb") as f,tempfile.TemporaryDirectory() as t:
            for mh,n,raw,op in db.execute("""SELECT r.manifest_hash,r.ordinal,r.record,m.operation
                FROM results r JOIN manifests m ON m.hash=r.manifest_hash
                ORDER BY r.manifest_hash,r.ordinal"""):
                r=json.loads(raw)
                if op=="discover" and r["state"]=="candidate":
                    f.write(canonical({**r,"catalog_manifest":mh,"catalog_ordinal":n}))
                elif op=="online":
                    for o in r.get("observations",[]):
                        f.write(canonical({**o,"catalog_manifest":mh,"catalog_ordinal":n}))
                    if r.get("references_ref"):
                        p=Path(t)/"links.jsonl"
                        store.materialize(r["references_ref"],p)
                        for _,o in jsonl(p):
                            if url_host(o["original_url"])!=o["hostname"]:
                                raise ValueError("invalid reference")
                            if r.get("action") == "replay":
                                # A reference never dates its target, including
                                # old sidecars predating this explicit marker.
                                o = {**o, "year_evidence_for_target": False,
                                     "source_date_semantics": "requested_capture_context_with_reused_payload"
                                     if r.get("state") == "cached_payload_discovery" else "returned_capture_context"}
                            f.write(canonical({**o,"catalog_manifest":mh,"catalog_ordinal":n}))
                        p.unlink()
                    elif r.get("action") == "replay" and r.get("state") == "replay_review":
                        # Completed checkpoints used to suppress all links on
                        # soft-error titles. Reuse their retained original,
                        # without refetching or rewriting the immutable result.
                        for o in _retained_replay_references(store, r, t):
                            f.write(canonical({**o,"catalog_manifest":mh,"catalog_ordinal":n}))
    finally:db.close()


OFFLINE_REVIEW_KINDS = {
    "capture_index_hint": "original_archive_record",
    "source_page_hint": "reviewed_original_material",
    "jisc_source_hint": "historical_graph",
    "jisc_target_hint": "historical_graph",
    "directory_url_undated": "historical_directory",
}


def review_export(db_path:Path,out:Path,authority:str,*,include="replay",store=None):
    """Export already acquired records for source-specific review.

    ``include='all'`` also exposes stored CDX witnesses and direct offline
    observations. Ordinary references are not direct-evidence review records.
    Every exported row remains pending: source authority, record semantics and
    website qualification still have to be decided. ``store`` resolves an
    offline job to its immutable input; it does not fetch new archive content.
    The default retains the original replay-only Python API.
    """
    if include not in ("replay", "index", "offline", "all"):
        raise ValueError("review include must be replay, index, offline or all")
    db=sqlite3.connect(db_path)
    try:
        with out.open("xb") as f:
            if include in ("replay", "all"):
                for mh,n,raw in db.execute("""SELECT r.manifest_hash,r.ordinal,r.record
                    FROM results r JOIN manifests m ON m.hash=r.manifest_hash
                    WHERE m.authority=? AND m.operation='online'
                    AND json_extract(r.record,'$.action')='replay'
                    AND json_extract(r.record,'$.state')='replay_review'
                    ORDER BY r.manifest_hash,r.ordinal""",(authority,)):
                    r=json.loads(raw)
                    f.write(canonical({"manifest_hash":mh,"ordinal":n,"authority":authority,
                        "hostname":r["hostname"],"year":r["year"],"original_url":r["actual_original"],
                        "timestamp":r["actual_timestamp"],"provider":r["provider"],
                        "response_ref":r["response_ref"],"title_hint":r.get("title_hint"),
                        "quality_flags":r.get("quality_flags",[]),"archive_digest":r.get("archive_digest"),
                        "temporal":r.get("temporal"),"time_envelope":r.get("time_envelope"),
                        "source_pointer":r.get("source_pointer"),"validation_status":"pending_review",
                        "review_evidence_type":"archive_replay"}))
            if include in ("index", "all"):
                for mh,n,raw in db.execute("""SELECT r.manifest_hash,r.ordinal,r.record
                    FROM results r JOIN manifests m ON m.hash=r.manifest_hash
                    WHERE m.authority=? AND (m.operation='verify' OR
                      (m.operation='online' AND json_extract(r.record,'$.action')='lookup'))
                    ORDER BY r.manifest_hash,r.ordinal""",(authority,)):
                    r=json.loads(raw)
                    for i,w in enumerate(r.get("potential_witnesses", []), 1):
                        source_ref=r.get("response_ref")
                        if not source_ref:
                            raise ValueError("index review record has no stored response")
                        locator={"kind":"index_capture", "witness_ordinal":i,
                                 "ordinal_scope":"filtered_potential_witnesses",
                                 "timestamp":w["timestamp"], "original":w["original"],
                                 "digest":w.get("digest")}
                        f.write(canonical({"manifest_hash":mh,"ordinal":n,"authority":authority,
                            "hostname":url_host(w["original"]),"year":timestamp_year(w["timestamp"]),
                            "original_url":w["original"],"timestamp":w["timestamp"],
                            "provider":r["provider"],"source_ref":source_ref,
                            "source_sha256":source_ref["sha256"],"response_ref":source_ref,
                            "record_locator":locator,"index_record":w,
                            "capture_status":w.get("statuscode"),"capture_mimetype":w.get("mimetype"),
                            "archive_digest":w.get("digest"),
                            "date_semantics":"archive_capture_timestamp",
                            "query_scope_complete":r.get("query_scope_complete",False),
                            "review_evidence_type":"original_archive_record",
                            "review_requirements":["archive_source_and_original_index_record",
                                                   "exact_hostname_capture_year_and_website_record"],
                            "validation_status":"pending_review"}))
            if include in ("offline", "all"):
                jobs={}
                for mh,n,raw,mraw in db.execute("""SELECT r.manifest_hash,r.ordinal,r.record,m.manifest
                    FROM results r JOIN manifests m ON m.hash=r.manifest_hash
                    WHERE m.operation='discover' AND json_extract(r.record,'$.state')='candidate'
                    ORDER BY r.manifest_hash,r.ordinal"""):
                    r=json.loads(raw)
                    evidence_type=OFFLINE_REVIEW_KINDS.get(r.get("kind"))
                    if evidence_type is None:
                        continue
                    manifest=json.loads(mraw)
                    row={**r,"manifest_hash":mh,"ordinal":n,"authority":authority,
                         "year":r.get("observed_year"),"job_ref":manifest["job_ref"],
                         "review_evidence_type":evidence_type,"validation_status":"pending_review",
                         "review_requirements":["source_authority_and_record_semantics",
                                                "exact_hostname_and_supported_target_year"],
                         "original_record_locator":r.get("locator"),
                         "source_binding":"job_ref_unresolved"}
                    # An observations file is a derived carrier. Its physical
                    # line and the upstream archive/member locator are distinct.
                    if store is not None:
                        if mh not in jobs:
                            job=store.get_json(manifest["job_ref"])
                            if job_id(job)!=manifest["job_id"] or job["operation"]!="discover":
                                raise ValueError("offline review job binding mismatch")
                            validate_job(job,"compute")
                            jobs[mh]=job
                        job=jobs[mh]
                        if r.get("source_ref"):
                            row["upstream_source_ref"]=r["source_ref"]
                        locator=(f"line:{r['record_line']}" if job["format"]=="observations"
                                 else {"kind":"parsed_observation","format":job["format"],
                                       "ordinal":r["record_line"],"original_locator":r.get("locator")})
                        if job["format"] in ("cdxj", "jisc"):
                            locator=r.get("locator") or locator
                        row.update(source_ref=job["input"],source_sha256=job["input"]["sha256"],
                                   source_format=job["format"],source_binding="content_addressed_job_input",
                                   record_locator=locator)
                    else:
                        row["record_locator"]={"kind":"catalog_record","manifest_hash":mh,"ordinal":n}
                    f.write(canonical(row))
    finally:db.close()
