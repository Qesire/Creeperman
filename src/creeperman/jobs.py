"""Small job/manifest contracts and bounded batch admission."""
from __future__ import annotations

import hashlib
import json
import tempfile
from pathlib import Path
from .cdx import LEGACY_QUERY_SCOPE, QUERY_SCOPE
from .core import ALL, RULE, VERSION, canonical, host, jsonl, sha, url_host
from .store import Store
from .sources import FORMATS

JOB_SCHEMA = "creeperman-job-v1"
RESULT_SCHEMA = "creeperman-result-v1"


def job_id(job):
    return hashlib.sha256(canonical(job)).hexdigest()


def job_query_scope(job):
    """Resolve the immutable query contract; pre-versioned jobs stay narrow."""
    lookup = job.get("operation") == "verify" or (
        job.get("operation") == "online" and job.get("action") == "lookup")
    if not lookup:
        if "query_scope" in job:
            raise ValueError("query scope is only supported for lookup and verification")
        return None
    scope = job.get("query_scope", LEGACY_QUERY_SCOPE)
    if scope not in (QUERY_SCOPE, LEGACY_QUERY_SCOPE):
        raise ValueError("unsupported query scope")
    return scope


def discovery_job(store: Store, path: Path, *, source_id: str, origin_family: str, fmt: str):
    if not source_id or not origin_family:
        raise ValueError("source and historical observation family required")
    if "commoncrawl" in origin_family.lower().replace(" ", "").replace("-", ""):
        raise ValueError("Common Crawl candidate corpus excluded")
    if fmt not in FORMATS:
        raise ValueError("unsupported source format")
    compressed = path.suffix == ".gz"
    source_ref = store.put(path, snapshot=fmt == "cdxj" and not compressed)
    job = {"schema":JOB_SCHEMA, "operation":"discover", "version":VERSION,
        "policy":RULE, "source_id":source_id,"origin_family":origin_family,
        "allowed_by_competition":True,
        "format":fmt,"gzip":compressed,"input":source_ref}
    return {"job_id":job_id(job), "operation":"discover", "job_ref":store.put_json(job)}


def verification_jobs(store: Store, census_dir: Path, *, limit: int, batch_size: int,
                      include_undated=False, offset=0, round_id="initial"):
    """Admit a bounded cohort; one possible CDX request per exact host.
    Input is produced by the offline census; never expands a domain subtree.
    """
    if not 1 <= batch_size <= 500 or limit < 1 or offset<0 or not isinstance(round_id,str) or not 1<=len(round_id)<=64:
        raise ValueError("positive limit and batch size 1..500 required")
    report = json.loads((census_dir/"report.json").read_text(encoding="utf-8"))
    if report["schema"] != "census-v1":
        raise ValueError("incompatible census")
    path = census_dir/"opportunities.jsonl"
    if sha(path) != report["output_sha256"]["opportunities.jsonl"]:
        raise ValueError("census opportunity fingerprint mismatch")
    authority = report["authority"]["id"]
    snapshot = sha(census_dir/"report.json")
    emitted, skipped, batch = 0, 0, []
    def publish(rows):
        with tempfile.TemporaryDirectory() as t:
            p=Path(t)/"targets.jsonl"
            with p.open("wb") as f:
                for row in rows:
                    f.write(canonical(row))
            job={"schema":JOB_SCHEMA,"operation":"verify","version":VERSION,
                 "policy":RULE,"provider":"ia-cdx","authority":authority,"census_snapshot":snapshot,
                 "round_id":round_id,"query_scope":QUERY_SCOPE,
                 "input":store.put(p),"max_requests":len(rows)}
            return {"job_id":job_id(job),"operation":"verify","job_ref":store.put_json(job)}
    # Two passes avoid giving undated clues precedence over dated ones.
    for dated in ((True,False) if include_undated else (True,)):
        for _, row in jsonl(path):
            hinted = row["hinted_missing_mask"]
            mask = hinted if dated else row["missing_mask"]
            if bool(hinted) != dated or not mask:
                continue
            if skipped<offset:
                skipped+=1
                continue
            h=host(row["hostname"])
            if h != row["hostname"] or type(mask) is not int or mask & ~ALL or mask & (row["baseline_mask"] | row.get("local_qualified_mask",0)):
                raise ValueError("invalid census identity/mask")
            original=None
            for s in row["sources"]:
                u=s.get("sample_url")
                if u and url_host(u)==h:
                    original=u
                    break
            batch.append({"hostname":h,"target_mask":mask,"original_url":original})
            emitted+=1
            if len(batch)==batch_size:
                yield publish(batch)
                batch=[]
            if emitted==limit:
                break
        if emitted==limit:
            break
    if batch:
        yield publish(batch)


def validate_job(job, role):
    if job.get("schema")!=JOB_SCHEMA or job.get("version")!=VERSION or job.get("policy")!=RULE:
        raise ValueError("unsupported job version")
    job_query_scope(job)
    op=job.get("operation")
    if op=="online":
        from .online import ACTIONS
        if role!=job.get("provider") or job.get("action") not in ACTIONS.get(role,set()):
            raise ValueError("online job routed to wrong provider")
        Store.check_ref(job["input"])
        if not job.get("authority") or not 1<=job.get("max_requests",0)<=50:
            raise ValueError("invalid online authority/budget")
        return
    if (role,op) not in {("compute","discover"),("ia","verify")}:
        raise ValueError("job routed to wrong worker role")
    Store.check_ref(job["input"])
    if op=="verify":
        if job.get("provider")!="ia-cdx" or type(job.get("max_requests")) is not int or not 1<=job["max_requests"]<=500:
            raise ValueError("invalid verification budget")
        if not job.get("authority"):
            raise ValueError("authority required")
    elif not job.get("source_id") or not job.get("origin_family") or job.get("allowed_by_competition") is not True:
        raise ValueError("source identity required")
    elif "commoncrawl" in job["origin_family"].lower().replace(" ", "").replace("-", ""):
        raise ValueError("Common Crawl candidate corpus excluded")
