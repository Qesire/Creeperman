"""Score explicit website-year decisions against frozen B and cumulative A.

A decision is not inferred from CDX, an anchor, a digest or registration.
Replay decisions must bind to an actual catalog replay and stored bytes;
other evidence types need a local reviewed ledger with source locator/hash.
"""
from __future__ import annotations
import json,sqlite3,tempfile,re,os
from pathlib import Path
from collections import Counter
from contextlib import ExitStack, closing
from decimal import Decimal
from .archive_derivatives import roteiro_migration
from .baseline_index import BaselineIndex
from .core import (YEARS,host,url_host,timestamp_year,sha,weights,audit_binding,
                   canonical,jsonl,write_json)

def settle(baseline,audit,model,decisions,out,*,rule_version,reviewed,db_path=None,store=None,baseline_index=None):
    if out.exists():raise FileExistsError(out)
    binding,authority_rows=audit_binding(audit,model)
    if baseline.name!=binding["baseline_id"]:raise ValueError("baseline name mismatch")
    w=weights(model)
    decision_hash=sha(decisions)
    reviewed_hash=sha(reviewed)
    checked_sources={}
    checked_refs=set()
    out.parent.mkdir(parents=True,exist_ok=True)
    catalog=sqlite3.connect(db_path) if db_path else None
    try:
        with tempfile.TemporaryDirectory(prefix=".settle-",dir=out.parent) as t:
            p=Path(t);db=sqlite3.connect(p/"keys.sqlite")
            try:
                db.execute("CREATE TABLE q(h TEXT,y INTEGER, PRIMARY KEY(h,y)) WITHOUT ROWID")
                db.execute("CREATE TABLE prior(h TEXT,y INTEGER, PRIMARY KEY(h,y)) WITHOUT ROWID")
                for n,r in jsonl(reviewed):
                    h,y=r.get("hostname"),r.get("year")
                    if (r.get("validation_status")!="verified_web_year" or r.get("authority")!=binding["id"]
                            or type(y) is not int or y not in YEARS or not isinstance(h,str) or host(h)!=h
                            or r.get("rule_version",rule_version)!=rule_version):
                        raise ValueError(f"invalid cumulative reviewed record {n}")
                    db.execute("INSERT OR IGNORE INTO prior VALUES(?,?)",(h,y))
                with (p/"reviewed_decisions.jsonl").open("wb") as f:
                    for n,r in jsonl(decisions):
                        if r.get("validation_status")!="verified_web_year":continue
                        if r.get("authority")!=binding["id"] or r.get("rule_version")!=rule_version:
                            raise ValueError(f"decision version mismatch at {n}")
                        h=host(r["hostname"]);y=r["year"]
                        if h!=r["hostname"] or type(y) is not int or y not in YEARS or not r.get("reviewer") or not r.get("reason") or not r.get("evidence_id"):
                            raise ValueError(f"incomplete reviewed decision {n}")
                        if r.get("original_url") and url_host(r["original_url"])!=h:raise ValueError("decision identity mismatch")
                        if r.get("evidence_type")=="archive_replay":
                            if catalog is None or store is None:raise ValueError("replay decisions require catalog and store")
                            row=catalog.execute("""SELECT r.record,m.authority FROM results r JOIN manifests m ON m.hash=r.manifest_hash
                              WHERE r.manifest_hash=? AND r.ordinal=?""",(r["manifest_hash"],r["ordinal"])).fetchone()
                            if not row or row[1]!=binding["id"]:raise ValueError("unbound replay")
                            a=json.loads(row[0])
                            if roteiro_migration(archive_filenames=(a.get("archive_filename"),
                                    (a.get("request_input") or {}).get("filename"), r.get("archive_filename"))):
                                raise ValueError("Roteiro migration replay does not establish a capture date")
                            if a["state"]!="replay_review" or a["hostname"]!=h or a["year"]!=y or url_host(a["actual_original"])!=h or timestamp_year(a["actual_timestamp"])!=y:
                                raise ValueError("reviewed replay does not bind host/year")
                            tmp=p/"verify-body"
                            store.materialize(a["response_ref"],tmp)
                            if sha(tmp)!=a["body_sha256"]:raise ValueError("body digest mismatch")
                            tmp.unlink()
                        else:
                            if r.get("evidence_type") not in ("historical_directory","historical_graph","original_archive_record","reviewed_original_material"):
                                raise ValueError("unsupported evidence type")
                            if not r.get("record_locator") or not r.get("date_semantics") or not re.fullmatch(r"[0-9a-f]{64}",r.get("source_sha256","")):
                                raise ValueError("offline reviewed decision missing locator/date/hash")
                            if r.get("source_path"):
                                source=(decisions.parent/Path(r["source_path"])).resolve()
                                if source not in checked_sources:
                                    checked_sources[source]=sha(source)
                                if checked_sources[source]!=r["source_sha256"]:
                                    raise ValueError("offline source hash mismatch")
                                # The retained ledger moves into out; keep its
                                # relative source locator valid after that move.
                                r={**r,"source_path":os.path.relpath(source,out)}
                            elif r.get("source_ref") and store is not None:
                                ref=r["source_ref"]
                                if ref.get("sha256")!=r["source_sha256"]:
                                    raise ValueError("offline source reference hash mismatch")
                                key=canonical(ref)
                                if key not in checked_refs:
                                    tmp=p/"verify-source"
                                    store.materialize(ref,tmp)
                                    if sha(tmp)!=r["source_sha256"]:
                                        raise ValueError("offline source hash mismatch")
                                    tmp.unlink()
                                    checked_refs.add(key)
                            else:
                                raise ValueError("offline reviewed decision requires source_path or source_ref with store")
                        db.execute("INSERT OR IGNORE INTO q VALUES(?,?)",(h,y))
                        f.write(canonical(r))
                db.commit()
                keys = """SELECT k.h,k.y,q.h IS NOT NULL,a.h IS NOT NULL
                    FROM (SELECT h,y FROM q UNION SELECT h,y FROM prior) k
                    LEFT JOIN q USING(h,y) LEFT JOIN prior a USING(h,y) ORDER BY k.h,k.y"""
                counts=Counter();overlap=Counter();tld=Counter()
                prior_overlap=Counter();prior_counts=Counter();prior_tld=Counter()
                cache = baseline_index if baseline_index is not None else out.parent / ".creeperman-cache" / "baseline"
                with ExitStack() as stack:
                    index = stack.enter_context(BaselineIndex(baseline, authority_rows, cache))
                    cur = stack.enter_context(closing(db.execute(keys)))
                    fs={y:stack.enter_context((p/f"{y}.txt").open("w",encoding="ascii",newline="\n")) for y in YEARS}
                    for h, y, in_batch, in_prior in cur:
                        if index.contains(y, h):
                            if in_batch:
                                overlap[y] += 1
                            continue
                        suffix = h.rsplit(".", 1)[-1]
                        if in_prior:
                            prior_counts[y] += 1
                            prior_tld[suffix] += 1
                            if in_batch:
                                prior_overlap[y] += 1
                        elif in_batch:
                            fs[y].write(h + "\n")
                            counts[y] += 1
                            tld[suffix] += 1
                if sha(decisions)!=decision_hash:raise ValueError("decision ledger changed")
                if sha(reviewed)!=reviewed_hash:raise ValueError("cumulative reviewed ledger changed")
                for source,digest in checked_sources.items():
                    if sha(source)!=digest:raise ValueError("reviewed source changed")
                eed=sum((Decimal(n)*w.get(t,Decimal(0)) for t,n in tld.items()),Decimal(0))
                prior_eed=sum((Decimal(n)*w.get(t,Decimal(0)) for t,n in prior_tld.items()),Decimal(0))
                report={"schema":"reviewed-delta-v1","authority":binding,"rule_version":rule_version,
                        "scope":"locally adjudicated core-year delta; not organizer acceptance",
                        "deduplication_scope":"frozen_baseline_and_cumulative_reviewed",
                        "new_by_year":{str(y):counts[y] for y in YEARS},
                        "baseline_overlap_by_year":{str(y):overlap[y] for y in YEARS},
                        "already_reviewed_outside_by_year":{str(y):prior_overlap[y] for y in YEARS},
                        "prior_outside_baseline_by_year":{str(y):prior_counts[y] for y in YEARS},
                        "local_reviewed_new_eed":str(eed),
                        "prior_outside_baseline_eed":str(prior_eed),
                        "cumulative_reviewed_eed":str(prior_eed+eed),
                        "cumulative_reviewed_by_year":{str(y):prior_counts[y]+counts[y] for y in YEARS},
                        "minimum_increment":str(Decimal(binding["baseline_eed"])*Decimal(".01")),
                        "threshold_scope":"cumulative_reviewed_outside_baseline",
                        "meets_reference_minimum":prior_eed+eed>=Decimal(binding["baseline_eed"])*Decimal(".01"),
                        "decisions_sha256":decision_hash,"reviewed_sha256":reviewed_hash,
                        "files":{str(y):sha(p/f"{y}.txt") for y in YEARS}}
                write_json(p/"report.json",report)
            finally:db.close()
            (p/"keys.sqlite").unlink()
            p.rename(out)
        return report
    finally:
        if catalog:catalog.close()
