"""Reconcile one published pointer with its frozen review policy, read-only.
Run with the installed role's Python path from the controller working directory.
A successful CDX replay does not add a policy to a historical decision.
"""
import hashlib
import json
import sqlite3
import tempfile
import time
from collections import defaultdict
from contextlib import ExitStack, closing
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from creeperman import cdx
from creeperman.competition_export import _classify
from creeperman.source_review import ReviewContext
from creeperman.d140 import annual_awards, annual_http
from creeperman.d140.common import decode, fingerprint, require, wire
from creeperman.d140.portal import readonly
from creeperman.d140.directory_pattern import predates_delegation
from creeperman.d140.directory_outcomes import quarantine


def replay(row, queue, network, binding):
    target = queue.execute("SELECT * FROM targets WHERE hostname=? AND year=?",
                           (row["hostname"], row["year"])).fetchone()
    if not target or not target["result"]:
        return "no_queue_evidence"
    record, _ = annual_awards.evidence(network, binding, target, row["discovery_origin"])
    if not record:
        return "missing_witness"
    for key in ("original_url", "date_semantics", "source_ref", "source_sha256", "record_locator", "query_url"):
        if row[key] != record[key]:
            return "different_" + key
    capture = fingerprint(dict(provider="ia", original_url=record["original_url"], timestamp=record["timestamp"],
                               archive_digest=record["archive_digest"]))
    if row["evidence_id"] != capture:
        return "different_evidence_id"
    proof = queue.execute("SELECT receipt FROM resolutions WHERE target=?", (target["id"],)).fetchone()
    if not proof or decode(proof[0])["evidence_id"] != capture:
        return "different_resolution"
    return "exact_cdx_replayed"


def _published_rows(path,expected):
    """Consume the exact ledger bytes once. Only a fully verified pass can return an audit."""
    digest=hashlib.sha256()
    with path.open("rb") as stream:
        for line in stream:
            digest.update(line)
            yield json.loads(line)
    require(digest.hexdigest()==expected,"publication changed")


def audit(state=Path("state"), *, station=None, snapshot=None):
    root = state / "consumer/authority"
    pointer = decode((root / "current-reviewed.json").read_bytes()) if snapshot is None else snapshot[0]
    frozen = decode((root / "frozen.json").read_bytes())
    binding = SimpleNamespace(authority=frozen["authority"], kind=frozen["data_kind"])
    with ExitStack() as stack:
        def read(path):
            return stack.enter_context(readonly(path))
        queue = read(state / "annual/followup.sqlite")
        network = read(state / "annual/annual.sqlite")
        ledger = read(root / "ledger.sqlite")
        ident = network.execute("SELECT value FROM identity WHERE name='annual-network-v1'").fetchone()
        require(ident and ident[0] == wire([binding.kind, binding.authority["id"], cdx.ENDPOINT,
                                             cdx.QUERY_SCOPE, annual_http.POLICY]), "different CDX network")
        tmp = stack.enter_context(tempfile.TemporaryDirectory())
        context = stack.enter_context(closing(ReviewContext({}, Path.cwd(), Path(tmp))))
        require(context.tlds and not context.diagnostics and pointer["authority"] == binding.authority["id"],
                "different review authority")
        publication = root / pointer["ledger"]
        require(publication.resolve().parent == root.resolve() and not publication.is_symlink(), "unsafe pointer")
        source = publication if snapshot is None else snapshot[1]
        seen = {(x[0],x[1]):x[2:] for x in ledger.execute(
            """SELECT s.hostname,s.year,s.prior,s.weight,j.revision FROM discovery_seen s
               LEFT JOIN source_reviewed_publication_batches j ON s.first_batch=j.batch_id""")}
        groups = defaultdict(lambda: [0,Decimal(0)])
        annual, holds, chronology = [], [], []
        published = {}
        for row in _published_rows(source,pointer["sha256"]):
            host, year = row["hostname"], row["year"]
            prior, weight, revision = seen.pop((host,year))
            published[host,year]=revision
            lane, why = _classify(row, pointer["authority"], context, policy_sha256=frozen["policy_sha256"])
            if predates_delegation(host,year):
                chronology.append(dict(host=host,year=year,weight=weight,prior=prior,revision=revision,
                                       original_lane=lane,reason="predates_tld_delegation"))
            group = groups["/".join(["prior" if prior else "increment",lane,why or "pass"])]
            group[0] += 1
            group[1] += Decimal(weight)
            if lane != "main":
                holds.append([host,year,weight,int(prior),revision,why])
            if prior or row.get("reviewer") != "d140-exact-archive-v2":
                continue
            try:
                detail = replay(row, queue, network, binding)
            except (KeyError, ValueError, TypeError, sqlite3.Error, StopIteration, IndexError) as error:
                detail = "replay_error_" + type(error).__name__
            if lane=="main" and detail!="exact_cdx_replayed":
                holds.append([host,year,weight,int(prior),revision,detail])
            annual.append(dict(revision=revision, host=host, year=year, weight=weight,
                               reviewer=row.get("reviewer"), replay=detail))
        require(sum(g[0] for g in groups.values()) == pointer["host_years"], "publication count mismatch")
        require(not any(not revision or revision <= pointer["revision"] for _,_,revision in seen.values()),
                "published keys absent from reviewed file")
        attempts = [list(r) for r in queue.execute(
            "SELECT explicit,count(*),sum(attempts>0) FROM targets WHERE priority>=8 GROUP BY explicit")]
        directory_holds=[]
        if station is not None:
            report=station if isinstance(station,dict) else decode(Path(station).read_bytes())
            for row in report["excluded_published"]:
                require(published.get((row["host"],row["year"]))==row["revision"],
                        "station and publication disagree")
                directory_holds.append(row)
            for row in report["credit_trace"]:
                require(published.get((row["host"],row["year"]))==row["revision"],
                        "station credit missing from publication")
            # A new publication can arrive while the audit runs. Never label
            # this pair with a different revision or an older station scan.
            latest=ledger.execute("SELECT created FROM source_reviewed_publications WHERE revision=?",
                                  (pointer["revision"],)).fetchone()
            require(latest and report["at"]>=latest[0],"station scan predates latest publication")
        current=decode((root/"current-reviewed.json").read_bytes())
        require(pointer==current or (snapshot is not None and pointer["authority"]==current["authority"]
                                    and current["revision"]>pointer["revision"]), "publication advanced")
        return dict(quarantine=quarantine(holds,directory_holds,chronology),station_checked=station is not None,
                    directory_holds=directory_holds,at=time.time(), revision=pointer["revision"], ledger_sha256=pointer["sha256"],
                    count=pointer["host_years"], policy_sha256=frozen["policy_sha256"], groups=groups,
                    annual=annual, annual_attempts=attempts, chronology=chronology, fields=["hostname","year","weight","prior",
                    "revision","reason"], candidate=holds)


if __name__ == "__main__":
    import argparse
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--station",type=Path,help="current station fresh.json for submission reconciliation")
    args=parser.parse_args()
    print(json.dumps(audit(station=args.station), default=str, separators=(",",":")))
