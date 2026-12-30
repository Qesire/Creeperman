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
from creeperman.core import canonical, sha
from creeperman.source_review import ReviewContext
from creeperman.d140 import annual_awards, annual_http
from creeperman.d140.common import decode, digest as valid_digest, fingerprint, require, wire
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


def _exact_credit(root, credit, row, batch, plans):
    """Bind the station's independent replay to the actual approved item and position."""
    if not credit or batch != credit.get("batch") or credit.get("source_sha256") != row.get("source_sha256"):
        return False
    try:
        approval = valid_digest(credit["approval"])
        review = row["edition_review"]
        if approval != review["approval"]:
            return False
        if approval not in plans:
            path = root/"edition-reviews"/approval/"approved.json"
            if path.is_symlink() or not path.is_file():
                return False
            plan = decode(path.read_bytes())
            if fingerprint(plan) != approval:
                return False
            plans[approval] = plan
        plan = plans[approval]
        spec, evidence, locator = plan["spec"], row["evidence"], row["record_locator"]
        selector = evidence["selector"]
        matches = [e for e in plan["entries"] if e["selector"] == selector]
        if len(matches) != 1:
            return False
        entry = matches[0]
        return (credit["host"] == row["hostname"] == selector["hostname"]
                and credit["year"] == row["year"] == spec["edition_year"]
                and plan["batch"] == review["batch"] and plan["version"] == review["review"]
                and spec["input_sha256"] == row["source_sha256"]
                and entry["line"] == locator["line"] and selector["position"] == locator["position"]
                and entry["row_sha256"] == evidence["row_sha256"] and entry["witness"] == evidence["witness"])
    except (OSError, KeyError, TypeError, ValueError):
        return False


def _same_item(ledger, rejected, selected):
    """A bad item in one edition is not a rejection of every other entry on that page."""
    if rejected.get("source_sha256") != selected.get("source_sha256"):
        return rejected["batch"] == selected["batch"]
    first = ledger.execute("""SELECT min(record) FROM discovery_reviewed_records
        WHERE hostname=? AND year=? AND batch_id=?""",
        (rejected["host"],rejected["year"],rejected["batch"])).fetchone()[0]
    previous = json.loads(first).get("record_locator") if first else None
    current = selected["record_locator"]
    if isinstance(previous,dict) and isinstance(current,dict):
        for field in ("position","line"):
            if previous.get(field) is not None and current.get(field) is not None:
                return previous[field] == current[field]
    if isinstance(previous,str) and isinstance(current,str):
        return previous == current
    return True  # No independent position with which to distinguish the entries.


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
        options = decode((root.parent / "review.json").read_bytes())
        config = dict(source_review=options, audit=str((root/"audit.json").resolve()),
                      model=str((root/"model.json").resolve()))
        context = stack.enter_context(closing(ReviewContext(config, Path.cwd(), Path(tmp))))
        require(context.tlds and not context.diagnostics and pointer["authority"] == binding.authority["id"]
                and context.binding==binding.authority and context.rule_version==frozen["rule_version"]
                and context.policy_sha256==frozen["policy_sha256"],
                "different review authority")
        publication = root / pointer["ledger"]
        require(publication.resolve().parent == root.resolve() and not publication.is_symlink(), "unsafe pointer")
        source = publication if snapshot is None else snapshot[1]
        release = ledger.execute("""SELECT created FROM source_reviewed_publications
            WHERE revision=? AND sha256=? AND ledger=? AND host_years=?""",
            (pointer["revision"],pointer["sha256"],pointer["ledger"],pointer["host_years"])).fetchone()
        require(release, "different checkpoint snapshots")
        # The writer may have committed additional first credits without
        # publishing them yet. Only batches published by this revision belong.
        seen = {(x[0],x[1]):x[2:] for x in ledger.execute(
            """SELECT s.hostname,s.year,s.prior,s.weight,j.revision,s.first_batch FROM discovery_seen s
               JOIN source_reviewed_publication_batches j ON s.first_batch=j.batch_id
               WHERE j.revision<=?""",(pointer["revision"],))}
        selected, blocked, plans = {}, {}, {}
        tables = {r[0] for r in ledger.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        generation = (ledger.execute("SELECT coalesce(max(generation),0) FROM discovery_evidence_changes").fetchone()[0]
                      if "discovery_evidence_changes" in tables else 0)
        if "discovery_evidence_events" in tables:
            for host,year,batch,evidence in ledger.execute("""SELECT hostname,year,batch_id,evidence_id FROM discovery_evidence_events
                   WHERE revision<=? ORDER BY revision""",(pointer["revision"],)):
                selected[host,year]=(batch,evidence)
        if "discovery_evidence_holds" in tables:
            for item in ledger.execute("""SELECT hostname,year,record_sha256,reasons,batch_id,evidence_id,report_sha256
                   FROM discovery_evidence_holds WHERE revision<=?""",(pointer["revision"],)):
                blocked[tuple(item[:3])]=item
        report = None if station is None else (station if isinstance(station,dict) else decode(Path(station).read_bytes()))
        program = valid_digest(report["program"]) if report and report.get("program") else None
        credits = {(r["host"],r["year"]):r for r in report["credit_trace"]} if report else {}
        station_keys = {(r["host"],r["year"]) for r in report["excluded_published"]} if report else set()
        if report:
            require(len(credits)==len(report["credit_trace"]) and not (credits.keys() & station_keys),
                    "conflicting station credit or rejection")
        releases, uncredited = [], []
        groups = defaultdict(lambda: [0,Decimal(0)])
        annual, holds, chronology = [], [], []
        published, proofs, originals = {}, {}, {}
        for row in _published_rows(source,pointer["sha256"]):
            host, year = row["hostname"], row["year"]
            require((host,year) not in published, "duplicate key in reviewed file")
            require((host,year) in seen, "unpublished key in reviewed file")
            prior, weight, revision, first = seen.pop((host,year))
            published[host,year]=revision
            batch,evidence = selected.get((host,year),(first,str(row.get("evidence_id"))))
            require(str(row.get("evidence_id"))==evidence,"published evidence differs from selected receipt")
            digest = hashlib.sha256(canonical(row)).hexdigest()
            lane, why = _classify(row, pointer["authority"], context, policy_sha256=frozen["policy_sha256"],
                                  originals=originals, root=publication.parent)
            previous = blocked.get((host,year,digest))
            credit = credits.get((host,year))
            if credit:
                require(credit["batch"] == first and credit["revision"] == revision,
                        "station credit differs from first batch")
                if batch != first or credit["source_sha256"] != row.get("source_sha256"):
                    uncredited.append(dict(host=host,year=year,reason="replaced_first_receipt"))
            reasons, independent = set(), False
            if predates_delegation(host,year):
                chronology.append(dict(host=host,year=year,weight=weight,prior=prior,revision=revision,
                                       original_lane=lane,reason="predates_tld_delegation"))
                reasons.add("predates_tld_delegation")
            group = groups["/".join(["prior" if prior else "increment",lane,why or "pass"])]
            group[0] += 1
            group[1] += Decimal(weight)
            if lane != "main":
                reasons.add(why or "outside_core_year")
            if row.get("reviewer") == "d140-exact-archive-v2":
                try:
                    detail = replay(row, queue, network, binding)
                except (KeyError, ValueError, TypeError, sqlite3.Error, StopIteration, IndexError) as error:
                    detail = "replay_error_" + type(error).__name__
                if detail!="exact_cdx_replayed":
                    reasons.add(detail)
                else:
                    independent=True
                annual.append(dict(revision=revision, host=host, year=year, weight=weight,
                                   reviewer=row.get("reviewer"), replay=detail))
            if previous:
                if credit and batch == first:
                    independent = _exact_credit(root,credit,row,batch,plans)
                if (not program or not independent or previous["batch_id"]!=batch
                        or previous["evidence_id"]!=evidence or (host,year) in station_keys):
                    # Absence from a current report cannot establish a correction.
                    reasons.update(json.loads(previous["reasons"]))
                elif not reasons:
                    releases.append(dict(host=host,year=year,batch=batch,evidence_id=evidence,
                        record_sha256=digest,previous_report_sha256=previous["report_sha256"]))
            if reasons or (host,year) in station_keys:
                proofs[host,year] = dict(batch=batch, first_batch=first, record_sha256=digest,
                    evidence_id=row.get("evidence_id"),source_sha256=row.get("source_sha256"),
                    record_locator=row.get("record_locator"),date_locator=row.get("date_locator"))
                holds.extend([host,year,weight,int(prior),revision,r] for r in sorted(reasons))
        require(sum(g[0] for g in groups.values()) == pointer["host_years"], "publication count mismatch")
        require(not seen, "published keys absent from reviewed file")
        attempts = [list(r) for r in queue.execute(
            "SELECT explicit,count(*),sum(attempts>0) FROM targets WHERE priority>=8 GROUP BY explicit")]
        directory_holds, replaced = [], []
        if station is not None:
            for row in report["excluded_published"]:
                require(published.get((row["host"],row["year"]))==row["revision"],
                        "station and publication disagree")
                proof = proofs[row["host"],row["year"]]
                require(row["batch"]==proof["first_batch"],"station credit differs from first batch")
                if _same_item(ledger,row,proof):
                    directory_holds.append(row)
                else:
                    replaced.append(dict(original=row,current=proof))
            for row in report["credit_trace"]:
                require(published.get((row["host"],row["year"]))==row["revision"],
                        "station credit missing from publication")
            # A new publication can arrive while the audit runs. Never label
            # this pair with a different revision or an older station scan.
            require(report["at"]>=release[0],"station scan predates latest publication")
        current=decode((root/"current-reviewed.json").read_bytes())
        require(pointer==current or (snapshot is not None and pointer["authority"]==current["authority"]
                                    and current["revision"]>pointer["revision"]), "publication advanced")
        require(context.unchanged(),"review policy changed during reconciliation")
        require(all(sha(p)==digest for p,digest in originals.items()),"original material changed during reconciliation")
        items = quarantine(holds,directory_holds,chronology)
        for item in items:
            item.update(proofs[item["host"],item["year"]])
        return dict(quarantine=items,station_checked=station is not None,replaced_directory_holds=replaced,
                    evidence_generation=generation,uncredited=uncredited,
                    **(dict(program=program,released=releases) if program else {}),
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
