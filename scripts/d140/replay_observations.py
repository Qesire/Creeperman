"""Read-only replay of the 30 December D141 review-cases.md §B sample.

Run with the desired parser on PYTHONPATH. --inventory skips all page bodies.
--rows streams one private JSON line per receipt followed by the summary. No
network, queues, cache, approvals, B/A checks or writes. A page receipt proves
acquisition, not membership. Never infer a member by ranking today's prospects.
"""
import argparse
import hashlib
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

from creeperman.d140 import directory_found as found, directory_pattern as pattern
from creeperman.d140 import directory_replay, portal
from creeperman.d140.common import decode, digest, fingerprint, require, sha, wire


SAMPLE = "2026-12-30T12:20:38+08:00"
START = datetime.fromisoformat(SAMPLE).timestamp()
# The historical timestamp has only second resolution. Include this second
# in the outer set, never certify membership from a state change within it.
STOP = START + 1
EXPECTED = 346
COVERED = 14
# station-13 qualification dadf31e9c98e. In this release process() always
# indexed the paid receipt *before* writing no_rule + the parser digest.
V13 = "aa8f79225b90db31a0358f6774e4ea59559e86ace23c577545d6afc974761489"
RECEIPTS = """
    SELECT a.attempt_id, a.url_sha256, a.provider, a.issued, a.reported,
           r.sha256, r.bytes
      FROM discovery_attempts a LEFT JOIN discovery_responses r USING(attempt_id)
     WHERE a.provider GLOB 'directory-found-*' AND a.node_id='seeder'
       AND a.lane='pages' AND a.reason='directory_index_received'
       AND a.reported<a.expires AND a.reported<?
     ORDER BY a.reported, a.attempt_id
"""


def _sample(path, pin):
    """Optional independently preserved copy of the actual sampling database."""
    require(not Path(str(path)+"-wal").exists() and sha(path) == digest(pin), "unsealed snapshot")
    with portal.readonly(path) as db:
        rows = list(db.execute("""SELECT m.url,m.input_sha256,m.attempt,p.state,p.updated
                                 FROM original_mentions m JOIN prospects p USING(url)
                                 ORDER BY m.attempt"""))
        require(db.execute("SELECT max(updated) FROM prospects").fetchone()[0] < STOP,
                "snapshot newer than sample")
    require(sha(path) == pin and not Path(str(path)+"-wal").exists(), "snapshot changed")
    require(Counter(r["state"] for r in rows) == {"no_rule": EXPECTED, "covered": COVERED}
            and len({r["url"] for r in rows}) == len({r["attempt"] for r in rows}) == len(rows),
            "different historical sample")
    return {r["attempt"]: (fingerprint(r["url"]), digest(r["input_sha256"]), r["updated"])
            for r in rows if r["state"] == "no_rule"}


def catalog(home, frontier, *, snapshot=None, snapshot_sha256=None):
    """Return the immutable receipt universe and evidence for each identity.

    Do not inner join to the mutable URL index. V13 could replace a body at
    the same URL. Missing indexes and orphan receipts must stay visible.
    """
    require((snapshot is None) == (snapshot_sha256 is None), "snapshot needs its independent sha256")
    sample = _sample(snapshot, snapshot_sha256) if snapshot else None
    with portal.readonly(home/"candidates.sqlite") as db:
        states = {fingerprint(r["url"]): r for r in db.execute("""
            SELECT p.url,p.at,p.state,p.updated,p.detail,o.provider,o.first_seen,
                   r.created,r.task,r.sha
              FROM prospects p LEFT JOIN origins o USING(domain)
              LEFT JOIN rules r ON r.url=p.url""")}
        indexed = {(fingerprint(url), key, aid) for url, key, aid in db.execute(
            "SELECT url,input_sha256,attempt FROM original_mentions")}
    with portal.readonly(frontier) as db:
        receipts = [dict(row) for row in db.execute(RECEIPTS, (STOP,))]
    counts = Counter(r["url_sha256"] for r in receipts)
    rows = []
    for r in receipts:
        key, aid = r["url_sha256"], r["attempt_id"]
        p = states.get(key)
        r["indexed"] = (key, r["sha256"], aid) in indexed
        r["current_state"] = p["state"] if p else None
        r["membership"] = "possible"
        if sample is not None:
            if aid not in sample:
                continue
            url_hash, body_hash, updated = sample.pop(aid)
            require(key == url_hash and r["sha256"] in (body_hash, None) and r["reported"] <= updated,
                    "historical receipt mismatch")
            r["sha256"] = body_hash
            r["membership"] = "snapshot"
            r["decision_at"] = updated
        elif (p and counts[key] == 1 and r["provider"] == p["provider"]
              and None not in (p["first_seen"], p["updated"], p["at"], r["issued"])
              and max(p["at"], p["first_seen"]) <= r["issued"] <= r["reported"] <= p["updated"] < START):
            # Later reclassification is neither a positive nor a negative.
            # Require the unchanged V13 decision AND the unique bound receipt.
            if (r["indexed"] and p["state"] in ("no_rule", "covered")
                    and str(p["detail"]).partition(":")[0] == V13):
                r.update(membership="unchanged_v13" if p["state"] == "no_rule" else "covered_v13",
                         decision_at=p["updated"], parser_sha256=V13)
            elif (p["state"] == "admitted" and p["task"] and p["detail"] == p["task"]
                    and p["sha"] == r["sha256"] and p["created"] is not None
                    and r["reported"] <= p["created"] <= p["updated"]):
                r.update(membership="already_admitted", decision_at=p["updated"],
                         task_sha256=fingerprint(p["task"]), registered_at=p["created"])
        rows.append(r)
    if sample:
        for aid, (key, body_hash, updated) in sample.items():
            rows.append(dict(attempt_id=aid, url_sha256=key, sha256=body_hash,
                             membership="snapshot", current_state=None, indexed=False, bytes=None,
                             decision_at=updated))
    return rows


FIELDS = ("attempt_id", "url_sha256", "provider", "issued", "reported", "sha256", "bytes")
EXCLUDED = {"covered_v13", "already_admitted"}


def manifest(path, pin):
    """Read the original two-stage private JSONL. Never resample today's prospects."""
    data = path.read_bytes()
    require(hashlib.sha256(data).hexdigest() == digest(pin), "different manifest digest")
    inventory, previous, result = {}, {}, None
    for line in data.splitlines():
        row = decode(line)
        stage = row.pop("stage", None)
        require(result is None and stage in ("inventory", "replay", "result"), "unexpected manifest stage")
        if stage == "result":
            result = row
            continue
        aid = row.get("attempt_id")
        target = inventory if stage == "inventory" else previous
        require(isinstance(aid, str) and aid and aid not in target, "missing or duplicate attempt")
        target[aid] = row
    require(result and inventory and inventory.keys() == previous.keys(), "incomplete manifest")
    for aid, row in inventory.items():
        require(row.get("membership") in EXCLUDED | {"possible", "snapshot", "unchanged_v13"}
                and not ({"body","decision","positions","gap"} & row.keys())
                and all(k in previous[aid] and previous[aid][k] == v for k,v in row.items()),
                "inconsistent manifest identity")
        digest(row["url_sha256"])
        if row["bytes"] is not None:
            require(all(k in row for k in FIELDS) and digest(row["sha256"]), "incomplete receipt")
    old = list(previous.values())
    require(all(result.get(k) == v for k,v in summarize(old).items())
            and ("rows_sha256" not in result or result["rows_sha256"] == fingerprint(old)),
            "different manifest summary")
    return list(inventory.values()), previous, result


def _derive(url, raw, observed, version):
    """Observe actual return values in this thread. Never modify the parser.

    Position keys are local to one document, including any section retry.
    An anchor examined for scope need not be a Web URL. A dated position
    need not survive website checks. Do not attribute a more specific cause.
    """
    calls, positions, dated = Counter(), set(), set()
    watch = {id(getattr(pattern, name).__code__):name for name in
             ("_scope_map", "_scoped_rule", "bookmark_list", "dated_section", "content")}
    def returned(frame, event, value):
        if event != "return":
            return
        name = watch.get(id(frame.f_code))
        if not name:
            return
        calls[name] += 1
        if name == "_scope_map" and isinstance(value, dict):
            positions.update(value)
            dated.update(k for k, v in value.items() if v)
        elif name == "_scoped_rule" and value and value[0]:
            calls["with_entries"] += 1
    tracing = sys.getprofile() is None
    if tracing:
        sys.setprofile(returned)
    try:
        rule, entries = pattern.derive(url, raw, observed=observed, structure_version=version)
    finally:
        if tracing:
            sys.setprofile(None)
    details = {}
    if calls["_scope_map"]:
        details.update(scope_passes=calls["_scope_map"], scope_positions=len(positions),
                       dated_positions=len(dated))
    if not rule:
        gap = "undetermined"
        if calls["with_entries"]:
            gap = "rule_not_retained"
        elif calls["_scope_map"]:
            gap = ("no_scope_positions" if not positions else
                   "no_date_bound" if not dated else "dated_without_entry")
        elif calls["bookmark_list"]:
            gap = "bookmark_no_rule"
        elif calls["dated_section"]:
            gap = "calendar_no_rule"
        elif tracing and not calls["content"]:
            gap = "before_content"
        details["gap"] = gap
    return rule, entries, details


def inspect(raw, url, *, version=pattern.VERSION):
    """Run exactly the current interpretation and native position checks."""
    hosts, years = pattern.observations(raw)
    web = sum(kind in ("address", "printed") for marks in hosts.values() for _, kind in marks)
    dates = sum(len(years.get(year, ())) for year in pattern.YEARS)
    view = dict(address_positions=web, year_positions=dates,
                observation_sha256=fingerprint([hosts, years]), names=len(hosts),
                signals=("both" if dates else "address_only") if web else ("year_only" if dates else "neither"))
    rule, entries, details = _derive(url, raw, (hosts, years), version)
    view.update(details)
    view["derived"] = len(entries)
    if not rule:
        return dict(view, decision="no_rule")
    view.update(publication_basis=rule["publication"]["basis"], rule_sha256=fingerprint(rule))
    if not rule["publication"]["basis"]:
        return dict(view, decision="missing_publication")
    parser = found.Rules()
    # proposals() resolves this single parser by family. Restore it even
    # on a failed parse. No authorization or award routes are installed.
    prior = found.review.PARSERS
    try:
        found.review.PARSERS = {**prior, found.FAMILY: parser}
        native = found.pretest(url, raw, rule, parser)
    finally:
        found.review.PARSERS = prior
    view["native"] = len(native)
    view["positions"] = []
    keys = set()
    for item in native:
        selector, year = item["selector"], item["year"]
        issue = pattern.direct_issue(item, year)
        if not issue:
            keys.add((selector["hostname"], year))
        view["positions"].append(dict(position=selector["position"], year=year,
                                      host_sha256=fingerprint(selector["hostname"]), issue=issue,
                                      witness_sha256=fingerprint(item["witness"])))
    view["distinct_keys"] = len(keys)
    return dict(view, decision="source_candidate" if keys else "direct_issue" if native else "native_miss")


def replay(home, frontier, row, *, version=pattern.VERSION):
    if row["bytes"] is None:
        return dict(body="missing_receipt")
    try:
        key = digest(row["url_sha256"])
        path = home/"paid"/("learned-"+key)/"index.json"
        require(path.resolve().is_relative_to((home/"paid").resolve()), "foreign path")
        item = decode(path.read_bytes())
        require(fingerprint(item["url"]) == key, "foreign source")
        if item["attempt_id"] != row["attempt_id"]:
            return dict(body="different_attempt")
        # Do not pin a live WAL snapshot during the much slower HTML pass.
        with portal.readonly(frontier) as db:
            raw, proof = directory_replay.verified_page(db, item)
        require(all(row[k] == proof[k] for k in ("provider", "bytes", "sha256")), "receipt changed")
    except FileNotFoundError:
        return dict(body="expired_url" if row["current_state"] == "expired" else "missing")
    except OSError:
        return dict(body="unreadable")
    except (ValueError, TypeError, KeyError, IndexError, RecursionError):
        return dict(body="invalid")
    try:
        return dict(body="verified", **inspect(raw, proof["url"], version=version))
    except (ValueError, TypeError, KeyError, IndexError, OSError, AttributeError, RecursionError,
            OverflowError, AssertionError) as exc:
        return dict(body="verified", decision="replay_error", error=type(exc).__name__)


def summarize(rows):
    """Conditional bound uses one row per *URL* at the original V13 cut.

    If N identities are unknown and at most M different URLs could fail a
    check, at least max(0,N-M) must pass, assuming complete receipt history.
    This quantity never certifies an individual, nor an admission.
    """
    known = [r for r in rows if r["membership"] in ("snapshot", "unchanged_v13")]
    possible = [r for r in rows if r["membership"] == "possible"]
    missing = EXPECTED - len(known)
    require(missing >= 0, "too many historical identities")
    unresolved_urls = len({r["url_sha256"] for r in possible})

    def bound(check):
        certain = sum(check(r) for r in known)
        failures = {r["url_sha256"] for r in possible if not check(r)}
        return dict(named=certain, if_receipts_complete=(certain + max(0, missing-len(failures))
                    if unresolved_urls >= missing else None))

    by_group = defaultdict(list)
    for row in rows:
        by_group[row["membership"]].append(row)
    groups = {key: dict(attempts=len(group), urls=len({r["url_sha256"] for r in group}),
                        indexed=sum(r["indexed"] for r in group),
                        **{field: dict(Counter(r[field] for r in group if r.get(field)))
                           for field in ("current_state", "body", "signals", "decision")})
              for key, group in by_group.items()}
    summary = dict(sample=SAMPLE, expected=EXPECTED, identified=len(known), unidentified=missing,
                   possible_urls=unresolved_urls, shortfall=max(0, missing-unresolved_urls),
                   groups=groups, identities_sha256=fingerprint(
                       sorted((r["attempt_id"],r["url_sha256"],r["sha256"]) for r in known)))
    if any("body" in r for r in rows):
        summary["lower_bounds"] = dict(
            verified=bound(lambda r: r.get("body") == "verified"),
            replayed=bound(lambda r: r.get("decision") not in (None, "replay_error")),
            source_candidate=bound(lambda r: r.get("decision") == "source_candidate"))
    return summary


def _compare(row, previous):
    """Use literal native positions and exact keys, never raw host/year joins."""
    def state(r):
        return r.get("decision") or r.get("body") or "excluded"
    diff = dict(previous_sha256=fingerprint(previous),
                transition=state(previous)+"->"+state(row))
    if not all(r.get("body") == "verified" and r.get("decision") not in (None,"replay_error")
               for r in (previous,row)):
        return diff
    def positions(r):
        return {(p["host_sha256"],p["year"],tuple(p["position"])):p["witness_sha256"]
                for p in r.get("positions",()) if not p["issue"]}
    before, after = positions(previous), positions(row)
    old, new = {k[:2] for k in before}, {k[:2] for k in after}
    return dict(diff, added_positions=len(after.keys()-before.keys()),
                lost_positions=len(before.keys()-after.keys()),
                changed_witnesses=sum(before[k] != after[k] for k in before.keys() & after.keys()),
                added_keys=len(new-old), lost_keys=len(old-new),
                same_observations=row.get("observation_sha256") == previous.get("observation_sha256"))


def _diagnostics(rows):
    by_group = defaultdict(list)
    for row in rows:
        by_group[row["membership"]].append(row)
    return {key: dict(
        gap=dict(Counter(r["gap"] for r in group if "gap" in r)),
        transitions=dict(Counter(r["transition"] for r in group if "transition" in r)),
        frontier=dict(Counter(r["frontier"] for r in group if "frontier" in r)),
        comparable=sum("added_keys" in r for r in group),
        **{field:sum(r.get(field, 0) for r in group) for field in
           ("added_positions","lost_positions","changed_witnesses","added_keys","lost_keys")})
        for key, group in by_group.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--home", type=Path, default=Path("private/cloud/search-factory"))
    parser.add_argument("--frontier", type=Path, default=Path("state/frontier/frontier.sqlite"))
    parser.add_argument("--snapshot", type=Path, help="original candidates.sqlite backup from the sample")
    parser.add_argument("--snapshot-sha256", help="independently retained backup digest")
    parser.add_argument("--manifest", type=Path, help="pinned two-stage inventory/replay JSONL")
    parser.add_argument("--manifest-sha256", help="independently retained complete JSONL digest")
    parser.add_argument("--structure-version", type=int, default=pattern.VERSION,
                        choices=range(11, pattern.VERSION+1))
    parser.add_argument("--inventory", action="store_true")
    parser.add_argument("--rows", action="store_true")
    args = parser.parse_args()
    prior = {}
    version = args.structure_version
    if args.manifest or args.manifest_sha256:
        require(args.manifest and args.manifest_sha256 and not args.snapshot and not args.snapshot_sha256,
                "specify one complete manifest and digest")
        rows, prior, original = manifest(args.manifest, args.manifest_sha256)
        with portal.readonly(args.frontier) as db:
            paid = {r["attempt_id"]: r for r in db.execute(RECEIPTS, (STOP,))}
    else:
        rows = catalog(args.home, args.frontier, snapshot=args.snapshot, snapshot_sha256=args.snapshot_sha256)
    if args.rows and prior:
        for row in rows:
            print(wire(dict(stage="inventory", **row)).decode())
    for row in rows:
        if prior:
            receipt = paid.get(row["attempt_id"])
            row["frontier"] = ("missing" if receipt is None or receipt["bytes"] is None else
                               "same" if all(row.get(k) == receipt[k] for k in FIELDS) else "changed")
        if not args.inventory and row["membership"] not in EXCLUDED:
            if row.get("frontier","same") == "same":
                row.update(replay(args.home, args.frontier, row, version=version))
            else:
                row.update(body=row["frontier"]+"_receipt")
        if prior and not args.inventory:
            row.update(_compare(row, prior[row["attempt_id"]]))
        if args.rows:
            item = dict(stage="replay", **row) if prior else dict(kind="receipt", **row)
            print(wire(item).decode(), flush=True)
    report = summarize(rows)
    if prior:
        report.update(stage="result", manifest_sha256=args.manifest_sha256,
                      previous_version=original.get("structure_version"))
    report.update(kind="summary", inventory=args.inventory, snapshot_sha256=args.snapshot_sha256,
                  structure_version=version, loaded_version=pattern.VERSION, rows_sha256=fingerprint(rows),
                  diagnostics=_diagnostics(rows), receipt_set_sha256=fingerprint(sorted(
                      [r.get(k) for k in FIELDS] for r in rows)),
                  program={Path(m.__file__).name: sha(Path(m.__file__))
                           for m in (pattern, found, found.review, found.source_execution, directory_replay)},
                  script=sha(Path(__file__)))
    print(wire(report).decode())


if __name__ == "__main__":
    main()
