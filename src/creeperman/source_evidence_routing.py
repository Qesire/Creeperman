"""Project accepted review actions onto the existing capture work queue.

This cache is reconstructible and connection-local. It grants no website year
and never changes a source receipt or the authoritative reviewed ledger.
"""
from collections import Counter, OrderedDict
from pathlib import Path
import json
import sqlite3
import uuid

from .core import YEARS, bit
from .source_review import _bound_rule, _digest, _prepared_rule, _qualification, identity, validate_review_manifest
from .store import Store
from .year_masks import years_of

ALL_YEARS = sum(bit(year) for year in YEARS)


def gap_route(row):
    detail = row.get("qualification") or {}
    actions = detail.get("next_actions") or []
    coverage = detail.get("coverage") or {}
    covered = sum(bit(year) for year in coverage.get("covered_years", []))
    if detail.get("status") == "qualified":
        covered |= bit(row.get("year"))
        route = "scoring_wait" if detail.get("settlement_status") == "score_pending" else "extended_scoring_wait"
        return route, 0, covered, actions
    if detail.get("resolution") == "covered_by_independent_witness":
        return "covered", 0, covered, actions
    if "lookup_exact_host_year" not in actions:
        return "source_action_required", 0, covered, actions
    remaining = coverage.get("remaining_years")
    if remaining is not None:
        mask = sum(bit(year) for year in remaining)
    elif type(row.get("year")) is int:
        mask = bit(row["year"])
    else:
        mask = ALL_YEARS
    return "capture_lookup", mask & ~covered, covered, actions


class EvidenceRoutes:
    """A bounded set of source reviews, indexed on disk by retained row/key."""

    def __init__(self, db, hub, *, max_sources=4):
        self.db, self.hub, self.max_sources = db, Path(hub), max_sources
        self.cache = OrderedDict()
        db.executescript("""
            CREATE TEMP TABLE IF NOT EXISTS evidence_routes(
              job TEXT,line INTEGER,host TEXT,mask INTEGER,route TEXT,actions TEXT,body TEXT,checked INTEGER,
              PRIMARY KEY(job,line)) WITHOUT ROWID;
            CREATE TEMP TABLE IF NOT EXISTS evidence_route_witnesses(
              job TEXT,host TEXT,mask INTEGER,PRIMARY KEY(job,host)) WITHOUT ROWID;
            CREATE TEMP TABLE IF NOT EXISTS evidence_route_proofs(
              job TEXT,host TEXT,year INTEGER,evidence_id TEXT,line INTEGER,
              PRIMARY KEY(job,host,year)) WITHOUT ROWID;
            CREATE TEMP TABLE IF NOT EXISTS evidence_route_versions(
              job TEXT PRIMARY KEY,token TEXT) WITHOUT ROWID;
        """)

    def load(self, job, task, parser, review, *, sidecar_path=None):
        reference = review.get("result") or {}
        active = "evidence_gap_records" in (review.get("stats") or {})
        sidecar = None
        if active:
            Store.check_ref(reference)
            sidecar = (Path(sidecar_path) if sidecar_path is not None else
                       self.hub / "results" / (reference["sha256"] + ".jsonl"))
        bound = {**task, "schema": "source-execution-v1", "input": parser["input"]}
        signature = (parser["result"]["sha256"], reference.get("sha256"), review.get("policy_sha256"),
                     _digest(bound), _digest(review), parser.get("stats", {}).get("records"),
                     identity(sidecar) if sidecar is not None else None)
        cached = self.cache.get(job)
        version = self.db.execute("SELECT token FROM evidence_route_versions WHERE job=?", (job,)).fetchone()
        if cached and cached["identity"] == signature and version is not None and version[0] == cached["token"]:
            self.cache.move_to_end(job)
            return cached
        rules = [_prepared_rule(bound, rule) for rule in (review.get("review_policy") or {}).get("rules", [])
                 if _bound_rule(bound, rule)]
        source_years = sorted({y for y in (task.get("source_semantics") or {}).get("core_years", [])
                               if type(y) is int and y in YEARS})
        if not source_years:
            source_years = sorted({rule["edition_year"] for rule in rules if "directory" in rule["profile"]
                and type(rule.get("edition_year")) is int and rule["edition_year"] in YEARS
                and rule.get("edition_sha256") == bound["input"]["sha256"] and rule.get("date_locator")})
        summary = {"identity": signature, "token": uuid.uuid4().hex, "active": active,
                   "bound": bound, "rules": {rule["id"]: rule for rule in rules},
                   "review_sha256": reference.get("sha256"),
                   "review_policy_sha256": review.get("policy_sha256"), "routes": {}, "sidecar_bytes_read": 0}
        counts = Counter()
        self.db.execute("SAVEPOINT source_evidence_routes")
        try:
            self.db.execute("DELETE FROM evidence_routes WHERE job=?", (job,))
            self.db.execute("DELETE FROM evidence_route_witnesses WHERE job=?", (job,))
            self.db.execute("DELETE FROM evidence_route_proofs WHERE job=?", (job,))

            def witness(hostname, mask):
                if mask:
                    self.db.execute("""INSERT INTO evidence_route_witnesses VALUES(?,?,?)
                        ON CONFLICT(job,host) DO UPDATE SET mask=mask | excluded.mask""", (job, hostname, mask))

            def observe(row):
                if row.get("record_type") == "host_year" and row.get("review_status") == "verified_web_year":
                    proof = row["decision"]
                    self.db.execute("INSERT INTO evidence_route_proofs VALUES(?,?,?,?,?)", (
                        job, row["hostname"], row["year"], proof["evidence_id"], proof["parser_record_line"]))
                    witness(row["hostname"], bit(row["year"]))
                elif row.get("record_type") == "evidence_gap":
                    coverage = row["qualification"].get("coverage")
                    if coverage is not None:
                        # Diagnostics become an execution gate here. Only
                        # independent decisions actually verified in this
                        # sidecar may remove years from a capture request.
                        expected = [row["year"]] if type(row.get("year")) is int else source_years or None
                        proofs = coverage.get("witnesses", [])
                        if (coverage.get("query_years") != expected
                                or sorted({w["year"] for w in proofs}) != coverage.get("covered_years")):
                            raise ValueError("review coverage differs from its exact query scope or witnesses")
                        for proof in proofs:
                            found = self.db.execute("""SELECT 1 FROM evidence_route_proofs
                                WHERE job=? AND host=? AND year=? AND evidence_id=? AND line=?""", (
                                    job, row["hostname"], proof["year"], proof["evidence_id"],
                                    proof["parser_record_line"])).fetchone()
                            if found is None:
                                raise ValueError("review coverage names no verified exact-host/year witness")
                    route, mask, covered, actions = gap_route(row)
                    self.db.execute("INSERT INTO evidence_routes VALUES(?,?,?,?,?,?,?,0)", (
                        job, row["parser_record_line"], row["hostname"], mask, route, json.dumps(actions), json.dumps(row)))
                    witness(row["hostname"], covered)
                    counts[route] += 1

            if active:
                validate_review_manifest(task, parser, review, sidecar, row_observer=observe)
                summary.update(routes=dict(counts), sidecar_bytes_read=reference["bytes"])
            self.db.execute("INSERT OR REPLACE INTO evidence_route_versions VALUES(?,?)", (job, summary["token"]))
            # Eviction is in the same transaction as the derived index. The
            # token check above detects a caller rolling back either operation.
            for old in list(self.cache):
                if old != job and len(self.cache) >= self.max_sources:
                    self.cache.pop(old)
                    for table in ("evidence_routes", "evidence_route_witnesses", "evidence_route_proofs", "evidence_route_versions"):
                        self.db.execute(f"DELETE FROM {table} WHERE job=?", (old,))
                    break
            self.db.execute("RELEASE source_evidence_routes")
        except BaseException as exc:
            self.db.execute("ROLLBACK TO source_evidence_routes")
            self.db.execute("RELEASE source_evidence_routes")
            self.cache.pop(job, None)
            if isinstance(exc, sqlite3.IntegrityError):
                raise ValueError("review action index contains duplicate or invalid bindings") from exc
            raise
        self.cache[job] = summary
        self.cache.move_to_end(job)
        return summary

    def bind_parser_row(self, job, row):
        """Check gap ordinals during the screen's existing full parser pass."""
        found = self.db.execute("SELECT body FROM evidence_routes WHERE job=? AND line=?",
                                (job, row["record_line"])).fetchone()
        if found is None:
            return
        gap, record = json.loads(found[0]), row.get("record") or {}
        locator = record.get("record_locator") or record.get("locator")
        if (row.get("record_type") != "observation" or gap["hostname"] != record.get("hostname")
                or gap.get("record_locator") != locator):
            raise ValueError("review action ordinal/hostname/locator differs from retained parser")
        detail = gap["qualification"]
        if detail["status"] == "qualified":
            summary = self.cache[job]
            source_sha = summary["bound"]["input"]["sha256"]
            if (record.get("source_sha256") not in (None, source_sha)
                    or isinstance(record.get("source_ref"), dict) and record["source_ref"].get("sha256") != source_sha):
                raise ValueError("scoring wait witness differs from the completed source")
            rule = summary["rules"].get(detail.get("rule_id"))
            qualified = _qualification(summary["bound"], record, rule) if rule is not None else None
            if qualified is None or qualified[0] != gap["year"] or rule["profile"] != detail.get("profile_id"):
                raise ValueError("scoring wait lacks a qualified retained parser witness")
        elif gap["year"] != (record.get("observed_year") if record.get("year_evidence_for_target") is not False else None):
            raise ValueError("review action year differs from retained parser")
        self.db.execute("UPDATE evidence_routes SET checked=1 WHERE job=? AND line=?", (job, row["record_line"]))

    def finish_parser(self, job):
        if self.db.execute("SELECT 1 FROM evidence_routes WHERE job=? AND checked=0 LIMIT 1", (job,)).fetchone():
            raise ValueError("review action names a missing retained parser row")

    def allowed(self, job, line, hostname, years, *, legacy=False):
        summary = self.cache[job]
        if not summary["active"]:
            return tuple(years), None
        row = self.db.execute("SELECT host,mask,route,actions FROM evidence_routes WHERE job=? AND line=?", (job, line)).fetchone()
        mask = sum(bit(year) for year in years)
        route, actions = "legacy_query_hypothesis" if legacy else "no_capture_action", []
        if row is not None:
            if row[0] != hostname:
                raise ValueError("review action differs from the retained parser hostname")
            mask &= row[1]
            route, actions = row[2], json.loads(row[3])
        elif not legacy:
            mask = 0
        known = self.db.execute("SELECT mask FROM evidence_route_witnesses WHERE job=? AND host=?", (job, hostname)).fetchone()
        mask &= ~(known[0] if known else 0)
        permitted = tuple(years_of(mask))
        return permitted, {"review_sha256": summary["review_sha256"],
            "review_policy_sha256": summary["review_policy_sha256"], "route": route,
            "next_actions": actions, "remaining_years": list(permitted)}
