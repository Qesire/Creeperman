"""Native Catalog / Pages integration, called by the private discovery owner.

Generate plans from the discovery database. No observations, parser rows,
source-file changes, evidence judgments, request clocks or robots states are
created, reset or replaced by this module.
"""
from __future__ import annotations

import json
import time
from collections import Counter
from copy import deepcopy
from urllib.parse import urlsplit

from .. import (catalog_relevance, robots_http, source_frontier, source_intake,
                source_page_relevance, source_pages, source_retirement)
from . import discovery_growth as growth
from .common import fingerprint, require, wire

ACTIVE = "d140-discovery-growth-v1"


def _metadata(raw):
    if not raw:
        return "", []
    record = json.loads(raw)
    title = ""
    for key in ("title", "anchor", "text", "label"):
        value = record.get(key)
        if isinstance(value, str) and value.strip():
            title = " ".join(value.split())[:160]
            break
    fields = ("title", "anchor", "temporalCoverage", "temporal_coverage", "coverage", "archive_date",
              "temporal_fields")
    years = {int(y) for field in fields for y in source_frontier.YEARS.findall(str(record.get(field, ""))[:500])}
    return title, sorted(years)


def snapshot(db):
    """Bounded read of the selected catalog operations and exact public hosts.

    The result is private. No URL parameters, content bodies or raw catalog
    search terms are needed. This fits either compact or legacy observations.
    """
    seen, pages, candidates, links, robots = set(), [], [], {}, []
    for provider, action, key in db.execute(
            """SELECT provider,action,json_extract(spec,'$.key') FROM tasks
               WHERE provider IN ('zenodo','datacite')"""):
        seen.add(growth.seen_key(provider, action, key))
    for host in growth.HOSTS:
        prefix = "https://" + host + "/"
        bounds = prefix, prefix + chr(0x10ffff)
        for url, decision in db.execute(
                "SELECT url,decision FROM page_robots_decisions WHERE url>=? AND url<?", bounds):
            if growth.public_link(url):
                robots.append([url, json.loads(decision).get("allowed") is True])
        for url, depth, state, doc in db.execute(
                "SELECT url,depth,state,document_id FROM page_tasks WHERE url>=? AND url<?", bounds):
            if not growth.public_link(url):
                continue
            pages.append([url, depth, state])
            if state not in {"parsed", "reused_local"} or not doc:
                continue
            # Restrict to actual outgoing links on a retained parent, even
            # when they have not yet passed the native candidate classifier.
            for raw, rid, loc in db.execute(
                    "SELECT body,resource_id,locator FROM observations WHERE parent=?", (doc,)):
                child = growth.public_link(json.loads(raw).get("url"))
                if not child or child == url or urlsplit(child).netloc != host:
                    continue
                proof = fingerprint([doc, rid, loc])
                title, years = _metadata(raw)
                links[child, url, proof] = [child, url, title, years, proof]
        for cid, url, kind, state in db.execute(
                "SELECT id,url,kind,state FROM source_candidates WHERE url>=? AND url<? ORDER BY url,id", bounds):
            if not growth.public_link(url):
                continue
            witnesses = db.execute("""SELECT o.body,o.parent,o.resource_id,o.locator
                FROM source_candidate_witnesses w JOIN observations o USING(parent,resource_id,locator)
                WHERE w.candidate_id=? ORDER BY w.parent,w.resource_id,w.locator""", (cid,))
            start = len(candidates)
            for body, parent, rid, loc in witnesses:
                title, years = _metadata(body)
                candidates.append([url, kind, state, title, years, fingerprint([parent, rid, loc])])
            if len(candidates) == start:
                candidates.append([url, kind, state, "", [], None])
    return dict(schema=growth.SURVEY, pages=sorted(pages), robots=sorted(robots), seen=sorted(seen),
                candidates=candidates, links=sorted(links.values()), omitted={})


def _denied(pages, url, user_agent, now):
    """Only apply an existing fresh veto. A miss does not grant a GET."""
    from protego import Protego

    cached = pages._robots_state("https://" + urlsplit(url).netloc)
    if not (cached and cached["expires"] > now and cached["body"] is not None
            and robots_http.same_variant(cached, user_agent)):
        return False
    if cached["code"] not in {200, 404, 410}:
        return True
    text = cached["body"] if cached["code"] == 200 else b""
    return not robots_http.decision(Protego.parse(text.decode("utf8", "replace")), url, user_agent, 0)["allowed"]


def file_checks(db, files):
    """Run the existing native file gate. Never manufacture missing candidates."""
    checked = []
    for row in files:
        items = []
        for cid, in db.execute("""SELECT id FROM source_candidates
                WHERE url=? AND state='pending' AND kind IN ('archive_index','source_file','archive_derivative')
                ORDER BY id""", (row["url"],)):
            result = source_intake.candidate_admission(db, cid)
            task = result.get("task") or {}
            items.append(dict(candidate_id=cid, allowed=result["allowed"], action=result["action"],
                              reason=result["reason"], target_years=result.get("target_years", []),
                              format=task.get("format"), format_binding=task.get("format_binding")))
        checked.append(dict(url=row["url"], proof=row["proof"], decisions=items,
                            filename_hint=source_intake.format_binding({}, row["url"]),
                            status="native_intake" if items else "source_witness_required"))
    return checked


def _history(db):
    row = db.execute("SELECT value FROM settings WHERE key=?", (ACTIVE,)).fetchone()
    return json.loads(row[0]) if row else {}


def _task(seed):
    return source_frontier.spec(seed["provider"], seed.get("action", "search"), seed["key"])


def _installed(db, active):
    """A changed observation with the same authorities needs no write lock."""
    present = {key for key, in db.execute("SELECT operation FROM source_catalog_seeds")}
    if any(source_retirement.operation(_task(s)) not in present for s in active["seeds"]):
        return False
    row = db.execute("SELECT value FROM settings WHERE key=?", (source_page_relevance.CONFIG_KEY,)).fetchone()
    scopes = {source_frontier.digest(s) for s in json.loads(row[0])["scopes"]} if row else set()
    return all(source_frontier.digest(s) in scopes for s in active["scopes"])


def _policies(frontier, old, current, *, seeds, scopes):
    """Change only the owner's additions. Retain externally registered assets."""
    db = frontier.db
    base_ops = {source_retirement.operation(_task(s)) for s in seeds["seeds"]}
    base_ids = {source_frontier.digest(s) for s in scopes["scopes"]}
    previous = {source_retirement.operation(_task(s)) for s in old.get("seeds", [])} - base_ops
    previous_scopes = {source_frontier.digest(s) for s in old.get("scopes", [])} - base_ids
    extra = {source_retirement.operation(_task(s)): _task(s) for s in current["seeds"]}
    catalog = {key: json.loads(value) for key, value in db.execute(
        "SELECT operation,spec FROM source_catalog_seeds")}
    wanted = {op: t for op, t in catalog.items() if op not in previous}
    wanted.update(extra)
    if wanted.keys() != catalog.keys():
        catalog_relevance.register_seeds(db, {"seeds": list(wanted.values())})
    row = db.execute("SELECT value FROM settings WHERE key=?", (source_page_relevance.CONFIG_KEY,)).fetchone()
    require(row, "initialize the Pages owner before growth")
    configured = json.loads(row[0])
    existing = {source_frontier.digest(s): s for s in configured["scopes"]}
    merged = {sid: s for sid, s in existing.items() if sid not in previous_scopes}
    merged.update((source_frontier.digest(s), s) for s in current["scopes"])
    if existing.keys() != merged.keys():
        source_page_relevance.configure(db, {**configured, "scopes": list(merged.values())})
    # Native initialization may have already dropped a previous authority.
    # Re-evaluate the existing rows too, never enqueue them a second time.
    for s in old.get("seeds", []):
        tid = source_frontier.digest(_task(s))
        if db.execute("SELECT 1 FROM tasks WHERE id=? AND state IN ('queued','relevance_blocked')",
                      (tid,)).fetchone():
            frontier.review_catalog_task(tid)
    policy = source_page_relevance.configuration(db)
    for scope in old.get("scopes", []):
        row = db.execute("""SELECT * FROM page_tasks WHERE url=?
                         AND state IN ('queued','scope_excluded','relevance_blocked')""",
                         (scope["observed_url"],)).fetchone()
        if row:
            source_page_relevance.record(db, row, source_page_relevance.evaluate(db, row, scopes=policy))
    return len(wanted.keys() - catalog.keys()), len(merged.keys() - existing.keys())


def deactivate(frontier, *, seeds, scopes):
    """Remove only current growth authorities. Keep all receipts and IDs."""
    db = frontier.db
    prior = _history(db)
    if not prior or prior.get("enabled") is False:
        return False
    with db:
        db.execute("BEGIN IMMEDIATE")
        _policies(frontier, prior, {"seeds": [], "scopes": []}, seeds=seeds, scopes=scopes)
        db.execute("UPDATE settings SET value=? WHERE key=?", (wire(dict(prior, enabled=False)).decode(), ACTIVE))
    return True


def _allowed_path(url, exact_paths):
    return exact_paths is True or url in (exact_paths or ())


def apply(frontier, *, seeds, scopes, providers, routes, retained=(), consumed=(), feedback=(),
          exact_paths=False, user_agent="Creeperman-D140", setup=None):
    """Append fresh operations while the Catalog owner holds its producer lock.

    Call immediately after Producer._initialize and again on relevant changes.
    Pass the original trusted configuration each time. Do not give workers
    access to this entry point. The native owner exclusively handles HTTP.
    """
    db = frontier.db
    require(not db.in_transaction, "growth needs an independent owner turn")
    pages = source_pages.PageFrontier(frontier)
    # The history outlives a narrower host/path whitelist and a disable/enable
    # cycle. It is never treated as permission under a changed base policy.
    binding = fingerprint([growth.SCHEMA, seeds, scopes])
    version = db.execute("PRAGMA data_version").fetchone()[0]
    previous = _history(db)
    history = dict(binding=binding, seeds=[], scopes=[], origins={}, enabled=True)
    if previous.get("binding") == binding:
        history = dict(deepcopy(previous), enabled=True)
    survey = snapshot(db)
    proposal = growth.plan(survey, seeds=seeds, scopes=scopes, providers=providers, routes=routes,
                           retained=retained, consumed=consumed, feedback=feedback)
    additions = growth.overlay(proposal, seeds=seeds, scopes=scopes, exact_paths=exact_paths)
    decisions = Counter()
    new_catalog, new_pages = [], []
    now = time.time()
    for item, seed in zip(proposal["catalog"], additions["added_seeds"], strict=True):
        tid = source_frontier.digest(item["task"])
        if db.execute("SELECT 1 FROM tasks WHERE id=?", (tid,)).fetchone():
            decisions["existing_task"] += 1
        elif source_retirement.lookup(db, item["task"]):
            decisions["retired"] += 1
        elif _denied(pages, item["endpoint"], user_agent, now):
            decisions["robots_denied"] += 1
        else:
            new_catalog.append((item, seed))
            history["origins"][tid] = item["parent"]
    by_url = {p["url"]: p for p in proposal["pages"]}
    for scope in additions["added_scopes"]:
        url = scope["observed_url"]
        if db.execute("SELECT 1 FROM page_tasks WHERE url=?", (url,)).fetchone():
            decisions["existing_page"] += 1
        elif _denied(pages, url, user_agent, now):
            decisions["robots_denied"] += 1
        else:
            new_pages.append((by_url[url], scope))
    file_rows = [r for r in proposal["files"] if not _denied(pages, r["url"], user_agent, now)]
    if len(file_rows) != len(proposal["files"]):
        decisions["robots_denied"] += len(proposal["files"]) - len(file_rows)
    checks = file_checks(db, file_rows)
    history["seeds"].extend(seed for _, seed in new_catalog)
    history["scopes"].extend(scope for _, scope in new_pages)
    excluded = {growth.identity(u) for u in consumed}
    covered = {growth.identity(u) for u in retained}
    vetoes = {growth.identity(u) for u, allowed in survey["robots"] if allowed is not True}
    blocked = excluded | vetoes
    active = dict(seeds=[], scopes=[])
    for seed in history["seeds"]:
        task = _task(seed)
        origin = history["origins"][source_frontier.digest(task)]
        host = growth.ENGINES[seed["provider"]]
        if (seed["provider"] in providers and routes.get(host, {}).get("provider") == seed["provider"]
                and urlsplit(origin).netloc in routes and growth.identity(origin) not in blocked
                and not source_retirement.lookup(db, task)
                and not _denied(pages, source_frontier.endpoint(task), user_agent, now)):
            active["seeds"].append(seed)
    for scope in history["scopes"]:
        url = scope["observed_url"]
        if (scope["host"] in routes and growth.identity(url) not in blocked | covered
                and growth.identity(scope["observed_parent"]) not in blocked
                and not _denied(pages, url, user_agent, now)
                and (_allowed_path(url, exact_paths)
                     or any(source_pages.in_scope(url, sc) for sc in scopes["scopes"]))):
            active["scopes"].append(scope)
    history["policy"] = fingerprint(active)
    extra = merged = 0
    if new_catalog or new_pages or (previous and (history != previous or not _installed(db, active))):
        with db:
            db.execute("BEGIN IMMEDIATE")
            if version != db.execute("PRAGMA data_version").fetchone()[0]:
                return dict(id=proposal["id"], catalog=0, pages=0, files=[], families=[],
                            retry="refresh_discovery_snapshot", accounting="discovery_only")
            extra, merged = _policies(frontier, previous, active, seeds=seeds, scopes=scopes)
            for item, seed in new_catalog:
                tid = frontier.enqueue(item["task"], seed["family"], 0, item["priority"], "seed:" + seed["family"],
                                       "observed collection derivative " + item["proof"])
                require(frontier.review_catalog_task(tid)["allowed"], "catalog relevance changed")
            for item, scope in new_pages:
                sid = source_frontier.digest(scope)
                require(pages.discovery_allowed(item["url"], scope, scope_id=sid), "page relevance changed")
                pages.enqueue(item["url"], sid, 0, item["priority"], item["parent"],
                              context="observed collection child " + item["proof"])
            if history != previous:
                db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (ACTIVE, wire(history).decode()))
    families = sorted({s["family"] for s in active["seeds"]} | {s["family"] for s in active["scopes"]})
    if setup is not None:
        setup["families"] = sorted(set(setup.get("families", ())) | set(families))
    return dict(id=proposal["id"], catalog=len(new_catalog), pages=len(new_pages), files=checks, families=families,
                diagnostics=dict(decisions), planning=proposal["diagnostics"], restored_catalog=extra,
                restored_scopes=merged, active_catalog=len(active["seeds"]), active_scopes=len(active["scopes"]),
                proposed_paths=[p["url"] for p in proposal["pages"] if p["requires_exact_path"]
                                and not _allowed_path(p["url"], exact_paths)],
                accounting="discovery_only")


def _generation(db, now):
    """Detect relevant changes with indexed URL ranges, not full task scans."""
    markers = [list(r) for r in db.execute("SELECT key,value FROM settings WHERE key IN (?,?) ORDER BY key",
                                            (ACTIVE, source_page_relevance.CONFIG_KEY))]
    for host in growth.HOSTS:
        start = "https://" + host + "/"
        args = start, start + chr(0x10ffff)
        for statement in (
                """SELECT c.id,c.state,d.seq FROM source_candidates c
                   LEFT JOIN source_probe_changes d ON d.candidate_id=c.id
                   WHERE c.url>=? AND c.url<? ORDER BY c.url,c.version""",
                """SELECT url,state,document_id FROM page_tasks WHERE url>=? AND url<? ORDER BY url""",
                """SELECT url,checked,decision FROM page_robots_decisions WHERE url>=? AND url<? ORDER BY url"""):
            markers.append([list(row) for row in db.execute(statement, args)])
    for host in sorted(set(growth.HOSTS) | set(growth.ENGINES.values())):
        origin = "https://" + host
        markers.append([list(r) for r in db.execute(
            "SELECT checked,expires>? FROM page_robots_http WHERE origin=?", (now, origin))])
    markers.append(db.execute(
        "SELECT max(rowid) FROM tasks WHERE provider='zenodo' AND action='detail'").fetchone()[0])
    return fingerprint(markers)


class Driver:
    """One instance per initialized metadata owner. Use outside network calls."""

    def __init__(self, *, seeds, scopes, routes, providers, retained=(), exact_paths=False,
                 user_agent="Creeperman-D140"):
        self.options = dict(seeds=seeds, scopes=scopes, routes=routes, providers=tuple(providers),
                            retained=tuple(retained), exact_paths=exact_paths, user_agent=user_agent)
        self.previous = None
        self.families = set()

    def refresh(self, frontier, *, setup=None, feedback=(), consumed=()):
        """The idle path is read-only. A changed pass never issues HTTP."""
        db = frontier.db
        feedback, consumed = list(feedback), sorted(consumed)
        previous = fingerprint([_generation(db, time.time()), sorted(growth._reviewed_signals(feedback)),
                                consumed])
        if self.previous == previous and (setup is None or self.families.issubset(setup.get("families", ()))):
            return dict(changed=False, catalog=0, pages=0, files=[], accounting="discovery_only")
        version = db.execute("PRAGMA data_version").fetchone()[0]
        report = apply(frontier, **self.options, setup=setup, feedback=feedback, consumed=consumed)
        if "retry" not in report and db.execute("PRAGMA data_version").fetchone()[0] == version:
            # Include this owner's newly queued pages so no redundant full
            # discovery pass follows a successful registration.
            self.previous = fingerprint([_generation(db, time.time()),
                                         sorted(growth._reviewed_signals(feedback)), consumed])
            self.families = set(report["families"])
        return dict(changed=True, **report)
