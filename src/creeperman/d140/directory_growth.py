"""Learn directory searches and review yield from acknowledged D140 originals.

The private journal is local to the operator. It contains no source bodies.
Its atomic projection can be copied to a Frontier, where explicit provider
scope and a fresh grant are still mandatory. Nothing here writes to B or A.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import date
import gzip
import hashlib
from pathlib import Path
import re
import time
from urllib.parse import quote, unquote, urlsplit

from .. import source_pages, source_review
from . import directory_yield, evidence, issue_growth, material_routes, native, proposal_overlap, resource_archives
from .common import (DEFAULT_LIMITS, MIB, bind, database, decode, digest, fingerprint, identifier,
                     integer, mkdir, require, save, seconds, wire)

SCHEMA = "d140.directory-growth.v1"
DDL = """
CREATE TABLE IF NOT EXISTS debits(
 aid TEXT PRIMARY KEY, signature TEXT, provider TEXT, reported REAL, requests INTEGER, volume INTEGER,
 duration REAL, objects INTEGER, failures INTEGER, reviewed TEXT, original TEXT);
CREATE TABLE IF NOT EXISTS pairs(
 provider TEXT, pair TEXT, first_seen REAL, PRIMARY KEY(provider,pair)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS citations(
 url TEXT, provider TEXT, parent TEXT, aid TEXT, witness BLOB, PRIMARY KEY(url,provider,parent)) WITHOUT ROWID;
"""
_LIST = re.compile(r"(?:^|/)(?:backissues|backno|archives?|issues|newsletters?|bulletins?|news|whatsnew|"
                   r"magazines?|directories|journals?|webguide|reviews?)(?:/|\.html?|/index\.html?)?$", re.I)
_LABEL = re.compile(r"\b(?:annuaire|sites? (?:of the (?:day|week|month|year)|du jour)|"
                    r"(?:cool|great|best|top|hot) (?:web ?)?sites?|web (?:awards?|directory)|"
                    r"internet (?:resources|guides?)|newsletter|issue archive|ntknow|ntk|"
                    r"www-tipp der woche|surftipps|mediarubrieken|links van de week|"
                    r"la crónica de internet|web de la semana|web ?site reviews?)\b|"
                    r"バックナンバー|注目サイト|サイト大賞|网站评选|好站票選|網站評介|網站推薦|分類目錄", re.I)
_PATH = re.compile(r"https?://[a-zA-Z0-9.-]+(?:/[a-zA-Z0-9._~/%-]*)?")
_UNSAFE = re.compile(r"(?i)token|password|logout|login|sign[-_]?in|credential|private|[a-z0-9]{40,}|"
                     r"\.(?:zip|gz|exe|jpg|gif|pdf|png|mp[34]|doc|iso)$")
# Printed titles categorize an index only. These signals never qualify an external site.
def signal(url, label):
    if _LIST.search(urlsplit(url).path):
        return "archive"
    if _LABEL.search(label):
        return "editorial"
    editorial = issue_growth.classify("", label) if label and not label.startswith(("http:", "https:")) else None
    return editorial or ("list-archive" if resource_archives.calendar(url) or resource_archives.listinfo(url) else None)


def public(value):
    if not (isinstance(value, str) and len(value) <= 512 and _PATH.fullmatch(value)
            and not _UNSAFE.search(value)):
        return None
    if "%" in value:
        # Some archived publications have a UTF-8 title in the path.
        # Keep the exact wire spelling. Encoded ASCII, delimiters, controls,
        # noncanonical escapes and alternate spellings remain out of scope.
        path = value.split("/", 3)[-1]
        try:
            label = unquote(path, errors="strict")
        except UnicodeDecodeError:
            return None
        if (quote(label) != path or any(not c.isascii() and not "\u3400" <= c <= "\u9fff"
                                       for c in label)):
            return None
    url = source_pages.page_url(value)
    if not url:
        return None
    parsed = urlsplit(url)
    if (parsed.hostname.endswith((".local", ".internal", ".localhost", ".onion")) or "//" in parsed.path
            or len(parsed.hostname) > 253 or not all(re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label)
                                                     for label in parsed.hostname.split("."))):
        return None
    return "https://" + parsed.hostname + parsed.path


def _printed(row, raw):
    """Require one uninterrupted, accepted literal inside a single visible HTML text node."""
    ex = row.get("extraction") or {}
    start = ex.get("character_start")
    nodes = ex.get("text_nodes")
    if not (row.get("reference_role") == "visible_text" and row.get("reference_value") == raw
            and row.get("original_url") == raw and ex.get("channel") == "html_visible_text"
            and ex.get("status") == "accepted" and ex.get("reconstruction") == []
            and type(start) is int and start >= 0 and row.get("position") == ["visible_character", start]
            and ex.get("character_end") == start + len(raw) and ex.get("fragments") == [[start, start + len(raw)]]
            and isinstance(nodes, list) and len(nodes) == 1 and isinstance(nodes[0], dict)
            and nodes[0].get("visible_start") == start and nodes[0].get("visible_end") == start + len(raw)):
        return None
    return nodes[0].get("html_position")


def lead(row, parent):
    """Only literal public anchors or printed archive URLs. Generated links carry no authority."""
    if not (row.get("source_original_url") == parent and not row.get("rewrite")
            and (row.get("extraction") or {}).get("status", "accepted") == "accepted"):
        return None
    raw = row.get("raw_reference")
    if not isinstance(raw, str) or len(raw) > 512 or not _PATH.fullmatch(raw):
        return None
    printed = row.get("kind") == "text_url"
    if printed:
        pos = _printed(row, raw)
        text = None  # Never use neighboring prose, author names or mail headers as search terms.
    elif (row.get("kind") == "html_reference" and row.get("tag") == "a"
          and row.get("attribute") == "href" and row.get("reference_role") == "navigation"):
        pos, text = row.get("position"), row.get("anchor_text")
    else:
        return None
    url = public(raw)
    if not url or public(row.get("original_url")) != url:
        return None
    host = urlsplit(url).hostname
    if row.get("hostname") != host or host.removeprefix("www.") == urlsplit(parent).hostname.removeprefix("www."):
        return None
    label = " ".join(text.split())[:160] if isinstance(text, str) else ""
    kind = signal(url, label)
    if not kind or not (isinstance(pos, list) and len(pos) == 2 and all(type(n) is int for n in pos)
                        and pos[0] > 0 and pos[1] >= 0):
        return None
    result = dict(url=url, href=raw, label=label, position=pos, signal=kind)
    if printed:
        result["visible_character"] = row["position"][1]
    return result


def inspect_document(folder, task, a, parts, entries, limits=DEFAULT_LIMITS):
    """Consume the entire receipt group before publishing even the first lead."""
    from . import historical_review

    ordered = sorted(parts, key=lambda b: b["manifest"]["subbatch_index"])
    binding = native.validate_sequence([b["manifest"] for b in ordered])
    parent = task["source_url"]
    require(task["data_kind"] == "recorded" and task["task_id"] == a["task_id"]
            and not a["late"] and not a["unknown"] and a["reason"] == "document_verified"
            and a["outcome"] == "complete" and a["reported"] < a["expires"]
            and binding["input"]["bytes"] == a["details"]["input_verified_bytes"],
            "unverified directory original")
    wanted, matches, links = {}, Counter(), {}
    for e in entries:
        (recipe, source, sha), _, pair = proposal_overlap._entry(e)
        selector = source_review._entry_selector_key(e["selector"])
        require(selector and selector not in wanted and (source, sha) == (parent, binding["input"]["sha256"])
                and task["origin_family"] in historical_review.PARSERS
                and material_routes.identify(task) == ("review_required", (recipe,)), "unbound proposal")
        wanted[selector] = pair
    hasher = hashlib.sha256()
    for b in ordered:
        m, ack, batch = b["manifest"], b["receipt"], digest(b["batch_id"])
        require(b["state"] == "CLEANED" and not b["lost"] and b["reported"] <= b["received"]
                and b["reported"] <= b["retired"] == b["cleaned"]
                and m["task_id"] == task["task_id"] and m["attempt_id"] == b["attempt_id"] == a["attempt_id"]
                and batch == m["batch_id"] == ack["batch_id"] and m["payload_sha256"] == ack["sha256"]
                and b["node_id"] == m["node_id"] == ack["node_id"] == a["node_id"], "unacknowledged segment")
        for item in evidence.records(Path(folder)/(batch+".ndjson.zst"), task, m, limits):
            hasher.update(wire(item) + b"\n")
            if item["record_type"] != "observation":
                continue
            row = item["record"]
            if wanted and row.get("source_original_url") == parent and not row["year_evidence_for_target"] \
                    and row["observed_year"] is None and (row.get("extraction") or {}).get("status", "accepted") == "accepted":
                key = source_review._directory_entry_key(row)
                if key in wanted:
                    matches[key] += 1
            if found := lead(row, parent):
                links.setdefault(found["url"], dict(found, source_sha256=binding["input"]["sha256"],
                                                    batch=batch, record_line=item["record_line"]))
    require(hasher.hexdigest() == binding["result"]["sha256"], "parser group changed")
    require(all(matches[key] == 1 for key in wanted), "missing or ambiguous proposal")
    return links, set(wanted.values())


def failed_lookup(reason):
    """Count paid service failures, excluding unsent peer withdrawals and healthy indexes."""
    return (reason or "").startswith(("service_backoff_", "source_http_", "network_")) or reason in (
        "robots_unavailable", "robots_denied", "invalid_robots_redirect", "empty_directory_index")


def record(db, provider, a, *, task=None, parts=(), folder=None, entries=None, limits=DEFAULT_LIMITS,
           count_lookup_failures=True, rescan_leads=False):
    """Idempotent across restarts, including later arrival of a pinned review."""
    name, aid = identifier(provider), identifier(a["attempt_id"])
    c = a["cost"] if task is None else a
    if not c["requests"] or c["unknown"] or a["reported"] is None or a["reported"] >= a["expires"] or a.get("late"):
        return False
    count = integer(c["requests"], 1, a["requests_max"])
    size = integer(c["bytes"], 0, a["bytes_max"])
    elapsed = seconds(a["reported"] - a["issued"])
    ok = task is not None and a["outcome"] == "complete"
    original = None
    if task is not None:
        require(task["task_id"] == a["task_id"] and task["data_kind"] == "recorded"
                and task["provider"] == provider, "foreign directory task")
        original = fingerprint(task["source_url"]) if ok else None
    require(entries is None or ok, "review on an unsuccessful task")
    token = fingerprint(entries) if entries is not None else None
    signature = fingerprint([name, a["issued"], a["reported"], count, size, original, a.get("task_id"),
                             a["reason"], sorted(b["batch_id"] for b in parts)])
    failed = not ok if task is not None else count_lookup_failures and failed_lookup(a["reason"])
    previous = db.execute("SELECT signature,reviewed,failures FROM debits WHERE aid=?", (aid,)).fetchone()
    scan_only = False
    if previous:
        require(previous[0] == signature and (not token or previous[1] in (None, token)), "changed receipt")
        if failed and not previous[2]:
            # Old projections charged the lookup but never counted a refusal.
            # Repair its outcome only after checking the original signature.
            db.execute("UPDATE debits SET failures=1 WHERE aid=?", (aid,))
            return True
        if not token or previous[1] == token:
            if not (ok and rescan_leads):
                return False
            scan_only = True
    links, keys = inspect_document(folder, task, a, parts, [] if scan_only else entries or [], limits) if ok else ({}, set())
    if not scan_only:
        db.execute("""INSERT INTO debits VALUES(?,?,?,?,?,?,?,?,?,?,?)
                      ON CONFLICT(aid) DO UPDATE SET reviewed=excluded.reviewed""",
                   (aid, signature, name, a["reported"], count, size, elapsed, int(ok),
                    int(failed), token, original))
    before = db.total_changes
    for url, item in links.items():
        db.execute("INSERT OR IGNORE INTO citations VALUES(?,?,?,?,?)",
                   (url, name, task["source_url"], aid, wire(item)))
    if scan_only:
        return db.total_changes > before
    db.executemany("""INSERT INTO pairs VALUES(?,?,?) ON CONFLICT(provider,pair)
                      DO UPDATE SET first_seen=min(first_seen,excluded.first_seen)""",
                   [(name, fingerprint(pair), a["reported"]) for pair in keys])
    return True


def pinned(path, expected):
    with gzip.open(path, "rb") as f:
        body = f.read(256*MIB + 1)
    require(len(body) <= 256*MIB, "oversized directory receipts")
    data = decode(body)
    require(fingerprint(data) == digest(expected), "untrusted directory receipts")
    return data


def capture(db, root, trace, review, *, count_lookup_failures=True):
    run = pinned(root/"events.json.gz", trace)
    screened = pinned(root/"review.json.gz", review)
    tasks = {q["task_id"]: q for q in run["queue"]}
    parts = defaultdict(list)
    for b in run["parts"]:
        parts[b["attempt_id"]].append(b)
    require(run["config"]["data_kind"] == "recorded" and len(tasks) == len(run["queue"]),
            "unexpected capture")
    added = 0
    for g in run["grants"]:
        added += record(db, g["provider"], g, count_lookup_failures=count_lookup_failures)
    for a in run["attempts"]:
        q = tasks[a["task_id"]]
        if a["outcome"] == "complete":
            require(q["state"] == "PRODUCED", "unconfirmed original")
        added += record(db, q["provider"], a, task=q["task"], folder=root/"evidence",
                        parts=parts.pop(a["attempt_id"], ()), entries=screened.pop(a["attempt_id"], None))
    require(not screened and not parts, "unmatched directory receipts")
    return added


def statistics(db, through=1e16):
    stats = {}
    for r in db.execute("""SELECT provider,sum(requests),sum(volume),sum(duration),sum(objects),sum(failures)
                           FROM debits WHERE reported<? GROUP BY provider""", (through,)):
        name, requests, size, elapsed, n, failures = r
        pairs, = db.execute("SELECT count(*) FROM pairs WHERE provider=? AND first_seen<?",
                            (name, through)).fetchone()
        stats[name] = dict(requests=requests, bytes=size, seconds=elapsed, objects=n,
                           failures=failures, distinct_pairs=pairs)
    return directory_yield.validate(stats)


def projection(db):
    stats = statistics(db)
    values = directory_yield.scores(stats, stats)
    roots = {}
    for url, name, parent, aid, blob in db.execute("SELECT * FROM citations ORDER BY url, provider, parent"):
        row = roots.setdefault(url, dict(parents=set(), witnesses=0, best=-1.))
        row["parents"].add(name)
        row["witnesses"] += 1
        if values[name] > row["best"]:
            row.update(best=values[name], witness=dict(decode(blob), parent=parent, provider=name, attempt_id=aid))
    leads = [dict(witness=v["witness"], parents=sorted(v["parents"]), witnesses=v["witnesses"])
             for _, v in sorted(roots.items(), key=lambda kv: (-len(kv[1]["parents"]), -kv[1]["best"],
                                                               -kv[1]["witnesses"], kv[0]))]
    return dict(schema=SCHEMA, stats=stats, leads=leads,
                originals=sorted({r[0] for r in db.execute("SELECT original FROM debits WHERE original IS NOT NULL")}))


def _lead_order(item, specialists):
    """Rank the best witnessed path of each cold service before its siblings."""
    w = item["witness"]
    # A specialized parser, a direct directory or editorial lead and a
    # general archive require successively more interpretation. Number of
    # unique referring providers breaks ties. Repeated articles cannot vote.
    group = (0 if w["url"] in specialists else 1 if w["signal"] in issue_growth._RANK or w["signal"] == "list-archive"
             else 2 if w["signal"] == "editorial" else 3)
    return group, -len(set(item["parents"]))


def _specialists():
    from . import directory_feed, linuxfr_archive, netcontrol, review_calendar, serial_calendar
    return {url for k, url in directory_feed.INDEXES.items() if k not in directory_feed.PAGES
            and k not in directory_feed.historical.CONTINUATIONS} | {linuxfr_archive.ROOT, netcontrol.ROOT} | review_calendar.ROOTS | serial_calendar.ROOTS


def _registered(frontier, path, previous):
    """Read one committed service generation, never a pending registry file."""
    from . import portal

    with portal.readonly(frontier) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        # Legacy installations and a not-yet-initialized registry are static.
        if not db.execute("""SELECT 1 FROM sqlite_schema
                WHERE type='table' AND name='directory_services'""").fetchone():
            return 0, {}
        generation, = db.execute("SELECT coalesce(max(generation),0) FROM directory_services").fetchone()
        if not generation:
            return 0, {}
        bound = db.execute("SELECT value FROM identity WHERE name='directory-registry-v1'").fetchone()
        require(bound and bound[0] == wire(str(path.resolve())), "mismatched directory registry")
        if generation == previous[0]:
            return previous
        services = {}
        for name, entry, policy in db.execute("""SELECT s.provider,s.entry,p.policy
                FROM directory_services s LEFT JOIN providers p USING(provider)"""):
            rule = decode(entry)["policy"]
            require(wire(rule) == policy, "mismatched registered directory policy")
            services[name] = rule
        return generation, services


def prospects(data, config, *, services=None):
    """Group a trusted projection for local review. This file grants no network access."""
    require(config["role"] == "frontier" and config["data_kind"] == "recorded"
            and data["schema"] == SCHEMA, "expected recorded directory configuration")
    services = services or {}
    static = config["frontier"]["providers"]
    require(static.keys().isdisjoint(services), "duplicate registered directory provider")
    policies = {**static, **services}
    scope = set(config["directory_feed"]["growth"]["providers"]).union(services)
    require(scope <= policies.keys(), "unknown discovery provider")
    hosts = {}
    for name, rule in policies.items():
        for h in rule["hosts"]:
            require(h not in hosts, "ambiguous directory host")
            hosts[h] = name
    seen, specialists = set(data["originals"]), _specialists()
    result = {}
    for item in sorted(data["leads"], key=lambda x: _lead_order(x, specialists)):
        w = item["witness"]
        url = w["url"]
        host = urlsplit(url).hostname
        service = hosts.get(host)
        if service in item["parents"] or fingerprint(url) in seen:
            continue
        # A parent publisher, personal subdomain or alias is not proof of
        # independence. Group unknown www aliases for review only.
        label = host.removeprefix("www.")
        if label == urlsplit(w["parent"]).hostname.removeprefix("www."):
            continue
        status = "authorized" if service in scope else "outside_scope" if service else "unregistered"
        key = status, service or label
        row = result.setdefault(key, dict(status=status, provider=service, representative=host,
                                signal=w["signal"], specialist=url in specialists, urls=[], parents=set()))
        row["parents"].update(item["parents"])
        row["urls"].append(url)
    for row in result.values():
        row["parents"] = sorted(row["parents"])
    return dict(schema="d140.directory-prospects.v1", profile_sha256=fingerprint(data),
                counts=dict(Counter(k[0] for k in result)), groups=list(result.values()))


def main(argv=None):
    from ..locking import collector_lock
    from . import directory_watch

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", nargs=3, action="append", metavar=("FOLDER", "EVENTS_PIN", "REVIEW_PIN"))
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--frontier", type=Path, help="read-only Frontier sqlite file")
    parser.add_argument("--evidence", type=Path, help="PC directory with signed-off zstd segments")
    parser.add_argument("--review", nargs=2, metavar=("REVIEW_JSON_GZ", "PIN"))
    parser.add_argument("--prospects-config", type=Path,
                        help="write an independent-host review queue beside the private profile")
    parser.add_argument("--follow", action="store_true")
    parser.add_argument("--after-rows", nargs=2, metavar=("DIRECT", "DISCOVERY"), type=int,
                        help="start incremental learning after these two verified activation row IDs")
    parser.add_argument("--rescan-leads", action="store_true",
                        help="once on startup recheck local signed-off frames for newly supported leads")
    parser.add_argument("--interval", type=float, default=5.)
    parser.add_argument("--stop-file", type=Path)
    args = parser.parse_args(argv)
    require(not args.after_rows or (args.frontier and not args.review and not args.rescan_leads),
            "use the full reader for review and explicit rescans")
    require(args.capture or args.frontier, "expected pinned receipts or a local recorded Frontier")
    require(bool(args.frontier) == bool(args.evidence) and
            (args.frontier or not (args.follow or args.review or args.rescan_leads)) and seconds(args.interval) > 0,
            "invalid live directory inputs")
    root = mkdir(args.state)
    target = root/"profile.json"
    reviews = pinned(Path(args.review[0]), args.review[1]) if args.review else None
    captures = args.capture or []
    config = decode(args.prospects_config.read_bytes()) if args.prospects_config else None
    registry = None
    if config and args.frontier and "directory_registry" in config["frontier"]:
        registry = args.prospects_config.resolve().parent / config["frontier"]["directory_registry"]
    registered = 0, {}
    review_path = root/"prospects.json"
    with collector_lock(root/"learn"):
        initial = True
        while True:
            with database(root/"growth.sqlite", write=True, schema=DDL if initial else None) as db:
                if initial:
                    bind(db, "growth", [SCHEMA, "recorded"])
                added = sum(capture(db, Path(folder), events, review) for folder, events, review in captures)
                scanned, waiting = 0, {}
                if args.after_rows:
                    from .directory_tail import ingest
                    delta, scanned, waiting = ingest(db, args.frontier, args.evidence, args.after_rows)
                    added += delta
                elif args.frontier:
                    added += directory_watch.ingest(db, args.frontier, args.evidence, reviews,
                                                    rescan_leads=initial and args.rescan_leads)
                publish = initial or added or not target.is_file()
                if publish:
                    result = projection(db)
            # A crash before publication is repaired unconditionally on restart.
            if publish:
                save(target, result, replace=True)
            if config is not None:
                previous = registered[0]
                if registry is not None:
                    registered = _registered(args.frontier, registry, registered)
                # An approval alone changes the review queue. Do not churn
                # the signed-off profile or wake its readers a second time.
                if publish or previous != registered[0] or not review_path.is_file():
                    save(review_path, prospects(result, config, services=registered[1]), replace=True)
            if publish:
                hosts = {urlsplit(i["witness"]["url"]).hostname for i in result["leads"]}
                stats = result["stats"]
                detail = dict(waiting=waiting, scanned=scanned, objects=len(result["originals"])) if args.after_rows else dict(stats=stats)
                print(wire(dict(added=added, hosts=len(hosts), leads=len(result["leads"]),
                                profile_sha256=fingerprint(result), **detail)).decode(), flush=True)
            if not args.follow or (args.stop_file and args.stop_file.exists()):
                break
            initial, captures = False, []
            time.sleep(.1 if scanned >= 128 else args.interval)


def _document(row):
    """A locally reviewed link to an original. The date is a scheduling hint."""
    info = row["document"]
    require(isinstance(info, dict) and set(info) == {"published", "title", "locator"}
            and all(isinstance(v, str) and v.strip() and len(v) <= 512 for v in info.values())
            and row.get("strategy") in ("directory", "review", "serial"),
            "invalid reviewed document")
    stamp = info["published"]
    require(re.fullmatch(r"(?:199[6-9]|200[01])(?:-[0-9]{2}(?:-[0-9]{2})?)?", stamp),
            "invalid publication period")
    year = date.fromisoformat(stamp+"-01"*(2-stamp.count("-"))).year
    return dict(url=row["url"], index=row["url"], year=year, rank=2,
                origin_family="datedarchive", **info)


def catalogs(path, hub, allowed, seen, *, strategies=None):
    """Local search handoff. Entries grant neither a new host nor any budget."""
    data = decode(path.read_bytes())
    require(hub.kind == "recorded" and isinstance(data, dict) and set(data) == {"schema", "sources"}
            and data["schema"] == "d140.directory-catalogs.v1" and isinstance(data["sources"], list),
            "invalid search catalogs")
    found, tags = {}, {}
    for row in data["sources"]:
        require(isinstance(row, dict) and set(row) - {"strategy", "document"} == {"provider", "url"}, "invalid search entry")
        url, name = row["url"], row["provider"]
        require(isinstance(name, str) and name in allowed and isinstance(url, str) and public(url) == url
                and urlsplit(url).hostname in hub.providers[name]["hosts"], "search URL outside provider scope")
        if "strategy" in row:
            tag = row["strategy"]
            require(tag in ("directory", "review", "serial", "reference") and tags.setdefault(name, tag) == tag,
                    "one discovery strategy per independent provider")
        if "document" in row:
            item = _document(row)
            route = name, dict(url=url, activation="approved_document", document=item)
            key = "document-"+fingerprint(item)
        else:
            route = name, dict(url=url, activation="approved_search")
            key = "learned-"+fingerprint(url)
        if fingerprint(url) not in seen:
            found[key] = route
    if strategies is not None:
        strategies.update(tags)
    return found


def profile(path, hub, allowed):
    """Intersect observed anchor URLs with operator-authorized provider groups.

    Only the trusted local feed calls this routine. No remote claim can enroll
    itself. The network code never follows an arbitrary parent or redirect.
    """
    data = decode(path.read_bytes())
    require(data["schema"] == SCHEMA and hub.kind == "recorded", "wrong directory profile")
    stats = directory_yield.validate(data["stats"])
    seen = {digest(k) for k in data["originals"]}
    hosts = {host: name for name in allowed for host in hub.providers[name]["hosts"]}
    found = {}
    specialists = _specialists()
    for item in sorted(data["leads"], key=lambda x: _lead_order(x, specialists)):
        w = item["witness"]
        url = w["url"]
        service = hosts.get(urlsplit(url).hostname)
        if not service or fingerprint(url) in seen or service in item["parents"]:
            continue
        require(public(w["href"]) == url and public(url) == url and signal(url, w["label"]) == w["signal"]
                and ("visible_character" not in w or (w["label"] == "" and integer(w["visible_character"]) >= 0))
                and w["signal"] and w["provider"] in item["parents"] and w["provider"] in stats
                and fingerprint(w["parent"]) in seen and urlsplit(w["parent"]).hostname not in hub.providers[service]["hosts"]
                and digest(w["source_sha256"]) and digest(w["batch"]) and identifier(w["attempt_id"])
                and integer(w["record_line"], 1) and len(w["position"]) == 2
                and integer(w["position"][0], 1) and integer(w["position"][1]) >= 0, "bad directory lead")
        found["learned-"+fingerprint(url)] = service, w
    return stats, seen, found


if __name__ == "__main__":
    main()
