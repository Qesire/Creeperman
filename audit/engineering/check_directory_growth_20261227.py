"""Offline D140 replay. No original bodies, HTTP requests, B/A writes or settlement."""
import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from check_continuous_sources_20261227 import START, END, TRACE, REVIEW, EXTRA, accounting, delivery, group, intervals
from check_directory_field_20261227 import payload
from check_rule_pool_20261227 import checked_body
from creeperman.d140 import directory_growth as growth, directory_yield, dated_archive, linuxfr_archive
from creeperman.d140.common import database, decode, fingerprint, require, wire

EVENTS = "1dc73f20c9680e5f6890217c066b46e333627a7f7c0e16e835b763914db38460"
COLD = "184367d1332b21227265ee1cb26616eafa2b9c0af0496d37e9d74b627db052b0"
EMPTY = fingerprint({})


def holdout(db, names, prior, seconds):
    """Rank by the prefix alone, then look at new pairs in the held-out suffix."""
    cutoff = START + seconds
    order = directory_yield.rank(names, growth.statistics(db, cutoff))
    pairs = list(db.execute("SELECT provider,pair,first_seen FROM pairs"))
    old = {pair for name, pair, at in pairs if at < cutoff}
    future = {(name, pair) for name, pair, at in pairs if cutoff <= at < END and pair not in old}

    def covered(first):
        return len({pair for name, pair in future if name in first})

    return dict(seconds=seconds, learned=order[:2], prior=prior[:2], learned_pairs=covered(order[:2]),
                prior_pairs=covered(prior[:2]), unseen_pairs=len({pair for _, pair in future}))


def routes(run, snapshots):
    events = group(run["trace"], "k")
    known = {}
    policy = run["config"]["frontier"]["providers"]
    require(len(events["learned"]) == len(events["start_run"]) == len(snapshots), "missing registry")
    for event, launch, snap in zip(events["learned"], events["start_run"], snapshots):
        hosts = {host: name for name in launch["roots"]["growth"]["providers"] for host in policy[name]["hosts"]}
        seen = set(snap["originals"])
        chosen = {}
        for entry in snap["leads"]:
            w = entry["witness"]
            url = w["url"]
            service = hosts.get(urlsplit(url).hostname)
            if not service or service in entry["parents"] or fingerprint(url) in seen:
                continue
            require(fingerprint(w["parent"]) in seen and growth.public(w["href"]) == url
                    and growth.signal(url, w["label"]) == w["signal"], "unwitnessed root")
            chosen["learned-"+fingerprint(url)] = url
            known.setdefault(url, service)
        require(chosen == event["routes"] and event["t"] <= launch["t"], "different learned routes")
    return known


def replay_indexes(root, run, calls, learned, prior):
    """Rebuild the pager graph from observed links and the known receipt time of each parent."""
    anchors = defaultdict(list)
    available = {url: 0. for url in learned}
    bodies, paid = {}, set()
    counts = Counter()
    for g in sorted(run["grants"], key=lambda x: x["reported"]):
        if g["reason"] != "directory_index_received":
            continue
        obj, = [c for c in calls[g["attempt_id"]] if c["phase"] == "index"]
        url = obj["url"]
        require(obj["status"] == 200 and (obj["sha"], obj["size"]) == (g["sha256"], g["bytes"])
                and g["url_sha256"] == fingerprint(url) and url not in paid
                and available.get(url, float("inf")) <= g["issued"], "unbound or repeated paid page")
        paid.add(url)
        body = checked_body(root/"indexes"/(obj["sha"]+".body"), obj)
        counts[g["provider"]] += 1
        bodies[url] = body
        if g["provider"] == "linuxfr":
            rows, pages = linuxfr_archive.parse_with_neighbors(url, body)
            for page in pages:
                available.setdefault(page, g["reported"])
        else:
            rows = dated_archive.candidates(url, body)
        for r in rows:
            require(r["index"] == url and r["index_sha256"] == obj["sha"] and r["year"] in range(1996, 2002),
                    "unmatched listing")
            anchors[r["url"]].append((g["provider"], g["reported"], r))
    used = {}
    for q in run["queue"]:
        t = q["task"]
        url = t["source_url"]
        eligible = [r for service, at, r in anchors.get(url, []) if at <= q["enqueued"] and service == q["provider"]]
        require(eligible and url not in used and fingerprint(url) not in prior and
                t["contract"] == "directory-datedarchive-v1" and t["data_kind"] == "recorded"
                and t["task_id"] == q["task_id"] and t["provider"] == q["provider"], "duplicate or missing source")
        used[url] = eligible[0]
    summary = dict(verified_pages=counts, distinct_bodies=len(set(bodies.values())), candidates=len(anchors),
                   queued=len(used), states=Counter(q["state"] for q in run["queue"]),
                   years=Counter(item["year"] for item in used.values()), rank=Counter(item["rank"] for item in used.values()))
    return summary, used, bodies


def charges(run, tasks, calls):
    """Match physical GETs, including grants withdrawn by a peer before their first send."""
    ledger = run["attempts"] + run["grants"]
    ids = {g["attempt_id"]:g for g in ledger}
    require(len(ids) == len(ledger), "repeated grant")
    empty = set()
    for grant in ledger:
        cost = grant.get("cost", grant)
        if cost["requests"]:
            continue
        aid = grant["attempt_id"]
        origin = grant.get("provider") or tasks[grant["task_id"]]["provider"]
        require(not cost["unknown"] and cost["bytes"] == 0 and aid not in calls
                and grant["issued"] <= grant["reported"] < grant["expires"]
                and grant["reason"].startswith("peer_backoff_"), "unsourced zero-cost attempt")
        cause = ids[grant["reason"].removeprefix("peer_backoff_")]
        owner = cause.get("provider") or tasks[cause["task_id"]]["provider"]
        require(origin == owner and cause["reason"] in ("service_backoff_429", "service_backoff_503")
                and grant["issued"] <= cause["reported"] <= grant["reported"], "wrong peer response")
        empty.add(aid)
    metered = dict(run)
    for key in ("attempts", "grants"):
        metered[key] = [g for g in run[key] if g["attempt_id"] not in empty]
    network, calls, physical = accounting(metered, tasks, full=False)
    # Session timing below uses the full original ledger, including zero-cost leases.
    network.pop("sessions")
    network["withdrawn_before_send"] = len(empty)
    return network, calls, physical


def manual(root, run, calls, sources, bodies):
    """Screen only verified articles. Never feed this shortlist into annual rewards."""
    from creeperman.d140 import linuxfr_screen

    tasks = {q["task_id"]: q["task"] for q in run["queue"]}
    parts = group(run["parts"], "attempt_id")
    found = []
    by_page = []
    for a in run["attempts"]:
        task = tasks[a["task_id"]]
        if a["outcome"] != "complete" or task["provider"] != "linuxfr":
            continue
        url = task["source_url"]
        by_page.append((sources[url]["index"], url, a["attempt_id"], task, a))
    for page, url, aid, task, a in sorted(by_page, key=lambda row:row[:3]):
        obj, = [c for c in calls[aid] if c["phase"] == "original" and c.get("status") == 200]
        records = payload(root, task, a, parts[aid], obj, set())
        for row in linuxfr_screen.screen(page, bodies[page], url, records):
            require(row["review_only"] and "year" not in row and sources[url]["published"] == row["published"],
                    "unexpected review qualification")
            found.append(dict(row, article_sha256=obj["sha"], attempt_id=aid,
                              batches=[b["batch_id"] for b in parts[aid]]))
    return found


def section(run, timeline, start, end):
    """No work = no execution lease. Also expose HTTP gaps separately."""
    events = [a for a in run["attempts"] if start <= a["reported"] < end]
    verified = [a for a in events if a["outcome"] == "complete"]
    leases = [(a["issued"], a["reported"]) for a in run["attempts"]]
    stats, gaps = intervals(leases, start, end)
    http = [(r["start"], r["t"]) for r in timeline if r["phase"] == "original"]
    ready = [r for r in run["trace"] if r["k"] == "inventory" and start <= r["t"] < end
             and r["service"] == "linuxfr"]
    during = [(a["issued"], a["reported"]) for a in run["grants"]
              if a["provider"] == "linuxfr" and a["reported"] > start and a["issued"] < end]
    def occupied(spans):
        return round(sum((b-a) - intervals(spans, a, b)[0]["idle_s"] for a,b in gaps), 3)

    cooldowns = []
    status = Counter()
    by_id = {r["attempt_id"]:r for r in [*run["attempts"], *run["grants"]]}
    for r in timeline:
        if r.get("status") not in (429, 503):
            continue
        if start <= r["t"] < end:
            status[r["service"], r["status"]] += 1
        # Use all responses, clipping the Hub's hold to this observation
        # window. Otherwise a refusal before a split disappears after it.
        if r["service"] == "linuxfr":
            a = by_id[r["aid"]]
            wait = a["cost"].get("retry_after_s", 0) if "cost" in a else a["retry_after"]
            left, right = max(start, a["reported"]), min(end, a["reported"] + wait)
            if left < right:
                cooldowns.append((left, right))

    def held(t):
        return any(a <= t < b for a,b in cooldowns)

    samples = Counter()
    for r in run["trace"]:
        if r["k"] != "sample" or not start <= r["snap"] < end or r["active"]:
            continue
        if held(r["snap"]):
            samples["in_hold"] += 1
        elif not r["offers"]:
            samples["no_due_inventory"] += 1
        elif any(n for _, _, n in r["offers"]):
            samples["passed_provider_gate"] += 1
        else:
            samples["blocked_by_provider"] += 1
    ids = {q["task_id"]:q["provider"] for q in run["queue"]}
    return dict(seconds=round(end-start, 4), verified=len(verified), completions_s=round(len(verified)/(end-start), 5),
                providers=Counter(ids[x["task_id"]] for x in verified),
                leases=stats, original_http=intervals(http, start, end)[0],
                starts=sum(start <= r["start"] < end for r in timeline),
                idle_during_linuxfr_index_s=occupied(during), idle_during_linuxfr_hold_s=occupied(cooldowns),
                idle_samples=samples, linuxfr_hold_s=round(end-start-intervals(cooldowns,start,end)[0]["idle_s"],3),
                same_site_starts_in_hold=sum(r["service"] == "linuxfr" and held(r["start"]) for r in timeline),
                same_site_grants_in_hold=sum(held(g["issued"]) and (g.get("provider") or
                                             ids[g["task_id"]]) == "linuxfr" for g in by_id.values()),
                other_issued_and_completed_in_hold=sum(ids[g["task_id"]] != "linuxfr" and
                                               any(a <= g["issued"] <= g["reported"] < b for a,b in cooldowns)
                                               for g in verified),
                remaining_headers=sum(r.get("remaining") is not None for r in timeline if start <= r["start"] < end),
                responses={f"{k}-{v}": n for (k,v),n in status.items()},
                peak_ready=max((r["ready"] for r in ready), default=0),
                peak_target=max((r["target"] for r in ready), default=0),
                peak_limit=max((r["limit"] for r in ready), default=0))


def replay_incident(run):
    """Replay one physical incident in isolated ledgers. No network or re-timing."""
    from creeperman.d140 import frontier, gate, pacing, parallel, refill

    name = "linuxfr"
    tasks = {q["task_id"]: q["provider"] for q in run["queue"]}
    services = sorted((r["snap"], s[-1]) for r in run["trace"] if r["k"] == "sample"
                      for s in r["services"] if s[0] == name)
    grants = [g for g in run["attempts"] + run["grants"]
              if (g.get("provider") or tasks[g["task_id"]]) == name]
    group = sorted((g for g in grants if 1798378967 <= g["reported"] < 1798378970), key=lambda g: g["reported"])
    first, last = group[0]["reported"], group[-1]["reported"]
    before, width = max(s for s in services if s[0] < first)
    after, measured = min(s for s in services if s[0] > last)
    require(width == len(group) == 30 and sum("cost" in g for g in group) == 4 and measured == 1
            and all(g["issued"] < before and g["reason"] == "service_backoff_503" for g in group)
            and not any(before <= g["issued"] < after for g in grants), "different response cohort")
    hub = frontier.ProviderBudget()
    hub.require_history = False
    hub.lease_seconds = 300
    hub.providers = run["config"]["frontier"]["providers"]
    hub.publisher = run["config"]["frontier"]["publisher"]
    paid = [g.get("cost", g.get("details")) for g in group]
    due = max(g["reported"] + c["retry_after_s"] for g, c in zip(group, paid))

    def replay(shared):
        with TemporaryDirectory() as d, database(Path(d)/"db", write=True, schema=(
                frontier.DDL + pacing.DDL + refill.DDL)) as db:
            db.execute("INSERT INTO providers VALUES(?,NULL,0,0,0,NULL,0,0,0)", (name,))
            pacing.configure(db, name, hub.providers[name])
            parallel.enable(db, [name])
            db.execute("UPDATE origin_windows SET width=?", (width,))
            for g in sorted(group, key=lambda x:x["issued"]):
                request = dict(g, provider=name, reuse=None)
                lease = hub._reserve(db, request, g["issued"], g["attempt_id"])
                require(lease and lease[0] == g["window"], "failed replay reservation")
            for g, cost in zip(group, paid):
                now = g["reported"]
                episode = gate.cohort(hub, db, g, now, name) if shared or "cost" not in g else None
                gate.reconcile(db, g, cost, now, name, reason=g["reason"], wave=episode)
            requests, volume, resume = db.execute("SELECT requests,bytes,next_epoch FROM providers").fetchone()
            current, cuts = db.execute("SELECT width,pressure FROM origin_windows").fetchone()
            require(requests == sum(c["requests"] for c in paid) and volume == sum(c["bytes"] for c in paid)
                    and resume >= due and not db.execute("SELECT 1 FROM origin_grants").fetchone(),
                    "changed accounting, hold or slot release")
            return dict(requests=requests, bytes=volume, width=current, pressure=cuts)

    old, patched = replay(False), replay(True)
    require(old["width"] == measured and patched["width"] == width//2 and patched["pressure"] == 1,
            "incorrect incident count")
    return dict(initial=width, observed=measured, indexes=4, originals=26,
                max_retry_after_s=max(c["retry_after_s"] for c in paid), original=old, shared=patched)


JOURNAL = "d4c265367cee2b90db7ac36b3664088ee82a6d4bc38ab38312a5a4c5567ee4b8"
JOURNAL_PROFILE = "6ac5d5e006419ad896f446d4c32d8cc640c48ef4d495d6b9b40c3cf11b8b0c4f"
ACCESS = "c02dd3fcedfb95019f330026d7c902074015a84178263ca5ec4a5632eeab0ec8"


def journal_routes(root, run, calls):
    from creeperman.d140 import crln_archive as crln

    profile = decode((root/"profile.json").read_bytes())
    require(fingerprint(profile) == JOURNAL_PROFILE, "changed journal input")
    anchors = {r["witness"]["url"] for r in profile["leads"]}
    roots, = [r["roots"] for r in run["trace"] if r["k"] == "owner_open"]
    require(set(roots.values()) - anchors == {crln.ROOT, "https://botw.org/archive/archive.html"},
            "unrecognized research endpoint")
    known = {url: ("other", {}, 0.) for url in roots.values()}
    known[crln.ROOT] = ("archive", {}, 0.)
    resolved, paid = {}, set()
    kinds, other = Counter(), Counter()
    editions, discrepancies = set(), set()
    for g in sorted(run["grants"], key=lambda item:item["issued"]):
        row = calls[g["attempt_id"]]
        if g["provider"] != "crln":
            other[g["reason"]] += 1
            require(g["url_sha256"] in {fingerprint(url) for url in roots.values()}, "foreign probe")
        if g["reason"] != "directory_index_received":
            continue
        obj, = [r for r in row if r["phase"] == "index"]
        url = obj["url"]
        require(url in known and url not in paid and obj["status"] == 200 and g["url_sha256"] == fingerprint(url)
                and (obj["sha"],obj["size"]) == (g["sha256"],g["bytes"]), "unbound journal response")
        paid.add(url)
        body = checked_body(root/"indexes"/(obj["sha"]+".body"), obj)
        kind, parent, at = known[url]
        require(at <= g["issued"] and (kind == "other") == (g["provider"] != "crln"), "wrong parent")
        kinds[kind] += 1
        children = []
        if kind == "archive":
            issues, more = crln.parse_archive(url, body)
            if more:
                children.append(("archive", dict(url=more)))
            children.extend(("issue", item) for item in issues)
        if kind == "issue":
            slot = parent["year"],parent["number"]
            require(slot not in editions, "repeated edition")
            editions.add(slot)
            children.extend(("view", item) for item in crln.parse_issue(parent, body))
        if kind == "view":
            item = crln.parse_view(parent, body)
            require(item["url"] not in resolved and fingerprint(item["url"]) not in profile["originals"],
                    "repeated article")
            resolved[item["url"]] = item, g["reported"]
            if parent["discrepancy"]:
                discrepancies.add(item["url"])
        for mode, entry in children:
            target = entry["url"]
            require(target not in known, "duplicate page")
            known[target] = mode, entry, g["reported"]
    require(all(url in paid for url,(mode,_,_) in known.items() if mode != "other"), "missing page")
    for q in run["queue"]:
        t = q["task"]
        item, at = resolved[t["source_url"]]
        require(q["enqueued"] >= at and t["contract"] == "directory-crln-v1" and t["format"] == "html"
                and t["origin_family"] == t["provider"] == q["provider"] == "crln"
                and q["task_id"] == t["task_id"] and t["data_kind"] == "recorded", "unbound article")
    require(len(run["queue"]) == len(resolved) == len({q["task"]["source_url"] for q in run["queue"]}),
            "skipped or repeated article")
    return dict(indexes=kinds, articles=len(resolved), publisher_date_discrepancies=len(discrepancies),
                other_probes=other, years=Counter(v[0]["year"] for v in resolved.values())), resolved


def journal(root):
    """Separate providers and clock. Never count these transfers as primary-worker activity."""
    run = growth.pinned(root/"events.json.gz", JOURNAL)
    tasks = {q["task_id"]: q for q in run["queue"]}
    calls = group([x for x in run["trace"] if x["k"] in ("http","error")], "aid")
    network, calls, physical = charges(run, tasks, calls)
    pages, resolved = journal_routes(root, run, calls)
    received = delivery(root, run, tasks, calls, growth.pinned(root/"review.json.gz", EMPTY))
    finished, = [r["t"] for r in run["trace"] if r["k"] == "finish_run"]
    launched, = [r["t"] for r in run["trace"] if r["k"] == "start_run"]
    started = min(r["start"] for r in physical if r["service"] == "crln")
    result = dict(pages=pages, network=network, received=received,
                  issue_search_through_completion_s=round(finished-started, 3),
                  worker_s=round(finished-launched, 3),
                  worker_leases=intervals([(a["issued"],a["reported"]) for a in run["attempts"]],
                                          launched,finished)[0])
    return result, run, calls, tasks, resolved


def check_journal(root, db):
    """Rebind the signed-off observations and the pinned screen after source disposal."""
    result, run, calls, tasks, resolved = journal(root)
    access = growth.pinned(root/"access.json.gz", ACCESS)
    parts = group(run["parts"], "attempt_id")
    require(set(access) == set(parts), "missing screening")
    counts, exact, hosts, words = Counter(), set(), set(), Counter()
    for a in run["attempts"]:
        if a["outcome"] != "complete":
            continue
        task = tasks[a["task_id"]]["task"]
        aid = a["attempt_id"]
        item = resolved[task["source_url"]][0]
        src, = [v for v in calls[aid] if v["phase"] == "original" and v.get("status") == 200]
        records = list(payload(root, task, a, parts[aid], src, set()))
        selected = access[aid]
        counts["unmatched_header"] += not selected["header"]
        counts["articles_with_entries"] += bool(selected["rows"])
        end = 0
        for row in selected["rows"]:
            require(selected["header"] and row["review_only"] and "year" not in row
                    and row["source_sha256"] == src["sha"] and row["source_url"] == item["url"]
                    and row["pages"] == item["view"]["pages"] and row["published"] == item["published"]
                    and row["title"] == item["title"] and row["discrepancy"] == item["discrepancy"]
                    and row["publication_date"] == item["publication_date"], "unbound screen")
            begin, stop = row["byte_range"]
            require(end <= begin < stop <= src["size"] and len(row["paragraph_sha256"]) == 64,
                    "bad paragraph position")
            end = stop
            grade, match = row["grade"], row["match"]
            require(grade in ("literal", "whitespace", "unresolved")
                    and match in ("exact", "host_only", "none"), "unrecognized classification")
            counts[grade] += 1
            counts["total"] += 1
            words[grade+"_"+match] += 1
            if grade == "unresolved":
                require(row["hostname"] is None and row["url"] is None, "fabricated address")
            if match == "none":
                require(row["observation_line"] is None and row["position"] is None, "ambiguous evidence")
                continue
            n = row["observation_line"]
            require(1 <= n <= len(records), "missing text observation")
            rec = records[n-1]
            require(rec["position"] == row["position"] and rec["hostname"] == row["hostname"]
                    and rec["source_original_url"] == row["source_url"]
                    and rec["observed_year"] is None and rec["year_evidence_for_target"] is False,
                    "changed article evidence")
            if match == "exact":
                require(rec["reference_value"] == rec["original_url"] == row["url"], "changed URL")
                if grade == "literal":
                    exact.add(row["hostname"])
                    hosts.add((row["hostname"], item["year"]))
    # A matching pair here is only a prior screen for the same host in
    # the issue year. Neither search awards an external site a date.
    earlier = {row[0] for row in db.execute("SELECT DISTINCT pair FROM pairs")}
    shared = sum(fingerprint((year, host)) in earlier for host, year in hosts)
    return dict(result, screened=counts, matches=words, literal_exact_hosts=len(exact),
                literal_exact_hosts_by_issue_year=len(hosts), same_as_prior_screen=shared, net_eed=None)


def summarize(db, old, root, *, save_shortlist=None):
    # Historical projections charged failed searches but counted only failed originals.
    growth.capture(db, old, TRACE, REVIEW, count_lookup_failures=False)
    growth.capture(db, old/"extra", EXTRA, EMPTY, count_lookup_failures=False)
    baseline = growth.projection(db)
    require(fingerprint(baseline) == COLD and baseline == decode((root/"profile.json").read_bytes()),
            "cold projection does not match paid originals")
    config = growth.pinned(old/"events.json.gz", TRACE)["config"]
    providers = list(config["frontier"]["providers"])
    prior = config["directory_feed"]["standby"]
    holdouts = [holdout(db, providers, prior, elapsed) for elapsed in (120, 300)]
    run = growth.pinned(root/"events.json.gz", EVENTS)
    screen = growth.pinned(root/"review.json.gz", EMPTY)
    calls = group([x for x in run["trace"] if x["k"] in ("http", "error")], "aid")
    trace = group(run["trace"], "k")
    frozen = [decode((root/name).read_bytes()) for name in ("pre-pipeline.json", "pre-runway.json")]
    require([fingerprint(v) for v in frozen] == [r["pin"] for r in trace["projection"]], "changed live profile")
    learned = routes(run, [baseline, baseline, *frozen])
    indexes, listings, bodies = replay_indexes(root, run, calls, learned, set(baseline["originals"]))
    tasks = {q["task_id"]: q for q in run["queue"]}
    network, calls, physical = charges(run, tasks, calls)
    received = delivery(root, run, tasks, calls, screen)
    shortlist = manual(root, run, calls, listings, bodies)
    if save_shortlist:
        from creeperman.d140.common import save
        save(save_shortlist, dict(review_only=True, items=shortlist))
    growth.capture(db, root, EVENTS, EMPTY, count_lookup_failures=False)
    projected = growth.projection(db)
    require(not growth.capture(db, root, EVENTS, EMPTY, count_lookup_failures=False), "unstable receipt replay")
    final = decode((root/"after.json").read_bytes())
    require(projected == final, "live and cold projection disagree")
    windows = [(r["t"], f["t"]) for r,f in zip(trace["start_run"], trace["finish_run"])]
    require(len(windows) == 4 and windows[-1][1]-windows[-1][0] >= 3600, "incomplete last hour")
    sections = [section(run, physical, a,b) for a,b in windows]
    hour = section(run, physical, windows[-1][0], windows[-1][0]+3600)
    comparison = [section(run, physical, a, a+180) for a,b in windows if b-a >= 180]
    change, = [v["t"] for v in trace["owner_open"] if v.get("mode") == "calendar"]
    require(windows[-1][0]+90 < change < windows[-1][1]-90, "incomplete change observation")
    boundary = [section(run, physical, t, t+90) for t in [change-90, change]]
    total_cost = Counter()
    for grant in run["attempts"] + run["grants"]:
        c = grant.get("cost", grant)
        total_cost.update(requests=c["requests"], bytes=c["bytes"])
    end = windows[-1][0]+3600
    completions = [a for a in run["attempts"] if a["outcome"] == "complete"
                   and windows[-1][0] <= a["reported"] < end]
    rollover = trace["start_run"][-1]["window_start"]
    require(windows[-1][0] < rollover < end and rollover % 3600 == 0, "wrong rollover")
    crossing = dict(epoch=rollover, successful_in_flight=sum(g["issued"] < rollover <= g["reported"]
                    for g in completions), before=sum(g["reported"] < rollover for g in completions),
                    after=sum(g["reported"] >= rollover for g in completions))
    effective_end = max(a["reported"] for a in completions)
    subsequent = Counter(r["service"] for r in physical if effective_end <= r["start"] < end)
    active_phase = section(run, physical, windows[-1][0], effective_end)
    # section() uses half-open intervals. The final receipt is at its right edge.
    through_last = dict(seconds=active_phase["seconds"], leases=active_phase["leases"],
                        verified=len(completions), idle_in_hold_s=active_phase["idle_during_linuxfr_hold_s"])
    supplement = check_journal(root/"supplement", db)
    require(not (set(run["config"]["frontier"]["providers"]) & set(supplement["network"]["services"])),
            "second ledger for a primary service")
    return dict(supplement=supplement, learned_roots=len(learned), providers=sorted(set(learned.values())), historical=holdouts,
                network=network, incident=replay_incident(run), pages=indexes, received=received, sessions=sections,
                shortlist=len(shortlist), shortlist_sha256=fingerprint(shortlist),
                first_180s=comparison, continuous_3600s=hour, rollover=crossing, before_after_90s=boundary, costs=total_cost,
                through_last=through_last, last_completion_to_end_s=round(end-effective_end,3), subsequent_requests=subsequent, projections=[
                    dict(anchors=len(p["leads"]), hosts=len({urlsplit(w["witness"]["url"]).hostname
                         for w in p["leads"]}), originals=len(p["originals"])) for p in [baseline, *frozen, final]])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("previous", type=Path)
    p.add_argument("growth", type=Path)
    p.add_argument("--save-shortlist", type=Path, help="private manual review, no assigned years")
    args = p.parse_args()
    with TemporaryDirectory() as d, database(Path(d)/"journal.sqlite", write=True, schema=growth.DDL) as db:
        result = summarize(db, args.previous, args.growth, save_shortlist=args.save_shortlist)
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
