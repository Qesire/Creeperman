"""Pinned edition rules. Adoption and failure sampling use local receipts only."""
from collections import defaultdict
from pathlib import Path
from urllib.parse import urlsplit

from . import (directory_corroboration, directory_editions, directory_feed, directory_growth,
               historical_review, proposal_overlap, publisher_directories, site_awards)
from .common import database, decode, fingerprint, require, save, sha


def roots():
    """Only compiled calendars, never a host suffix, arbitrary link or article."""
    feed = directory_feed
    urls = {url:key for key,url in feed.INDEXES.items()
            if key not in feed.PAGES and key not in feed.historical.CONTINUATIONS
            and feed.review_root(key)}
    urls[feed._BOTANY_ROOT] = feed._BOTANY_KEY
    return urls


def manifest():
    from . import directory_edition_flow, directory_replay, directory_returns, edition_awards
    common = (directory_editions,directory_edition_flow,directory_feed,directory_replay,directory_returns,
              edition_awards,historical_review,proposal_overlap,publisher_directories)
    engine = {m.__name__:sha(Path(m.__file__)) for m in common}
    engine["rulebook"] = sha(Path(__file__))
    recipes = {}
    for family, authority in sorted(directory_editions.AUTHORITY.items()):
        parser = historical_review.PARSERS[family]
        lane = "B3" if family == "webwatch" else "A5"
        require(historical_review.ROUTES[parser.RECIPE][:2] == (lane, "review"), "unsupported award lane")
        code = [parser]
        if family=="philweb":
            code += [site_awards,directory_corroboration]
        if family=="watchday":
            from . import watch_periods, watch_retained
            code += [watch_periods,watch_retained]
        recipes[family] = dict(recipe=parser.RECIPE,authority=authority,
                               rules=fingerprint([sha(Path(m.__file__)) for m in code]))
    return dict(schema="d140.directory-rules.v1",engine=engine,recipes=recipes,roots=roots())


def adopt(db, rules, expected):
    """Under a single write transaction, migrate incomplete cases once per rule."""
    token = fingerprint(rules)
    require(expected==token,"unapproved rule build")
    db.execute("CREATE TABLE IF NOT EXISTS adopted(family TEXT PRIMARY KEY,signature TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS releases(pin TEXT PRIMARY KEY,activated INTEGER,rerouted INTEGER)")
    previous = dict(db.execute("SELECT family,signature FROM adopted"))
    changed = 0
    for family, recipe in rules["recipes"].items():
        sig = fingerprint(recipe)
        if previous.get(family)==sig:
            continue
        # No successful decision, pending approval, withdrawal, or refusal is reset.
        states = ["unmatched","error"]
        if family=="philweb":
            states.append("changed")
        if family in previous:
            states.append("covered")
        changed += db.execute(f"""UPDATE jobs SET state='pending',tries=0,due=0,detail='recipe update'
                 WHERE family=? AND state IN ({','.join('?' for _ in states)})
                 AND NOT EXISTS(SELECT 1 FROM decisions d WHERE d.aid=jobs.aid)""",
                 (family,*states)).rowcount
        db.execute("INSERT OR REPLACE INTO adopted VALUES(?,?)",(family,sig))
    if previous and rules["recipes"].keys()-previous.keys():
        db.execute("UPDATE cursor SET last=0")
    db.execute("INSERT OR IGNORE INTO releases VALUES(?,CAST(strftime('%s','now') AS INTEGER),?)",(token,changed))
    return changed


def failures(db, pin):
    # A repair sample is a pointer, not another snapshot of the original.
    groups = defaultdict(list)
    for family,state,aid in db.execute("""SELECT family,state,aid FROM jobs
            WHERE state IN ('changed','unmatched','error','held','blocked') ORDER BY family,state,aid"""):
        groups[family,state].append(aid)
    return dict(release=pin,issues=[dict(family=k,state=s,count=len(ids),sample=ids[:3])
                                    for (k,s),ids in groups.items()])


def candidates(directory, rules):
    """Three streams supply hints. No remote data can add an executable rule."""
    current = decode((directory/"catalogs.json").read_bytes())
    require(current["schema"]=="d140.directory-catalogs.v1","bad catalog")
    live = {r["url"] for r in current["sources"] if "document" not in r}
    leads = set()
    work = directory/"work-sources.json"
    if work.is_file():
        data = decode(work.read_bytes())
        require(data["schema"]=="d140.directory-candidates.v1","bad prior")
        leads.update(r["url"] for r in data["entries"] if r.get("host")==urlsplit(r["url"]).hostname)
    for path in (directory/"growth/profile.json",directory/"indexes/index-prospects.json"):
        if path.is_file():
            leads.update(r.get("witness",r).get("url") for r in decode(path.read_bytes())["leads"])
    # Sibling calendars use only literal compiled endpoints on an already
    # activated publication. A task obtains its issue link from the paid page.
    hosts = {urlsplit(u).hostname for u in live if u in rules["roots"]}
    return {u:key for u,key in rules["roots"].items() if u not in live
            and (u in leads or (key in directory_feed.CATALOGS and urlsplit(u).hostname in hosts))}


def discover(directory, rules, owners):
    """Keep generated roots separate from the operator catalog and search journal."""
    choices = candidates(directory,rules)
    rows = []
    for u in sorted(choices):
        provider = owners.get(urlsplit(u).hostname)
        if provider and directory_growth.public(u)==u:
            rows.append(dict(url=u,provider=provider))
    result = dict(schema="d140.directory-catalogs.v1",sources=rows)
    path = directory/"rule-catalogs.json"
    if not path.is_file() or result!=decode(path.read_bytes()):
        save(path,result,replace=True)
    return dict(matched=len(choices),active=len(rows),unregistered=len(choices)-len(rows))


# Exact release-approved identities for unattended onboarding. New hosts
# require a tested recipe and explicit inclusion in this local mapping.
APPROVED = {"philweb":"directory-philweb","sparrow":"directory-sparrow",
            "adminet":"directory-adminet","botany":"directory-botanical",
            "djsmap":"directory-djsmap","birzeit":"directory-birzeit",
            "labour":"directory-labour","ncsa":"directory-ncsa","oxford":"directory-oxford"}


def onboard(directory, rules, hub):
    registry = hub.directory_registry
    require(registry and hub.require_history and hub.kind=="recorded","missing service history")
    registry.refresh(hub)
    owners = {host:provider for provider,rule in hub.providers.items() for host in rule["hosts"]}
    for url,key in sorted(candidates(directory,rules).items()):
        host = urlsplit(url).hostname
        name = APPROVED.get(key)
        if (not name or name in hub.providers or url!=directory_feed.INDEXES.get(key)
                or directory_growth.public(url)!=url or urlsplit(url).scheme!="https"
                or any(h.removeprefix("www.")==host.removeprefix("www.") for h in owners)):
            continue
        raw = registry.path.read_bytes()
        data = decode(raw)
        require(registry.read()==data["services"] and name not in data["services"],"registry moved")
        data["services"][name] = dict(
            policy=dict(hosts=[host],window_seconds=3600,interval_s=1,requests=60,bytes=67108864,
                        adaptive=dict(initial_s=1)),
            grant=dict(bytes_max=4194304,requests_max=3),parallel=False)
        with database(hub.path,write=True) as db:
            db.execute("SAVEPOINT check_policy")
            registry.add(db,data["services"])
            db.execute("ROLLBACK TO check_policy")
            db.execute("RELEASE check_policy")
            require(registry.path.read_bytes()==raw,"registry changed")
            save(registry.path,data,replace=True)
        registry.refresh(hub)
        owners[host] = name
        break
    allowed = set(registry.names) | set(decode(Path("frontier.json").read_bytes())["directory_feed"]["growth"]["providers"])
    return discover(directory,rules,{h:k for h,k in owners.items() if k in allowed})
