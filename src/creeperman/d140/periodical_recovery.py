"""Recover a D112 discovery turn without replaying a paid page.

Search only. An issue count, title, citation or collection name never
establishes a website year. The normal producer still owns each HTTP grant,
catalogue response, document filter, reservation and evidence receipt.
"""
from __future__ import annotations

from collections import defaultdict
import re
from statistics import median

from . import periodical_balance, periodical_capacity as capacity, periodical_resume, periodical_windows as windows
from . import periodical_velocity as velocity
from .common import fingerprint


PREFIX = "renew-d112-"
SCHEMA = "d140.d112.renew.v1"
YEARS = tuple(range(1996, 2002))

# Frozen on the Windows 2026-12-12 15:21:37 +08 hourly training partition.
# Rank by valid literal HTTP references per issue (minimum six train issues).
# OCR content SHA-256 modulo five == zero is held out. Aliases are search
# terms, not assertions about publisher identity, title equivalence or dates.
TRAIN = (
    ("macuser", ("MacUser", "Mac User")),
    ("smartcomputing", ("Smart Computing", "SmartComputing", "PC Novice")),
    ("micombasic", ("Micom Basic", "マイコン BASIC", "マイコンベーシック")),
    ("acornuser", ("Acorn User", "AcornUser")),
    ("microtimes", ("MicroTimes", "Micro Times")),
    ("boardwatch-", ("Boardwatch", "Board Watch", "Directory of Internet Service Providers")),
    ("chipmagazine", ("CHIP Magazin", "CHIP Magazine", "Revista CHIP")),
    ("mcmicrocomputer", ("MC Microcomputer", "MCMicrocomputer")),
    ("usenix-login", ("USENIX Login", "USENIX Association Newsletter")),
    ("xtrempcmagazine", ("XtremPC", "Xtrem PC")),
    ("amigainformer", ("Amiga Informer",)),
    ("amiga-computing-magazine", ("Amiga Computing",)),
    ("cuamiga-magazine", ("CU Amiga",)),
    ("computergamingworld", ("Computer Gaming World",)),
    ("newtekniques", ("NewTekniques",)),
    ("geek-br", ("Geek Brasil",)),
    ("amazing-computing-magazine", ("Amazing Computer Magazine", "Amazing Computing")),
    ("pczonemagazine", ("PC Zone", "PCZone")),
    ("washingtonapplepi", ("Washington Apple Pi Journal",)),
    ("pc-mag-", ("PC Mag", "PC Magazine")),
    ("computermagazinesspanish", ("Hobby PC",)),
    ("pcplayer_germany", ("PC Player",)),
    ("pcpowerplay", ("PC Powerplay",)),
    ("pc-games", ("PC Games",)),
    ("mix-magazine", ("The Mix Magazine",)),
    ("officialusplaystationmagazine", ("Official US PlayStation Magazine",)),
    ("thinkdigit_magazine", ("Digit Magazine",)),
)

# Fixed sibling selectors keep the query finite and prevent feedback from
# supplying a free-form IA expression. These are hypotheses only.
NEIGHBOURS = (
    ("guides", ("Guia da Internet", "Internet World", "Practical Internet", "Guia de Internet",
                "Internet Verzeichnis", "Annuaire Internet", "Guida a Internet",
                "Internet Gids", "インターネットマガジン")),
    ("access", ("Internet Access Guide", "Internet Yellow Pages", "Internet Service Providers Directory",
                "Web Site Directory", "Internet Address Book", "Internet White Pages", "ISP Directory")),
    ("apple", ("Macworld", "MacAddict", "MacWeek", "Macmania", "Mac Fan", "Mac Magazine",
               "Macintosh User Group", "Apple User Group")),
    ("users", ("RISC User", "Acorn Computing", "Micro Computer User Group", "Computer User Group",
               "PC Users Group", "Linux Journal", "Linux Magazin", "Linux Magazine")),
    ("press", ("PC Computing", "PC Welt", "PC Actual", "PC Professionale", "PC Plus",
               "PC Format", "PC Shopper", "Computer Shopper", "PC Magazine Brasil", "PC Magazine en Español")),
    ("games", ("PC Gamer", "PC Mania", "PC Action", "Computer Games Strategy Plus",
               "GameStar", "Computer Games Review", "PC Jeux", "Juegos PC")),
)
RELATED = re.compile(
    r"^(?:acorn|apple|amiga|boardwatch|chipmag|computer|geek-br|mac(?:world|addict|week|mania|-week)|"
    r"microtimes|micom|pc(?:[-_]|zone|player|news|power|open)|webbmagazine|videogamemagazine)|"
    r"(?:^|[-_])(?:internet|linux|isp|gamers?|gaming|web)(?:[-_]|$)")


def _quoted(terms):
    return "(" + " OR ".join(f'"{term}"' for term in terms) + ")"


def _coverage(program, db, names):
    """Historical and current assignments can overlap. Use the larger count."""
    counts = {name: list(program.HISTORICAL69.get(name, (0,)*6)) for name in names}
    for start in range(0, len(names), 128):
        group = names[start:start+128]
        slots = ",".join("?" for _ in group)
        for name, year, n in db.execute(f"""SELECT series,year,count(*) FROM catalogue
                WHERE projection IN ('editions','win64') AND series IN ({slots})
                AND year BETWEEN 1996 AND 2001 GROUP BY series,year""", group):
            counts[name][year-1996] = max(counts[name][year-1996], n)
    return counts


def gaps(counts):
    """Sparse annual coverage is a search hint. No monthly cadence is assumed."""
    positive = [n for n in counts if n]
    if not positive:
        return []
    typical = median(positive)
    return [year for year, n in zip(YEARS, counts) if n < typical]


def _series_queries(program, db, used, complete, available):
    # A stable trial name survives a changing catalogue. Do not resubmit the
    # same title group just because a newly admitted edition closed one gap.
    names = [name for name, _ in TRAIN]
    counts = _coverage(program, db, names)
    for start in range(0, len(names), 5):
        group = TRAIN[start:start+5]
        topic = PREFIX + "titles-" + str(start//5+1)
        if topic in used:
            continue
        aliases, missing, clauses = [], {}, []
        for name, titles in group:
            aliases.extend(titles)
            years = [y for y in gaps(counts[name]) if (name, y) not in complete]
            if years:
                missing[name] = years
                span = " OR ".join(map(str, years))
                clauses.append(f'(collection:"{name}" AND year:({span}))')
        expr = " OR ".join(["title:"+_quoted(aliases), *clauses])
        yield topic, "(" + expr + ")", "training_titles", dict(
            series=[name for name, _ in group], sparse_years=missing)
    for name, aliases in NEIGHBOURS:
        topic = PREFIX + "adjacent-" + name
        if topic not in used:
            yield topic, "title:"+_quoted(aliases), "adjacent_titles", {}
    siblings = sorted(s for s in program.HISTORICAL69 if s not in counts and program.valid_series(s)
                       and RELATED.search(s) and not s.startswith(("computermanuals", "internetarchivebooks")))
    coverage = _coverage(program, db, siblings)
    for start in range(0, len(siblings), 12):
        group = siblings[start:start+12]
        topic = PREFIX + "series-" + fingerprint(group)[:20]
        if topic in used:
            continue
        missing, clauses = {}, []
        for name in group:
            years = [y for y in gaps(coverage[name]) if (name, y) not in complete]
            if years and available.get(name, 0) < 30:
                missing[name] = years
                span = " OR ".join(map(str, years))
                clauses.append(f'(collection:"{name}" AND year:({span}))')
        if clauses:
            yield topic, "("+" OR ".join(clauses)+")", "related_series", dict(sparse_years=missing)


def _direct(query):
    # Only direct positive predicates can prove a series was queried. Nested
    # filters or NOT clauses do not close a gap in another collection.
    match = re.fullmatch(r'(?:year:(199[6-9]|200[01]) AND )?collection:(.+)', query)
    if not match:
        return
    raw = match[2]
    names = raw[1:-1].split(" OR ") if raw.startswith("(") and raw.endswith(")") else [raw]
    if not all(re.fullmatch(r'"[a-z0-9_-]+"|[a-z0-9_-]+', name) for name in names):
        return
    for name in names:
        for year in (int(match[1]),) if match[1] else YEARS:
            yield name.strip('"'), year


def _status(db, choice, program):
    """Both first-page spellings identify the same charge."""
    if not choice:
        return "no_ordinary_page"
    q, number = program.parse(choice[1])
    link = program.url(q, number)
    for state, code, known in db.execute("""SELECT state,json_extract(cost,'$.last_status'),
              json_extract(cost,'$.unknown') FROM searches WHERE url IN (?,?)""",
              (link, link.removesuffix("&page=1"))):
        if state == "ok":
            return "already_succeeded"
        if state == "HTTP 507" or state == "OSError" and code == 507 and known == 0:
            return "observed_507"
    return None


def _native(program, seed, scores, queried):
    # The pinned generator returns the first eligible link before the D140
    # date-window guard sees it. Inspect the untouched native alternatives,
    # without advancing its cadence or manufacturing an acquisition.
    for kind in ("computing", "ranked", "campus", "eric", "dtic"):
        yield from program.focus(kind, scores, queried)
    if seed and any(name == "bulletin01_p3" for name, _, _ in seed["query"]):
        for item in program.recipes(seed, scores):
            if item[0] != "returns":
                yield item


def choose(program, db, ordinary, *, interval, live, hints, stock, annual, seed=None, scores=None,
           feedback=None, kind=None):
    """Return a native choice or replace one ineligible turn, with an audit trace.

    The existing clock remains authoritative for all retries. A new route
    enumerates only never-attempted pages. With a viable native option, take
    at most one priority probe per interval and retain paid-page precedence.
    """
    reason = _status(db, ordinary, program)
    # A known, dry collection competes on its own measured yield regardless
    # of the label on the request or an overflow on another collection.
    balance = bool(interval and ordinary and not reason and periodical_balance.eligible(program, ordinary))
    boundary = None if balance else db.execute("""SELECT min(id) FROM searches WHERE state='OSError'
            AND url LIKE '%&page=5' AND json_extract(cost,'$.last_status')=507
            AND json_extract(cost,'$.unknown')=0""").fetchone()[0]
    if not boundary and not balance and (not ordinary or not reason):
        return (None if reason else ordinary), None
    if boundary and ordinary and reason == "observed_507" and program.parse(ordinary[1])[1] > windows._WINDOW:
        reason = "outside_window"
    priority = bool(boundary and interval)
    if priority:
        # Count real intervening grants. A provider refusal rolls its row back.
        recent = db.execute("""SELECT topic FROM searches WHERE id>? AND coalesce(topic,'') NOT LIKE ?
                    ORDER BY id DESC LIMIT ?""", (boundary, periodical_resume.PREFIX+"%", interval-1)).fetchall()
        priority = ((reason or len(recent) == interval-1)
                    and not any((r[0] or "").startswith(PREFIX) for r in recent))
    if not reason and not priority and not balance:
        return ordinary, None
    attempted, used, complete, queried, probes = set(), set(), set(), set(), []
    history = defaultdict(dict)
    for row in db.execute("SELECT id,topic,url,state,found,received,added,total,sent,elapsed FROM searches ORDER BY id"):
        topic = row["topic"] or ""
        if topic.startswith(periodical_resume.PREFIX):
            continue
        query, page = program.parse(row["url"])
        attempted.add((query, page))
        used.add(topic)
        if topic.startswith("refill69-"):
            probes.append((topic[9:], row["added"] or 0))
        if row["state"] == "ok":
            history[query][page] = row
            if topic in ("returns", "ranked64"):
                queried.update(capacity._series(query[len(program.CONSTRAINT):]))
    for query, pages in history.items():
        last = max(pages)
        if (len(pages) == last and pages[last]["found"] is not None and
                all(row["received"] == 2500 for n, row in pages.items() if n < last) and
                pages[last]["received"] == pages[last]["found"] - 2500*(last-1)):
            complete.update(_direct(query[len(program.CONSTRAINT):]))

    def picked(topic, q, n, metric, details):
        trace = dict(schema=SCHEMA, boundary_search=boundary, reason=reason or "priority_turn",
                     interval=interval, query=fingerprint(q), page=n, metric=metric, **details)
        return (topic, program.url(q, n)), trace

    def trial():
        for topic, expr, metric, details in _series_queries(program, db, used, complete, stock):
            query = program.CONSTRAINT + expr
            if (query, 1) not in attempted and len(query) <= 3200:
                return picked(topic, query, 1, metric, details)
        return None

    if priority and (first := trial()):
        return first
    if balance or (boundary and interval and reason):
        signals = velocity.load(feedback, kind)
        proposal = velocity.plan(program, db, None if reason else ordinary, history, attempted, complete,
                                 direct=_direct, signals=signals, seed=seed, annual=annual, live=live, stock=stock)
        if proposal:
            topic, query, page, details = proposal
            reason = reason or "dry_collection"
            return picked(topic, query, page, "measured_web_supply", dict(velocity=details))
    if balance:
        proposal = periodical_balance.plan(program, db, ordinary, history, attempted, complete,
                                           live=live, hints=hints, stock=stock, annual=annual, scores=scores or {})
        if proposal:
            topic, query, page, details = proposal
            reason = "dry_collection"
            return picked(topic, query, page, "witnessed_supply", details)
    if not reason:
        return ordinary, None

    # D112 returns a single best page. When that page is beyond the observed
    # boundary, inspect every *reachable* next page instead of stalling there.
    candidates = []
    for query, pages in history.items():
        for n, row in pages.items():
            if n >= windows._WINDOW or row["received"] != 2500 or not row["found"]:
                continue
            remaining = min(2500, row["found"] - n*2500)
            if remaining <= 0 or (query, n+1) in attempted:
                continue
            added = row["added"] or 0
            quality = capacity._quality(query[len(program.CONSTRAINT):],
                dict(task_ms=None, net_units=None, corroborated_tasks=None, novel_vs_b_tasks=None),
                live, annual)
            tier = 1 + quality[0] if quality else 0
            key = (not added, -tier, -remaining*added, -remaining, row["id"])
            candidates.append((key, query, n+1, row))
    def follow():
        _, query, page, row = min(candidates)
        return picked(row["topic"], query, page, "reachable_page",
                      dict(parent=row["id"], parent_added=row["added"], candidates=len(candidates)))
    if candidates and not min(candidates)[0][0]:
        return follow()
    # A blocked first choice cannot advance the native three-turn refill
    # clock. Consider current D112 feedback directly, without faking a turn.
    for name, year in program.source_choices(hints, live, stock, probes):
        if not program.valid_series(name) or (name, year) in complete:
            continue
        query = program.CONSTRAINT + f'year:{year} AND collection:"{name}"'
        if (query, 1) not in attempted:
            return picked("refill69-"+name, query, 1, "delayed_refill", dict(series=name, year=year))
    if seed is not None:
        for topic, query, page in _native(program, seed, scores or {}, queried):
            if 1 <= page <= windows._WINDOW and (query, page) not in attempted:
                return picked(topic, query, page, "native_alternative", {})
    if boundary and interval and not priority and (next_trial := trial()):
        return next_trial
    if candidates:
        return follow()
    return None, None
