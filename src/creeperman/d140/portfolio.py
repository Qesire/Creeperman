"""Versioned discovery priorities. No inferred publication year, URL or credit.

Inventory IDs below tag *directions*. Only an independently admitted queue
object can be assigned to a worker. Access-restricted directions remain
research tickets. Claim, cost and outcome continue to come from the ordinary
frontier, even if a trial is withdrawn halfway through.
"""
from __future__ import annotations

import re
from collections import Counter
from decimal import Decimal
from fractions import Fraction
from urllib.parse import unquote, urlsplit

from .common import digest, fingerprint, integer, require

PLAN = "d140.discovery-portfolio.v1"
SHARES = {"platform": 30, "local": 20, "archive": 15, "print": 15, "retained": 10, "research": 10}
# Trial identifiers differ from source ranks. A control cannot inherit the credit of a treatment.
DIRECTIONS = {
    "A1": ("platform", "T5", "hosting-member-directory"),
    "A2": ("local", "T4", "isp-and-local-industry"),
    "A3": ("archive", "T1", "pandora-unseen-title"),
    "A4": ("print", "T2", "dated-paper-directory"),
    "A5": ("print", "T3", "regional-language-portal"),
    "A6": ("local", "T4", "offline-website-directory"),
    "A7": ("archive", "T6", "dmoz-1999-2000-and-specialist-editions"),
    "A8": ("archive", "T1", "cz-nz-national-catalogues"),
    "B1": ("research", None, "nlanr-ircache"),
    "B2": ("research", None, "ntcir-authorized-corpora"),
    "B3": ("research", None, "umn-drum-ukwa-jisc-exact-hosts"),
    "B4": ("research", None, "native-hosting-backups"),
    "B5": ("research", None, "national-bulk-records"),
    "B6": ("research", None, "early-search-rank-and-use"),
    "R": ("retained", "T6", "retained-d140-proof"),
    "C": (None, "T7", "unmodified-control"),
}
ACTIONS = {"inventory", "catalogue", "publisher", "review", "research", "control"}
DDL = """
CREATE TABLE IF NOT EXISTS discovery_portfolio(
 id TEXT PRIMARY KEY, rank TEXT NOT NULL, lane TEXT, trial TEXT, label TEXT NOT NULL,
 action TEXT NOT NULL, scope TEXT NOT NULL, input_hash TEXT NOT NULL,
 state TEXT NOT NULL, dependency TEXT, created REAL, UNIQUE(rank,action,scope,input_hash));
CREATE TABLE IF NOT EXISTS portfolio_dispatch(
 job TEXT PRIMARY KEY REFERENCES carrier_scan, ticket TEXT NOT NULL REFERENCES discovery_portfolio,
 previous INTEGER NOT NULL, assigned INTEGER NOT NULL, at REAL NOT NULL, restored REAL);
CREATE INDEX IF NOT EXISTS by_portfolio ON portfolio_dispatch(ticket,at);
CREATE TABLE IF NOT EXISTS portfolio_dispatch_history(
 job TEXT NOT NULL, generation INTEGER NOT NULL, ticket TEXT NOT NULL REFERENCES discovery_portfolio,
 previous INTEGER NOT NULL, assigned INTEGER NOT NULL, at REAL NOT NULL, restored REAL NOT NULL,
 PRIMARY KEY(job,generation), UNIQUE(ticket));
CREATE TABLE IF NOT EXISTS portfolio_receipt(
 id TEXT PRIMARY KEY, ticket TEXT NOT NULL REFERENCES discovery_portfolio, evidence TEXT NOT NULL,
 requests INTEGER NOT NULL, bytes INTEGER NOT NULL, wall_ms INTEGER NOT NULL,
 observed INTEGER NOT NULL, novel INTEGER NOT NULL, qualified INTEGER NOT NULL,
 net INTEGER NOT NULL, gain TEXT NOT NULL, at REAL NOT NULL,
 UNIQUE(ticket,evidence));
"""
# A basename is discovery metadata. An ISP installer is an inspection candidate,
# never itself a witness for the websites it may contain.
RULES = (
    ("A1", r"geocities|angelfire|\btripod\b|homestead|fortunecity|xoom|free[ -]?home[ -]?pages?|"
           r"myspace|aol-your-webpage|homepages?[-_ ](?:cd|archive)|web[ _-]?hosting|amiga[-_ ]arena[-_ ]homepage"),
    ("A2", r"earthlink[0-9]|apc[0-9]|lineonesoftware|(?:^|[^a-z])(?:isp|freenet|apc|aol|compuserve|earthlink|lineone|tesconet|"
           r"prodigy|peoplepc|netzero|mindspring|msn|t-online|att[-_ ]worldnet)(?:[^a-z]|$)|"
           r"pc[-_ ]?(?:user|authority)|australian[-_ ]?(?:personal|pc)|demon[-_ ]dispatches|"
           r"chamber[-_ ]of[-_ ]commerce|sole24orefreenet|compuserve\d"),
    ("A3", r"pandora[-_ ](?:australia|nla|web[-_ ]archive)"),
    ("A4", r"(?:yellow[-_ ]?pages|web[-_ ]?directory|internet[-_ ]?directory|internet[-_ ]?address[-_ ]?book)"),
    ("A5", r"komputer[-_ ]?f[oö]r[-_ ]?alla|online[-_ ]?praxis|internet[-_ ]?pratique|"
           r"guia[-_ ](?:internet|web)|internet[-_ ]?führer|网址|黄页|網站|網路|ホームページ|リンク集"),
    ("A6", r"(?:best|useful|educational|top)[-_ ]?(?:rated[-_ ]?)?(?:internet|web)[-_ ]?sites|"
           r"(?:web|internet)[-_ ]?(?:guide|world|favorites|bookmarks|links|sites[-_ ]?collection)|"
           r"offline[-_ ]?(?:web|internet)|world[-_ ]?wide[-_ ]?web[-_ ]?conference|ie-4-cross-platform"),
    ("A7", r"dmoz|open[-_ ]?directory[-_ ]?project"),
    ("A8", r"webarchiv[._-]?cz|nlnz[-_ ]?web"),
)
COMPILED = [(key, re.compile(pattern, re.I)) for key, pattern in RULES]


def classify(locator):
    """Exclude file extensions and escape sequences that could hide unsupported content."""
    name = unquote(urlsplit(locator).path).casefold()
    if (not name.endswith((".iso", ".zip")) or "\\" in name or not name.isprintable()
            or re.search(r"\.(?:arc|warc)(?:[./]|$)|(?:^|/)scans?\.zip$|_logs\.zip$|"
                         r"graphic[-_ ]?suite|clip[-_ ]?art|apc[-_ ]power|intl?el[-_ ]isp|office[-_ ]suite|"
                         r"web[-_ ]site[-_ ]templates|with[-_ ]aol[-_ ]trial|brought[-_ ]to[-_ ]you[-_ ]by", name)):
        return None
    for key, expr in COMPILED:
        if expr.search(name):
            return key


def ticket(rank, scope, action, input_hash, *, dependency=None):
    require(rank in DIRECTIONS and action in ACTIONS and isinstance(scope, str)
            and scope.strip() == scope and scope and len(scope) <= 1024 and scope.isprintable(), "invalid exploration")
    require((action == "control") == (rank == "C") and (not rank.startswith("B") or action == "research"),
            "research is not a download grant")
    lane, trial, label = DIRECTIONS[rank]
    return dict(id=fingerprint([PLAN, rank, scope, action, digest(input_hash)]), rank=rank, lane=lane,
                trial=trial, label=label, scope=scope, action=action, input_hash=input_hash, dependency=dependency)


def enqueue(db, proposal, at):
    t = ticket(proposal["rank"], proposal["scope"], proposal["action"], proposal["input_hash"],
               dependency=proposal["dependency"])
    require(t == proposal, "ticket identity changed")
    status = "waiting" if t["dependency"] else "queued"
    db.execute("""INSERT INTO discovery_portfolio VALUES(?,?,?,?,?,?,?,?,?,?,?)
                  ON CONFLICT(id) DO NOTHING""",
               (*(t[k] for k in ("id", "rank", "lane", "trial", "label", "action", "scope", "input_hash")),
                status, t["dependency"], at))
    return t["id"]


def schedule(offers, spent=None):
    """Weighted fair work order over runnable lanes only, no operator quota or sleeping.

    Cost units are supplied in one common unit (e.g. measured service ms).
    Within one lane compare held-out realized return in that same unit and
    break unknowns or ties by the declared rank. No synthetic benefit.
    """
    used = Counter(spent or {})
    pool = {}
    for offer in offers:
        lane = DIRECTIONS[offer["rank"]][0]
        if lane is None or offer.get("dependency"):
            continue
        key = offer["id"]
        require(key not in pool and integer(offer["units"], 1), "duplicate or unpriced offer")
        require(integer(used[lane]) >= 0, "invalid service")
        pool[key] = offer, lane
    while pool:
        def order(key):
            v, lane = pool[key]
            return (Fraction(used[lane], SHARES[lane]), -Decimal(v.get("verified_rate", "0")),
                    v["rank"], v.get("sequence", 0), key)
        key = min(pool, key=order)
        best, lane = pool.pop(key)
        used[lane] += best["units"]
        yield best


def record(db, ticket_id, proof, at):
    """Persist an immutable measurement; repeated evidence is counted once.

    Statistics are kept out of A. Only a receipt of the unique authority can
    be the origin of nonzero net figures, never a discovery prediction.
    """
    k = digest(ticket_id)
    r = proof
    vals = tuple(integer(r[name]) for name in ("requests", "bytes", "wall_ms", "observed", "novel",
                                                "qualified", "net"))
    gain = Decimal(r["gain"])
    require(gain.is_finite() and gain >= 0 and vals[3] >= vals[4] >= vals[6] and vals[3] >= vals[5] >= vals[6]
            and (vals[6] or not gain), "impossible coverage")
    if vals[6]:
        digest(r["published"])
        digest(r["settlement"])
    witness = digest(r["evidence"])
    identity = fingerprint(r)
    changed = db.execute("""INSERT INTO portfolio_receipt VALUES(?,?,?,?,?,?,?,?,?,?,?,?)
                            ON CONFLICT(id) DO NOTHING""",
                         (identity, k, witness, *vals, str(gain), at)).rowcount
    require(db.execute("SELECT ticket FROM portfolio_receipt WHERE id=?", (identity,)).fetchone()[0] == k,
            "receipt already assigned")
    db.execute("UPDATE discovery_portfolio SET state='measured' WHERE id=? AND state<>'withdrawn'", (k,))
    return bool(changed)


def assign(db, plan, *, now):
    """Use the ordinary carrier queue as the only source of work, no duplicate jobs."""
    accepted = []
    for v in plan:
        job, previous, priority = digest(v["job"]), integer(v["previous"]), integer(v["priority"])
        t = v["ticket"]
        require(t["action"] == "inventory" and t["scope"] == job and not t["dependency"]
                and priority > previous, "wrong inventory operation")
        row = db.execute("SELECT state,priority FROM carrier_scan WHERE job=? AND attempt_id IS NULL",
                         (job,)).fetchone()
        if not row or tuple(row) != ("pending", previous):
            continue
        active = db.execute("SELECT ticket,restored FROM portfolio_dispatch WHERE job=?", (job,)).fetchone()
        if active and active[1] is None:
            continue
        if active:
            # Preserve the withdrawn ticket and its receipts. A new activation
            # owns a distinct generation of this same verified inventory job.
            require(t == ticket(t["rank"], job, "inventory", t["input_hash"]), "ticket identity changed")
            generation = db.execute("""SELECT coalesce(max(generation),0)+1
                FROM portfolio_dispatch_history WHERE job=?""", (job,)).fetchone()[0]
            db.execute("""INSERT INTO portfolio_dispatch_history
                SELECT job,?,ticket,previous,assigned,at,restored FROM portfolio_dispatch
                WHERE job=? AND restored IS NOT NULL""", (generation, job))
            db.execute("DELETE FROM portfolio_dispatch WHERE job=? AND restored IS NOT NULL", (job,))
            t = ticket(t["rank"], job, "inventory", fingerprint([t["input_hash"], generation + 1, active[0]]))
        key = enqueue(db, t, now)
        db.execute("INSERT INTO portfolio_dispatch VALUES(?,?,?,?,?,NULL)", (job, key, previous, priority, now))
        require(db.execute("UPDATE carrier_scan SET priority=? WHERE job=? AND priority=? AND state='pending'",
                           (priority, job, previous)).rowcount == 1, "changed inventory")
        accepted.append(job)
    return accepted


def withdraw(db, jobs, now):
    changed = []
    for job in jobs:
        r = db.execute("SELECT previous,assigned,ticket FROM portfolio_dispatch WHERE job=? AND restored IS NULL",
                       (digest(job),)).fetchone()
        if r and db.execute("""UPDATE carrier_scan SET priority=? WHERE job=? AND state='pending'
                            AND attempt_id IS NULL AND priority=?""",
                            (r[0], job, r[1])).rowcount:
            db.execute("UPDATE portfolio_dispatch SET restored=? WHERE job=?", (now, job))
            db.execute("UPDATE discovery_portfolio SET state='withdrawn' WHERE id=?", (r[2],))
            changed.append(job)
    return changed
