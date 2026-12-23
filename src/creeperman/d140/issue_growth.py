"""Deterministic D112 discovery trials for editorial website directories.

No new HTTP client or queue. The producer owns the normal search turn, grant,
receipt, exclusion list, date checks and publication. A title is only a prior
for choosing the next issue. It says nothing about any website's existence.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from functools import lru_cache
import re
import stat
import unicodedata
from urllib.parse import parse_qsl, urlsplit

from . import periodical_lists
from .common import decode, integer, require

PREFIX = "issue-directory-v1-"
SCHEMA = "d140.issue-growth.v1"
# Order inside a D112 page. Preserve its existing order within each class.
_RANK = {
    "rated-sites": "A4",
    "isp-directory": "A2",
    "regional-directory": "A2",
    "web-directory": "A4",
    "subject-directory": "A4",
    "resource-list": "A4",
    "web-guide": "A4",
}
_ORDER = {name: i for i, name in enumerate(_RANK)}
_ISP = re.compile(r"\b(?:isps?|internet (?:service |access )?providers?|access providers?)\b")
_LIST = re.compile(r"\b(?:director(?:y|ies)|annuaires?|yellow pages|list(?:ing)?s?|roster|"
                   r"address book|catalog(?:ue)?|verzeichnis|directorio)\b")
_LOCAL = re.compile(r"\b(?:local|regional|municipal|county|city|town|chamber of commerce|"
                    r"state government|provincial|community|civic|business(?:es)?|industry|trade association)\b")
_WEB = re.compile(r"\b(?:web(?:sites?)?|internet|www|on ?line|urls?)\b")
_WEB_LIST = re.compile(
    r"\b(?:web(?: ?sites?)?|internet|www|on ?line|urls?) (?:research )?"
    r"(?:director(?:y|ies)|yellow pages|list(?:ing)?s?|address(?:es| book)|catalog(?:ue)?|bookmarks?|links?)\b"
    r"|\b(?:director(?:y|ies)|list(?:ing)?s?|catalog(?:ue)?|index|collection|guide|reviews?) "
    r"(?:of|to) (?:the )?(?:best |selected |useful )?(?:(?:internet|web) sites?|websites?|web pages?|urls?)\b"
    r"|\b(?:(?:internet|www|web) verzeichnis|annuaire (?:de l |du )?(?:web|internet)|"
    r"directorio (?:de )?(?:web|internet))\b|网址簿|网站目录|网址导航|网络黄页|网址速查|網站目錄|網路黃頁")
_BEST = re.compile(r"\b(?:best|selected|top|recommended|useful|key|annotated|favorite|favourite|hot)"
                   r"(?: [0-9]+)? (?:internet |world wide )?(?:sites|web ?sites|web pages|web links|urls)\b")
_RESOURCES = re.compile(r"\b(?:(?:web|internet|www|on ?line) resources (?:for|on|in|to|about|and)|"
                        r"resources (?:on|from) (?:the )?(?:web|internet|world wide web)|"
                        r"(?:selected|annotated|recommended) (?:web|internet|online) resources)\b")
_DIRECT_TITLE = re.compile(r"^(?:world wide web|web|internet|www) resources\s*[:\-]", re.I)
_AVOID = re.compile(r"\b(?:active directory|directory services?|ldap|programming|how to build|"
                    r"creating (?:a )?(?:web|internet)|web site development|guide to web based|"
                    r"citing (?:internet|web) addresses)\b")
_ERIC = re.compile(r"^ERIC\s+ED\d+\s*:\s*", re.I)


def title_key(title):
    """Remove a catalogue prefix, never transfer dates or rows between copies."""
    return " ".join(_ERIC.sub("", title.strip()).casefold().split()).rstrip(".")


def classify(item, title=""):
    """Classify an IA identifier or witnessed catalogue title for exploration."""
    if not isinstance(item, str) or not isinstance(title, str):
        return None
    if item.startswith("powerplaymagazine-"):
        return "rated-sites"
    literal = title_key(unicodedata.normalize("NFKC", title))
    words = re.sub(r"[\W_]+", " ", literal or item.casefold()).strip()
    if _AVOID.search(words):
        return None
    if _ISP.search(words) and _LIST.search(words):
        return "isp-directory"
    if _LOCAL.search(words) and ((_WEB.search(words) and _LIST.search(words))
                                 or "web guide" in words or "internet guide" in words):
        return "regional-directory"
    if _WEB_LIST.search(words) or not title and words.endswith(("internetresearchdirectory",
                                                              "internetdirectory", "webdirectory")):
        return "web-directory"
    if _BEST.search(words):
        return "subject-directory"
    if _RESOURCES.search(words) or _DIRECT_TITLE.search(literal):
        return "resource-list"
    # Preserve all titles already used by the retained Power Play/guide review.
    if periodical_lists._TOPIC.search(literal or words):
        return "web-guide"
    return None


def hint(edition, aliases=None):
    """Frontier prior from an admitted issue, audited title alias or registered trial.

    A registered trial identifies a source stratum, not a particular field.
    Keyword matches in arbitrary queries never supply this prior.
    """
    if not isinstance(edition, dict) or not isinstance(edition.get("id"), str):
        return None
    alias = edition.get("alias")
    label = aliases.get(alias) if aliases and isinstance(alias, str) and re.fullmatch(
        r"[0-9a-f]{32}", alias) else None
    if not isinstance(label, str) or label not in _RANK:
        label = classify(edition["id"])
    if label:
        return _RANK[label], label
    topic, year, link = (edition.get(k) for k in ("topic", "year", "query_url"))
    if (edition.get("producer") != "d112" or not isinstance(topic, str) or not topic.startswith(PREFIX)
            or type(year) is not int or not isinstance(link, str)
            or not isinstance(edition.get("date"), str)
            or not all(isinstance(edition.get(k), str) and re.fullmatch("[0-9a-f]{64}", edition[k])
                       for k in ("query_sha256", "query_receipt"))):
        return None
    try:
        if date.fromisoformat(edition["date"][:10]).year == year:
            return _trial_hint(topic, year, link)
    except ValueError:
        return None
    return None


def aliases(program, selected, docs):
    """Optional alias map for hint(), built on an authenticated D112 page.

    Opaque microfiche ids need a series/date/title binding. A row index or an
    unsourced title alone cannot supply a priority to another task.
    """
    result = {}
    for item, series, _, offset, _, stamp, alias in selected:
        doc = docs[offset]
        if not (category := classify(item, doc.get("title"))):
            continue
        require((item, stamp) == (doc.get("identifier"), doc.get("date")) and
                program.tag((series, stamp[:10], " ".join(doc["title"].casefold().split()))) == alias,
                "mismatched issue title alias")
        result[alias.hex()] = category
    return result


def prioritize(selected, docs, *, policy=None, matches=None):
    """Stable permutation after D112 sample106 and any interleaving.

    Only inspected rows are moved. The original tuple, alias, source index
    and every exclusion made by the producer stay intact.
    """
    allowed = ({label for family in policy["families"] for label in _CATEGORIES[family]}
               if policy else set(_RANK))

    def order(row):
        doc = docs[row[3]]
        label = classify(row[0], doc.get("title")) if row[0] == doc.get("identifier") else None
        if label not in allowed or (policy and row[4] not in policy["years"]):
            return len(_ORDER)
        if matches is not None:
            matches[row[3]] = label
        return _ORDER[label]

    return sorted(selected, key=order)


# Keep these terms closed. They contain no hostname, observation, user-supplied
# query or per-task date. Year slices use the existing search date constraint.
_TERMS = {
    "isp": ("directory of internet service providers", "internet service provider directory",
            "internet providers directory", "ISP directory", "access provider directory"),
    "regional": ("local web directory", "community web directory", "state government web guide",
                 "internet yellow pages", "web yellow pages", "regional internet directory"),
    "rated": (),
    "subject": ("best internet sites", "best web sites", "best websites", "catalogue of internet sites",
                "directory of websites", "directory of web sites", "internet research directory"),
    "web": ("website directory", "web directory", "internet directory", "internet address book",
            "annuaire internet", "directorio de internet", "网址导航", "网站目录", "网络黄页"),
    "resources": ("internet resources for", "world wide web resources for", "selected internet resources",
                  "resources on the internet", "internet resources on"),
}
# The reserved snapshot predates this boundary. Complete UTC days avoid a
# moving partial result and give each newly added item one auditable query.
_ADDED_START = date(2026, 12, 12)
_ADDED_SCOPE = ('(collection:(computermagazines OR computermagazinesmisc OR computernewsletters '
                'OR videogamemagazines) OR subject:("Computer magazines" OR "Computer newsletters" '
                'OR "Internet directories" OR "Web sites" OR "Electronic publishing"))')
_CATEGORIES = {
    "isp": ("isp-directory",),
    "regional": ("regional-directory", "web-directory"),
    "rated": ("rated-sites",),
    "subject": ("subject-directory", "web-directory"),
    "web": ("web-directory", "web-guide"),
    "resources": ("resource-list",),
}


def settings(value):
    """Fully specify a discovery decision before any grant or network call."""
    require(isinstance(value, dict) and set(value) <= {"schema", "enabled", "families", "years"}
            and value.get("schema") == SCHEMA and type(value.get("enabled")) is bool,
            "invalid issue growth switch")
    families = value.get("families", list(_TERMS))
    years = value.get("years", list(range(2001, 1995, -1)))
    require(isinstance(families, list) and families
            and all(type(x) is str and x in _TERMS for x in families) and len(set(families)) == len(families)
            and isinstance(years, list) and years and all(type(y) is int and 1996 <= y <= 2001 for y in years)
            and len(set(years)) == len(years), "invalid issue growth allowlist")
    if value["enabled"]:
        return dict(schema=SCHEMA, enabled=True, families=list(families), years=list(years))
    return None


def load(path):
    """An absent or disabled file preserves the ordinary D112 chooser."""
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    require(stat.S_ISREG(info.st_mode) and info.st_size <= 65536, "invalid issue growth file")
    return settings(decode(path.read_bytes()))


def _query(constraint, family, year):
    terms = _TERMS[family]
    expr = " OR ".join(f'"{term}"' for term in terms)
    selector = f"title:({expr})" if terms else 'collection:"powerplaymagazine"'
    return constraint + f"year:{year} AND " + selector


@lru_cache(maxsize=256)
def _trial_hint(topic, year, link):
    from .periodical import _CONSTRAINT, _query_page
    if not 1996 <= year <= 2001:
        return None
    for family, names in _CATEGORIES.items():
        if topic == PREFIX + family + "-" + str(year):
            _query_page(link)  # IA origin, D112 access constraints, exact fields, sort and page.
            if parse_qsl(urlsplit(link).query)[0][1] == _query(_CONSTRAINT, family, year):
                return _RANK[names[0]], names[0] + "-trial"
    return None


def trials(program, *, policy=None):
    """Enumerate reproducible D112 catalogue searches, interleaved across topics."""
    for year in policy["years"] if policy else range(2001, 1995, -1):
        for family in policy["families"] if policy else _TERMS:
            yield PREFIX + family + "-" + str(year), _query(program.CONSTRAINT, family, year)


def addition_trials(program, now):
    """Discover post-snapshot editions once per completed UTC day, newest first."""
    today = datetime.fromtimestamp(integer(now), timezone.utc).date()
    day = today - timedelta(days=1)
    while day >= _ADDED_START:
        following = day + timedelta(days=1)
        topic = PREFIX + "added-" + day.isoformat()
        query = (program.CONSTRAINT + "addeddate:[" + day.isoformat() + " TO "
                 + following.isoformat() + "] AND " + _ADDED_SCOPE)
        yield topic, query
        day -= timedelta(days=1)


def choose(program, db, ordinary, now, *, policy=None):
    """Fill one existing D112 turn. No side effects, reservations or requests.

    Alternate with ordinary D112 turns while both have stock. Resume turns
    do not starve the control. Never replay an attempted URL, even if failed:
    cost reconciliation, cool-down and retry belong to the existing producer.
    """
    integer(now)
    last = db.execute("""SELECT topic FROM searches
                         WHERE coalesce(topic,'') NOT LIKE 'resume-d112-%'
                         ORDER BY id DESC LIMIT 1""").fetchone()
    if ordinary and last and (last[0] or "").startswith(PREFIX):
        return ordinary
    requests = list(trials(program, policy=policy)) + list(addition_trials(program, now))
    # Match the same canonical URL under any older topic and either first-page
    # spelling. A historical next page must not be reissued under a new label.
    links = [program.url(query, 1).removesuffix("&page=1") for _, query in requests]
    events = db.execute(f"""SELECT url,state,received,found FROM searches WHERE
                          CASE WHEN instr(url,'&page=') THEN substr(url,1,instr(url,'&page=')-1)
                          ELSE url END IN ({','.join('?' for _ in links)}) ORDER BY id""", links)
    seen = {}
    for link, state, received, found in events:
        seen[program.parse(link)] = state, received, found
    for topic, query in requests:
        page = 1
        while (query, page) in seen:
            state, received, found = seen[query, page]
            if state != "ok" or received != 2500 or not found or found <= page * 2500:
                break
            page += 1
        else:
            if page <= 1000:
                return topic, program.url(query, page)
    return ordinary
