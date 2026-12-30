"""Short, independent search hypotheses. Only production receipts can earn credit."""
from collections import Counter, defaultdict
from functools import lru_cache
import hashlib
import logging
import re
from math import fsum

from .common import decode, require
from .directory_attribution import summarize


TOPICS = ("library","education","research","astronomy","railway","music","radio","science","physics",
          "games","genealogy","biology","history","gardening","wildlife","hiking","soccer","sailing",
          "museum","transport","journalism","medical","tourism","chemistry","literature","art","cinema",
          "librarians","geography","space","canada","japan","australia","germany","clubs","computing",
          "societies","botany","geology","ecology","mathematics","economics","architecture","cities",
          "sports","industry","schools","journal","amateur","newspapers","entertainment","europe",
          "finland","italy","france","spain","sweden","netherlands","asia","asia pacific","ireland",
          "guitar","photography","museums","news","aviation","chess","tennis","cycling","poetry",
          "television","broadcasting","university","travel","graphic design","animation","birds")
MONTHS = ("January","March","May","July","September","November",
          "December","February","April","June","August","October")


# Positive terms only. A query cannot grant an origin, a document or a year.
FAMILIES = {
    "en/bookmarks": ("directory", ("bookmarks for", "bookmark file", "netscape bookmarks", "hotlist")),
    "en/picks": ("review", ("cool site", "web picks", "weekly links", "web awards", "best sites")),
    "en/bulletins": ("serial", ("new links in", "new sites", "webwatch", "web review", "links newsletter")),
    "de": ("directory", ("Linksammlung", "Linkliste", "Verweise", "Verzeichnis", "Favoriten")),
    "fr": ("directory", ("liens utiles", "signets", "annuaire", "sélection de sites", "liens web")),
    "ja": ("directory", ("リンク集", "リンク 最終更新", "ホームページ集", "ブックマーク")),
    "en/catalogs": ("directory", ("webliography", "subject guide", "virtual library", "resource guide")),
    "es": ("directory", ("enlaces útiles", "directorio web", "recursos internet", "páginas recomendadas")),
    "it": ("directory", ("siti utili", "risorse internet", "collegamenti", "indice siti")),
    "zh": ("directory", ("網站推薦", "網址一覽", "網站目錄", "網路資源", "推荐网站", "网站目录")),
    "nl": ("directory", ("linkpagina", "internetgids", "favorieten", "nuttige links")),
    "pt": ("directory", ("ligações úteis", "lista de sites", "recursos internet", "links favoritos")),
    "en/associations": ("directory", ("society links", "association links", "member sites", "industry links")),
    "de/picks": ("review", ("Surftipps", "Website der Woche", "Linktipps", "Internettipps")),
    "fr/picks": ("review", ("site du mois", "sites préférés", "site du jour", "sites recommandés")),
    "ja/serial": ("serial", ("新着サイト", "今週のリンク", "おすすめサイト", "サイト紹介")),
    "es/picks": ("review", ("sitios recomendados", "web de la semana", "mejores sitios")),
    "zh/picks": ("review", ("好站票選", "網站評介", "網站評選", "优秀网站", "站点推荐")),
    "en/exports": ("directory", ("personal bookmarks", "bookmarks file", "bookmark.htm", "bookmarks.html",
                                  "bookmarks from", "my bookmarks", "netscape bookmark")),
    "en/changes": ("serial", ("new links", "links added", "new websites", "links updated",
                              "new resources", "new hotlist", "hot links")),
    # Append only. The older families and all their receipt spellings remain replayable.
    "en/awards": ("review", ("awards", "web awards", "site awards", "annual awards", "awards archive")),
    "en/monthly": ("review", ("monthly links", "monthly web picks", "site of the month", "monthly web review")),
    "en/daily": ("review", ("daily links", "site of the day", "site of the week", "daily web picks")),
    "en/editions": ("directory", ("annual directory", "directory edition", "directory annual",
                                     "web directory", "directory supplement")),
    "en/annual": ("review", ("best sites", "yearly links", "yearly web awards", "annual web review")),
    "en/issues": ("serial", ("links newsletter", "webwatch archive", "web review issue",
                               "webwatch newsletter", "newsletter web picks")),
    "en/calendar": ("serial", tuple(f"{m} links" for m in MONTHS)),
    "fr/monthly": ("review", ("site du mois", "site du jour", "annuaire annuel")),
    "de/monthly": ("review", ("Surftipps Januar", "Linktipps Juli", "Surftipps Dezember")),
    "ja/annual": ("serial", ("年間リンク集", "月間リンク集", "サイト大賞", "今月のリンク")),
    "en/monthly-picks": ("review", tuple(f"web picks {m}" for m in MONTHS)),
    "en/monthly-issues": ("serial", tuple(f"webwatch {m}" for m in MONTHS)),
    "en/monthly-awards": ("review", tuple(f"awards {m}" for m in MONTHS)),
    "ja/monthly": ("serial", tuple(f"{m}月 リンク集" for m in range(1,13))),
    "dated/lists": ("directory", ("links checked", "links verified", "Linkliste Stand", "Linksammlung Stand",
                                   "リンク集 最終更新", "網站 最後更新", "网站 最后更新", "enlaces actualizado")),
    "web/lists": ("directory", ("website list", "member websites", "useful URLs", "WWW sites",
                                 "リンク一覧", "網址列表", "网站列表", "Webverzeichnis")),
    "en/websites": ("directory", tuple(f"{t} websites" for t in TOPICS if " " not in t)),
    "en/homepages": ("directory", tuple(f"{t} homepages" for t in TOPICS if " " not in t)),
    # Keep families append-only. The family offset is part of prior receipts.
    "ko": ("directory", ("관련사이트", "추천 사이트", "인터넷 자원", "웹사이트 모음")),
    "sv": ("directory", ("länksamling", "nyttiga länkar", "webbkatalog")),
    "pl": ("directory", ("katalog stron", "ciekawe strony", "przydatne linki")),
    "fi": ("directory", ("linkkikokoelma", "linkkejä", "verkkopalvelut")),
    "ru": ("directory", ("каталог сайтов", "полезные ссылки", "обзор сайтов")),
    "cs": ("directory", ("zajímavé odkazy", "seznam odkazů", "internetové zdroje")),
    "de/libraries": ("directory", ("Bibliothek Internetquellen", "Fachinformation Links", "Fachbibliothek Linkliste")),
    "es/libraries": ("directory", ("biblioteca enlaces", "guía de recursos", "directorios temáticos")),
    "fr/libraries": ("directory", ("signets bibliothèque", "ressources documentaires", "répertoire thématique")),
    "pt/picks": ("review", ("site da semana", "sites recomendados", "melhores sites")),
    "it/picks": ("review", ("sito del mese", "siti consigliati", "siti della settimana")),
    "zh/serial": ("serial", ("每週一站", "每周一站", "網路資源快訊", "本月推荐网站")),
    "ja/libraries": ("directory", ("図書館 リンク集", "学会 ホームページ", "研究機関 一覧")),
    "en/public": ("directory", ("government websites", "library web guide", "museum links",
                                 "research institutes", "professional associations")),
}
YEARS = (1997, 1998, 1999, 1996, 2000, 2001)
PREFIX = "short-v1/"
EDITORIAL = frozenset(("en/picks","en/bulletins","de/picks","fr/picks","ja/serial","es/picks",
                       "zh/picks","en/awards","en/monthly","en/daily","en/editions","en/annual",
                       "en/issues","en/calendar","fr/monthly","de/monthly","ja/annual",
                       "en/monthly-picks","en/monthly-issues","en/monthly-awards","ja/monthly",
                       "dated/lists","web/lists","pt/picks","it/picks","zh/serial"))


def variants(family):
    """Rotate years and term positions before exhausting a single spelling."""
    terms = FAMILIES[family][1]
    if family == "en/exports":
        # Netscape exports carry their dates inside ADD_DATE, not in the
        # indexed link text. Try literal export headings without a year too.
        for term in terms:
            yield f'"{term}"'
            yield term
    offset = list(FAMILIES).index(family)
    # The former +1 rotation repeats one term per year for seven-term families.
    shift = 2 if len(terms) == 7 else 1
    for turn in range(len(terms) * len(YEARS)):
        year = YEARS[(turn + offset) % len(YEARS)]
        term = terms[(turn + shift * (turn // len(YEARS))) % len(terms)]
        yield f"{term} {year}"
        yield f"{year} {term}"


@lru_cache(maxsize=2)
def _prior(path, revision):
    """Cache the immutable experiment only. Filter overlap against live rows each turn."""
    try:
        require(not path.is_symlink(), "symlinked Work prior")
        body = path.read_bytes()
        data = decode(body)
        rows = data["searches"]
        require(data["schema"] == "creeperman.work-search-prior.v1"
                and data["status"] == "sealed_historical_snapshot_not_live_journal"
                and data["strategy"] == summarize(rows)
                and len({r["query"] for r in rows}) == len(rows), "invalid Work search prior")
        return rows, hashlib.sha256(body).hexdigest()
    except (OSError, ValueError, TypeError, KeyError, AttributeError, OverflowError):
        logging.warning("Skipping invalid optional Work prior", exc_info=True)
        return (), None


def cold_scores(home, rows):
    path = home / "work-search-prior.json"
    try:
        st = path.stat()
    except FileNotFoundError:
        return {}, None
    old, digest = _prior(path, (st.st_ino, st.st_mtime_ns, st.st_size))
    if not old:
        return {}, None
    seen = {r["effective_query"] for r in rows} | {r["query"] for r in rows}
    owners = {name for row in rows for name in row.get("attribution", {}).get("providers", {})}
    separate = [r for r in old if r["query"] not in seen and
                owners.isdisjoint(r.get("attribution", {}).get("providers", {}))]
    return {tag: values["score"] for tag, values in summarize(separate).items()
            if values["mature"]}, digest


def reward(item):
    """Legacy summaries predate the same-hour split. Timed traces override them."""
    return float(item.get("same_hour_net_eed", item.get("unattended_net_eed", 0)))


def _evidence(row, item):
    """Use downstream, attributable evidence only. A raw hit earns no priority."""
    # A paid original may still have no usable date. Admission additionally
    # requires a reproduced rule and an actual gap against both baselines.
    admitted = item.get("new_admissions", item.get("prospects", {}).get("admitted", 0))
    delivered = sum(p["objects"] for p in row.get("attribution", {}).get("providers", {}).values())
    return (reward(item), min(delivered, admitted), admitted)


def _rates(samples):
    cost = sum(1 + m.get("total_requests", 0) for _,m in samples)
    evidence = [_evidence(r,m) for r,m in samples]
    return tuple(fsum(e[i] for e in evidence) / max(1,cost) for i in range(3))


def _resolved(row, item):
    # An unmeasured or in-progress candidate may still convert. Completed
    # empty responses and screened-out results have no such delay.
    states = item.get("prospects", {})
    if row.get("count")==0 or any(_evidence(row,item)):
        return True
    # Only explicitly understood outcomes can close a trial. An access fault,
    # pending review, or an unknown state from a newer worker is not a dry run.
    return (bool(states or item.get("screening")) and
            all(not count or state in {"no_rule","covered","previous","shared","filtered","expired","admitted"}
                for state,count in states.items()))


def interval(engine, rows, metrics, modes, base):
    """Exponential spacing after consecutive resolved misses. Never erase a request."""
    misses = 0
    for i in reversed(range(len(rows))):
        r = rows[i]
        if r["engine"] != engine or r.get("mode") not in modes:
            continue
        m = metrics.get(str(i), {})
        if any(v > 0 for v in _evidence(r,m)):
            break
        if not _resolved(r,m):
            continue
        misses += 1
        if misses == 16:
            break
    return base * 2 ** (misses // 4)


def due(engine, rows, metrics, modes, base, *, first):
    """Measure distance on this engine's receipts, independent of modulo collisions."""
    distance = 0
    for r in reversed(rows):
        if r["engine"] != engine:
            continue
        distance += 1
        if r.get("mode") in modes:
            return distance >= interval(engine,rows,metrics,modes,base)
    return first


def preferred_width(engine, rows, metrics):
    """Keep paid evidence first. Use first-domain counts only against empty widths."""
    trials = defaultdict(list)
    for i, row in enumerate(rows):
        if row.get("engine") != engine or not row.get("effective_query") or row.get("page",1)!=1:
            continue
        item = metrics.get(str(i))
        if item is not None:
            trials[len(row["effective_query"].split())].append((row,item))
    rates = {w:_rates(x) for w,x in trials.items() if len(x)>=8}
    paid = max((w for w in rates if rates[w]>(0,0,0)),key=rates.get,default=None)
    if paid is not None:
        return paid
    # No qualifying issue on this engine yet. Only prefer a narrower
    # alternative if a longer width returned eight empty first pages.
    dry = max((w for w in rates if all(r.get("count")==0 for r,_ in trials[w][-8:])), default=0)
    fresh = {}
    for w in rates:
        if w >= dry:
            continue
        recent = trials[w][-8:]
        domains = sum(m.get("new_domains",0) for _,m in recent)
        if domains:
            fresh[w] = domains / sum(1+m.get("total_requests",0) for _,m in recent)
    return max(fresh, key=fresh.get, default=None)


def identity(query):
    """Group legacy +terms, quotes and year reversals for new exploration only."""
    words = [w.removeprefix("+") for w in query.casefold().replace('"','').split()]
    if words and re.fullmatch(r"199[6-9]|200[01]", words[0]):
        words.append(words.pop(0))
    return " ".join(words)


def choose(home, engine, rows, prior, metrics):
    """Reserve one trial in four for breadth. Prefer dated editions when evidence is tied."""
    counts, mature = Counter(), set()
    samples = defaultdict(list)
    for i, row in enumerate(rows):
        if row["engine"] != engine or row.get("mode") != "explore":
            continue
        name = row["pattern"].removeprefix(PREFIX)
        counts[name] += 1
        item = metrics.get(str(i))
        settled = row.get("attribution", {}).get("mature")
        if settled:
            mature.add(row["strategy"])
        if item is not None and _resolved(row,item):
            samples[name].append((row,item))

    cold, digest = cold_scores(home,rows) if {t for t,_ in FAMILIES.values()}-mature else ({},None)
    breadth = sum(counts.values()) % 4 == 0
    width = None if breadth else preferred_width(engine,rows,metrics)
    def rank(name):
        tag = FAMILIES[name][0]
        historical = cold.get(tag,0) if tag not in mature else 0
        # Avoid spending forever on a single old positive after the format dries up.
        merit = _rates(samples[name][-16:])
        if breadth:
            return (-counts[name],name in EDITORIAL,historical)
        fit = bool(width and any(len(q.split())==width and identity(q) not in seen
                                 and re.search(r"\b(?:199[6-9]|200[01])\b",q)
                                 for q in variants(name)))
        return (merit,fit,name in EDITORIAL,-counts[name],historical)

    seen = {identity(q) for q in prior if q}
    # Vary the first sample between engines. A peer receipt never retires this engine's turn.
    other = {identity(r["effective_query"]) for r in rows if r.get("effective_query")
             and r["engine"] in ("wiby","mwmbl") and r["engine"] != engine}
    for family in sorted(FAMILIES,key=rank,reverse=True):
        candidates = [q for q in variants(family) if identity(q) not in seen]
        if candidates:
            # Reserve yearless headings for breadth trials. Don't let word
            # count or a no-rule flood displace a better-performing family.
            dated = [q for q in candidates if re.search(r"\b(?:199[6-9]|200[01])\b",q)]
            if not breadth and not dated:
                continue
            options = candidates if breadth else dated
            if width:
                options = [q for q in options if len(q.split())==width] or options
            query = next((q for q in options if identity(q) not in other),options[0])
            return query,PREFIX+family,FAMILIES[family][0],digest if cold else None
    return None
