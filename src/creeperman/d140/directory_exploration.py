"""Short, independent search hypotheses. Only production receipts can earn credit."""
from collections import Counter, defaultdict
from functools import lru_cache
import hashlib
import logging
from math import fsum

from .common import decode, require
from .directory_attribution import summarize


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
}
YEARS = (1997, 1998, 1999, 1996, 2000, 2001)
PREFIX = "short-v1/"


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


def preferred_width(engine, rows, metrics):
    """Learn query width per service. No transfer of rewards across engines."""
    trials = defaultdict(Counter)
    for i, row in enumerate(rows):
        if row.get("engine") != engine or not row.get("effective_query") or row.get("page", 1) != 1:
            continue
        item = metrics.get(str(i))
        if item is None:
            continue
        width = len(row["effective_query"].split())
        count = trials[width]
        count["calls"] += 1
        count["cost"] += 1 + item.get("total_requests", 0)
        count["net"] += float(item["unattended_net_eed"])
        count["useful"] += sum(v for k,v in item.get("prospects", {}).items()
                               if k in ("paid", "admitted", "covered", "no_rule"))
        count["new"] += item["new_domains"]
    def rank(width):
        info = trials[width]
        return tuple(info[k] / info["cost"] for k in ("net","useful","new"))
    measured = [w for w in trials if trials[w]["calls"] >= 8]
    return max(measured, key=rank, default=None)


def choose(home, engine, rows, prior, metrics):
    """Explore under-sampled families and exploit net EED per physical request.

    A strategy has a cold start on this engine until its first mature short
    trial. Work may break a cold tie but is never added to any live count.
    """
    counts, mature = Counter(), set()
    samples = defaultdict(list)
    for i, row in enumerate(rows):
        if row["engine"] != engine or row.get("mode") != "explore":
            continue
        name = row["pattern"].removeprefix(PREFIX)
        counts[name] += 1
        if not row.get("attribution", {}).get("mature"):
            continue
        mature.add(row["strategy"])
        item = metrics.get(str(i))
        if item is not None:
            samples[name].append((row["count"], item))

    cold, digest = cold_scores(home, rows) if set(t for t, _ in FAMILIES.values()) - mature else ({}, None)
    # A measured positive outcome outranks every proxy. Repeated cards give
    # diminishing exploration value. Pending queries cannot masquerade as misses.
    def rank(name):
        tag = FAMILIES[name][0]
        trials = samples[name]
        cost = sum(1 + m.get("total_requests", 0) for _, m in trials)
        net = fsum(float(m["unattended_net_eed"]) for _, m in trials)
        novelty = fsum(m["new_domains"] * (1 - m["duplicate_urls"] / max(1, n))
                       for n, m in trials)
        historical = cold.get(tag, 0) if tag not in mature else 0
        explore = (-counts[name], historical)
        exploit = (net / max(1, cost), novelty / (1 + cost))
        return explore + exploit if sum(counts.values()) % 2 == 0 else exploit + explore

    families = sorted(FAMILIES, key=rank, reverse=True)
    width = preferred_width(engine, rows, metrics)
    # Keep one unconditioned trial in four. An exhausted width never stops
    # discovery. Family ranking remains driven by attributed net receipts.
    choices = [(family, q) for family in families for q in variants(family) if q not in prior]
    if width and sum(counts.values()) % 4 != 3:
        choices.sort(key=lambda pair: len(pair[1].split()) != width)
    for family, query in choices:
        if query:
            tag = FAMILIES[family][0]
            return query, PREFIX + family, tag, digest if cold else None
    return None
