"""Closed title vocabularies for dated catalog discovery, never site evidence.

Edition neighbours depend on a retained named series. Other questions require a
live internet-directory goal. Peer catalogs additionally require a local
web-captures goal for the same year. No URLs or free-form query fragments are
accepted from observations.
"""
from __future__ import annotations

from functools import lru_cache
from itertools import zip_longest
import json
import re
import unicodedata


# D112's generic directory, ISP and guide terms already have their own lane.
# Find adjacent *titles*, including native scripts, not broad topic keywords.
TITLES = {
    "isp": ("directory of ISPs", "ISP listings", "guide to internet service providers",
            "internet access provider guide", "internet service providers guide"),
    "ja": ("ホームページリンク集", "ホームページガイド", "インターネットイエローページ", "ホームページアドレス帳"),
    "zh": ("網路黃頁", "網路網址簿", "網址大全", "网站黄页", "上网黄页", "网址大全", "網址導覽"),
    "es": ("directorio de sitios web", "guía de sitios web", "catálogo de sitios web",
           "páginas amarillas de internet", "guía de direcciones de internet"),
    "de": ("Webverzeichnis", "Internetverzeichnis", "Webkatalog", "Internet-Adressbuch",
           "Internet-Adreßbuch", "Internet-Wegweiser"),
    "fr": ("annuaire du web", "annuaire des sites web", "annuaire de l'internet",
           "guide des sites internet", "guide des sites web"),
    "pt": ("diretório de sites", "guia de sites", "catálogo de sites", "páginas amarelas da internet"),
    "ko": ("인터넷 옐로우 페이지", "인터넷 주소록", "홈페이지 주소록", "인터넷 사이트 가이드"),
    "it": ("annuario dei siti web", "guida ai siti internet", "pagine gialle di internet"),
    "nl": ("internetgids", "webgids", "internetadresboek", "internet adressengids"),
    "ru": ("каталог сайтов", "каталог интернет-ресурсов", "желтые страницы интернета"),
    "regional": ("municipal web guide", "community internet guide", "local internet guide",
                 "internet guide to Australia", "Australian internet guide", "New Zealand internet guide"),
    "hosting": ("directory of homepages", "directory of home pages", "members' home pages",
                "homepage listings", "personal home page directory", "guide to personal home pages"),
}
# Dataset catalogs receive only region-bound graph and site-list questions.
REGIONS = {
    "asia": ("Japan", "Taiwan", "Hong Kong", "Korea", "China"),
    "iberia-latam": ("Spain", "Portugal", "Latin America", "Brazil", "Mexico", "Argentina"),
    "oceania": ("Australia", "New Zealand"),
    "europe": ("Netherlands", "Czech", "France", "Germany", "Austria", "Switzerland"),
}
_DATASETS = ("web graph", "link graph", "host list", "URL list", "web directory", "website directory")
_VARIANTS = ("web address book", "guide to the web", "internet listings")
_SERIES = re.compile(r"\b(?:internet|web|www|online)\s+(?:director(?:y|ies)|yellow pages)\b", re.I)
_GENERIC = frozenset("a an the for to of and in on at by your complete official ultimate best guide edition "
                     "international national annual online internet web www directory directories pages".split())
_EXTRA = ("ISP directory", "internet service provider directory", "internet providers directory",
          "directory of internet service providers", "access provider directory")
_TERMS = (*_VARIANTS, *_EXTRA, *(term for group in TITLES.values() for term in group))


def _fold(text):
    return " ".join(unicodedata.normalize("NFKC", text).casefold().replace("’", "'").split())


def _pattern(term):
    escaped = re.escape(_fold(term))
    # In CJK, a publisher or country can be adjacent without a space.
    if re.search("[\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af]", term):
        return escaped
    return rf"(?<!\w){escaped}(?!\w)"


_LOCAL = re.compile("|".join(map(_pattern, _TERMS)))


def title_signal(title):
    return isinstance(title, str) and bool(_LOCAL.search(_fold(title)))


def neighbours(subject):
    """Preserve the literal series qualifier on both sides of the role."""
    if not isinstance(subject, str) or not 4 <= len(subject) <= 140:
        return ()
    match = _SERIES.search(subject)
    if not match or _SERIES.search(subject, match.end()):
        return ()
    prefix, suffix = subject[:match.start()], subject[match.end():]
    named = re.findall(r"[^\W_]+", _fold(prefix + " " + suffix))
    if not any(len(w) > 1 and w not in _GENERIC and w.isalpha() for w in named):
        return ()
    if any(ord(ch) < 32 or ch in '"\\{}[]:*?/' for ch in subject):
        return ()
    return tuple(prefix + variant + suffix for variant in _VARIANTS)


def _terms(phrases):
    return "(" + " OR ".join(json.dumps(p, ensure_ascii=False) for p in phrases) + ")"


def query_for(provider, recipe):
    if (recipe.get("goal") != "internet-directory" or recipe.get("provider") != provider
            or type(recipe.get("year")) is not int or recipe["year"] not in range(1996, 2002)):
        return None
    year, profile = recipe["year"], recipe.get("profile")
    if not isinstance(profile, str):
        return None
    if recipe.get("kind") == "directory-alias":
        terms = neighbours(recipe.get("subject"))
        if provider != "ia" or profile != "edition" or not terms:
            return None
    elif recipe.get("kind") == "directory-region":
        if provider == "ia" and profile in TITLES:
            terms = TITLES[profile]
        elif provider in ("zenodo", "datacite") and profile in REGIONS:
            region, topics = _terms(REGIONS[profile]), _terms(_DATASETS)
            if provider == "datacite":
                return (f"types.resourceTypeGeneral:Dataset AND titles.title:{topics} AND "
                        f"(titles.title:{region} OR descriptions.description:{region}) AND "
                        f"(titles.title:{year} OR descriptions.description:{year})")
            return f"{topics} AND {region} AND {year}"
        else:
            return None
    else:
        return None
    # A carrier date or explicit title year can locate a publication. Neither
    # supplies a website year or an original fetch authorization.
    query = (f"title:{_terms(terms)} AND "
             f"(date:[{year}-01-01T00:00:00Z TO {year}-12-31T23:59:59Z] OR title:{year})")
    return query if len(query) <= 512 else None


_OR_TERMS = re.compile(r'\((?:"[^"]+"\s+or\s+)+"[^"]+"\)')


def equivalent_key(query):
    """Ignore case, width, spacing and order of quoted OR phrases only."""
    text = _fold(query)
    if " or " in text:
        text = _OR_TERMS.sub(lambda m: "(" + " or ".join(sorted(set(
            re.findall(r'"[^"]+"', m[0])))) + ")", text)
    return text


@lru_cache(maxsize=4)
def _runtime(filename, generation):
    # The owner opens a new connection on each turn. Retain no DB handles,
    # payloads or authorization decisions across those turns.
    return {}


def runtime(db):
    generation = db.execute("SELECT value FROM settings WHERE key='source-probe-feed-v1'").fetchone()
    if generation is None or db.execute("PRAGMA query_only").fetchone()[0]:
        return {}
    return _runtime(db.execute("PRAGMA database_list").fetchone()[2], generation[0])


def exhaustion_key(db, seeds, ready, families, now, selection, bulk_scopes, ia_active):
    """Memoize only an empty selection. Changed inputs wake the next turn."""
    cursor = db.execute("SELECT value FROM settings WHERE key='source-supply-planner-v1:series-cursor'").fetchone()
    tip = db.execute("""SELECT
        (SELECT id FROM tasks ORDER BY rowid DESC LIMIT 1),
        (SELECT task_id FROM attempts ORDER BY rowid DESC LIMIT 1),
        (SELECT status FROM attempts ORDER BY rowid DESC LIMIT 1),
        (SELECT id FROM source_supply_plans ORDER BY rowid DESC LIMIT 1),
        (SELECT count(*) FROM source_supply_results)""").fetchone()
    return (cursor[0] if cursor else None, tuple(tip),
            tuple((s["operation"], s["family"]) for s in seeds), tuple(ready),
            tuple(sorted(families or ())), now.isocalendar()[:2], selection, tuple(bulk_scopes), bool(ia_active))


def _shape(provider, query):
    # Filter out unrelated named-title and inventory questions cheaply.
    if provider == "ia":
        return "date:[" in query and "title:(" in query
    if provider == "datacite":
        return "titles.title:" in query and "types.resourcetypegeneral:" in query
    return '"link graph"' in query and '"url list"' in query


def _history(db, provider, memo):
    # Task identities are append-only. Validate the previous high-water row
    # on reopen, and fall back to the search index on a restore or large jump.
    tail = db.execute("SELECT rowid,id FROM tasks ORDER BY rowid DESC LIMIT 1").fetchone()
    if not tail:
        return frozenset()
    high, task_id = tail
    last, prior, known = memo.get(provider, (0, None, frozenset()))
    if last and high == last and task_id == prior:
        return known
    if last and last < high <= last + 2048 and db.execute(
            "SELECT 1 FROM tasks WHERE rowid=? AND id=?", (last, prior)).fetchone():
        rows = db.execute("""SELECT json_extract(spec,'$.key') FROM tasks NOT INDEXED
            WHERE rowid>? AND provider=? AND action='search'""", (last, provider))
    else:
        known = frozenset()
        rows = db.execute("""SELECT DISTINCT json_extract(spec,'$.key') FROM tasks
            INDEXED BY source_supply_existing_query WHERE action='search' AND provider=?""", (provider,))
    fresh = {key for row in rows if _shape(provider, key := equivalent_key(row[0]))}
    if fresh:
        known = known.union(fresh)
    memo[provider] = high, task_id, known
    return known


def active(db):
    return bool(db.execute("""SELECT 1 FROM settings WHERE key='d140-discovery-growth-v1'
                          AND CASE WHEN json_valid(value) THEN json_type(value,'$.enabled')='true' END""").fetchone())


def covered(db, task):
    # The owner may have learned an equivalent query in the gap between
    # proposal snapshot and reservation. Never reuse the old snapshot here.
    return equivalent_key(task["key"]) in _history(db, task["provider"], runtime(db))


def basis_allowed(db, seed, basis, recipe, current):
    if (not active(db) or seed["spec"]["provider"] != "ia" or seed["goal"] != "internet-directory"
            or not query_for(recipe.get("provider"), recipe)):
        return False
    if recipe["provider"] == "ia":
        return True
    peer = current.get(basis.get("source_operation"))
    return bool(peer and peer["spec"]["provider"] == recipe["provider"]
                and peer["goal"] == "web-captures" and recipe["year"] in peer["years"])


def _regional(seeds, providers):
    for year in range(1996, 2002):
        for ia_profile, region in zip_longest(TITLES, REGIONS):
            for provider in providers:
                profile = ia_profile if provider == "ia" else region
                if not profile:
                    continue
                recipe = {"kind": "directory-region", "goal": "internet-directory",
                          "provider": provider, "profile": profile, "year": year}
                query = query_for(provider, recipe)
                if not query:
                    continue
                for seed in seeds:
                    if year not in seed["years"]:
                        continue
                    basis = {"seed_operation": seed["operation"]}
                    if provider == "ia":
                        yield provider, query, recipe, seed["family"], basis
                    else:
                        for peer in providers[provider]:
                            if year in peer["years"]:
                                yield provider, query, recipe, peer["family"], {
                                    **basis, "source_operation": peer["operation"]}
                                break
                    break


def questions(db, seeds, providers, families, *, stats=None):
    """Only new query shapes after existing scopes have run out."""
    from . import source_supply_planner as planner

    if not active(db):
        return
    anchors = [s for s in seeds if s["goal"] == "internet-directory" and s["spec"]["provider"] == "ia"]
    if not anchors:
        return
    routes = {p: [s for s in seeds if s["goal"] == "web-captures" and s["spec"]["provider"] == p]
              for p in providers}

    def aliases():
        if "ia" in providers:
            for provider, _, recipe, family, basis in planner._series_questions(db, anchors, families):
                recipe = dict(recipe, kind="directory-alias", profile="edition", provider=provider)
                query = query_for(provider, recipe)
                if query:
                    yield provider, query, recipe, family, basis

    historical = {}
    memo = runtime(db)
    considered = {}
    for pair in zip_longest(_regional(anchors, routes), aliases()):
        for item in pair:
            if item is None:
                continue
            provider, query, recipe, family, basis = item
            key = (provider, query)
            if key not in considered:
                plan = planner.source_retirement.operation(planner.spec(provider, "search", query))
                exact = not planner._unissued(db, {"provider": provider, "key": query}, plan)
                if not exact and provider not in historical:
                    historical[provider] = _history(db, provider, memo)
                reason = ("exact" if exact else "equivalent" if equivalent_key(query) in historical[provider]
                          else "new")
                considered[key] = reason == "new"
                if stats is not None:
                    stats[provider + "|" + recipe["kind"] + "|" + reason] += 1
            if considered[key]:
                yield item
