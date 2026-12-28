"""Request a new public search when usable stock no longer covers discovery.

The search adapter owns its query log. It can submit URLs for local review
but has no authority to grant a host, a budget or a historical website year.
"""
from collections import Counter
from pathlib import Path

from .common import decode, require, save, seconds


# Interleave target years and languages instead of exhausting one host,
# forum, country or query template before exploring the next.
_YEARS = (1999, 2001, 1997, 2000, 1998, 1996)
_TERMS = {
    "directory": (
        'university library "subject directory" "Internet resources" annotated sites',
        'bibliothèque "répertoire" sites internet sélection signets',
        '大学 図書館 分野別 インターネット資料 リンク集',
        'Bibliothek Fachinformation kommentierte Links Internetverzeichnis',
        '大學圖書館 網路資源 學科 分類 網站指南',
        'biblioteca universitaria directorio recursos Internet por materias',
        'library "Internet resources" "webliography" annotated subject guide',
        'public library best websites annotated subject pathfinder',
        'site:edu "Internet resources" "last updated" library WWW directory',
        'site:ac.jp "リンク集" "最終更新日" 図書館',
        'biblioteche "ultimo aggiornamento" repertorio OPAC italiani',
        '"on the World Wide Web" "resources" site:ac.uk',
    ),
    "review": (
        '"web site reviews" librarian sites rated magazine archives',
        '"site of the week" internet reviews archive previous sites',
        'revue internet "sélection de sites" critiques sites web',
        '推薦網站 網站評介 電腦 網路雜誌',
        'ホームページ おすすめサイト 紹介 バックナンバー',
        'Rivista internet recensioni siti web archivio',
        'Zeitschrift Internet Surftipps Archiv Webseiten der Woche',
        'journal "web watch" website reviews archives online resources',
        '"links van de week" sites archief',
        '"la web de la semana" archivo sitios',
        '"WWW-Tipp der Woche" Archiv',
        '好站票選 網址 網路雜誌',
    ),
    "serial": (
        '"back issues" Internet resources newsletter librarians monthly web sites',
        'newsletter "new on the web" previous issues university bulletin archives',
        'archives revue mensuelle "sites internet" bulletin bibliothèques',
        'インターネット ニュース 週刊 バックナンバー 新着サイト',
        '電子報 本期 網站推薦 歷期目錄 網際網路',
        'boletín sitios web novedades hemeroteca ediciones anteriores internet',
        'Internet Rundbrief neue Webseiten Archiv Ausgaben',
        'online magazine issue archive web directories reviews monthly internet guide',
        '"novedades en la red" boletín enlaces',
        'Internet newsletter "list of sites" electronic resources back issues',
        'Réseau bulletin signalement de sites web numéros précédents',
        'サイト紹介 週刊 URL 情報誌 過去の記事',
    ),
}


def queries():
    """Generate search text only. No URL or historical record is synthesized."""
    return {tag: [f'"{_YEARS[(i+shift) % len(_YEARS)]}" {text}' for shift in range(len(_YEARS))
                  for i, text in enumerate(terms)]
            for tag, terms in _TERMS.items()}


_CANDIDATES = queries()


def choose(forecast, history):
    """Return one idempotent search request or None when peers cover demand."""
    require(isinstance(history, list), "invalid directory search history")
    spent, seen, delays, deliveries = Counter(), set(), [], []
    for entry in history:
        require(isinstance(entry, dict) and isinstance(entry.get("strategy"), str)
                and entry["strategy"] in _TERMS and isinstance(entry.get("query"), str)
                and entry["query"] and entry["query"] not in seen, "invalid completed search")
        seen.add(entry["query"])
        spent[entry["strategy"]] += 1
        # Prefer the measured time to verified delivery over the much
        # shorter search API round trip when the adapter can trace it.
        delays.append(seconds(entry["elapsed_s"]))
        if entry.get("delivery_s") is not None:
            deliveries.append(seconds(entry["delivery_s"]))
    from .directory_stock import _p90
    # Many fast queries that deliver nothing cannot shrink the measured
    # time it takes to obtain a verified replacement.
    latency = max(_p90(delays), _p90(deliveries))
    # The directory forecast already accounts for paid lookups, quota,
    # outstanding work and worker demand. An external search must start
    # earlier if even the loss of a single provider would outrun its latency.
    demand = max(forecast.get("independent_needed", 0), forecast.get("searches_missing", 0))
    if (not demand and (not delays or forecast.get("fallback_capacity", 0)
                        >= latency * forecast.get("forecast_rate_s", 0))):
        return None
    available = {tag: next((q for q in rows if q not in seen), None) for tag, rows in _CANDIDATES.items()}
    available = {tag: q for tag, q in available.items() if q}
    if not available:
        return dict(state="queries_exhausted", completed=len(seen))
    groups = forecast.get("strategy", {})
    # A neutral pseudo-service keeps every lane searchable after early failures.
    tag = min(available, key=lambda key: (spent[key]+1) / (.5 + groups.get(key, {}).get("score", .5)))
    return dict(state="requested", strategy=tag, query=available[tag], completed=len(seen),
                reason="independent_shortfall" if demand else "search_latency",
                search_p90_s=_p90(delays), delivery_p90_s=_p90(deliveries))


class Planner:
    """Single-writer advisory outbox for an external search adapter."""

    def __init__(self, root):
        self.path = Path(root)/"search-plan.json"
        self.history = Path(root)/"search-history.json"
        self.last = self.revision = None
        self.rows = []

    def publish(self, forecast):
        try:
            try:
                stat = self.history.stat()
                revision = stat.st_ino, stat.st_mtime_ns, stat.st_size
            except FileNotFoundError:
                revision = None
            if revision != self.revision:
                self.rows = decode(self.history.read_bytes())["searches"] if revision else []
                self.revision = revision
            plan = choose(forecast, self.rows) or dict(state="covered")
        except (OSError, KeyError, ValueError, TypeError, OverflowError):
            plan = dict(state="invalid_history")
            self.revision, self.rows = None, []
        if plan != self.last:
            save(self.path, dict(schema="d140.directory-search.v1", **plan), replace=True)
            self.last = plan
        return plan
