"""Request a new public search when usable stock no longer covers discovery.

The search adapter owns its query log. It can submit URLs for local review
but has no authority to grant a host, a budget or a historical website year.
"""
from collections import Counter
from math import ceil, sqrt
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

# Add distinct editorial collections, languages and publication formats
# after the broad survey. Keep the old order stable for resumed journals.
_COLLECTIONS = {
    "directory": (
        'site:ac.jp "学校" "リンク集" 教育 小学校 ホームページ',
        'site:edu "K-12" schools on the Web state school directory',
        'site:gov "Internet resources" annotated guide federal web sites',
        'site:edu "WWW Virtual Library" subject catalog "last modified"',
        'site:ac.uk "subject gateway" Internet resources library catalogue',
        'site:edu.tw 中小學 網站名錄 學術網路 學校 網址一覽',
        'site:ac.kr 대학도서관 분야별 인터넷 정보원 관련사이트',
        'site:edu.au "Australian schools" directory school web sites by state',
        'site:edu.br biblioteca virtual diretório recursos da internet por assunto',
        'site:fr enseignement "annuaire" sites établissements scolaires académie',
        'site:it università biblioteche italiane "repertorio" risorse in rete',
        'site:de Hochschulbibliothek Fachbibliographie Internetquellen Fachverzeichnis',
    ),
    "review": (
        'site:edu "internet resources" reviews "C&RL News" Internet Reviews',
        '"Web site reviews" journal librarians volume issue selected web sites',
        '"pick of the week" best web sites magazine complete archive',
        '"site du mois" critique de sites internet archives revue informatique',
        '"ホームページ大賞" 受賞サイト 審査員 選評 一覧',
        '"今週のおすすめ" ホームページ 厳選 サイト 評 バックナンバー',
        '網站評選 得獎名單 優良網站 推薦理由 網路雜誌',
        'computer magazine "best web sites" winners editors choice awards',
        '"Website der Woche" Archiv Internet Redaktion Rezensionen',
        '"sitios recomendados" hemeroteca revista reseñas páginas web',
        'rivista recensioni "sito del mese" siti segnalati numeri precedenti',
        'revista informática "sites da semana" arquivo resenhas internet',
    ),
    "serial": (
        'site:edu newsletter "interesting websites" library monthly archives',
        'site:edu "internet resources" newsletter "volume" "back issues" librarians',
        'site:org newsletter "web sites" back issues society bulletin links archive',
        'site:ac.jp 図書館報 インターネット情報源 おすすめホームページ バックナンバー',
        '週刊 メールマガジン おすすめホームページ リンク集 バックナンバー 創刊号',
        'site:edu.tw 圖書館電子報 網路資源介紹 歷期目錄 網址',
        'site:ac.uk library electronic newsletter "web sites" issue archives',
        'site:edu.au newsletter library "Internet resources" archive issues bulletin',
        'boletim informativo biblioteca recursos internet edições anteriores links',
        'bulletin documentaire "ressources internet" archives numéros bibliothèques',
        'Rundschreiben Bibliothek Internetquellen Ausgaben bisherige Hefte Internet-Tipps',
        'biblioteche rivista "risorse in rete" bollettino archivio fascicoli',
    ),
}


# Prefer paths to many dated originals rather than an isolated mention.
# A hit still needs operator scope, review and a physical delivery.
_SERIES = {
    "directory": (
        'site:edu "WWW Resources" "Last updated" annotated subject directory sites links',
        'site:edu department "Web Sites" selected internet resources subject librarian guides',
        'site:gov "internet sites" "last updated" directory of organizations links',
        'site:ac.jp "リンク集" "最終更新" 研究室 ホームページ 一覧 分野別',
        'site:ac.uk "subject guide" "web sites" academic resources links',
        'site:edu.au online schools "web sites" directory curriculum resources',
        'site:uni-heidelberg.de "Links" Internetquellen Fachinformation Stand',
        'site:fr "dernière mise à jour" répertoire sites web universitaires',
    ),
    "review": (
        '"web sites" "web site reviews" archives best sites monthly picks library internet',
        '"site reviews" "Web Watch" columns Internet news magazine previous issues',
        '"internetting corner" web sites reviews libraries',
        '"обзор сайтов" лучшие сайты архив журнал интернет',
        'site:jp おすすめ ホームページ 紹介 過去ログ 今週のサイト',
        'site:it "siti web" recensioni rete archivio segnalazioni',
        'Internet aktuell Linktipps Rezensionen "Sites" Magazin ältere Ausgaben Archiv',
        'revue "sites web" sélection archives sites du mois signets',
    ),
    "serial": (
        'ニュース 月別一覧 バックナンバー インターネット サイト 新サービス',
        '"news archive" internet technology startups web services January December archive',
        '"weekly" "newsletters" "back issues" internet web links digest previous issues archive',
        '"Issue" local newsletter "archive" web links weekly news internet community',
        'Archiv Meldungen Nachrichten Internet Websites Monat November Computer Magazin',
        'web publications "weekly news" archives web links news digest previous years',
        'revista informática hemeroteca boletín enlaces noticias internet archivo mensual',
        'site:ac.jp 月刊 ニュース バックナンバー ホームページ 情報源',
    ),
}


def queries():
    """Generate search text only. No URL or historical record is synthesized."""
    return {tag: [f'"{_YEARS[(i+shift) % len(_YEARS)]}" {text}'
                  for group in (_TERMS, _COLLECTIONS, _SERIES) for shift in range(len(_YEARS))
                  for i, text in enumerate(group[tag])]
            for tag in _TERMS}


_CANDIDATES = queries()


def choose(forecast, history, *, prior=None):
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
    from .directory_attribution import summarize
    measured = summarize(history)
    replacements = [seconds(item["delivery_s"]) for row in history
                    for item in row.get("attribution", {}).get("providers", {}).values() if item["objects"]]
    # Many fast queries that deliver nothing cannot shrink the measured
    # time it takes to obtain a verified replacement.
    latency = max(_p90(delays), _p90(deliveries), _p90(replacements))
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
    groups = dict(forecast.get("strategy", {}))
    if prior:
        from .directory_prior import search_scores
        for k, score in search_scores(prior, history).items():
            groups[k] = dict(score=score)
    # Keep the old cold-start order for journals without attribution.
    weights = {k: .5 + groups.get(k, {}).get("score", .5) for k in available}
    evidence = {}
    if any(row["mature"] for row in measured.values()):
        # Independent supply per *search*, not the whole inventory of each
        # arm. Over a short trailing allocation horizon a recently improved
        # arm can win turns without first paying off its entire old history.
        horizon = ceil(sqrt(len(history)))
        spent = Counter(r["strategy"] for r in history[-horizon:])
        # Allow a proven first delivery to help before P90, without
        # dividing by only the fast queries. Each pending search enters
        # the denominator and each new productive group earns at most 1.
        pending_first = Counter()
        for row in history:
            item = row.get("attribution")
            if item and not item["mature"]:
                pending_first[row["strategy"]] += sum(
                    provider["objects"] > 0 for provider in item["providers"].values())
        lower = {}
        for key in available:
            sample = measured.get(key, {})
            score = sample["score"] if sample.get("mature") else groups.get(key, {}).get("score", .5)
            if sample.get("mature") and sample["pending"]:
                n = sample["mature"] + 2
                lower[key] = round((n * score + pending_first[key]) / (n + sample["pending"]), 8)
                score = max(score, lower[key])
            weights[key] = 1/horizon + score
        evidence = dict(attribution=measured, recent=dict(spent), weights=weights,
                        replacement_p90_s=_p90(replacements))
        if lower:
            evidence.update(pending_first=dict(pending_first), pending_lower=lower)
    tag = min(available, key=lambda key: (spent[key]+1) / weights[key])
    return dict(state="requested", strategy=tag, query=available[tag], completed=len(seen),
                reason="independent_shortfall" if demand else "search_latency",
                search_p90_s=_p90(delays), delivery_p90_s=_p90(deliveries), **evidence)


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
            from .directory_prior import read
            if not hasattr(self, "_advisory"):
                self._advisory = read(self.path.parent.parent / "work-prior.json").get("searches", [])
            plan = choose(forecast, self.rows, prior=self._advisory) or dict(state="covered")
        except (OSError, KeyError, ValueError, TypeError, OverflowError, AttributeError):
            plan = dict(state="invalid_history")
            self.revision, self.rows = None, []
        if plan != self.last:
            save(self.path, dict(schema="d140.directory-search.v1", **plan), replace=True)
            self.last = plan
        return plan
