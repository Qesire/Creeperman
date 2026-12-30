"""Live source categories. One mechanism can have many publishers and carriers.

A leaf describes an inventory stratum, never a website witness. Item identity,
the document date and the approval route stay on the original task. Inventory
may disappear without erasing the outcomes used when it returns.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from hashlib import sha256
from pathlib import PurePosixPath
import re
from urllib.parse import unquote, urlsplit

from . import education_catalog, portfolio, watch_periods
from .common import fingerprint

VERSION = "potential-v1"
_NAME = re.compile(r"[^a-z0-9_\u00c0-\u024f\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af-]+")
_OPAQUE = re.compile(r"(?:^|[._-])(?:[0-9a-f]{16,}|[0-9]{7,})\b", re.I)
_ISP = re.compile(r"\b(?:isp|isps|pc user|australian personal computer|apc|internet service provider|access providers?|dial[- ]?up|web hosts?)\b")
_PLATFORM = re.compile(r"\b(?:members?|homepage[s]?|geocities|tripod|xoom|angelfire|homepages?|homesteaders?)\b")
_LOCAL = re.compile(r"\b(?:businesses|chamber of commerce|local web|local sites|trade association|industry directory)\b")
_PORTAL = re.compile(r"\b(?:yahoo|nomade|yandex|naver|dino online|galaxy|web de|webdirectory|rambler|internet scout|kimo|sohu)\b")
_GRAPH = re.compile(r"\b(?:links? graph|webgraph|web graph|uk web archive|early web)\b")
_CATALOG = re.compile(r"\b(?:web sites|websites|bookmarks?|favo[u]?rites?|directory|directories|annuaire|hotlist|links?|url[s]?|channel[s]?|weblist)\b")
_TITLE = re.compile(r"\b(?:yellow pages|internet guide|internet directory|address book|web directory)\b")
_TINY = re.compile(r"(^|/)(?:readme(?:\.\w+)?|file_id\.diz|00_index\.txt|[^/]+\.lsm)(?:;1)?$", re.I)


def label(value):
    # Never send a path, request URL or free text from a page to the dashboard.
    return _NAME.sub("-", _OPAQUE.sub("", str(value or "").casefold())).strip("_-")[:64]


def _part(value):
    return sha256(str(value or "").encode()).hexdigest()[:16]


@dataclass(frozen=True)
class Leaf:
    rank: str
    carrier: str
    role: str
    series: str
    category: str
    area: str
    year: int | None
    subset: str

    @property
    def lane(self):
        return portfolio.DIRECTIONS[self.rank][0] or "control"

    @property
    def key(self):
        return fingerprint([VERSION, asdict(self)])

    @property
    def series_id(self):
        # Keep the existing serialized Leaf shape. Legacy topic-only subsets
        # have no series component and never inherit the new series totals.
        key, separator, _ = self.subset.partition(".")
        if self.role == "ocr" and separator:
            return key
        return None

    def public(self):
        return dict(asdict(self), lane=self.lane, trial=portfolio.DIRECTIONS[self.rank][1])

    def matches_series(self, name):
        if self.series_id is not None:
            return self.series_id == fingerprint(name)
        return self.series == label(name)


def _rank(text, default):
    if _PLATFORM.search(text):
        return "A1"
    if _ISP.search(text) or _LOCAL.search(text):
        return "A2"
    if "pandora" in text or "nla australia" in text:
        return "A3"
    if _TITLE.search(text) or "黄页" in text:
        return "A4"
    if _PORTAL.search(text):
        return "A5"
    if "dmoz" in text or "open directory project" in text:
        return "A7"
    if "webarchiv" in text or "ndha" in text:
        return "A8"
    if _GRAPH.search(text):
        return "B3"
    if _CATALOG.search(text):
        return "A6"
    return default


def _region(family, text):
    if family.startswith("regional-"):
        return label(family.removeprefix("regional-"))
    for region, clue in (("au", r"\b(?:australia[n]?|apc|pc user|pandora)\b"),
                         ("nz", r"\b(?:ndha|new zealand)\b"), ("cz", r"\bwebarchiv\b"),
                         ("fr", r"\b(?:nomade|annuaire|france)\b"), ("jp", r"\b(?:japan|ntt)\b"),
                         ("de", r"\b(?:dino online|web de|germany)\b"), ("kr", r"\b(?:naver|korea)\b"),
                         ("ru", r"\b(?:yandex|rambler)\b"), ("zh", r"黄页|中文|\b(?:kimo|sohu)\b")):
        if re.search(clue, text):
            return region
    return ""


def _year(value):
    if type(value) is int and 1996 <= value <= 2001:
        return value
    return None


def _words(value):
    return re.sub(r"[\W_]+", " ", value.casefold()).strip()


def classify(task):
    """Use the authenticated header only. No filename-derived or OCR-derived year."""
    provider = label(task.get("provider"))
    fmt = task.get("format", "")
    family = label(task.get("origin_family"))
    ed = task.get("edition") or {}
    prior = task.get("inspection_prior") or {}
    year = _year(ed.get("year")) or _year(prior.get("carrier_publication_year"))
    identity = task.get("source_url") or ""
    path = unquote(urlsplit(identity).path)
    stem = PurePosixPath(path).stem
    item = task.get("source_id") or ""
    contract = task.get("contract")
    if fmt == "periodical":
        raw_series = ed.get("series") or task.get("origin_family") or task.get("provider")
        series = label(raw_series) or family or provider
        topic = ed.get("topic") or series
        words = _words(series+" "+label(topic))
        from .issue_growth import hint, PREFIX
        match = hint(ed)
        if not match and topic.startswith(PREFIX):
            words = _words(series)
        rank, category = match or (_rank(words, "C"), label(topic) or "issue")
        return Leaf(rank, provider, "ocr", series, category,
                    _region(family, words), year, fingerprint(raw_series) + "." + _part(topic))
    if contract == "member-range-v1":
        inner = task.get("acquisition", {}).get("qualifiers", {}).get("container", {}).get("path", "")
        group = PurePosixPath(inner).parent.as_posix()
        # Group sibling HTML files. Do not create a new class for each URL.
        name = _words(PurePosixPath(inner).stem)
        words = _words(stem+" "+group+" "+family)
        rank = _rank(words+" "+name, portfolio.classify(identity) or "C")
        if _TINY.search(inner):
            role = "software-text"
        elif _CATALOG.search(name) or rank in ("A1", "A2", "A4", "A5", "A6", "A7"):
            role = "index"
        else:
            role = "member"
        return Leaf(rank, provider, role, label(stem) or family, label(PurePosixPath(group).name) or label(fmt),
                    _region(family, words), year, _part([identity, group, fmt]))
    semantics = task.get("source_semantics") or {}
    if isinstance(semantics, dict):
        years = semantics.get("core_years")
        if isinstance(years, list) and len(years) == 1:
            year = _year(years[0]) or year
    if provider == "print" and item.startswith("pastinter-page-") and urlsplit(identity).hostname == "dir.pastinter.net":
        from urllib.parse import parse_qsl
        pairs = parse_qsl(urlsplit(identity).query, keep_blank_values=True)
        args = dict(pairs)
        # The publisher adds another lot_ to each book token at every
        # page turn. Normalize only the validated search scope for pricing.
        # The immutable task, request URL and award key remain untouched.
        term = args.get("search_text", "")
        cat = label(term) if re.fullmatch(r"[\u3400-\u9fff]{1,12}", term) else "directory"
        area, subset = "", _part(identity)
        if path == "/search" and term.strip():
            from .publisher_discovery import _LANGS, _scope
            language = args.get("selected_language")
            try:
                lots = _scope(pairs, term, language)
            except ValueError:
                # Pre-form inventories sometimes have no language or lot selector.
                if len(args) == len(pairs) and set(args) <= {"search_text", "page"}:
                    subset = _part([[], term])
            else:
                if lots:
                    subset = _part([["lot_" + k for k in lots], term])
                elif language in _LANGS:
                    area, subset = language, _part([[], term])
        return Leaf("A4", provider, "directory", "pastinter", cat, area, year, subset)
    # Separate live inventory families even when deployments rename providers.
    # Index dates govern discovery, never the target website year.
    if fmt == "html" and isinstance(contract, str) and contract.startswith("directory-"):
        from . import historical_indexes
        name = contract.removeprefix("directory-").removesuffix("-v1")
        if contract == "directory-"+name+"-v1" and historical_indexes.route(name, identity):
            _, _, rank, role, series, area = historical_indexes.ROUTES[name]
            return Leaf(rank, provider, role, series, name, area, year, _part(name))
        if name == "djsmap" and contract.endswith("-v1"):
            from . import djs_directory
            if djs_directory.issue(identity):
                return Leaf("A5", provider, "directory", "djs-mapping", "hotlinks", "us", year, _part(identity))
        if contract.endswith("-v1"):
            from . import announcement_calendar, daily_sites, infowatch, press_archive, project_announcements
            from . import reference_guides, resource_archives, site_awards, web_awards, web_columns, web_journals, winner_lists
            if entry := (reference_guides.category(name, identity) or resource_archives.category(name, identity)
                         or web_awards.category(name, identity) or project_announcements.category(name, identity)
                         or press_archive.category(name, identity) or announcement_calendar.category(name, identity)
                         or infowatch.category(name, identity) or web_columns.category(name, identity)
                         or winner_lists.category(name, identity) or site_awards.category(name, identity)
                         or daily_sites.category(name, identity) or web_journals.category(name, identity)):
                category, area = entry
                return Leaf("R", provider, "reference", name, category, area, year, _part([name, category]))
    if contract == "directory-datedarchive-v1" and fmt == "html":
        return Leaf("R", provider, "reference", "dated-archive", "newsletter", "global", year, _part(provider))
    if contract == "directory-listarchive-v1" and fmt == "html":
        return Leaf("R", provider, "reference", "list-archive", "announcements", "global", year, _part(provider))
    if contract == "directory-lsm-v1" and fmt == "text" and re.fullmatch(
            r"https://www\.ibiblio\.org/pub/Linux/docs/LSM/LSM\.(?:199[6-9]|200[01])-\d\d-\d\d\.gz", identity):
        return Leaf("R", provider, "software-index", "lsm", "text", "", year, _part(path))
    if contract == "directory-crln-v1" and fmt == "html" and re.fullmatch(
            r"https://crln\.acrl\.org/index\.php/crlnews/article/download/[1-9][0-9]*/[1-9][0-9]*\?inline=1",
            identity):
        return Leaf("R", provider, "reference", "crln", "internet-resources", "us", year, _part(identity))
    if contract == "directory-seltzer-v1" and fmt == "html":
        from . import ioad
        if edition := ioad.issue(identity):
            return Leaf("R", provider, "reference", "internet-on-a-disk", "newsletter", "us", year, _part(edition))
    if contract == "directory-debian-v1" and fmt == "html":
        from . import debian_issues
        if edition := debian_issues.issue(identity):
            return Leaf("R", provider, "reference", "debian-weekly", "newsletter", "global", year, _part(edition))
    if contract == "directory-w3news-v1" and fmt == "html":
        from . import w3_news
        if edition := w3_news.issue(identity):
            return Leaf("R", provider, "reference", "w3c-news", "resources", "global", year, _part(edition))
    if contract == "directory-naarchive-v1" and fmt == "html":
        from . import na_archive
        if edition := na_archive.issue(identity):
            return Leaf("R", provider, "reference", "na-digest", "resources", "us", year, _part(edition))
    if contract == "directory-watchcolumns-v1" and fmt == "html":
        from . import watch_columns
        if edition := watch_columns.issue(identity):
            return Leaf("R", provider, "reference", "internet-watch", "columns", "jp", year, _part(edition.isoformat()))
    if contract == "directory-uksearch-v1" and fmt == "html":
        from . import uk_surveys
        if edition := uk_surveys.issue(identity):
            return Leaf("B3", provider, "archive-index", "ukoln-search-surveys", "survey", "uk", year, _part(edition))
    if contract == "directory-edusites-v1" and fmt == "html":
        from . import edu_sites
        if article := edu_sites.issue(identity):
            return Leaf("A5", provider, "directory", "education-world", "guides", "us", year, _part(article))
    if contract == "directory-webbynominees-v1" and fmt == "html":
        from . import issue_catalogs
        if identity == issue_catalogs.WEBBY_NOMINEES:
            return Leaf("R", provider, "reference", "webby-awards", "nominees", "us", year, _part(identity))
    if contract == "directory-dlibfeature-v1" and fmt == "html":
        from . import dlib_features
        if edition := dlib_features.issue(identity):
            return Leaf("R", provider, "reference", "dlib-collections", "feature", "us", year, _part(edition))
    if contract == "directory-watchday-v1" and fmt == "html" and (day := watch_periods.daily_issue(identity)):
        return Leaf("A5", provider, "directory", "internet-watch", "daily", "jp", year, _part(day.isoformat()))
    if contract == "directory-impress-v1" and fmt == "html" and (day := watch_periods.digest_issue(identity)):
        return Leaf("R", provider, "reference", "internet-watch", "digest", "jp", year, _part(day.isoformat()))
    if (contract == "directory-impress-v1" and fmt == "html" and watch_periods.issue(identity)
            and not watch_periods.daily_issue(identity)):
        return Leaf("A5", provider, "directory", "internet-watch", "features", "jp", year, _part("kikaku"))
    if contract == "directory-education-v1" and fmt == "html" and (issue := education_catalog.issue(identity)):
        return Leaf("A5", provider, "directory", "education-world", "reviews", "us", year, _part(issue))
    if provider == "ibiblio" and contract == "retained-lsm-v1":
        return Leaf("R", provider, "software-index", "lsm", label(fmt), "", year, _part(path))
    words = _words(family+" "+stem+" "+provider)
    route = _rank(words, "R" if task.get("transport") == "retained" else "C")
    if fmt in ("cdx", "cdxj"):
        role = "archive-index"
    elif contract == "reviewed-object-v1":
        role = "directory"
    elif fmt in ("pdf", "text", "tei", "html"):
        role = "reference"
    else:
        role = "metadata"
    return Leaf(route, provider, role, family or provider, label(fmt), _region(family, words),
                year, _part(PurePosixPath(path).parent))
