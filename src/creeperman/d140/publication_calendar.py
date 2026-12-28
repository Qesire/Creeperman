"""Same-publisher periodical expansion after the directory receipt is verified.

Only the issuer's printed date selects an original. Neither the article nor
the archive confers a year on a website mentioned in that original.
"""
from datetime import date
from hashlib import sha256
import re
from urllib.parse import urlsplit

from . import comet_archive, cpcw_calendar, edition_calendar, education_newsletters
from . import japanese_newsletters, software_archives, technology_archives, volunteer_calendar
from .directory_growth import public


# Match publication paths, independently of operator-chosen budget names.
_READERS = {
    cpcw_calendar.HOST: ("cpcw", cpcw_calendar.PATH, cpcw_calendar),
    "www.movin.co.jp": ("movinjp", r"/consulinfo/mm/bn(?:1999|200[01])[.]html", japanese_newsletters),
    "magazine.hatenastaff.com": ("hatenajp", r"/archive/2001", japanese_newsletters),
    "www.gamecity.ne.jp": ("gamecityjp", r"/angelique/magazine/backno/backno[.]htm", japanese_newsletters),
    "followmehere.com": ("fmhere", r"/(?:199[6-9]|200[01])/(?:0[1-9]|1[012])/(?:page/[1-9][0-9]*/)?", volunteer_calendar),
    "www.steevithak.com": ("steev", r"/(?:199[6-9]|200[01])/(?:0[1-9]|1[012])/(?:page/[1-9][0-9]*/)?", volunteer_calendar),
    "www.perl.com": ("perlweekly", r"/authors/(?:mark-jason-dominus|simon-cozens)/(?:page/[1-9][0-9]*/)?", volunteer_calendar),
    "se1direct.co.uk": ("se1direct", r"/issues/years/200[01]", volunteer_calendar),
    "www.computerbase.de": ("computerbase", r"/(?:archiv|\d{4}-\d\d)/", technology_archives),
    "atmarkit.itmedia.co.jp": ("atmarkit", r"/news/backnumber/\d{4}/\d\d[.]html", technology_archives),
    "www.vector.co.jp": ("vectorjp", r"/magazine/softnews/backnum/(?:past_year/\d{4}/)?(?:win|mac)_[a-z]+[.]html", software_archives),
    "www.osnews.com": ("osnews", r"/story/date/\d{4}/\d\d/(?:page/[1-9][0-9]*/)?", software_archives),
    "www.macrumors.com": ("macrumors", r"/archive/\d{4}/\d\d/", software_archives),
    "www.gutenbergnews.org": ("pgnews", r"/(?:tags|category)/newsletters/", education_newsletters),
    "www.wrightslaw.com": ("wright", r"/advoc/nwltr/\d{4}/newsletters?_\d{4}[.]htm", education_newsletters),
    "cmpso.org": ("cometedu", r"/(?:category/comet/2000|comet/page/[0-9]+)/", comet_archive),
    edition_calendar.HOST["dgcr"]: ("dgcr", r"/archives/\d{4}/\d\d/", edition_calendar),
    edition_calendar.HOST["tidbitsjp"]: ("tidbitsjp", r"/archive\d{4}[.]html", edition_calendar),
    edition_calendar.HOST["bitonline"]: ("bitonline", r"/archiv\d\d[.]htm", edition_calendar),
}


def supports(url):
    loc = urlsplit(url)
    reader = _READERS.get(loc.netloc)
    return bool(reader and public(url) == url and re.fullmatch(reader[1], loc.path))


def parse(url, body):
    if not supports(url):
        return [], []
    try:
        from bs4 import BeautifulSoup
    except ImportError as exc:
        raise ValueError("install creeperman[d140] for publisher calendars") from exc
    loc = urlsplit(url)
    name, _, reader = _READERS[loc.netloc]
    page = BeautifulSoup(body, "html.parser")
    if page.find("base") or sum(el.find_parent("svg") is None for el in page.find_all("title")) != 1:
        return [], []
    selections, ambiguous = {}, set()
    for target, published, title in reader.parse(name, page, url):
        if (target == url or public(target) != target or urlsplit(target).netloc != loc.netloc
                or not title or not title.strip() or len(title) > 512 or "�" in title):
            continue
        if published is None:
            if not supports(target):
                continue
        else:
            if not re.fullmatch(r"(?:199[6-9]|200[01])(?:-[0-9]{2}(?:-[0-9]{2})?)?", published):
                continue
            try:
                date.fromisoformat(published+"-01"*(2-published.count("-")))
            except ValueError:
                continue
        if selections.setdefault(target, (published, title)) != (published, title):
            ambiguous.add(target)
    articles, siblings = [], []
    digest = sha256(body).hexdigest()
    for target, (published, title) in selections.items():
        if target in ambiguous:
            continue
        if published is None:
            siblings.append(target)
        else:
            articles.append(dict(url=target, index=url, index_sha256=digest, title=title,
                                 published=published, year=int(published[:4]), rank=2))
    return articles, siblings
