"""Read dated Perl.com and SE1 Direct editions and two WordPress archives.

The visible date selects an original; it does not date sites it mentions.
"""
from datetime import date, datetime
import re

_MONTHS = "January February March April May June July August September October November December".split()
_SHORT = [month[:3] for month in _MONTHS]
_PERL = "https://www.perl.com"
_AUTHORS = {"mark-jason-dominus": "Mark-Jason Dominus", "simon-cozens": "Simon Cozens"}


def _text(tag):
    if not tag or any(t.name in {"template", "noscript", "svg"} or t.has_attr("hidden")
                      or t.get("aria-hidden") == "true" for t in (tag, *tag.parents)):
        return ""
    return " ".join(tag.get_text(" ", strip=True).split())


def _only(tag, selector):
    matches = tag.select(selector, limit=2)
    return matches[0] if len(matches) == 1 else None


def _perl(page, url):
    archive = re.fullmatch(r"https://www[.]perl[.]com/authors/([a-z-]+)/(?:page/([1-9][0-9]*)/)?", url)
    if not archive or archive[1] not in _AUTHORS or archive[2] == "1":
        return
    author = _AUTHORS[archive[1]]
    heading = author.replace(" ", "-") + (" - Page "+archive[2] if archive[2] else "")
    canonical = _only(page, 'head link[rel~="canonical"]')
    if _text(page.title) != heading or not canonical or canonical.get("href") != url:
        return
    for article in page.select("article"):
        entry = _only(article, 'a[rel~="bookmark"][href]')
        more = _only(article, 'a.moretag[href]')
        meta = _only(article, 'p.blog-post-meta')
        if not entry or not more or not meta:
            continue
        label = _text(_only(entry, "h2.blog-post-title"))
        stamp = re.fullmatch(r"([A-Z][a-z]{2}) ([0-9]{1,2}), (199[6-9]|200[01]) by "+re.escape(author), _text(meta))
        if (not stamp or stamp[1] not in _SHORT or not label
                or more["href"] != _PERL+entry["href"] or _text(more) != "Read it"
                or entry.get("title") != "Link to "+label):
            continue
        try:
            published = date(int(stamp[3]), _SHORT.index(stamp[1])+1, int(stamp[2]))
        except ValueError:
            continue
        # The digest week may end in the preceding month. The byline
        # provides the publication date, including across year boundaries.
        path = re.fullmatch(r"/pub/(199[6-9]|200[01])/(0[1-9]|1[012])/(?:[0-9]{2}/)?"
                            r"(?:p5pdigest/)?[a-zA-Z0-9_-]+[.]html/", entry["href"])
        if not path or (int(path[1]), int(path[2])) > (published.year, published.month):
            continue
        yield more["href"], published.isoformat(), label

    number = int(archive[2] or "1")
    for cls, rel, target in (("older", "next", number+1), ("newer", "prev", number-1)):
        if target < 1:
            continue
        path = f"/authors/{archive[1]}/" + (f"page/{target}/" if target > 1 else "")
        anchor = _only(page, f"nav#nav-below .{cls} a[href]")
        header = _only(page, f'head link[rel~="{rel}"]')
        if (anchor and header and anchor["href"] == path and header.get("href") == _PERL+path
                and _text(anchor).strip("«» ") == cls.title()+" Posts"):
            yield _PERL+path, None, _text(anchor)


def _se1(page, url):
    if not re.fullmatch(r"https://se1direct[.]co[.]uk/issues/years/200[01]", url):
        return
    year = url[-4:]
    origin = "https://se1direct.co.uk"
    if (_text(page.title) != year+" archive | SE1 Direct"
            or _text(_only(page, "main#main > h1")) != year+" archive"):
        return
    for link in page.select("main#main > ul.issue-list > li > a[href]"):
        label = _text(link)
        item = re.fullmatch(r"Issue ([1-9][0-9]{0,2}) - ([0-9]{1,2}) ([A-Z][a-z]+) "+year, label)
        if not item or item[3] not in _MONTHS or link["href"] != "/issues/"+item[1].zfill(3):
            continue
        try:
            published = date(int(year), _MONTHS.index(item[3])+1, int(item[2]))
        except ValueError:
            continue
        yield origin+link["href"], published.isoformat(), "SE1 Direct "+label
    for link in page.select("main#main > div.years > a[href]"):
        label = _text(link)
        if label in {"2000", "2001"} and label != year and link["href"] == "/issues/years/"+label:
            yield origin+link["href"], None, "SE1 Direct "+label


_BLOGS = {
    "steev": ("https://www.steevithak.com/", "Steevithak of the Internet"),
    "fmhere": ("https://followmehere.com/", "Follow Me Here…"),
}


def _blog(source, page, url):
    origin, publication = _BLOGS[source]
    monthly = re.escape(origin)+r"(199[6-9]|200[01])/(0[1-9]|1[012])/"
    calendar = re.fullmatch(monthly+r"(?:page/([1-9][0-9]*)/)?", url)
    if not calendar or calendar[3] == "1":
        return
    year, month, number = calendar.groups()
    name = _MONTHS[int(month)-1]
    heading = f"{name} | {year} | {publication}"
    if number:
        heading += f" | Page {number}"
    if (_text(page.title) != heading
            or _text(_only(page, "h1.page-title")) != f"Monthly Archives: {name} {year}"):
        return
    root = url.split("/page/")[0].rstrip("/")+"/"
    for header in page.select("#content > article.post > header.entry-header"):
        title = _only(header, '.entry-title > a[rel~="bookmark"][href]')
        stamp = _only(header, '.entry-meta > a[rel~="bookmark"][href] > time.entry-date[datetime]')
        if not title or not stamp or title["href"] != stamp.parent["href"]:
            continue
        try:
            # Retain the publisher's local date, including at year rollover.
            published = datetime.fromisoformat(stamp["datetime"]).date()
        except ValueError:
            continue
        if published.year != int(year) or published.month != int(month):
            continue
        address = title["href"]
        item = re.fullmatch(re.escape(root)+f"{published.day:02d}/"+r"([a-z0-9_-]+)/", address)
        if not item:
            continue
        label = _text(title)
        if source == "fmhere":
            # These entries have empty title anchors. Keep a locator made
            # from the printed issue label and its witnessed WordPress ID.
            post = header.parent.get("id", "")
            day = f"{name[:3]} {year[2:]}"
            if (not item[1].isdigit() or post != "post-"+item[1]
                    or _text(stamp) not in (f"{published.day} {day}", f"{published.day:02d} {day}")):
                continue
            label = label or f"{publication} {_text(stamp)} {post}"
        elif _text(stamp) != f"{published.day} {name}, {year}":
            continue
        yield address, published.isoformat(), label

    for link in page.select("aside.widget_archive li > a[href]"):
        child = re.fullmatch(monthly, link["href"])
        if child and _text(link) == _MONTHS[int(child[2])-1]+" "+child[1]:
            yield link["href"], None, _text(link)
    if source == "fmhere":
        for link in page.select("nav.wp-calendar-nav > span > a[href]"):
            child = re.fullmatch(monthly, link["href"])
            if not child or _text(_only(link.parent.parent.parent, "caption")) != f"{name} {year}":
                continue
            offset = (int(child[1])-int(year))*12+int(child[2])-int(month)
            if offset not in {-1, 1}:
                continue
            short = _SHORT[int(child[2])-1]
            if _text(link) == ("« "+short if offset == -1 else short+" »"):
                yield link["href"], None, _text(link)
    for link in page.select("nav .nav-previous > a[href]"):
        if (link["href"] == root+f"page/{int(number or '1')+1}/"
                and _text(link).lstrip("← ") == "Older posts"):
            yield link["href"], None, "Older posts"


def parse(name, page, url):
    if name == "perlweekly":
        yield from _perl(page, url)
    elif name == "se1direct":
        yield from _se1(page, url)
    elif name in _BLOGS:
        yield from _blog(name, page, url)
