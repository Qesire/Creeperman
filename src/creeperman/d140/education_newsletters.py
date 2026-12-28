"""Parse dated newsletter issues from the two enrolled HTTPS archives."""
import re
from datetime import date
from urllib.parse import urljoin


_PG = "https://www.gutenbergnews.org"
_WRIGHT = "https://www.wrightslaw.com/advoc/nwltr/"
_YEARS = {
    _WRIGHT + f"{year}/newsletter{'s' if year < 2000 else ''}_{year}.htm": year
    for year in range(1998, 2002)
}
_MONTHS = "January February March April May June July August September October November December".split()
_VOLUMES = ("I", "II", "III", "IV")


def _pg_issue(anchor, target, title):
    match = re.fullmatch(
        r"PG (Weekly|Monthly) Newsletter(?:: ((?:Part|Version) [1-9]))? "
        r"(\()?([0-9]{4}-[0-9]{2}-[0-9]{2})(?(3)\))", title
    )
    if not match:
        return
    interval, section, _, stamp = match.groups()
    published = date.fromisoformat(stamp)
    if not 1996 <= published.year <= 2001:
        return
    suffix = "-" + section.lower().replace(" ", "-") if section else ""
    expected = f"{_PG}/{published:%Y%m%d}/pg-{interval.lower()}-newsletter-{stamp}{suffix}/"
    if target != expected:
        return
    meta = anchor.find_next_sibling("span", class_="meta")
    if meta and meta.get_text(strip=True) != stamp:
        return
    return target, stamp, title


def _wright_issue(year, target, title):
    if target in _YEARS:
        linked = _YEARS[target]
        if linked != year and title in (str(linked), f"Newsletters published in {linked}"):
            return target, None, f"The Special Ed Advocate Newsletter Archives {linked}"
        return
    match = re.fullmatch(
        r"([A-Za-z]+) ([0-9]{1,2}), ([0-9]{4}),? "
        r"\(V(?:ol)?[.,] *([1-4]|I{1,3}|IV) *,? No\.? *[1-9][0-9]?\)\.?", title
    )
    if not match:
        return
    month, day, stated, volume = match.groups()
    if int(stated) != year or volume not in (str(year - 1997), _VOLUMES[year - 1998]):
        return
    published = date(year, _MONTHS.index(month) + 1, int(day))
    stem = _WRIGHT + f"{year}/nl_"
    if not target.startswith(stem):
        return
    pattern = rf"(?:{published:%y}_)?{published:%m%d}\.html?"
    if re.fullmatch(pattern, target[len(stem):]):
        return target, published.isoformat(), f"The Special Ed Advocate Newsletter — {title}"


def parse(name, page, url):
    """Yield (absolute HTTPS URL, issue date or None for annual archive, title)."""
    if name == "pgnews":
        if url not in (_PG + "/tags/newsletters/", _PG + "/category/newsletters/"):
            return
    elif name != "wright" or url not in _YEARS:
        return
    seen = set()
    for anchor in page.find_all("a", href=True):
        raw = anchor["href"]
        if not re.fullmatch(r"(?:https://)?[a-zA-Z0-9/._-]+", raw) or ".." in raw:
            continue
        target = urljoin(url, raw)
        if target in seen:
            continue
        title = " ".join(anchor.get_text(" ", strip=True).split())
        try:
            if name == "pgnews":
                item = _pg_issue(anchor, target, title)
            else:
                item = _wright_issue(_YEARS[url], target, title)
        except ValueError:
            continue
        if item:
            seen.add(target)
            yield item
