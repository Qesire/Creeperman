"""Printed URL columns in the archived Philippine Web Awards annual tables."""
from collections import Counter
from datetime import date
import re

from ..source_review import directory_entry_selector
from . import site_awards
from .publisher_directories import _ERROR, _Page, _MONTHS
from .webby_directory import _Visible

RECIPE = "philweb-printed-winners-v1"
BASE = "https://philwebawardsarchive.org/"
ROOT = site_awards.ROOTS["philweb"]
ISSUES = {BASE+"the-4th-philippine-web-awards-2001/": ("4th",date(2001,11,16)),
          BASE+"the-3rd-philippine-web-awards-2000/": ("3rd",date(2000,11,25)),
          BASE+"the-2nd-philippine-web-awards-1999/": ("2nd",date(1999,11,17)),
          BASE+"the-1st-philippine-web-awards-1998-webby-awards/": ("1st",date(1998,12,9))}



def issue(url):
    return ISSUES.get(url)


def title(number, day):
    if day.year == 1998:
        return "The 1st Philippine Web Awards (1998 Philippine Webby Awards)"
    return f"The {number} Philippine Web Awards ({day.year})"





def _columns(page, table):
    rows = page.find("tr",table)
    if not rows or page.find("table",table):
        return
    if [page.text(t) for t in page.find("td",rows[0])] != ["Category","Site Name","URL"]:
        return
    for row in rows[1:]:
        cols = page.find("td",row)
        if len(cols)!=3 or any(t.attrs.get("rowspan") or t.attrs.get("colspan") or page.within(t)
                               for t in cols):
            continue
        cat, name, address = map(page.text,cols)
        if (not cat or not name or _ERROR.fullmatch(name) or
                not re.fullmatch(r"http://[A-Za-z0-9.-]+(?:/[^?#\s]*)?",address)):
            continue
        yield row,cols[2],cat,name,address


def entries(url, body):
    match = issue(url)
    if not match:
        return []
    number, day = match
    page = _Page(body)
    heading = title(number,day)
    date_text = f"{_MONTHS[day.month-1]} {day.day}, {day.year}"
    heads = page.find("h1")
    stamps = [t for t in page.find("div") if t.has("post-date-feather")]
    articles = [t for t in page.find("div") if t.has("post-single-content") and t.attrs.get("id")=="content"]
    if (page.find("base") or page.title()!=heading+" - Philippine Web Awards Archives"
            or len(heads)!=1 or page.text(heads[0])!=heading or len(stamps)!=1 or len(articles)!=1
            or page.text(stamps[0])!=date_text or not heads[0].end<=stamps[0].start<articles[0].start):
        return []
    stamp, content = stamps[0], articles[0]
    paras = page.find("p",content)
    alias = " (marketed as The Philippine Webby Awards)" if day.year==1998 else ""
    if not paras or not page.text(paras[0]).startswith(
            f"The {number} Philippine Web Awards{alias} was held on {date_text} at "):
        return []
    printed = {}
    for item in _Visible(body).printed.values():
        nodes = item["extraction"]["text_nodes"]
        if len(nodes)==1 and not item["extraction"]["reconstruction"]:
            printed.setdefault(tuple(nodes[0]["html_position"]),[]).append(item)
    hits = []
    for table in page.find("table",content):
        sections = [p for p in paras if p.end==table.start]
        if len(sections)!=1 or sections[0].start<=paras[0].start:
            continue
        header = sections[0]
        section = page.text(header)
        if section not in {"Best Web Sites","Best Web Sites awards","People’s Choice","Special Awards",
                           "‘Best Websites’ Awards winners","‘People’s Choice’ Awards winners",
                           "People’s Choice Awards winners"}:
            continue
        for row, cell, category, listing, address in _columns(page,table):
            values = printed.get(cell.pos,())
            if len(values)!=1:
                continue
            item, = values
            if address!=item["raw_reference"] or address!=item["original_url"]:
                continue
            selector = directory_entry_selector(dict(item,locator="document"))
            witness = dict(recipe=RECIPE,source_url=url,input_sha256=page.sha256,original_url=address,
                hostname=selector["hostname"],edition=day.isoformat(),issue=heading,listing=listing,
                category=category,section=section,date_location=stamp.at,
                entry_location=f"{section} {header.at}, tr {row.at}, printed URL td {cell.at}",
                date_basis=f"{heading}, award date {date_text} at {stamp.at}, event at {paras[0].at}")
            hits.append(((section,category),dict(year=day.year,selector=selector,witness=witness)))
    counts = Counter(k for k,_ in hits)
    return [row for k,row in hits if counts[k]==1]
