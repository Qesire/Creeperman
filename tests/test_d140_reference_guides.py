"""Synthetic archive fixtures, with no live dependencies."""
import hashlib

import pytest

from creeperman.d140.reference_guides import ROOTS, parse

ROOT = ROOTS["freepint"]
YEAR = ROOT + "1999"
ARCHIVE = "<title>Jinfo: Newsletter Archive - Year</title><h1>Jinfo Newsletter: Year</h1>"
ANNUAL = ARCHIVE.replace("- Year", "-1999")
ISSUE = "https://www.jinfo.com/go/newsletter/48"
INTRO = f"""<p class=intro_par><a href="{ISSUE}"><b>FreePint No.48</b></a>
<br><font>Wednesday, 20th October 1999</font></p>"""
PAGER = f'<nav><a href="{YEAR}?page=2" rel="next">Next</a></nav>'
ISTL = """<title>Issues in Science &amp; Technology
Librarianship</title><h1>Webliographies from ISTL</h1>"""


def test_only_witnessed_years_with_matching_labels():
    body = f"""{ARCHIVE}
<ul class=plain>
<li><a href="{YEAR}"><b>1999</b></a> (26)</li>
<li><a href="{YEAR}">1999</a></li>
<li><a href="{ROOT}2000">1999</a></li>
<li><a href="{ROOT}2002">2002</a></li>
<li><a href="{ROOT}1998?test">1998</a></li>
<li hidden><a href="{ROOT}1997">1997</a></li>
<li><a href="{ROOT}2001">2001</a></li>
</ul>{INTRO}""".encode()
    assert parse("freepint", ROOT, body) == ([YEAR, ROOT + "2001"], [])


def test_freepint_uses_masthead_links_and_only_same_year_next_page():
    body = f"""{ANNUAL}
{INTRO}
<p class=heading><a href="{ISSUE}">Full issue »</a></p>
{INTRO.replace("No.48", "No.49").replace("/48", "/49")}
{PAGER}{PAGER}
{PAGER.replace("1999?", "2000?")}{PAGER.replace("page=2", "page=3")}
""".encode()
    children, items = parse("freepint", YEAR, body)
    assert children == [YEAR + "?page=2"]
    assert [item["title"] for item in items] == ["FreePint No.48", "FreePint No.49"]
    assert items[0] == dict(index=YEAR, index_sha256=hashlib.sha256(body).hexdigest(),
                            position=[2, 19], title="FreePint No.48", href=ISSUE, url=ISSUE,
                            year=1999, rank=2, index_date="1999-10-20")
    # No fabricated next page, no loop on page 2.
    assert parse("freepint", children[0], (ANNUAL + PAGER).encode()) == ([], [])
    assert parse("freepint", YEAR, (ANNUAL + PAGER.replace("next", "prev")).encode()) == ([], [])


def test_supplement_has_its_own_witness_and_lower_priority():
    extra = INTRO.replace("No.48", "Index - October 1999").replace("/48", "/99indexa")
    _, (index, issue) = parse("freepint", YEAR, (ANNUAL + extra + INTRO).encode())
    assert index["href"].endswith("/99indexa") and index["rank"] < issue["rank"]
    assert parse("freepint", YEAR, (ANNUAL + extra.replace("/99", "/00")).encode()) == ([], [])


@pytest.mark.parametrize("bad", [
    INTRO.replace("1999", "2000"), INTRO.replace("20th", "32nd"),
    INTRO.replace("No.48", "No.49"), INTRO.replace("/48", "/48?view"),
    INTRO.replace("www.jinfo.com", "example.org"), INTRO.replace("</a>", ""),
    INTRO.replace("<a ", "<a onclick='x' "), INTRO.replace("</p>", ""),
    f"<nav>{INTRO}</nav>", f"<footer>{INTRO}</footer>",
])
def test_unbound_identifiers_dates_or_navigation_never_issue_tasks(bad):
    assert parse("freepint", YEAR, (ANNUAL + bad).encode()) == ([], [])


def test_djsmap_duplicate_menus_exclude_self_and_preserve_latin1_hash():
    menu = """<p class=header1>Click here to see all the hotlinks from Previous Years:</p>
<A HREF="hotlinks00.shtml">2000 </A> - <a href="hotlinks99.shtml">1999</a>
<a href="hotlinks98.shtml">1997</a> - <a href="hotlinks95.shtml">1995</a>
<a href="//example.org/hotlinks97.shtml">1997</a>"""
    body = f"""<title>Hotlinks for 1999</title>©
{menu}
<p><a href="hotlinks96.shtml">1996</a></p>
{menu}""".encode("latin1")
    url = ROOTS["djsmap"]
    children, (item,) = parse("djsmap", url, body)
    assert children == []
    assert item == dict(index=url, index_sha256=hashlib.sha256(body).hexdigest(),
                        position=[3, 0], title="2000", href="hotlinks00.shtml",
                        url="https://www.djsmapping.com/hotlinks00.shtml", year=2000, rank=3)


def test_istl_binds_season_and_year_without_explicit_list_end_tags():
    body = f"""{ISTL}<ul>
<li><a href="98-winter/interne1.html">Chemistry</a> (Winter 1998)
<li><a href="99-winter/copy.html">Missing date</a>
<li><a href="99-winter/copy.html">Wrong season</a> (Spring 1999)
<li><a href="99-winter/copy.html">Wrong year</a> (Winter 1998)
<li><a href="95-fall/early.html">Before</a> (Fall 1995)
<li><a href="02-spring/late.html">After</a> (Spring 2002)
<li><a href="http://www.istl.org/00-fall/internet.html">Other</a> (Fall 2000)
<li><a href="97-summer/internet1.html">Water</a> (Summer 1997)
</ul>""".encode()
    url = ROOTS["istlweb"]
    children, (chemistry, water) = parse("istlweb", url, body)
    assert not children
    assert chemistry["url"] == url.rsplit("/", 1)[0] + "/98-winter/interne1.html"
    assert (chemistry["year"], chemistry["season"]) == (1998, "winter")
    assert (water["year"], water["season"]) == (1997, "summer")


@pytest.mark.parametrize("name,url,body", [
    ("freepint", ROOT + "2000", ANNUAL), ("freepint", YEAR + "?page=1", ANNUAL),
    ("freepint", ROOT + "2002", ANNUAL.replace("1999", "2002")),
    ("freepint", YEAR, ANNUAL + '<base href="https://example.org/">'),
    ("istlweb", ROOTS["istlweb"] + "#extra", ISTL),
    ("djsmap", ROOTS["djsmap"], "<title>Not found</title>"),
])
def test_wrong_scope_or_page_is_not_a_completed_empty_index(name, url, body):
    with pytest.raises(ValueError):
        parse(name, url, body.encode())


@pytest.mark.parametrize("name,title,stamp,href,label", [
    ("grimme", "Nominierte - Grimme Online Award", "Grimme Online Award 2001",
     "/archiv/2001/nominierte/alle", "Zur Gesamtansicht aller Nominierten auf einer Seite"),
    ("epinet", "EPI.Net40", "Numéro 40 - 12 Février 2001", "epinet40b.htm", "Seconde partie"),
])
def test_special_requires_exact_heading_origin_and_edition(name, title, stamp, href, label):
    from creeperman.d140 import source_tree
    base = '<base href="https://www.grimme-online-award.de">' if name == "grimme" else ""
    body = f'{base}<title>{title}</title><p>{stamp}</p><a href="{href}">{label}</a>'
    raw = body.encode() + (b'<!--\xea-->' if name == "epinet" else b'')
    _, (item,) = parse(name, ROOTS[name], raw)
    assert item["year"] == 2001 and item["index_sha256"] == hashlib.sha256(raw).hexdigest()
    task = dict(format="html", provider="site", contract=f"directory-{name}-v1", source_url=item["url"])
    assert source_tree.classify(task).series == name
    assert parse(name, ROOTS[name], body.replace(href, "//example.com/").encode()) == ([], [])
    with pytest.raises(ValueError):
        parse(name, ROOTS[name], body.replace(stamp, "2000").encode())
    with pytest.raises(ValueError):
        parse(name, ROOTS[name], b'<base href="https://invalid.example/">' + raw)


@pytest.mark.parametrize("year", ["00", "2000"])
def test_same_year_freepint_supplement(year):
    annual = ANNUAL.replace("1999", "2000")
    link = f'<a href="https://www.jinfo.com/go/newsletter/{year}indexa">FreePint Index - May 2000</a>'
    body = f'{annual}<p class=intro_par>{link}<font>Wednesday, 3rd May 2000</font></p>'
    url = ROOT + "2000"
    assert len(parse("freepint", url, body.encode())[1]) == 1
    assert not parse("freepint", url, body.replace(f'/{year}indexa', '/99indexa').encode())[1]
