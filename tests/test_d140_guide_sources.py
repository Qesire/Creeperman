"""Network-independent provenance checks for two historic resource newsletters."""
import hashlib

import pytest

from creeperman.d140 import reference_guides as guides, source_tree


KLEIN = """<title>The Kleinman Report Archive - Kleinman.com</title>
<h1>The Kleinman Report</h1>
<div class="year-group">
<div class="year-header"><span>1997 Issues (32 issues)</span> <span>▶</span></div>
<div class="issue-list">
<div class="issue-item">
<div class="issue-date">May 12</div>
<a href="kreport/51297.html">Issue #19</a>
<div class="issue-sites">example.org, news.example.net</div>
</div></div></div>"""
NET = """<title>Technology Articles by Kay Savetz</title>
<h1>Articles by Kay Savetz</h1>
<h2>NetAnswers Internet Extra newsletter</h2><ul>
<li><a href="nie61.html">Open Directory Project</a>, 1999</li>
</ul>"""


def originals(key, body):
    children, rows = guides.parse(key, guides.ROOTS[key], body.encode())
    assert not children
    return rows


@pytest.mark.parametrize("name,html,url,year,category,position", [
    ("kleinman", KLEIN, "https://www.kleinman.com/kreport/51297.html", 1997, "weekly", [8, 0]),
    ("netanswers", NET, "https://www.savetz.com/articles/nie61.html", 1999, "resources", [4, 4]),
])
def test_witnessed_guide_is_only_an_undated_reference(name, html, url, year, category, position):
    row, = originals(name, html)
    assert guides.HOPS[name] == 1
    assert row["url"] == url and row["index"] == guides.ROOTS[name] and row["year"] == year
    assert row["position"] == position and row["index_sha256"] == hashlib.sha256(html.encode()).hexdigest()
    assert guides.category(name, url) == (category, "us")
    assert not guides.category(name, url+"?page=2")
    assert not guides.category(name, url.replace("www.", "other."))
    task = dict(contract=f"directory-{name}-v1", format="html", origin_family=name,
                provider="registered", source_url=url)
    leaf = source_tree.classify(task)
    assert (leaf.rank, leaf.role, leaf.series, leaf.year) == ("R", "reference", name, None)
    with pytest.raises(ValueError, match="wrong reference guide"):
        guides.parse(name, url, html.encode())
    with pytest.raises(ValueError, match="base"):
        originals(name, '<base href="https://foreign.example/">'+html)
    with pytest.raises(ValueError, match="wrong"):
        originals(name, html.replace("<h1>", "<h1>Wrong "))


def test_report_distinguishes_printed_month_from_dated_week_and_deduplicates():
    row, = originals("kleinman", KLEIN+KLEIN[KLEIN.index('<div class="year-group">'):])
    assert row["period"] == "1997-05-12" and row["href"] == "kreport/51297.html"
    january = (KLEIN.replace("1997", "1999").replace("May 12", "Jan")
               .replace("Issue #19", "January Issue").replace("51297", "010199"))
    month, = originals("kleinman", january)
    assert month["period"] == "1999-01"
    assert not originals("kleinman", january.replace("010199", "0198").replace("1999", "2001"))
    for invalid in ("0198", "0201", "000097", "023199"):
        assert not guides.category("kleinman", f"https://www.kleinman.com/kreport/{invalid}.html")
    short = KLEIN.replace("May 12", "Feb 3").replace("51297", "2397")
    assert originals("kleinman", short)[0]["period"] == "1997-02-03"


@pytest.mark.parametrize("old,new", [
    ("51297", "51296"), ("51297", "0201"), ("51297", "0401"),
    ("May 12", "May 13"), ("May 12", "Apr 31"), ("Issue #19", "June Issue"),
    ("year-header", "previous-year"), ("issue-sites", "unrelated"),
    ("example.org, news.example.net", "No site"), ("kreport/", "//other.example/kreport/"),
    ("51297.html", "51297.html#links"), ("<a ", "<a hidden "), ("<a ", '<a href="other" '),
    ("<a ", '<a onclick="run()" '), ("</a>", ""), ("</div></div></div>", "</div></div>"),
])
def test_report_requires_one_complete_dated_listing(old, new):
    assert not originals("kleinman", KLEIN.replace(old, new))


def test_netanswers_requires_the_issue_title_and_its_own_year_in_the_same_list_item():
    sample = NET.replace("</ul>", """
<li><a href="nie43.html">Two New Search Engines</a>, 1998</li>
<li><a href="nie43.html">Two New Search Engines</a>, 1998</li>
<li><a href="nie35.html">New V.90 modems</a>, 1998</li>
</ul><h2>Another newsletter</h2>
<ul><li><a href="nie62.html">Reference Resources</a>, 1999</li></ul>""")
    first, second = originals("netanswers", sample)
    assert (first["issue"], first["year"]) == (61, 1999)
    assert (second["issue"], second["year"]) == (43, 1998)
    assert not guides.category("netanswers", guides.ROOTS["netanswers"]+"nie35.html")


@pytest.mark.parametrize("old,new", [
    ("1999", "1998"), ("Open Directory Project", "New V.90 modems"), ("nie61", "nie62"),
    ("nie61", "nie35"), ("nie61", "../articles/nie61"), ("nie61", "//foreign.example/nie61"),
    ("NetAnswers Internet Extra newsletter", "Another newsletter"), ("<ul>", "<h2>Other</h2><ul>"),
    ("<li>", "<li hidden>"), ("<a ", '<a ping="x" '), ("<a ", '<a href="other" '),
    ("</a>", ""), ("</li>", ""), ("</ul>", ""), (", 1999", "</li><li>, 1999"),
])
def test_other_titles_years_or_ambiguous_links_never_enter_netanswers(old, new):
    assert not originals("netanswers", NET.replace(old, new))
