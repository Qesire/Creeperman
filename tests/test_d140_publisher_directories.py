"""Small, invented markup fixtures; genuine local corpus replay is a separate audit."""
import hashlib

import pytest

from creeperman import extract, source_directory_rules, source_review
from creeperman.d140 import publisher_directories as pd

ISSUE = pd.SCOUT + "2001/0914"
SEARCH = pd.PRINT + "/search?search_text=music"
BOOKS = pd.PRINT + "/books"
DETAIL = pd.PRINT + "/url/" + "a" * 24
SITE = "http://Music.Example.org/?a=1&amp;b=2"
LINK = f'<a href="{SITE}">{SITE}</a>'
NUMBERED = '<a name="12"> </a><strong>Music Library</strong><br/>'


def report(contents, stamp="September 14, 2001", label="-- Volume 7, Number 34"):
    return (f"<title>The Scout Report {label} | Internet Scout</title>\r\n"
            '<div class="field field-name-body"><div class="field-items">'
            f'<h2 class="publication_date">{stamp}</h2>\n{contents}</div></div>').encode()


def book(title, stamp="200012", isbn="9787900322241"):
    return (f'<tr><td><span><b>{title}</b></span><br><span>ISBN: {isbn}</span>'
            f'<span>Publication date: {stamp}</span></td></tr>')


def catalogue(*rows):
    body = ("<title>Books - pastinter.net directory</title><table>" + "".join(rows) + "</table>").encode()
    return pd.books(BOOKS, body)


def results(*names, site=SITE, label="Music"):
    fields = "".join(f'<b>{name}</b>: <span>Title: {label}</span>, <span>Description: X</span><br>'
                     for name in names)
    return ('<title>Search Results for music - pastinter.net directory</title><table><tr><td>'
            f'<span class="url">{SITE}</span><br>{fields}\r\n'
            '<a href="http://web.archive.org/web/*/http://other.example.org/">View on Wayback Machine</a>'
            f'<a href="{site}">Visit live</a></td></tr></table>').encode()


def roundtrip(url, body, entry):
    # Test the host program's actual selector generator and directory specification.
    candidates = [source_review.directory_entry_selector(r)
                  for r in extract.html_clues(body.decode(), url, None, "document") if r.get("hostname")]
    assert candidates.count(entry["selector"]) == 1
    task = dict(source_url=url, source_id="test", format="html", origin_family="test",
                input=dict(sha256=hashlib.sha256(body).hexdigest(), bytes=len(body)))
    spec = pd.spec(task, entry)
    spec["entry_selectors"] = [entry["selector"]]
    rule, *_ = source_directory_rules._specification(task, task["input"], spec)
    assert rule["edition_year"] == entry["year"]
    assert rule["entry_relation"] == "listed_website_entry"
    with pytest.raises(ValueError):
        pd.spec(dict(task, source_url=url + "/changed"), entry)
    with pytest.raises(ValueError):
        pd.spec(dict(task, input={"sha256": "0" * 64}), entry)
    with pytest.raises(ValueError):
        pd.spec(task, dict(entry, year=1998))
    with pytest.raises(ValueError):
        pd.spec(task, dict(entry, selector=dict(entry["selector"], hostname="example.org")))


def test_scout_volume_and_masthead_follow_original_href():
    body = report(NUMBERED + LINK + "<br>External review of a report published in 1997")
    [e] = pd.entries(ISSUE, body)
    assert e["year"] == 2001
    assert e["selector"] == dict(locator="document", position=[3, len(NUMBERED)],
                                 hostname="music.example.org", reference=SITE.replace("&amp;", "&"))
    assert e["witness"]["listing"] == "Music Library"
    roundtrip(ISSUE, body, e)


@pytest.mark.parametrize(("path", "stamp", "head"), [
    ("1996/0809", "August 9. 1996", "August 9, 1996"),
    ("1997/0815", "August 15,1997", "August 15, 1997"),
    ("1996/0614", "June 14, 1996", "June 14, 1996"),
])
def test_scout_variants(path, stamp, head):
    body = report('<strong><a name="7"><i>A Directory</i></a></strong><br>' + LINK,
                  stamp, "- " + head)
    if path.endswith("0614"):
        body = body.replace(b'<h2 class="publication_date">', b"<h3>").replace(b"</h2>", b"</h3>")
    [e] = pd.entries(pd.SCOUT + path, body)
    assert e["witness"]["listing"] == "A Directory"
    assert e["year"] == int(path[:4])


@pytest.mark.parametrize("contents", [
    LINK, '<a name="1">No review title</a>' + LINK, NUMBERED + "Mentioned in passing " + LINK,
    NUMBERED + '<a href="#contents">Back</a><br>' + LINK,
    NUMBERED + '<a name="team">Editors</a><br>' + LINK,
    NUMBERED + "<nav>" + LINK + "</nav>", NUMBERED + '<div role="navigation">' + LINK + "</div>",
    NUMBERED + '<p class="error">' + LINK + "</p>",
    NUMBERED + '<p data-status="404">' + LINK + "</p>",
    NUMBERED + '<a href="http://fiction.example.org/">http://other.example.org/</a>',
    NUMBERED + '<a href="ftp://music.example.org/">ftp://music.example.org/</a>',
    NUMBERED + '<a href="http://www.org">http://www.org</a>',
    NUMBERED + '<a href="http://name@music.example.org">http://name@music.example.org</a>',
    NUMBERED + '<a href="http://bad host.org">http://bad host.org</a>',
    NUMBERED + '<a href="http://127.0.0.1/">http://127.0.0.1/</a>',
])
def test_scout_non_listings(contents):
    assert not pd.entries(ISSUE, report(contents))


def test_scout_date_and_identity_must_agree():
    body = report(NUMBERED + LINK)
    for path in ("2000/0914", "2001/0915", "2001/1301", "2014/0914", "2001/0914?x=1"):
        assert not pd.entries(pd.SCOUT + path, body)
    assert not pd.entries(ISSUE.replace("scout.wisc.edu", "unknown.example.org"), body)
    assert not pd.entries(ISSUE, report(NUMBERED + LINK, stamp=""))
    assert not pd.entries(ISSUE, report(NUMBERED + LINK, label="- September 14, 2000"))
    assert not pd.entries(ISSUE, report('<h2 class="publication_date">October 1, 2000</h2>' + NUMBERED + LINK))


def test_books_exact_title_even_when_isbn_reused():
    # Title years are marketing labels. Same ISBN cannot join two different titles.
    one, two, three = "Annual 2001", "Annual 2002", "Annual 2001 (second edition)"
    cat = catalogue(book(one), book(two, "200112"), book(three, "200101"))
    body = results(one, two, three)
    rows = pd.entries(SEARCH, body, catalog=cat)
    assert [e["year"] for e in rows] == [2000, 2001]
    assert rows[0]["selector"] == rows[1]["selector"]
    assert rows[1]["witness"]["corroborating"][0]["title"] == three
    assert rows[1]["witness"]["book"]["publication"] == "200112"
    assert len(pd.entries(SEARCH, body, catalog=catalogue(book(one)))) == 1
    for row in rows:
        roundtrip(SEARCH, body, row)


def test_detail_only_named_table_not_snapshot():
    title = "Annual 2001"
    catalog = catalogue(book(title), book("Snapshot", "199910"))
    body = (f'<title>Details for {SITE} - pastinter.net directory</title>'
            f'<h3>Details for <tt>{SITE}</tt></h3><a href="{SITE}">Visit live</a>'
            '<table><thead><tr><th>Book Title</th><th>URL Information in book</th></tr></thead>'
            f'<tbody><tr><td>{title}</td><td><b>URL Title: </b>Music</td></tr></tbody></table>'
            '<table><tr><td>Snapshot</td><td>URL Title: Music</td></tr></table>').encode()
    [e] = pd.entries(DETAIL, body, catalog=catalog)
    assert e["year"] == 2000
    roundtrip(DETAIL, body, e)
    assert not pd.entries(DETAIL, body.replace(b"Music.", b"Other.", 1), catalog=catalog)


def test_book_detail_verifies_isbn_path():
    body = (b'<title>Details for Directory - pastinter.net directory</title>'
            b'<table><tr><th>Book title</th><td>Directory</td></tr><tr><th>ISBN</th><td>9787900322241 '
            b'<a href="/isbn">Search on ISBN.nu</a></td></tr>'
            b'<tr><th>Publication date</th><td>200012</td></tr></table>')
    assert pd.books(BOOKS + "/9787900322241", body)["Directory"]["publication"] == "200012"
    assert not pd.books(BOOKS + "/9787900322242", body)


@pytest.mark.parametrize("stamp", ["", "2000", "200013", "199902 / 200012", "200201", "199501"])
def test_ambiguous_or_out_of_scope_book(stamp):
    assert not catalogue(book("Annual", stamp))


def test_no_inferred_book_or_unbound_live_target():
    cat = catalogue(book("Annual 2001"))
    assert not catalogue(book("Annual 2001"), book("Annual 2001", "200101"))
    assert not pd.entries(SEARCH, results("Annual 2001"))
    assert not pd.entries(SEARCH, results("Annual 2001 reprint"), catalog=cat)
    assert not pd.entries(SEARCH, results("Annual 2001", site="http://other.example.org/"), catalog=cat)
    assert not pd.entries(SEARCH, results("Annual 2001", label="404 Not Found"), catalog=cat)
    assert not pd.entries(SEARCH, results("Annual 2001").replace(b"Visit live", b"Search"), catalog=cat)
    assert not pd.entries(SEARCH, results("Annual 2001").replace(b"Title:", b"Comment:"), catalog=cat)
    assert not pd.entries(SEARCH + "/books", results("Unrelated"), catalog=cat)
    assert not pd.entries("https://other.example.org/search?x=1", results("Annual 2001"), catalog=cat)
