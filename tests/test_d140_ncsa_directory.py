"""NCSA mirror fixture includes the linked entry and a separate printed address."""
import hashlib
import json

import pytest

from creeperman import source_execution, source_review
from creeperman.d140 import ncsa_directory as ncsa

BASE = "https://www.kitchencloset.com/realstuff/ncsa/whats_new-archive/1996/"
URL = BASE + "whats-new-9601.html"
HREF = "http://Music.Example.org/Site?a=1&amp;b=2"
DATE = "Monday, 1 January 1996"


def item(href=HREF, title="Music &amp; Arts", printed=None):
    address = href if printed is None else printed
    return (f'<P><A HREF="{href}"><STRONG>{title}</STRONG></A>\r\n'
            f'<BR><EM>Example City</EM><BR>Illustrated catalogue<BR><EM>{address}</EM>\r\n')


def issue(contents, *, stamp=DATE, month="January", title="What's New With NCSA Mosaic"):
    return (f"<TITLE>{title}</TITLE>\r\n<H1>What's New: {month} 1996</H1>\r\n"
            f"<H2>{stamp}</H2>\r\n<DL><DT><DD>\r\n{contents}</DL>\r\n").encode()


def test_join_actual_native_rows_and_keep_evidence_separate():
    body = issue(item() + item(title="Second listing"))
    entries = ncsa.entries(URL, body)
    assert len(entries) == 2
    digest = hashlib.sha256(body).hexdigest()
    task = dict(schema=source_execution.SCHEMA, source_url=URL, source_id="ncsa-test",
                origin_family="ncsa", format="html", input=dict(bytes=len(body), sha256=digest))
    _, raw = source_execution.parse_bytes(task, body)
    observations = [r["record"] for r in map(json.loads, raw.splitlines()) if r["record_type"] == "observation"]
    assert all(not r["year_evidence_for_target"] and r["observed_year"] is None for r in observations)
    selectors = [source_review.directory_entry_selector(r) for r in observations if r["kind"] == "html_reference"]
    assert [e["selector"] for e in entries] == selectors
    first, second = entries
    assert first["year"] == 1996
    assert first["selector"]["position"] != second["selector"]["position"]
    assert first["selector"]["hostname"] == "music.example.org"
    assert first["selector"]["reference"] == "http://Music.Example.org/Site?a=1&b=2"
    witness = first["witness"]
    assert witness["recipe"] == "ncsa-v1"
    assert witness["input_sha256"] == digest and witness["source_url"] == URL
    assert witness["listing"] == "Music & Arts"
    assert witness["edition"] == "1996-01-01"
    assert "3:0" in witness["date_basis"] and DATE in witness["date_basis"]


@pytest.mark.parametrize("url", [
    URL.replace("www.", ""), URL.replace("https:", "http:"), URL+"?download", URL+"#day",
    URL.replace("www.kitchencloset.com", "unrelated.example.org"),
    URL.replace("9601.", "9602."), URL.replace("9601.", "9607."), URL.replace("1996/", "1995/"),
])
def test_unknown_mirror_or_other_month(url):
    assert not ncsa.entries(url, issue(item()))


@pytest.mark.parametrize("stamp", [
    "Monday, 32 January 1996", "Tuesday, 1 January 1996", "Monday, 1 January 1995",
    "Thursday, 1 February 1996", "1 January 1996", "Monday, 1 January 1996 revised 1998", "",
])
def test_unbound_date(stamp):
    assert not ncsa.entries(URL, issue(item(), stamp=stamp))


def test_month_and_title_are_mandatory():
    assert not ncsa.entries(URL, issue(item(), month="May"))
    assert not ncsa.entries(URL, issue(item(), title="Error"))
    assert not ncsa.entries(URL, issue(item()) + b"<h1>Other directory</h1>")
    assert not ncsa.entries(URL, issue(item()).replace(b"</H2>", b"</H2>Other dates below"))


@pytest.mark.parametrize("contents", [
    item(title=""), item(title="404 Not Found"), item(printed=""), item(printed=HREF+"/other"),
    item(printed="See also " + HREF), item(printed="https://music.example.org/"),
    item(href="ftp://music.example.org/"), item(href="http://127.0.0.1/"),
    item(href="http://name@music.example.org/"), item(href="http://bad host.example.org/"),
    item(href="http://www.org/"), item(href="/sibling"), item(href="http://@music.example.org/"),
    "<nav>" + item() + "</nav>", "<div hidden>" + item() + "</div>",
    item().replace("HREF=", 'href="http://other.example.org/" HREF='),
])
def test_unbound_listing(contents):
    assert not ncsa.entries(URL, issue(contents))


def test_bad_day_stops_inheritance_until_next_valid_day():
    body = issue(item() + "</DL><H2>Bad date</H2><DL>" + item(title="Skipped")
                 + "</DL><H2>Tuesday, 2 January 1996</H2><DL>" + item(title="Next"))
    assert [(r["witness"]["listing"], r["witness"]["edition"]) for r in ncsa.entries(URL, body)] == [
        ("Music & Arts", "1996-01-01"), ("Next", "1996-01-02")]


def test_monthly_archive_title_and_leap_day():
    feb = BASE + "whats-new-9602.html"
    body = issue(item(), stamp="Thursday, 29 February 1996", month="February",
                 title="What's New With NCSA Mosaic: Archives for February 1996")
    [entry] = ncsa.entries(feb, body)
    assert entry["witness"]["edition"] == "1996-02-29"
    assert not ncsa.entries(feb, body.replace(b"Archives for February", b"Archives for March"))
    assert not ncsa.entries(feb, body.replace(b"Thursday, 29", b"Friday, 30"))


def test_never_borrow_displayed_address_from_adjacent_entry():
    assert not ncsa.entries(URL, issue(item(printed="") + item(title="")))


@pytest.mark.parametrize("href, shown", [
    ("http://www.example.org", "http://www.example.org/"),
    ("https://example.org:443/", "https://example.org:443"),
])
def test_empty_root_keeps_both_spellings_and_native_selector(href, shown):
    [entry] = ncsa.entries(URL, issue(item(href=href, printed=shown)))
    w = entry["witness"]
    assert w["url_match"] == "empty_root_slash"
    assert w["original_url"] == entry["selector"]["reference"] == href
    assert w["displayed_url"] == shown


@pytest.mark.parametrize("href, shown", [
    ("http://Site.example.org/", "http://site.example.org"),
    ("http://site.example.org:80/", "http://site.example.org"),
    ("http://site.example.org/", "https://site.example.org"),
    ("http://site.example.org/a/", "http://site.example.org/a"),
    ("http://site.example.org?a=1/", "http://site.example.org?a=1"),
    ("http://site.example.org/?a=1", "http://site.example.org?a=1"),
    ("http://site.example.org#section/", "http://site.example.org#section"),
])
def test_never_rewrite_url_identity(href, shown):
    assert not ncsa.entries(URL, issue(item(href=href, printed=shown)))


def test_legacy_editorial_layouts_still_require_a_single_address():
    editorial = item().replace("Illustrated", "<em>Illustrated</em>").rstrip()
    assert ncsa.entries(URL, issue(editorial + " [PICK OF THE WEEK]"))
    assert not ncsa.entries(URL, issue(editorial + " (see our sponsors)"))
    assert len(ncsa.entries(URL, issue(editorial + f"<br><em>{HREF}</em>"))) == 1
    assert not ncsa.entries(URL, issue(item(printed="http://other.example.org/") + f"<br><em>{HREF}</em>"))


def test_declared_latin1_preserves_digest_positions_and_display_name():
    body = (b'<!-- archive -->\r\n<meta http-equiv="content-type" content="text/html;charset=ISO-8859-1">'
            + issue(item(title="Café")).decode().encode("latin1"))
    [row] = ncsa.entries(URL, body)
    assert row["witness"]["listing"] == "Café"
    assert row["witness"]["input_sha256"] == hashlib.sha256(body).hexdigest()
    assert row["selector"]["position"] == [6, 3]
