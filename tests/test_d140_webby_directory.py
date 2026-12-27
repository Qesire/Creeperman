"""Synthetic press releases exercise exact printed addresses and section boundaries."""
import hashlib
import json

import pytest

from creeperman import source_execution, source_review
from creeperman.d140 import webby_directory as wb

SITE = "http://Atlas.Example.org/show?a=1&amp;b=2"
OTHER = "http://music.example.org/"
TITLE98 = "1998 Webby Awards Unveil Winners"
TITLE00 = "Stars Turn Out to Honor the Best Web Sites of the Year at The Webby Awards 2000"


def page(title, content):
    return (f"<html><head><title>{title} | The Webby Awards</title></head><body>"
            f'<h2>{title}</h2><div class="post_content content-wrapper text-content">'
            f"{content}</div><p>Music, Advertising, {SITE}</p></body></html>")


FIRST = page(TITLE98, f"""<p>OF THE BEST WEB SITES OF 1997</p>
<p>San Francisco (March 6, 1998) &#8211; Awards.</p>
<p>Earlier mention of Atlas {SITE}</p>
<p><b>*** List of 1998 Webby Award Winners ***</b></p>
<p><b>ARTS</b></p>
<p>Atlas {SITE}</p>
<p><b>*** List of 1998 People&#8217;s Voice Awards Winners ***</b></p>
<p><b>MUSIC</b></p>
<p>Music {OTHER}</p>
<p><b>About The Webby Awards®</b></p>
<p><b>TV</b></p>
<p>More {OTHER}</p>""")
SECOND = page(TITLE00, f"""<p>SAN FRANCISCO, CA (May 11, 2000) – Awards.</p>
<p><b>Webby Awards 2000 Winners</b></p>
<p>Music, 🎼 Music, {OTHER}<br />
Arts, Café Atelier , {SITE}<br />
Weird, Typo, hhtp://www.typo.example.org</p>
<p><b>People’s Voice Winners</b></p>
<p>Print &amp; Zines, {OTHER}</p>
<p><b>About the Webby Awards</b><br />Our organization</p>
<p>Education, More, {OTHER}</p>""")


@pytest.mark.parametrize("year,doc,stamp,hosts", [
    (1998, FIRST, "1998-03-06", ["atlas.example.org", "music.example.org"]),
    (2000, SECOND, "2000-05-11", ["music.example.org", "atlas.example.org", "music.example.org"]),
])
def test_native_text_coordinates(year, doc, stamp, hosts):
    raw, url = doc.encode(), wb.URLS[year]
    digest = hashlib.sha256(raw).hexdigest()
    task = dict(schema=source_execution.SCHEMA, source_url=url, source_id="webby-test",
                origin_family=f"webby{year%100:02d}", format="html", input=dict(bytes=len(raw), sha256=digest))
    _, output = source_execution.parse_bytes(task, raw)
    originals = [row["record"] for row in map(json.loads, output.splitlines())
                 if row["record_type"] == "observation" and row["record"]["kind"] == "text_url"]
    rows = wb.entries(url, raw)
    assert [r["selector"]["hostname"] for r in rows] == hosts
    assert len({tuple(r["selector"]["position"]) for r in rows}) == len(rows)
    for row in rows:
        witness, selector = row["witness"], row["selector"]
        assert row["year"] == year
        assert witness["edition"] == stamp and witness["input_sha256"] == digest
        assert witness["recipe"] == wb.RECIPE and witness["source_url"] == url
        assert selector["position"][0] == "visible_character"
        match, = [o for o in originals if source_review.directory_entry_selector(o) == selector]
        assert match["reference_role"] == "visible_text" and not match["year_evidence_for_target"]
        assert match["observed_year"] is None and witness["original_url"] == match["raw_reference"]
        assert witness["hostname"] == match["hostname"]
    if year == 1998:
        assert rows[0]["witness"]["retrospective"].endswith("1997")
        assert rows[0]["selector"]["position"] != originals[0]["position"]
    else:
        assert rows[1]["witness"]["listing"] == "Café Atelier"
        assert rows[2]["witness"]["listing"] == OTHER


@pytest.mark.parametrize("old,new", [
    ("March 6, 1998", "March 6, 1997"), ("OF 1997", "OF 1999"), ("post_content", "misc"),
    ("*** List of 1998 Webby", "*** List of 1997 Webby"), ("About The Webby Awards®", "Other"),
    ("People&#8217;s Voice", "Nominees"), ("Winners |", "Nominees |"), ("<h2>", "<h2 hidden>"),
])
def test_mixed_or_unsupported_release(old, new):
    assert not wb.entries(wb.URLS[1998], FIRST.replace(old, new).encode())


@pytest.mark.parametrize("alt", [
    f'<p hidden>Atlas {SITE}</p>', f'<p><a href="{OTHER}">Atlas {SITE}</a></p>',
    f'<p>Atlas {OTHER} {SITE}</p>', f'<p>Atlas {SITE} (new address)</p>', '<p>Atlas www.example.org</p>',
    '<p>Atlas http://user@site.example.org/</p>', '<p>Atlas hhtp://www.site.example.org/</p>',
    f'<p>Atlas {SITE}</p><p><b>ARTS</b></p><p>Another {OTHER}</p>',
])
def test_ambiguous_first_category_does_not_invalidate_other_section(alt):
    rows = wb.entries(wb.URLS[1998], FIRST.replace(f"<p>Atlas {SITE}</p>", alt).encode())
    row, = rows
    assert row["witness"]["category"] == "MUSIC"


def test_exact_url_and_section_identity():
    url = wb.URLS[2000]
    for other in (url+"?year=2000", wb.URLS[1998], url.replace("www.", ""), url.replace("https:", "http:")):
        assert not wb.entries(other, SECOND.encode())
    assert not wb.entries(url, SECOND.replace("May 11, 2000", "May 11, 2001").encode())
    assert not wb.entries(url, SECOND.replace("People’s Voice Winners", "Publicity").encode())
    with pytest.raises(ValueError):
        wb.entries(url, SECOND)


def test_review_rejects_duplicate_coordinates_and_unrelated_channels():
    from creeperman.d140 import historical_review

    body = FIRST.encode()
    task = dict(schema=source_execution.SCHEMA, source_url=wb.URLS[1998], source_id="webby-1998",
                origin_family="webby98", contract="directory-webby98-v1", format="html",
                input=dict(bytes=len(body), sha256=hashlib.sha256(body).hexdigest()))
    _, raw = source_execution.parse_bytes(task, body)
    rows = list(map(json.loads, raw.splitlines()))
    assert historical_review.proposals(task, body, rows) == wb.entries(task["source_url"], body)
    assert not historical_review.proposals(task, body, rows+rows)
    for row in rows:
        if row["record_type"] == "observation":
            row["record"]["reference_role"] = "navigation"
    assert not historical_review.proposals(task, body, rows)
