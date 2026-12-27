"""Observed volumes and per-registration dating in the Japanese directory."""
import hashlib
import json

import pytest

from creeperman import source_execution
from creeperman.d140 import arsvi_directory as guide, directory_feed as feed, historical_review as review
from creeperman.d140 import material_routes

URL = "https://www.arsvi.com/0h/01999.htm"
HREF = "http://www.example.org/entry"
STAMP = "●新規登録：199903（178）"
ROW = f'◆研究会<br>　<a href="{HREF}">{HREF}</a><br>'
INDEX = """<title>関連ホームページ，等</title><h1>関連ホームページ，等</h1>
※1996～1997年登録分（112）は<a href="01996.htm">別に掲載</a>。<br>
※1998年登録分（278）は<a href="01998.htm">別に掲載</a>。<br>
※1999年登録分（1707）は<a href="01999.htm">別に掲載</a>。<br>
※2000年登録分（306）は<a href="02000.htm">別に掲載</a>。<br>"""


def issue(stamp=STAMP, row=ROW, year=1999):
    title, heading = {
        1996: ("ホームページ：1996～1997掲載分", "ホームページ：1996～1997掲載分"),
        1998: ("リンク集（1998年）", "ホームページ：1998掲載分（278）"),
        1999: ("リンク集（1999年）", "ホームページ集：1999年掲載分（1707）"),
        2000: ("リンク集（2000年）", "ホームページ集：2000年掲載分（306）"),
    }[year]
    return (f"<title>{title}</title><h1>{heading}</h1><br>\r\n{stamp}<br>\r\n{row}"
            f"<div>UP:{year} REV:20131128</div>").encode("cp932")


def test_volumes_require_observed_dates_and_labels():
    raw = INDEX.encode("cp932")
    found = feed.candidates("arsvi", raw)
    assert [r["years"] for r in found] == [[1996, 1997], [1998], [1999], [2000]]
    assert all(r["index_sha256"] == hashlib.sha256(raw).hexdigest() for r in found)
    assert not guide.years(URL, "別に掲載", "※1999年登録分（306）は")
    assert not guide.years(URL, "別に掲載", "※1998年登録分（278）は")
    assert not guide.years(URL+"?copy", "別に掲載", "※1999年登録分（1707）は")
    assert not guide.years(URL, "別", "※1999年登録分（1707）は")
    with pytest.raises(ValueError):
        guide.check_index(INDEX.replace("h1", "h2"))
    assert material_routes.identify({"url": guide.ROOT})[0] == "metadata_only"
    assert material_routes.identify({"url": URL}) == ("review_required", (guide.RECIPE,))


def test_native_dated_row_unique_and_unchanged():
    raw = issue()
    task = dict(schema=source_execution.SCHEMA, source_url=URL, source_id="fixture", charset="cp932",
                origin_family="arsvi", contract="directory-arsvi-v1", format="html",
                input=dict(bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest()))
    _, stream = source_execution.parse_bytes(task, raw)
    records = list(map(json.loads, stream.splitlines()))
    row, = review.proposals(task, raw, records)
    assert row["year"] == 1999 and row["selector"]["reference"] == HREF
    assert row["witness"]["edition"] == "1999-03" and row["witness"]["date_location"] == "2:0"
    assert row["witness"]["input_sha256"] == task["input"]["sha256"]
    assert not review.proposals(task, raw, records + records)
    with pytest.raises(ValueError):
        review.proposals(task, raw+b" ", records)


@pytest.mark.parametrize("volume, stamp, expected", [
    (1996, "●新規登録：19961031", "1996-10-31"), (1996, "●新規登録：199705～06", "1997"),
    (1996, "●新規登録：199708", "1997-08"), (1998, "●登録：199809", "1998-09"),
    (1999, "●199906（384）", "1999-06"), (1999, "●新規登録：199907～08", "1999"),
])
def test_precise_year_date_and_combined_months(volume, stamp, expected):
    row, = guide.entries(URL.replace("1999", str(volume)), issue(stamp=stamp, year=volume))
    assert row["witness"]["edition"] == expected and row["year"] == int(expected[:4])
    assert stamp in row["witness"]["date_basis"]


def test_2000_conflict_and_malformed_section_stop_date_inheritance():
    assert not guide.entries(URL.replace("1999", "2000"), issue(stamp="●新規登録：199901（258）", year=2000))
    row, = guide.entries(URL, issue(row=ROW+"●新規登録：199913<br>"+ROW))
    assert row["year"] == 1999
    assert not guide.entries(URL, issue(year=1998))
    assert not guide.entries(URL, issue()+b"\x81")
    assert not guide.entries(guide.ROOT, issue())


@pytest.mark.parametrize("stamp", ["●新規登録：19990229", "●新規登録：199909～02",
                                   "●新規登録：19990300", "●199904", "199903", "●新規登録：199812"])
def test_no_calendar_guess(stamp):
    assert not guide.entries(URL, issue(stamp=stamp))


@pytest.mark.parametrize("row", [
    ROW.replace(HREF, "http://other.example.org", 1),
    ROW.replace(HREF, "http://user@www.example.org"),
    ROW.replace("研究会", "研究会（変更）"),
    ROW.replace("◆", "×"), ROW+"※訂正<br>",
    ROW+f'<a href="{HREF}">連絡先</a><br>',
    ROW.replace("◆研究会", "◆"), ROW.replace("◆研究会", "◆研究会◆他"),
    ROW.replace("　<a ", "　説明 <a "), "<nav>"+ROW+"</nav>",
])
def test_no_corrected_embedded_or_ambiguous_links(row):
    assert not guide.entries(URL, issue(row=row))


def test_early_explicit_site_fields_only():
    url = URL.replace("1999", "1996")
    for row in (f'◆会議の<a href="{HREF}">ホームページ</a><br>', ROW.replace("　<a", "Worldwide Web: <a")):
        item, = guide.entries(url, issue("●新規登録：199709", row, 1996))
        assert item["year"] == 1997
        assert not guide.entries(URL, issue(row=row))


def test_final_row_without_revision_footer_needs_an_explicit_document_end():
    raw = issue().split(b"<div>UP:")[0]
    assert not guide.entries(URL, raw)
    final, = guide.entries(URL, raw+b"</body></html>\r\n")
    assert final["selector"]["reference"] == HREF
    assert not guide.entries(URL, raw+"※訂正<br></body></html>".encode("cp932"))
