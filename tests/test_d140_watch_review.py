"""Only the Watch daily feature's named and printed selection can be proposed."""
import hashlib
import json

import pytest

from creeperman import source_execution
from creeperman.d140 import historical_review, material_routes, watch_review as guide


BASE = "https://internet.watch.impress.co.jp/www/"
ARCHIVE = BASE+"wtoday/backno/"
URL = ARCHIVE+"2000/0229/index.htm"
TITLE = "ウォッチャーが選ぶ今日のサイト"
DATE = "－2000年2月29日－"
NAME = "星空図鑑"
TARGET = "http://www.hoshizora.jp/~sky/guide.html"
LINK = f'<a href="{TARGET}">{TARGET}</a>'
DAILY = f"""<html><head><title>{TITLE}</title></head><body>
<a href="http://ads.example.org/">広告</a>
<table><tr><td>{TITLE}</td><td><a href="../../../index.htm">バックナンバー</a></td></tr></table>
<p align="center"><b>{DATE}</b></p>
<h2>{NAME}</h2>
<h3>{LINK}</h3>
<p>観測情報 <a href="http://www.news.example.org/">関連ニュース</a></p>
<hr><a href="/www/">ホームページ</a></body></html>"""


def test_exact_native_selection_does_not_date_observations():
    raw = DAILY.encode()
    task = dict(schema=source_execution.SCHEMA, source_url=URL, source_id="watchday-test",
                origin_family="watchday", contract="directory-watchday-v1", format="html",
                input=dict(bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest()))
    _, data = source_execution.parse_bytes(task, raw)
    records = list(map(json.loads, data.splitlines()))
    observations = [r["record"] for r in records if r["record_type"] == "observation"]
    assert all(not row["year_evidence_for_target"] and row["observed_year"] is None for row in observations)
    candidate, = guide.entries(URL, raw)
    assert candidate["year"] == 2000
    assert candidate["selector"] == dict(locator="document", position=[6, 4],
                                         hostname="www.hoshizora.jp", reference=TARGET)
    assert historical_review.proposals(task, raw, records) == [candidate]
    assert historical_review.proposals(task, raw, records+records) == []
    assert historical_review.proposals(task, raw, []) == []
    assert material_routes.identify(task) == ("review_required", (guide.RECIPE,))
    with pytest.raises(ValueError, match="unbound original"):
        historical_review.proposals(task, raw+b" ", records)
    with pytest.raises(ValueError, match="wrong directory scope"):
        historical_review.proposals(dict(task, contract="directory-impress-v1"), raw, records)
    witness = candidate["witness"]
    assert witness["listing"] == NAME and witness["recipe"] == guide.RECIPE
    assert witness["original_url"] == witness["displayed_url"] == TARGET
    assert witness["edition"] == "2000-02-29" and witness["issue"] == TITLE
    assert witness["input_sha256"] == task["input"]["sha256"]
    assert DATE in witness["date_basis"] and witness["date_location"] in witness["date_basis"]


def test_issue_discovery_is_metadata_and_news_stays_out_of_the_recipe():
    for url in (ARCHIVE, ARCHIVE+"9806_12.htm", ARCHIVE+"0001_12.htm"):
        assert material_routes.identify(dict(url=url)) == ("metadata_only", (guide.RECIPE,))
    assert historical_review.identify(BASE+"article/2000/0229/site.htm") is None
    assert historical_review.identify(BASE+"backno/200002.htm") is None


def test_earlier_daily_paths_match_japanese_calendar():
    raw = DAILY.replace(DATE, "−1998年6月1日−").replace("<h3>", "<h3>\n<br>").encode()
    candidate, = guide.entries(ARCHIVE+"980601/index.htm", raw)
    assert candidate["witness"]["edition"] == "1998-06-01"
    assert candidate["selector"]["position"] == [7, 4]


@pytest.mark.parametrize("newline", ["\r", "\r\n"])
def test_legacy_open_paragraph_and_original_source_coordinates(newline):
    # Old volumes keep the date paragraph open through both headings.
    # Some also wrap the address onto a second line inside its own anchor.
    text = f"""<TITLE>{TITLE}</TITLE>
<TABLE><TR><TD><FONT><B>{TITLE}</B></FONT></TD>
<TD><A HREF="../../../backno/">バックナンバー</A></TD></TR></TABLE>
<CENTER><P><TABLE><TR><TD>
<P ALIGN="CENTER">{DATE}
<H2 ALIGN="CENTER">{NAME}</H2>
<H3 ALIGN="CENTER"><A HREF="{TARGET}">
{TARGET}</A></H3><BR>
<P>観測情報</P></TD></TR></TABLE></CENTER>"""
    raw = text.replace("\n", newline).encode()
    candidate, = guide.entries(URL, raw)
    # Parser source coordinates differ on CR-only originals. Preserve
    # the original bytes and anchor offsets in both cases.
    prefix = raw.decode().split(f'<A HREF="{TARGET}">')[0]
    position = [1+prefix.count("\n"), len(prefix.rsplit("\n", 1)[-1])]
    assert candidate["selector"]["position"] == position
    assert candidate["witness"]["input_sha256"] == hashlib.sha256(raw).hexdigest()


@pytest.mark.parametrize("wrong", [
    URL+"?copy", URL+"#stamp", URL.replace(".jp/", ".jp.example.org/"),
    ARCHIVE+"2000/0228/index.htm", ARCHIVE+"1999/0229/index.htm", ARCHIVE+"980531/index.htm",
    BASE+"article/2000/0229/site.htm", ARCHIVE+"0001_12.htm", ARCHIVE+"index.htm",
])
def test_news_archive_mismatched_dates_and_foreign_routes(wrong):
    assert not guide.entries(wrong, DAILY.encode())


@pytest.mark.parametrize(("before", "after"), [
    ("<title>", "<title>広告"), (f"<td>{TITLE}", "<td>ニュース"), ("バックナンバー", "目次"),
    (f"<td>{TITLE}", f"<td>広告{TITLE}"), ('href="../../../index.htm"', 'name="archive"'),
    (DATE, "－2001年2月28日－"), (DATE, DATE+DATE), (DATE, f"<i hidden>{DATE}</i>"),
    ("<h2>", "<h2>広告</h2><h2>"), (NAME, ""), (NAME, "404 Not Found"),
    ("<h2>", '<h2 style="display: none">'), ("<h3>", "<h3 aria-hidden='true'>"),
    ("<h3>", "関連記事<h3>"), ("<h3>", "<h3>関連記事"), ("</h3>", ""),
    ("<h3>", '<a href="http://www.elsewhere.co.jp/"></a><h3>'),
    (LINK, LINK+LINK), (LINK, LINK.removesuffix("</a>")), (LINK, TARGET),
    (LINK, LINK.replace("<a ", "<a hidden ")), (LINK, LINK.replace(TARGET, TARGET+"?ref", 1)),
    (LINK, LINK.replace("<a ", '<a href="http://wrong.example.org/" ')),
    (TARGET, "http://user@www.hoshizora.jp/"), (TARGET, "http://@www.hoshizora.jp/"),
    (TARGET, "//www.hoshizora.jp/"), (TARGET, BASE+"index.htm"), (TARGET, "javascript:void(0)"),
])
def test_ambiguous_stamps_and_secondary_addresses_remain_undated(before, after):
    assert before in DAILY
    assert not guide.entries(URL, DAILY.replace(before, after).encode())


def test_invalid_utf8_is_not_reinterpreted():
    assert not guide.entries(URL, b"\xff"+DAILY.encode())
