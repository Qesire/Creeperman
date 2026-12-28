"""Cold-origin proposal rules cannot infer extra dates, origins or sibling URLs."""
import hashlib
import importlib.util
from pathlib import Path

import pytest

pytest.importorskip("bs4")
SPEC = importlib.util.spec_from_file_location(
    "verified_calendars", Path(__file__).resolve().parents[1]/"audit/engineering/d140_verified_calendars_20261228.py")
calendars = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(calendars)


def example(service, path, title, content):
    raw = f'<meta charset="utf-8"><title>{title}</title>{content}'.encode()
    e = dict(service=service, k="http", status=200, phase="index", sha=hashlib.sha256(raw).hexdigest(),
             url=f"https://{calendars.HOST[service]}/{path}", size=len(raw))
    return e, raw


def test_calendar_daily_rows_and_explicit_months():
    e, body = example("dgcr", "archives/1998/08/", "1998年8月に掲載した記事一覧 - 日刊デジクリ", """
    <dl><dt>1998年</dt><dd><ul><li><a href="https://bn.dgcr.com/archives/1998/07/">07月</a></li>
    <li><a href="https://bn.dgcr.com/archives/2000/07/">07月</a></li></ul></dd></dl>
    <dl class="archive-entry-list"><dt>1998年08月01日</dt><dd>
    <a href="https://bn.dgcr.com/archives/19980801000000.html">[0095] Test</a>
    <a href="https://bn.dgcr.com/archives/19980802000000.html">[0096] Wrong day</a>
    <a href="https://other.test/archives/19980801000000.html">[0097] Wrong host</a></dd></dl>""")
    month, issue = calendars.propose(e, body)
    assert month["url"].endswith("/1998/07/") and "published" not in month
    assert issue["published"] == "1998-08-01" and issue["index_sha256"] == e["sha"]


def test_local_edition_year_wins_over_top_level_calendar():
    e, body = example("tidbitsjp", "archive1998.html", "TidBITS 日本語版バックナンバー 1998 一覧表", """
    <table summary="1997年360-410"><caption><strong>1997年 日本語版  (360-410) バックナンバー</strong></caption>
    <tr><td><a href="TidBITS-jp-360.html">360/06-Jan</a></td>
    <td><a href="TidBITS-jp-362.html">361/13-Jan</a></td>
    <td><a href="TidBITS-jp-420.html">420/06-Jan</a></td>
    <td><a href="TidBITS-jp-365.html">365/30-Feb</a></td></tr></table>""")
    issue, = calendars.propose(e, body)
    assert issue["published"] == "1997-01-06" and issue["url"].endswith("TidBITS-jp-360.html")


def test_index_binding_and_issue_validation():
    e, body = example("bitonline", "archiv01.htm", "B.I.T.online Archiv 2001", """
    <a href="archiv/2001-02-idx.html">Heft 2/2001</a>
    <a href="archiv/2001-03-idx.html">Heft 4/2001</a>""")
    item, = calendars.propose(e, body)
    assert item["published"] == "2001"
    for bad in (dict(status=503), dict(phase="original"), dict(sha="a"*64), dict(url="https://example.org/archiv01.htm")):
        with pytest.raises(ValueError):
            list(calendars.propose(dict(e, **bad), body))
