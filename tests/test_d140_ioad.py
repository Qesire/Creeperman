"""Only the publisher's own fully dated issue anchors can enter discovery."""
import hashlib

import pytest

from creeperman.d140 import ioad


ROOT = "https://www.seltzerbooks.com/"
HEAD = '<meta charset="windows-1252"><title>Internet-on-a-Disk</title>\n'
FIRST = '<a href="http://www.seltzerbooks.com/news49.html">Internet-on-a-Disk #49, November-December 2001</a>'


def test_windows_1252_preserves_source_digest_location_and_http_href():
    raw = (HEAD+"“Index” — "+FIRST+"\n"+FIRST).encode("cp1252")
    row, = ioad.candidates(raw)
    assert row == dict(url=ROOT+"news49.html", year=2001, years=[2001], published="November-December 2001",
                       rank=2, index=ROOT+"ioad.html", index_sha256=hashlib.sha256(raw).hexdigest(),
                       position=[2, 10], title="Internet-on-a-Disk #49, November-December 2001",
                       href="http://www.seltzerbooks.com/news49.html")
    assert ioad.issue(row["url"]) == "49"


def test_observed_double_issues_spelling_and_an_incomplete_year():
    raw = (HEAD+"""
    <a href="https://www.seltzerbooks.com/news45.html">Internet-on-a-Disk #45, January/February 2001</a>
    <a href="https://www.seltzerbooks.com/news34.html">Internet-on-a-Disk #34, February 2</a>
    <a href="https://www.seltzerbooks.com/news30.html">Internet-on-Disk #30, October 1999</a>
    <a href="https://www.seltzerbooks.com/news27.html">Internet-on-a-Disk #27, January -
        February 1999</a>
    <a href="https://www.seltzerbooks.com/news25.html">Internet-on-a-Disk #25, September -October 1998</a>
    <a name="old" href="https://www.seltzerbooks.com/news21.html"></a>
    <a href="https://www.seltzerbooks.com/news21.html"><b>Internet-on-a-Disk #21, August 1997</b></a>
    <a href="https://www.seltzerbooks.com/news15.html"><b>Internet-on-a-Disk #15, January/February 1996</b></a>
    """).encode("utf-8")
    rows = ioad.candidates(raw)
    assert [ioad.issue(r["url"]) for r in rows] == ["45", "30", "27", "25", "21", "15"]
    assert [r["year"] for r in rows] == [2001, 1999, 1999, 1998, 1997, 1996]
    assert not ioad.issue(ROOT+"news34.html")
    assert not ioad.issue(ROOT+"news14.html")
    assert not ioad.issue(ROOT+"news50.html")


@pytest.mark.parametrize("before,after", [
    ("#49", "#48"), ("#49", "#049"), ("#49", "#49 revised"),
    ("2001", "2000"), ("2001", "2002"), ("November-December", "November"),
    ("Internet-on-a-Disk", "Internet-on-Disk"), ("news49", "news48"),
    ("www.seltzerbooks.com", "www.samizdat.com"), ("www.", ""), ("news49", "../news49"),
    ("http://", "//"), ("http://", "http://user@"), ("http://", "file:///"),
    ("html", "html#article"), ("html", "html?redirect"), ("href=", "href='/' href="),
    ("<a ", "<a hidden "), ("</a>", ""), (" 2001</a>", "</a> 2001"),
])
def test_no_inferred_or_foreign_issue(before, after):
    assert before in FIRST
    assert not ioad.candidates((HEAD+FIRST.replace(before, after)).encode())


def test_calendar_never_seeds_unlinked_articles_and_conflicts_are_quarantined():
    assert not ioad.candidates((HEAD+"Internet-on-a-Disk #49, November-December 2001").encode())
    assert not ioad.candidates((HEAD+FIRST+FIRST.replace("2001", "2000")).encode())
    with pytest.raises(ValueError, match="wrong Internet-on-a-Disk"):
        ioad.candidates(b"<title>Other</title>"+FIRST.encode())
