"""Daily site listings coexist with headlines, references and publisher navigation."""
import hashlib
import json

import pytest

from creeperman import source_execution
from creeperman.d140 import adminet_directory as guide, historical_review, material_routes


BASE = "https://admi.net/new/"
ISSUE = BASE + "new0004.html"
HOME = "http://www.cafe-bleu.fr/"
BANNER = """What's new on <a href="http://www.admi.net/">AdmiNet</a>&nbsp;?"""
LISTING = f'<li><a href="{HOME}">\n Caf\xe9 Bleu : site officiel</a> (fr)'
STAMP = "Sun, 30 Apr 2000"


def day(stamp=STAMP, listing=LISTING):
    return (f'<p><table cellpadding=7><tr><td bgcolor="white"><b><font face="arial">{stamp}</font></b>'
            f'</td></tr></table><p>\n<ul>\n{listing}\n</ul>\n')


def issue(content, title="April 2000"):
    return (f"<title>AdmiNet - What's New - Archive {title}</title>\n<b>{BANNER}</b>\n"
            f"<dl>\n<dl>\n{content}</dl></dl>").encode("latin1")


def test_matched_native_selector_preserves_exact_bytes_and_date():
    raw = issue(day() + day("Sat, 29 Apr 2000", LISTING.replace("Caf\xe9", "Caf&eacute;")))
    bound = dict(bytes=len(raw), sha256=hashlib.sha256(raw).hexdigest())
    task = dict(schema=source_execution.SCHEMA, source_url=ISSUE, source_id="adminet-test", charset="iso-8859-1",
                format="html", origin_family="adminet", contract="directory-adminet-v1", input=bound)
    _, data = source_execution.parse_bytes(task, raw)
    records = list(map(json.loads, data.splitlines()))
    candidates = guide.entries(ISSUE, raw)
    assert historical_review.proposals(task, raw, records) == candidates
    assert historical_review.proposals(task, raw, records+records) == []
    assert [c["witness"]["edition"] for c in candidates] == ["2000-04-30", "2000-04-29"]
    assert [c["selector"]["position"] for c in candidates] == [[7, 4], [12, 4]]
    for row in candidates:
        assert row["selector"]["hostname"] == "www.cafe-bleu.fr" and row["year"] == 2000
        assert row["witness"]["original_url"] == HOME
        assert row["witness"]["site_label"] == "Caf\xe9 Bleu"
        assert row["witness"]["input_sha256"] == bound["sha256"]
        assert row["witness"]["date_location"] in row["witness"]["date_basis"]
    assert material_routes.identify(task) == ("review_required", (guide.RECIPE,))
    assert material_routes.identify(dict(url=BASE+"archive.html")) == ("metadata_only", (guide.RECIPE,))


@pytest.mark.parametrize("legacy", [False, True])
def test_redundant_title_opener_preserves_exact_issue_date(monkeypatch, legacy):
    if legacy:
        monkeypatch.setattr(guide._Lists, "RCDATA_CONTENT_ELEMENTS", (), raising=False)
    raw = issue(day()).replace(b"<title>", b"<TITLE>\n<title>").replace(b"</title>", b"</title>\n</TITLE>")
    entry, = guide.entries(ISSUE, raw)
    assert entry["witness"]["edition"] == "2000-04-30"
    assert entry["witness"]["input_sha256"] == hashlib.sha256(raw).hexdigest()
    assert entry["selector"]["position"] == [9, 4]
    assert len(guide._Lists(raw).find("title")) == 1
    assert guide._Lists(raw).title() == "AdmiNet - What's New - Archive April 2000"
    assert not guide.entries(ISSUE, raw.replace(b"2000</title>", b"1999</title>"))
    assert not guide.entries(ISSUE, raw.replace(b"<title>", b"comment<title>"))
    assert not guide.entries(ISSUE, raw.replace(b"<title>", b"</TITLE><title>"))
    assert not guide.entries(ISSUE, raw.replace(b"<title>", b"<title><title>"))
    assert not guide.entries(ISSUE, raw.replace(b"<title>", b"&lt;title&gt;"))


def test_early_definition_lists_and_short_title():
    volume = BASE+"new9601.html"
    banner = BANNER.replace("What's", "What is")
    raw = ("<title>AdmiNet - What is new ? - Archives Jan-96</title>"
           f"<h2>{banner}</h2>"
           f'<dl><dt>Mon, 1 Jan 1996<img src="flag.gif"><dd><ul>{LISTING}</ul>'
           f'<dt>Tue, 02 Jan 1996<dd><ul>{LISTING}</ul></dl>').encode("latin1")
    assert [c["witness"]["edition"] for c in guide.entries(volume, raw)] == ["1996-01-01", "1996-01-02"]
    assert not guide.entries(volume, raw.replace(b"Jan-96", b"Jan-97"))


@pytest.mark.parametrize("wrong", ["Mon, 30 Apr 2000", "Sun, 31 Apr 2000", "30 Apr 2000", "Sun, 30 May 2000",
                                   "Sun, 30 Apr 2001", "Sun, 30 Apr 2000 report"])
def test_mismatched_day_does_not_borrow_surrounding_dates(wrong):
    raw = issue(day() + day(wrong) + f"<ul>{LISTING}</ul>")
    entry, = guide.entries(ISSUE, raw)
    assert entry["witness"]["edition"] == "2000-04-30"


@pytest.mark.parametrize("bad", [
    LISTING.replace(" (fr)", " [Reuters]"), LISTING.replace(" (fr)", " (Reuters)"),
    LISTING.replace("site officiel", "press release"), LISTING.replace("Caf\xe9 Bleu :", "Caf\xe9 Bleu announce"),
    LISTING.replace(HOME, HOME+"article.html"), LISTING.replace(HOME, HOME+"?u"),
    LISTING.replace(HOME, "http://a@www.cafe-bleu.fr/"), LISTING.replace(HOME, "http://elsewhere.fr/"),
    LISTING.replace("Caf\xe9 Bleu", "www.cafe-bleu.com"), LISTING.replace("<li>", "<li>see also "),
    LISTING.replace("<a ", "<a hidden "), LISTING.replace("<a ", '<a href="http://elsewhere.fr" '),
    LISTING.replace("</a>", ""), LISTING + '<a href="http://two.invalid">second</a>',
    f"<li><ul>{LISTING}</ul>",
])
def test_news_and_ambiguous_rows_remain_observations(bad):
    assert not guide.entries(ISSUE, issue(day(listing=bad)))


def test_wrong_volume_or_missing_publisher():
    raw = issue(day())
    assert not guide.entries(ISSUE+"?copy", raw)
    assert not guide.entries(BASE+"new9904.html", raw)
    assert not guide.entries(ISSUE, raw.replace(b"April 2000", b"April 2001"))
    assert not guide.entries(ISSUE, raw.replace(b"www.admi.net", b"www.elsewhere.fr"))
    assert not guide.entries(ISSUE, raw.replace(b"</table>", b"</table>other news"))
    assert not guide.entries(ISSUE, raw.replace(b"</ul>", b""))
