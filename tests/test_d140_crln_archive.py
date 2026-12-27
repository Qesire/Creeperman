"""Witness the print issue, table-of-contents entry and HTML viewer independently."""
import hashlib

import pytest

from creeperman.d140.crln_archive import ROOT, parse_archive, parse_issue, parse_view

BASE = "https://crln.acrl.org/index.php/crlnews"
ISSUE_URL = BASE + "/issue/view/1415"
ARTICLE_URL = BASE + "/article/view/21845"
VIEW_URL = ARTICLE_URL + "/27540"
DOWNLOAD_URL = BASE + "/article/download/21845/27540?inline=1"
NAME = "College &amp; Research Libraries News"
TITLE = "INTERNET RESOURCES: Astronomy resources on the Web"
SERIES = "Vol. 62 No. 11 (2001)"
ENTRY = f"""<li><div class="obj_issue_summary"><a class="cover" href="{ISSUE_URL}"></a>
<h2><a class="title" href="{ISSUE_URL}">December</a><div class="series">{SERIES}</div></h2>
</div></li>"""
ARCHIVE = f"""<title>Archives | {NAME}</title>
<div class="page page_issue_archive"><h1>Archives</h1>
<ul class="issues_archive"><li class="ala_archive_year"><h2>2001</h2></li>
{ENTRY}</ul></div>""".encode()
ARTICLE = f"""<li><div class="obj_article_summary">
<h3 class="title"><a id="article-21845" href="{ARTICLE_URL}">{TITLE}</a></h3>
<div class="meta"><div class="pages">1074-1077</div></div>
<ul class="galleys_links"><li>
<a class="obj_galley_link file" href="{VIEW_URL}" aria-labelledby="article-21845">HTML</a>
</li></ul></div></li>"""
ISSUE = f"""<title>{SERIES}: December | {NAME}</title>
<div class="page page_issue"><h1>{SERIES}: December</h1>
<div class="obj_issue_toc"><div class="heading"><a class="cover" href="{ISSUE_URL}"></a>
<div class="published"><span class="label">Published:</span> <span class="value">2001-12-01</span></div></div>
<div class="sections"><div class="section"><h2>Contents</h2>
<ul class="cmp_article_list articles">{ARTICLE}</ul>
</div></div></div></div>""".encode()
VIEW = f"""<title>View of {TITLE} | {NAME}</title>
<header class="header_view">
<a href="{ARTICLE_URL}" class="return"><span>Return to Article Details</span></a>
<a href="{ARTICLE_URL}" class="title">{TITLE}</a></header>
<div id="htmlContainer" class="galley_view">
<iframe name="htmlFrame" src="  {DOWNLOAD_URL}
" title="HTML of {TITLE}"></iframe></div>""".encode()


def _issue():
    rows, more = parse_archive(ROOT, ARCHIVE)
    assert more is None
    issue, = rows
    return issue


def _view():
    view, = parse_issue(_issue(), ISSUE)
    return view


def test_each_hop_binds_actual_href_position_and_bytes():
    issue = _issue()
    assert issue == dict(index=ROOT, index_sha256=hashlib.sha256(ARCHIVE).hexdigest(), year=2001,
                         published="2001-12", volume=62, number=11, title="December", href=ISSUE_URL,
                         url=ISSUE_URL, position=[5, 4], rank=1)
    view = _view()
    assert view["issue"] == issue and view["url"] == view["href"] == VIEW_URL
    assert view["index"] == ISSUE_URL and view["index_sha256"] == hashlib.sha256(ISSUE).hexdigest()
    assert view["title_position"] == [7, 18] and view["position"] == [10, 0]
    assert view["pages"] == "1074-1077" and view["ordinal"] == 1 and not view["discrepancy"]
    original = parse_view(view, VIEW)
    assert original["view"] == view and original["origin_family"] == "crln"
    assert original["url"] == original["href"] == DOWNLOAD_URL and original["position"] == [6, 0]
    assert original["index"] == VIEW_URL and original["index_sha256"] == hashlib.sha256(VIEW).hexdigest()
    assert original["title"] == TITLE and original["rank"] == 3 and original["year"] == 2001


def test_only_follow_witnessed_next_until_earliest_month():
    next_url = ROOT + "/2"
    pager = (f'<div class="cmp_pagination"><span class="current">1-50 of 627</span>'
             f'<a class="next" href="{next_url}">Next</a></div>').encode()
    body = ARCHIVE.replace(b"</ul>", b"</ul>" + pager)
    assert parse_archive(ROOT, body)[1] == next_url
    for wrong in (b"/3", b"/02", b"/2?q=1", b"/2#other"):
        assert parse_archive(ROOT, body.replace(b"/archive/2", b"/archive" + wrong))[1] is None
    assert parse_archive(ROOT, body.replace(b"Next", b"Previous"))[1] is None
    assert parse_archive(ROOT, body.replace(b"1-50", b"51-100"))[1] is None
    assert parse_archive(ROOT, body.replace(pager, pager * 2))[1] is None
    earlier = body.replace(b"2001", b"1996").replace(b"62 No. 11", b"57 No. 1").replace(b"December", b"January")
    assert parse_archive(ROOT, earlier)[1] is None
    later = body.replace(b"2001", b"2002").replace(b"62 No.", b"63 No.")
    assert parse_archive(ROOT, later) == ([], next_url)


def test_archive_identity_and_visible_page_number():
    for url in (ROOT + "/1", ROOT + "/2", ROOT + "?page=1", ROOT.replace("https:", "http:")):
        with pytest.raises(ValueError):
            parse_archive(url, ARCHIVE)
    body = ARCHIVE.replace(b"Archives", b"Archives - Page 2")
    assert parse_archive(ROOT + "/2", body)[0][0]["index"] == ROOT + "/2"
    with pytest.raises(ValueError):
        parse_archive(ROOT, b'<base href="https://other.org/">' + ARCHIVE)


@pytest.mark.parametrize("before,after", [
    (b"ala_archive_year", b"other"), (b">2001<", b">2000<"), (b"62 No.", b"61 No."),
    (b"No. 11", b"No. 10"), (b"December", b"November"), (b"/view/1415", b"/view/1415#redirect"),
    (b"/view/1415", b"/view/01415"), (b"crln.acrl.org", b"crln.acrl.org.invalid"),
    (b'class="title"', b'hidden class="title"'), (b'class="title"', b'onclick="go()" class="title"'),
])
def test_archive_metadata_must_agree(before, after):
    assert parse_archive(ROOT, ARCHIVE.replace(before, after)) == ([], None)


def test_cover_and_month_link_must_agree_and_no_ambiguous_issues():
    assert parse_archive(ROOT, ARCHIVE.replace(b"/1415", b"/999", 1)) == ([], None)
    duplicate = ENTRY.encode().replace(b"/1415", b"/999")
    assert parse_archive(ROOT, ARCHIVE.replace(b"</ul>", duplicate + b"</ul>")) == ([], None)


def test_issue_matches_archive_and_keeps_later_digitisation_separate():
    issue = _issue()
    view, = parse_issue(issue, ISSUE.replace(b"2001-12-01", b"2020-02-12"))
    original = parse_view(view, VIEW)
    for row in (view, original):
        assert row["year"] == 2001 and row["published"] == "2001-12"
        assert row["discrepancy"] and row["publication_date"] == "2020-02-12"
    for bad in (ISSUE.replace(b"2001-12-01", b"2001-11-30"), ISSUE.replace(b"December", b"November"),
                ISSUE.replace(b"/1415", b"/999"), ISSUE.replace(b"62 No.", b"61 No.")):
        with pytest.raises(ValueError):
            parse_issue(issue, bad)


def test_joint_issue_has_one_number_for_both_months():
    def joint(body):
        return body.replace(b"No. 11", b"No. 7").replace(b"December", b"July/ August")

    issue, = parse_archive(ROOT, joint(ARCHIVE))[0]
    assert issue["published"] == "2001-07/2001-08"
    for month in (b"07", b"08"):
        view, = parse_issue(issue, joint(ISSUE).replace(b"-12-", b"-" + month + b"-"))
        assert not view["discrepancy"]


@pytest.mark.parametrize("title", ["INTERNET RESOURCE: Computer science", "Internet resources on disasters",
                                   "Internet resources for chemistry", "Internet resources in biology",
                                   "Geography resources on the Internet", "History: Internet resources"])
def test_observed_column_headings(title):
    row, = parse_issue(_issue(), ISSUE.replace(TITLE.encode(), title.encode()))
    assert row["title"] == title


@pytest.mark.parametrize("before,after", [
    (b"Contents", b"Announcements"), (b"HTML", b"PDF"), (b"1074-1077", b"1077-1074"),
    (TITLE.encode(), b"Internet Reviews"), (TITLE.encode(), b"Guidelines for Internet resource selection"),
    (b'id="article-21845"', b'id="article-1"'), (b'aria-labelledby="article-21845"', b'aria-labelledby="article-2"'),
    (b"21845/27540", b"21846/27540"), (b"21845/27540", b"21845/27540/?lang=en"),
    (b"obj_galley_link file", b"obj_galley_link pdf"), (b' class="obj_galley_link', b' hidden class="obj_galley_link'),
])
def test_html_must_belong_to_the_same_visible_article(before, after):
    assert not parse_issue(_issue(), ISSUE.replace(before, after))


@pytest.mark.parametrize("before,after", [
    (b"21845/27540", b"21845/27539"), (b"21845/27540", b"21846/27540"),
    (b"inline=1", b"inline=1&redirect=elsewhere"), (b"article/download/", b"article/view/"),
    (b' class="return"', b' hidden class="return"'), (b"View of", b"Review of"),
    (b"HTML of", b"PDF of"), (b"htmlFrame", b"pdfFrame"), (b"<iframe", b'<iframe srcdoc="fake"'),
    (b"</iframe>", b"</iframe><iframe hidden></iframe>"), (b'view/21845"', b'view/21846"'),
    (b"crln.acrl.org", b"crln.acrl.org.invalid"),
])
def test_view_cannot_redirect_or_swap_the_original(before, after):
    with pytest.raises(ValueError):
        parse_view(_view(), VIEW.replace(before, after))
