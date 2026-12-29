import hashlib
import json
from creeperman import source_execution
from creeperman.d140 import philweb_directory as awards, historical_review, directory_feed, directory_edition_flow

ISSUE = awards.BASE+"the-2nd-philippine-web-awards-1999/"
TITLE = "The 2nd Philippine Web Awards (1999)"
ROW = "<tr>\n<td>Arts</td>\n<td>Gallery</td>\n<td>http://www.example.org</td>\n</tr>\n"


def example(row=ROW):
    return (f"<title>{TITLE} - Philippine Web Awards Archives</title><h1>{TITLE}</h1>"
            '<div class="post-date-feather">November 17, 1999</div>'
            '<div id="content" class="post-single-content">'
            '<p>The 2nd Philippine Web Awards was held on November 17, 1999 at the venue.</p>'
            '<p><strong>‘Best Websites’ Awards winners</strong></p><table><tbody>'
            '<tr><td>Category</td><td>Site Name</td><td>URL</td></tr>\n'
            f'{row}</tbody></table><p>See http://other.example.org</p></div>').encode()


def test_printed_url_bound_to_one_winning_row():
    raw = example()
    task = dict(schema=source_execution.SCHEMA,source_url=ISSUE,source_id="printed-test",
                format="html",origin_family="philweb",contract="directory-philweb-v1",
                input=dict(bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest()))
    _, lines = source_execution.parse_bytes(task,raw)
    records = list(map(json.loads, lines.splitlines()))
    match, = historical_review.proposals(task,raw,records)
    assert match["witness"]["edition"]=="1999-11-17"
    assert match["selector"]["hostname"]=="www.example.org"
    assert not historical_review.proposals(task,raw,records+records)
    assert directory_edition_flow.permitted("philweb",ISSUE)
    assert not directory_edition_flow.permitted("philweb",ISSUE+"?year=2000")
    for bad in (example(ROW+ROW), raw.replace(b"1999 at",b"1998 at"),raw.replace(b"1999</div>",b"2000</div>"),
                raw.replace(b"Site Name", b"Sponsors"),raw.replace(b"<td>http",b"<td hidden>http"),
                raw.replace(b"Gallery",b""),raw.replace(b"td>http",b"td>Visit http")):
        assert not awards.entries(ISSUE,bad)


def test_only_native_awards_calendar_and_winner_reports():
    assert directory_feed.review_root("philweb")
    assert directory_feed.review_root("philweb-"+"0"*64)
    assert not directory_feed.review_root("learned-"+"0"*64)
    assert not directory_feed.review_root("datedarchive")
    assert directory_feed.review_item("philweb",dict(url=ISSUE))
    assert not directory_feed.review_item("philweb",dict(url=awards.BASE+"the-1998-philippine-web-awards-revisited/"))
    assert not directory_feed.review_item("philweb",dict(url=ISSUE,origin_family="datedarchive"))
