"""Independent fixtures for the subject-specific Scout editions."""
import hashlib

import pytest

from creeperman import extract, source_review
from creeperman.d140 import publisher_directories as pd, scout_subjects

URL = pd.SCOUT + "se/1998/1111"
SITE = "http://Lab.Example.org/data?a=1&amp;b=2"
LINK = f'<a href="{SITE}">{SITE}</a>'
MARK = '<a name="12"></a><strong>Lab catalogue</strong><br>'


def issue(items=MARK+LINK, subject="Science &amp; Engineering", date="November 11, 1998"):
    return (f"<title>The Scout Report for {subject} - {date} | Internet Scout</title>\r\n"
            '<div class="field field-name-body"><div class="field-items">'
            f'<h2 class="publication_date">{date}</h2>\n'
            '<img alt="Research" src="research.gif"><br>\n'
            f'{items}</div></div>').encode()


@pytest.mark.parametrize(("section", "title"), [
    ("se", "Science &amp; Engineering"), ("ss", "Social Sciences"),
    ("ss", "Social Sciences &amp; Humanities"), ("be", "Business &amp; Economics"),
])
def test_exact_selector_and_separate_recipe(section, title):
    url = pd.SCOUT + section + "/1998/1111"
    html = issue(subject=title)
    [entry] = scout_subjects.entries(url, html)
    assert entry["year"] == 1998
    assert entry["selector"] == dict(locator="document", position=[4, len(MARK)],
                                      hostname="lab.example.org", reference=SITE.replace("&amp;", "&"))
    w = entry["witness"]
    assert w["recipe"] == "scout-subject-v1"
    assert w["edition"] == "1998-11-11" and w["item"] == "12"
    assert w["source_url"] == url and w["input_sha256"] == hashlib.sha256(html).hexdigest()
    assert w["listing"] == "Lab catalogue" and w["original_url"] == entry["selector"]["reference"]
    assert w["hostname"] == entry["selector"]["hostname"] and w["entry_location"]
    selectors = [source_review.directory_entry_selector(r)
                 for r in extract.html_clues(html.decode(), url, None, "document") if r.get("hostname")]
    assert selectors.count(entry["selector"]) == 1
    assert not pd.entries(url, html)


def test_subject_edition_not_inferred_from_issue_path():
    for path in ("se/1998/1112", "se/1998/1131", "se/2002/1111", "se/1998/1111?x=2",
                 "1998/1111", "xx/1998/1111", "be/1998/1111", "se/1998/1111/"):
        assert not scout_subjects.entries(pd.SCOUT+path, issue())
    assert not scout_subjects.entries(URL.replace("scout.wisc.edu", "unrelated.example.org"), issue())
    html = issue()
    assert not scout_subjects.entries(URL, html.replace(b"1998", b"1997", 1))
    assert not scout_subjects.entries(URL, html.replace(b"1998</h2>", b"1997</h2>"))
    assert not scout_subjects.entries(URL, html.replace(b"November 11, 1998</h2>", b"</h2>"))
    assert not scout_subjects.entries(URL, html.replace(b"</h2>", b"</h2><h2 class='publication_date'>November 12, 1998</h2>"))
    assert not scout_subjects.entries(URL, html + b'<div class="field-name-body"></div>')


@pytest.mark.parametrize("items", [
    LINK, '<a name="20"></a>'+LINK, "<b>Only heading</b><br>"+LINK,
    MARK+"Mentioned in passing "+LINK, MARK+LINK+" cited in another article",
    MARK+'<a href="#contents">Back</a><br>'+LINK,
    MARK+'<a name="team">Editors</a><br>'+LINK, MARK+"<nav>"+LINK+"</nav>",
    MARK+'<p class="error">'+LINK+'</p>', MARK+'<p hidden>'+LINK+'</p>',
    MARK+'<a href="http://one.example.org/">http://two.example.org/</a>',
    MARK+'<a href="http://user@listed.example.org/">http://user@listed.example.org/</a>',
    MARK+'<a href="ftp://listed.example.org/">ftp://listed.example.org/</a>',
    MARK+'<a href="http://127.0.0.1/">http://127.0.0.1/</a>',
])
def test_only_explicit_numbered_site_fields(items):
    assert not scout_subjects.entries(URL, issue(items))


def test_multiple_sites_do_not_cross_item_boundaries():
    second = '<strong><a name="13"><i>Second list</i></a></strong><br>'
    body = issue(MARK + LINK + '<br><a href="#top">Back</a><br>' + LINK + '<br>' + second + LINK)
    first, last = scout_subjects.entries(URL, body)
    assert first["witness"]["item"] == "12" and last["witness"]["item"] == "13"
    assert last["witness"]["listing"] == "Second list"
    assert first["selector"]["position"] != last["selector"]["position"]


def test_subitem_requires_its_own_parent_and_exact_label():
    group = '<a name="4"> </a><strong>New publications</strong>'
    item = '<p><a name="4_1"> </a>Evening <i>journal</i><br>'+LINK+'</p>'
    [row] = scout_subjects.entries(URL, issue(group+item))
    assert row["witness"]["section"] == "Research"
    assert row["witness"]["listing"] == "Evening journal"
    assert row["witness"]["group"] == "New publications"
    assert row["witness"]["item"] == "4_1"
    assert not scout_subjects.entries(URL, issue(group+item.replace("4_1", "5_1")))
    assert not scout_subjects.entries(URL, issue(group+item+item))
    assert not scout_subjects.entries(URL, issue(item))


def test_subscriber_and_related_narrative_excluded():
    assert not scout_subjects.entries(URL, issue().replace(b'alt="Research"', b'alt="New from Internet Scout"'))
    assert not scout_subjects.entries(URL, issue(MARK+"Please subscribe here:<br>"+LINK))
    [row] = scout_subjects.entries(URL, issue(MARK+LINK+"<br>See also the project.<br>Details<br>"+LINK))
    assert row["witness"]["listing"] == "Lab catalogue"


@pytest.mark.parametrize(("heading", "label"), [
    ("A collection", '1. Example one'),
    ("Two new sites", 'Example one'),
    ("Related resources", '"Example one"'),
    ("Conferences", 'Annual Meeting'),
])
def test_grouped_fields_keep_their_own_titles_and_positions(heading, label):
    item = MARK.replace("Lab catalogue", heading)+label+"<br>"+LINK+"<br>2. Example two<br>"+LINK
    first, second = scout_subjects.entries(URL, issue(item))
    assert first["witness"]["listing"] == label
    assert second["witness"]["listing"] == "2. Example two"
    assert first["witness"]["item_title"] == second["witness"]["item_title"] == heading
    assert first["selector"]["position"] != second["selector"]["position"]


def test_narrative_reference_after_an_ordinary_site_field_is_not_another_review():
    body = issue(MARK + LINK + "<br>See also a related group:<br>" + LINK)
    [entry] = scout_subjects.entries(URL, body)
    assert entry["witness"]["listing"] == "Lab catalogue"
    assert entry["witness"]["subject"] == "se"
    assert not scout_subjects.entries(URL, issue(MARK.replace("Lab catalogue", "404") + LINK))
