"""Publication dates, positions and acquisition scope for the two newsletter indexes."""
import hashlib
from urllib.parse import urljoin

import pytest

from creeperman.d140.infowatch import HOPS, ROOTS, category, parse


def archive(name, rows):
    title = "iolaINDEX" if name == "artnet" else "Envis @ CES - DOCUMENTS"
    return f"<title>{title}</title>\r\n{rows}".encode("latin1")


def anchor(href, label):
    return f'<a href="{href}"><i>{label}</i></a>'


@pytest.mark.parametrize("name,href,label,year,kind", [
    ("artnet", "1_9.html", "1.9 December 30, 1996", 1996, "net-art"),
    ("artnet", "2_03.html", "2.03 May 12, 1997", 1997, "net-art"),
    ("artnet", "3_04-5.html", "3.04/5 May 1, 1998", 1998, "net-art"),
    ("artnet", "00_02.html", "00.02 February 29, 2000", 2000, "net-art"),
    ("iisc", "infdoc711.html", "InfoWatch July 1996", 1996, "infowatch"),
    ("iisc", "watdoc910.html", "InfoWatch September 2001", 2001, "infowatch"),
    ("iisc", "gradoc815.html", "GRATIS - #9 August 1996", 1996, "software"),
    ("iisc", "gradoc91.html", "GRATIS - 30 August 1996", 1996, "software"),
])
def test_review_issues_preserve_the_observed_anchor_and_raw_index_digest(name, href, label, year, kind):
    url = ROOTS[name]
    # Latin-1, CRLF, comments and duplicate links mirror the archives' legacy markup.
    row = "<li>" + anchor(href, label) + "<br>"
    body = archive(name, "<!-- Ç -->\r\n" + row + row)
    children, (item,) = parse(name, url, body)
    assert HOPS[name] == 1 and not children
    assert item == dict(index=url, index_sha256=hashlib.sha256(body).hexdigest(), href=href,
                        url=urljoin(url, href), position=[3, 4], title=label, year=year, rank=2)
    assert category(name, item["url"]) == (kind, "in" if name == "iisc" else "global")


def test_iisc_date_after_anchor_is_bound_to_one_list_row_not_to_the_next_document():
    rows = (
        "<li>" + anchor("wewdoc.html", "WIND ENERGY WEEKLY") + " - #684 Vol.15 FEBRUARY\r\n1996<br>"
        "<li>" + anchor("newdoc929.html", "African Environmental Newsletter") +
        "<li>" + anchor("newdoc1012.html", "IAHS Newsletter") + " - September 1996<br>"
        "<li>" + anchor("infdoc1019.html", "InfoWatch October 1996") +
        "<li>" + anchor("nesdoc88.html", "NESDA'S Monthly Newsletter") + " - Issue #30-31 June-July 1996<br>"
        "<li>" + anchor("doc9.html", "Symposium") + " - March 1996<br>"
        "<li>" + anchor("valdoc1113.html", "Enviromental Valuation &amp; Cost Benefit News")
        + " - June 1996,Vol.III #6<br>"
    )
    _, items = parse("iisc", ROOTS["iisc"], archive("iisc", rows))
    assert [(r["rank"], r["href"]) for r in items] == [
        (2, "infdoc1019.html"), (1, "wewdoc.html"), (1, "newdoc1012.html"),
        (1, "nesdoc88.html"), (1, "valdoc1113.html"),
    ]
    assert items[1]["title"].endswith("Vol.15 FEBRUARY 1996")
    assert {r["year"] for r in items} == {1996}


@pytest.mark.parametrize("href,label", [
    ("3_04-5.html", "3.04 May 1, 1998"),
    ("3_05-4.html", "3.05/4 May 1, 1998"),
    ("2_01.html", "2.01 January 20, 1998"),
    ("1_9.html", "1.9 February 29, 1996 (updated)"),
    ("1_7.html", "1.7 April 31, 1996"),
    ("3_09.html", "3.09 October 1998"),
    ("00_01.html", "00.01 March 0, 2000"),
    ("../announce/announce.html", "announcements"),
])
def test_artnet_requires_a_valid_date_and_matching_volume_and_issue(href, label):
    assert parse("artnet", ROOTS["artnet"], archive("artnet", anchor(href, label))) == ([], [])


@pytest.mark.parametrize("row", [
    anchor("watdoc910.html", "InfoWatch September 1995"),
    anchor("watdoc910.html", "InfoWatch September 2002"),
    anchor("watdoc910.html", "InfoWatch September 1999") + " or October 1999",
    anchor("gradoc91.html", "GRATIS - 29 February 1999"),
    anchor("doc42.html", "International Update/Earthlink July-June 1996"),
    anchor("infdoc711.html", "InfoWatch July") + "<br>1996",
    anchor("infdoc711.html", "InfoWatch July") + "</li>1996",
    anchor("infdoc711.html", "InfoWatch July") + " " + anchor("editor.html", "1996"),
    anchor("infdoc711.html", "InfoWatch July") + " <span hidden>1996</span>",
    anchor("infdoc711.html", "IAHS Newsletter") + " - July 1996",
    anchor("stats.html", "InfoWatch July 1996"),
])
def test_iisc_rejects_ambiguous_unrelated_and_invalid_dates(row):
    assert parse("iisc", ROOTS["iisc"], archive("iisc", "<li>" + row)) == ([], [])


@pytest.mark.parametrize("name,href,title", [
    ("artnet", "3_09.html", "3.09 October 19, 1998"),
    ("iisc", "infdoc711.html", "InfoWatch July 1996"),
])
def test_only_closed_visible_unambiguous_anchors_in_the_fixed_directory(name, href, title):
    url = ROOTS[name]
    assert category(name, url) is None
    for bad in ("../" + href, "//example.com/" + href, href + "?x=1", href + "#r", href + ".zip"):
        assert category(name, urljoin(url, bad)) is None
        assert parse(name, url, archive(name, "<li>" + anchor(bad, title))) == ([], [])
    good = anchor(href, title)
    for invalid in ("<footer>" + good + "</footer>", "<div hidden>" + good + "</div>",
                    good.replace("<a ", "<a onclick='x' "), good.replace("<a ", "<a ping='/other' "),
                    good.replace("<a ", "<a href='bad' "), good.removesuffix("</a>")):
        assert parse(name, url, archive(name, "<li>" + invalid)) == ([], [])
    body = archive(name, "<li>" + good)
    with pytest.raises(ValueError):
        parse(name, url, b"<base href='/other/'>" + body)
    with pytest.raises(ValueError):
        parse(name, url, b"<title>error</title>" + body)
    with pytest.raises(ValueError):
        parse(name, urljoin(url, href), body)
    with pytest.raises(ValueError):
        parse(name, "https://example.com/" + href, body)


def test_conflicting_editions_are_withheld_without_disturbing_other_issues():
    rows = "".join("<li>" + anchor("infdoc711.html", "InfoWatch July " + y)
                   for y in ("1996", "1997", "1996"))
    rows += "<li>" + anchor("watdoc821.html", "InfoWatch August 1996")
    _, items = parse("iisc", ROOTS["iisc"], archive("iisc", rows))
    assert [item["href"] for item in items] == ["watdoc821.html"]


@pytest.mark.parametrize("name,href,title", [
    ("artnet", "3_09.html", "3.09 October 19, 1998"),
    ("iisc", "infdoc711.html", "InfoWatch July 1996"),
])
def test_registered_issues_are_references_and_keep_their_own_publication_year(name, href, title):
    pytest.importorskip("zstandard")
    from creeperman.d140 import directory_feed, source_tree

    url = directory_feed.INDEXES[name]
    assert directory_feed.index_hops(name) == 1
    _, (issue,) = parse(name, url, archive(name, "<li>" + anchor(href, title)))
    task = dict(source_url=issue["url"], provider=name, format="html", contract=f"directory-{name}-v1",
                source_semantics={"core_years": [issue["year"]]})
    leaf = source_tree.classify(task)
    assert (leaf.rank, leaf.role, leaf.year) == ("R", "reference", issue["year"])
    assert (leaf.category, leaf.area) == category(name, issue["url"])
