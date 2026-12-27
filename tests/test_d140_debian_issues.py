"""Dates and summaries are local to a single Debian weekly issue."""
import hashlib

import pytest

from creeperman.d140 import debian_issues as news


ROOT = "https://chronicles.debian.org/www/News/weekly/"
BASE = ROOT+"1999/"


def link(href="37/", label="28 Sep 1999", summary="Developer database online"):
    return f'<a href="{href}">{label}</a> {summary}<br>\n'


def index(rows, year=1999, encoding="utf-8"):
    title = f"Debian Weekly News - {year} Index"
    return (f'<title>{title}</title>\n<div id="content"><h1>{title}</h1>\n'
            f'<p>Back issues <a href="timeline">timeline</a></p>\n'
            f'<p>\n{rows}</p>\n</div>\n<div id="footer"><p>{link("1/", "04 Jan 1999")}</p></div>').encode(encoding)


def test_exact_annual_listing_coordinates_and_missing_issue_numbers():
    rows = (link("42/", "02 Nov 1999", "Two week summary") +
            link("40/", "20 Oct 1999", "Development update") + link() +
            link("24/", "22 Jun 1999", "A new server for non-free") +
            link("9/", "01 Mar 1999", "Release delay"))
    body = index(rows)
    found = news.candidates("deb1999", body)
    assert [r["href"] for r in found] == ["37/", "24/", "42/", "40/", "9/"]
    assert [r["rank"] for r in found] == [3, 2, 1, 1, 1]
    assert found[0] == dict(url=BASE+"37/", year=1999, years=[1999], rank=3,
                            published="1999-09-28", index=BASE, index_sha256=hashlib.sha256(body).hexdigest(),
                            position=[7, 0], title="28 Sep 1999", href="37/", summary="Developer database online")
    assert {news.issue(r["url"]) for r in found} == {"1999/"+r["href"].rstrip("/") for r in found}
    assert not news.candidates("deb1999", index(""))


def test_exact_date_and_raw_bytes_are_independent_of_issue_ordinal():
    assert news.ROOTS == {f"deb{year}": ROOT+f"{year}/" for year in (1999, 2000, 2001)}
    body = index(link("8/", "29 Feb 2000", "Café software catalogue"), year=2000, encoding="latin1")
    row, = news.candidates("deb2000", body)
    assert row["published"] == "2000-02-29" and row["rank"] == 3
    assert row["index_sha256"] == hashlib.sha256(body).hexdigest()
    assert row["url"] == ROOT+"2000/8/"
    assert not news.candidates("deb2001", index(link("8/", "29 Feb 2001"), year=2001))
    assert not news.candidates("deb2001", index(link(), year=2001))
    with pytest.raises(ValueError, match="wrong Debian Weekly News index"):
        news.candidates("deb2001", body)


def test_annual_roots_share_one_reference_family_without_dating_sites():
    pytest.importorskip("zstandard")
    from creeperman.d140 import directory_feed, source_tree

    assert {directory_feed._family(k) for k in news.ROOTS} == {"debian"}
    row, = directory_feed.candidates("deb1999", index(link()))
    leaf = source_tree.classify(dict(source_url=row["url"], format="html", provider="debian",
                                     origin_family="debian", contract="directory-debian-v1"))
    assert leaf.series == "debian-weekly" and leaf.role == "reference" and leaf.year is None


@pytest.mark.parametrize("href", [
    "0/", "54/", "02/", "37", "37/index.html", "37/?via=archive", "37/#latest",
    "/www/News/weekly/1999/37/", "../2000/37/", "timeline", "//www.debian.org/37/", BASE+"37/",
])
def test_only_bare_issue_numbers_in_the_indexes_own_year(href):
    assert not news.candidates("deb1999", index(link(href)))
    assert not news.issue(BASE+href)


@pytest.mark.parametrize("bad", [
    link(label="September 28, 1999"), link(label="31 Sep 1999"), link(label="28 Sep 1998"),
    link(label="28 Sep 1999 extra"), link(label="No date"), link().replace("<a ", "<a hidden "),
    link().replace("<a ", '<a href="12/" '), link().replace("</a>", ""),
    link(summary='<a href="18/">extra</a>'), "outside "+link(), link().replace("<br>", ""),
])
def test_reject_missing_mismatched_and_ambiguous_dates(bad):
    assert not news.candidates("deb1999", index(bad))


def test_same_issue_deduplication_conflicts_and_wrong_masthead():
    assert len(news.candidates("deb1999", index(link()+link()))) == 1
    assert not news.candidates("deb1999", index(link()+link(label="27 Sep 1999")))
    assert not news.candidates("deb1999", index(link()+link(summary="Different story")))
    assert not news.candidates("deb1999", b'<base href="https://example.org/">'+index(link()))
    with pytest.raises(ValueError, match="wrong Debian Weekly News index"):
        news.candidates("deb1999", index(link()).replace(b"<h1>", b"<h1>Other "))


@pytest.mark.parametrize("summary", [
    "New web site", "Software directory", "List of packages", "New online software list",
    "Resource index", "Debian homepage", "Package catalogue", "Mirror listings",
])
def test_online_resources_are_preferred_without_borrowing_neighbour_topics(summary):
    low = link("38/", "06 Oct 1999", "Release notes and package pools")
    featured, ordinary = news.candidates("deb1999", index(low+link(summary=summary)))
    assert featured["href"] == "37/" and featured["rank"] == 3
    assert ordinary["href"] == "38/" and ordinary["rank"] == 1
