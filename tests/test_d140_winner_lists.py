"""Use the award index once and queue only witnessed sibling lists."""
import hashlib
from urllib.parse import urljoin

import pytest

from creeperman.d140.winner_lists import ROOTS, category, parse

URL = ROOTS["geocities"]
HEADER = """<title>Award of Excellence Winners</title>
<blockquote>View separate categories. Sites listed as <b><font color="blue">NEW!</font></b>
are for month of October, 1999. Sites listed as <b><font color="red">NEW!</font></b>
are for the month of September, 1999</blockquote><br>
<center><a href="winners.htm">General Sites</a>
"""
PERSONAL = '<a href="perwin.htm">Personal Pages</a>'
LISTS = (
    ("regwin", "Religious Sites"), ("petwin", "Pet Sites"), ("medwin", "Medical Sites"),
    ("orgwin", "Special Organizations"), ("design", "Web Site Design"), ("travel", "Travel/Tourism"),
    ("sports", "Sports Related Sites"), ("games", "Game Related Sites"), ("intwin", "International Sites"),
    ("famwin", "Family Sites"), ("perwin", "Personal Pages"), ("vetwin", "Veterans' Sites"),
    ("music", "The Arts"),
)


def test_all_companions_once_without_refetching_the_general_list():
    menu = "".join(f'<a href="{key}.htm">{title} </a> |' for key, title in LISTS)
    body = (HEADER + menu + PERSONAL + "</center>").encode()
    children, items = parse("geocities", URL, body)
    assert children == []
    assert [r["href"] for r in items] == [key + ".htm" for key, _ in LISTS]
    assert all(category("geocities", r["url"]) == ("winners", "global") for r in items)
    assert items[0] == dict(index=URL, index_sha256=hashlib.sha256(body).hexdigest(),
                            href="regwin.htm", url=urljoin(URL, "regwin.htm"), title="Religious Sites",
                            position=[6, 0], year=1999, rank=3)
    assert category("geocities", URL) is None
    assert category("geocities", items[0]["url"] + "#section") is None
    assert category("other", items[0]["url"]) is None


@pytest.mark.parametrize("link", [
    "", PERSONAL.replace("perwin", "unknown"), PERSONAL.replace("perwin", "../perwin"),
    PERSONAL.replace("perwin", "//other.example/perwin"), PERSONAL.replace("htm", "htm?year=1999"),
    PERSONAL.replace("Personal Pages", "Medical Sites"), PERSONAL.replace("</a>", ""),
    PERSONAL.replace("href", 'onclick="go()" href'), PERSONAL.replace("href", 'ping="/out" href'),
    f"<span hidden>{PERSONAL}</span>", f"<script>{PERSONAL}</script>",
])
def test_never_invent_a_missing_list_or_take_a_link_from_the_reviews(link):
    body = (HEADER + link + "</center><ul><li>" + PERSONAL + "</li></ul>").encode()
    assert parse("geocities", URL, body) == ([], [])


@pytest.mark.parametrize("name,url,header", [
    ("geocities", URL, HEADER.replace("September, 1999", "September, 1998")),
    ("geocities", URL, HEADER.replace("Award of Excellence Winners", "Unavailable")),
    ("geocities", URL, '<base href="https://other.example/">' + HEADER),
    ("geocities", URL, HEADER.replace("center", "div")),
    ("geocities", urljoin(URL, "perwin.htm"), HEADER),
    ("other", URL, HEADER),
])
def test_reject_inconsistent_edition_or_origin(name, url, header):
    with pytest.raises(ValueError):
        parse(name, url, (header + PERSONAL + "</center>").encode())
