"""Follow dated resources only from observed pages of the same W3C archive."""
import hashlib

import pytest

from creeperman.d140 import w3_news as news


def archive(*, page=1, year=2000, href="/news/2000/validator/", title="A new validator",
            stamp="29 February 2000", iso="2000-02-29", label="Published:", successor=None):
    more = successor or f"/news/{year}/?page={page+1}"
    return f"""<h1>News - {year}</h1><p>This is page {page}, displaying results 1-10</p>
        <h2><a href="{href}">{title}</a></h2>
        <p><span class="visuallyhidden">{label}</span><time datetime="{iso}">{stamp}</time></p>
        <nav aria-labelledby="pagination"><a rel="next" href="{more}">Next</a></nav>""".encode()


def test_year_page_date_and_item_are_bound():
    body = archive()
    seen = set()
    item, = news.candidates("w32000", body, seen)
    assert seen == {"w32000p2"}
    assert item["index_sha256"] == hashlib.sha256(body).hexdigest()
    assert item["published"] == "2000-02-29" and item["position"][0] == 2
    assert item["url"] == "https://www.w3.org/news/2000/validator/"
    assert news.issue(item["url"]) == 2000
    with pytest.raises(ValueError, match="wrong W3C volume"):
        news.candidates("w32001", body, set())
    with pytest.raises(ValueError, match="wrong W3C page"):
        news.candidates("w32000p2", body, set())


def test_empty_page_does_not_lose_a_witnessed_continuation():
    pytest.importorskip("zstandard")
    from creeperman.d140 import directory_feed, source_tree

    seen = set()
    assert not directory_feed.candidates("w32000p2", archive(page=2, title="Meeting"), next_pages=seen)
    assert seen == {"w32000p3"} and "w32000p3" in directory_feed.PAGES
    assert directory_feed._family("w32000p3") == "w3news"
    item, = directory_feed.candidates("w32000p3", archive(page=3))
    leaf = source_tree.classify(dict(source_url=item["url"], format="html", provider="w3news",
                                     origin_family="w3news", contract="directory-w3news-v1"))
    assert leaf.series == "w3c-news" and leaf.role == "reference" and leaf.year is None


@pytest.mark.parametrize("kwargs", [
    dict(href="//another.example/news/2000/validator/"), dict(href="/news/2001/validator/"),
    dict(href="/news/2000/validator/?x=1"), dict(stamp="29 February 2001"), dict(iso="2000-02-27"),
    dict(stamp="31 February 2000"), dict(label="Updated:"), dict(label='<a href="#">Earlier</a>'),
])
def test_ambiguous_items_are_not_registered(kwargs):
    assert not news.candidates("w32000", archive(**kwargs), None)


@pytest.mark.parametrize("kwargs", [
    dict(successor="/news/2001/?page=2"), dict(successor="//external.example/"),
    dict(successor="/news/2000/?page=3"), dict(page=11),
])
def test_only_same_volume_next_page(kwargs):
    seen = set()
    news.candidates("w32000p11" if "page" in kwargs else "w32000", archive(**kwargs), seen)
    assert not seen
