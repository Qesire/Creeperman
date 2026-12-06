"""HTTP authority spelling and the canonical hostname remain distinct."""

import pytest

from creeperman.core import host, url_host
from creeperman.extract import clue, text_clues


@pytest.mark.parametrize("url, expected", [
    ("http://www.example.edu./~author/catalog.html", "www.example.edu"),
    ("https://Sub.Example.COM.:8443/path./?next=another.example.#part.", "sub.example.com"),
    ("http://example.org.", "example.org"),
])
def test_absolute_dns_authority_uses_same_canonical_key_without_url_rewrite(url, expected):
    row = clue(url, None, "pdf_link", "pdf:page:1:annotation:1")
    assert url_host(url) == row["hostname"] == expected
    assert row["original_url"] == url
    assert list(text_clues(url, None, "pdf:page:1:text:1"))[0]["hostname"] == expected
    with pytest.raises(ValueError):
        host(expected + ".")


@pytest.mark.parametrize("url", [
    "http://example.com../path",
    "http://.example.com./path",
    "http://part..example.com./path",
    "http://127.0.0.1./path",
    "http://a_b.example.com./path",
    "http://www.com./path",
    "http://user@example.com./path",
    "http://example.com.:70000/path",
])
def test_root_dot_does_not_repair_other_invalid_authority(url):
    with pytest.raises(ValueError):
        url_host(url)
