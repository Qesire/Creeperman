"""Paid directory links yield discovery leads, without authorizing new hosts."""
import hashlib
from types import SimpleNamespace

import pytest

from creeperman.d140 import index_leads as index

PARENT = SimpleNamespace(key="weekly", url="https://weekly.example.org/news/", provider="publisher")
HOSTS = {"peer.example.org": "peer", "alias.example.org": "publisher",
         "www.weekly.example.org": "other", "private.local": "unused"}
SCOPE = "https://peer.example.org/"
LIST = SCOPE+"pipermail/arts/"
ROOT = SCOPE+"weekly/"


def leads(html):
    raw = html if isinstance(html, bytes) else html.encode()
    return index.leads(PARENT, raw, HOSTS, {ROOT})


def test_literal_peer_link_preserves_paid_witness_even_without_an_issue():
    body = ('<html>\n  <A HREF="http://PEER.example.org/pipermail/arts/" title="Arts" '
            'TARGET="_self">Arts <strong>List</strong> Archive</A>\n'
            f'<a href="{LIST}">same calendar</a></html>')
    assert leads(body) == {LIST: ("peer", dict(
        activation="index_link", parent=PARENT.url, index=PARENT.key, provider=PARENT.provider,
        index_sha256=hashlib.sha256(body.encode()).hexdigest(), position=[2, 2], signal="list-archive",
        url=LIST, href="http://PEER.example.org/pipermail/arts/", label="Arts List Archive"))}


@pytest.mark.parametrize("path,label,kind", [
    ("weekly/", "Directory", "specialist"),
    ("mailman/listinfo/arts", "more information about this list", "list-archive"),
    ("reviews.html", "Website Directory", "web-directory"),
    ("awards/", "Web Awards", "editorial"),
    ("citations/", "Web resources on library services", "resource-list"),
    ("about/", "Volunteer Newsletter", "editorial"),
    ("newsletter/index.html", "Back catalog", "archive"),
    ("local/", "网站评选", "editorial"),
])
def test_reviewed_roots_and_editorial_signals(path, label, kind):
    url = SCOPE+path
    assert leads(f'<a href="{url}">{label}</a>')[url][1]["signal"] == kind


def test_legacy_directory_uses_original_bytes_and_a_visible_anchor():
    raw = b'<body onload="layout()">\xe9<a href="http://peer.example.org/mailman/listinfo/arts">Arts list</a>'
    witness = leads(raw)[SCOPE+"mailman/listinfo/arts"][1]
    assert witness["index_sha256"] == hashlib.sha256(raw).hexdigest()
    assert witness["position"] == [1, raw.index(b"<a")]


@pytest.mark.parametrize("href", [
    "https://other.example.org/newsletter/", "https://peer.example.org.other.org/newsletter/",
    "https://alias.example.org/newsletter/", "https://www.weekly.example.org/newsletter/",
    "https://private.local/newsletter/", "https://user@peer.example.org/newsletter/",
    "http://peer.example.org:8080/newsletter/", "//peer.example.org/newsletter/", "/newsletter/",
    SCOPE+"subscriptions/?user=1", LIST+"#footer", SCOPE+"../newsletter/", SCOPE+"login",
    SCOPE+"issues/", SCOPE+"project/bugs/report", SCOPE+"click/paid/", SCOPE+"ads/newsletter/",
    SCOPE+"files.pdf", "https://peer.examp&#108;e.org/weekly/",
])
def test_ineligible_or_synthesized_urls_cannot_use_other_authorized_anchors(href):
    # A valid second link forces HTML parsing even when the first fails the byte filter.
    assert list(leads(f'<a href="{href}">Web Awards</a><a href="{ROOT}">Verified</a>')) == [ROOT]


@pytest.mark.parametrize("html", [
    '<a href="{}">Unclosed', '<a href="{}"></a>', '<a href="{}" onclick="go()">Archive</a>',
    '<a href="{}" ping="/log">Archive</a>', '<a hidden href="{}">Archive</a>',
    '<a href="{}" href="/other">Archive</a>', '<a rel="sponsored" href="{}">News</a>',
    '<a href="{}" download>Archive</a>', '<div class="ad"><a href="{}">News</a></div>',
    '<a href="{}">Manage existing subscription</a>', '<form><a href="{}">News</a></form>',
    '<aside><a href="{}">News</a></aside>', '<!-- <a href="{}">News</a> -->',
    '<script><a href="{}">News</a></script>', '<div style="visibility:hidden"><a href="{}">News</a></div>',
    '<a href="/outer"><a href="{}">News</a></a>', '<a href="{}"><a href="/inner">News</a></a>',
    '<base href="https://other.org/"><a href="{}">News</a>',
    '<meta http-equiv="refresh" content="0"><a href="{}">News</a>',
])
def test_refuse_actions_invisible_and_ambiguous_references(html):
    assert not leads(html.format(LIST))


def test_large_local_calendars_and_unrelated_external_links_skip_html_parse(monkeypatch):
    def unexpected(body):
        pytest.fail("parsed an index without an eligible peer")

    monkeypatch.setattr(index, "_Index", unexpected)
    assert not leads('<a href="/local/">Web Awards</a>'*2000)
    assert not leads('<a href="https://other.example.org/newsletter/">Newsletter</a>'*2000)
    assert not leads(f'<a href="{SCOPE}news/">New products</a>')
    assert not leads(f'<a href="{SCOPE}project/issues/">Issue tracker</a>')
    assert not leads(f'<a href="{SCOPE}archive/">Forum</a>')


def test_default_document_requires_matching_literal_anchor_on_the_same_paid_directory():
    stub = SimpleNamespace(key="learned-root", url=PARENT.url, provider=PARENT.provider)
    target = stub.url+"index.html"
    hosts = {"weekly.example.org": "publisher", **HOSTS}
    refresh = f'<meta http-equiv="Refresh" content="2;url={target}"/>'
    link = f'<a href="{target}">{target}</a>'
    peer = f'<a href="{LIST}">List Archive</a>'
    source = (refresh+link+peer).encode()
    routes, review = index.partition(stub, source, hosts, {})
    assert not review and set(routes) == {target}
    name, proof = routes[target]
    assert name == PARENT.provider and proof["activation"] == "directory_alias"
    assert proof["parent"] == stub.url and proof["index_sha256"] == hashlib.sha256(source).hexdigest()
    assert not index.leads(stub, source, hosts, {})
    assert index.partition(stub, source, HOSTS, {}, owners=hosts) == ({}, {})
    for markup in (refresh, link, refresh*2+link, '<base href="/">'+refresh+link,
                   refresh.replace(target, LIST)+link+peer, refresh+link.replace("<a ", "<a hidden "),
                   refresh+link.replace("index.html", "index.html?foo=1"), refresh+link.replace(">"+target, ">open"),
                   refresh.replace('content=', 'content="0" content=')+link,
                   refresh+link.replace("href=", "onclick='next()' href=")):
        assert index.partition(stub, markup.encode(), hosts, {}) == ({}, {})
