"""Unregistered publishers can contribute witnesses, never grants or route IDs."""
import hashlib
from types import SimpleNamespace

import pytest

from creeperman.d140 import index_leads as index

PARENT = SimpleNamespace(key="journal", provider="source", url="https://journal.example.org/archives/")
ENABLED = {"peer.example.org": "peer"}
OWNERS = {**ENABLED, "other.example.org": "source", "paused.example.org": "paused"}
PEER = "https://peer.example.org/pipermail/library/"
NEW = "https://new.example.org/resources/"
PAUSED = "https://paused.example.org/newsletter/"
LIST = "http://www.biglist.com/lists/xsl-list/archives/"


def test_paid_listing_split_is_single_pass_and_routes_stay_exact(monkeypatch):
    body = (f'<a href="{PEER}">Library</a>\n'
            f'<a href="{NEW}">Website Directory</a>\n'
            f'<a href="{PAUSED}">Back issues</a>\n'
            '<a href="https://other.example.org/newsletter/">Newsletter</a>\n'
            '<a href="https://www.journal.example.org/newsletter/">Newsletter</a>\n'
            '<a href="http://NEW.example.org/resources/">Recommended websites</a>').encode()
    expected = index.leads(PARENT, body, ENABLED, set())
    parsed, parser = [], index._Index

    def once(raw):
        parsed.append(raw)
        return parser(raw)

    monkeypatch.setattr(index, "_Index", once)
    routes, prospects = index.partition(PARENT, body, ENABLED, set(), owners=OWNERS)
    assert parsed == [body]
    assert routes == expected and list(routes) == [PEER]
    assert list(prospects) == [NEW, PAUSED]
    assert prospects[NEW] == dict(
        activation="index_link", parent=PARENT.url, index=PARENT.key, provider=PARENT.provider,
        index_sha256=hashlib.sha256(body).hexdigest(), position=[2, 0], signal="web-directory",
        url=NEW, href=NEW, label="Website Directory")


def test_unknown_list_url_label_survives_with_zero_enabled_peers_and_no_grant():
    body = f'<a href="{LIST}">{LIST}</a>'.encode()
    url = LIST.replace("http:", "https:")
    assert not index.leads(PARENT, body, {}, set())
    routes, prospects = index.partition(PARENT, body, {}, set())
    assert routes == {} and list(prospects) == [url]
    witness = prospects[url]
    assert witness["signal"] == "list-archive" and witness["href"] == witness["label"] == LIST
    assert index.partition(PARENT, body, {"www.biglist.com": "list"}, set()) == ({url: ("list", witness)}, {})


@pytest.mark.parametrize("html", [
    '<a href="https://private.local/newsletter/">Newsletter</a>',
    '<a href="https://private.internal/newsletter/">Newsletter</a>',
    '<a href="https://127.0.0.1/newsletter/">Newsletter</a>',
    '<a href="https://other.example.org/newsletter/">Newsletter</a>',
    '<a href="https://www.journal.example.org/backissues/">Newsletter</a>',
    '<a href="https://n&#101;w.example.org/newsletter/">Newsletter</a>',
    '<a hidden href="https://new.example.org/newsletter/">Newsletter</a>',
    '<a href="https://new.example.org/newsletter/?token=A">Newsletter</a>',
    '<a href="https://new.example.org/newsletter/" onclick="go()">Newsletter</a>',
    '<a href="https://new.example.org/archive/">Forum</a>',
    f'<a href="{LIST}">http://other.example.org/lists/xsl-list/archives/</a>',
    f'<a href="{LIST}">Subscribe</a>',
])
def test_valid_peer_cannot_launder_untrusted_references(html):
    body = (html+f'<a href="{PEER}">Library</a>').encode()
    routes, prospects = index.partition(PARENT, body, ENABLED, set(), owners=OWNERS)
    assert list(routes) == [PEER] and prospects == {}


def test_stale_scope_or_unregistered_alias_never_borrow_provider():
    body = (f'<a href="{PEER}">Library</a>'
            '<a href="https://www.peer.example.org/newsletter/">Newsletter</a>').encode()
    for owners in ({}, {"peer.example.org": "changed"}):
        routes, prospects = index.partition(PARENT, body, ENABLED, set(), owners=owners)
        assert routes == {} and list(prospects) == [PEER, "https://www.peer.example.org/newsletter/"]


def test_irrelevant_indexes_still_skip_html_parser(monkeypatch):
    def unexpected(body):
        pytest.fail("no external discovery signal")

    monkeypatch.setattr(index, "_Index", unexpected)
    body = (b'<a href="/local/">Website Directory</a>'
            b'<a href="https://new.example.org/issues/">Issue tracker</a>'
            b'<a href="https://other.example.org/newsletter/">Newsletter</a>')*1000
    assert index.partition(PARENT, body, ENABLED, set(), owners=OWNERS) == ({}, {})
