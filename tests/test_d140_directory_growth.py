"""Projection trust boundary, cost-only debits and replay from an empty capture."""
import gzip
from types import SimpleNamespace

import pytest

from creeperman.d140 import directory_growth as growth, directory_feed
from creeperman.d140.common import database, decode, fingerprint, wire


def anchor(**fields):
    href = "http://publisher.example.com/issues/"
    parent = "https://curator.example.org/issue/2000"
    row = dict(kind="html_reference", tag="a", attribute="href", reference_role="navigation",
               raw_reference=href, original_url=href, anchor_text="CLIR Issues",
               hostname="publisher.example.com", position=[14, 9], source_original_url=parent)
    return growth.lead({**row, **fields}, parent)


def test_visible_navigation_only():
    item = anchor()
    assert item["url"] == "https://publisher.example.com/issues/"
    assert item["href"].startswith("http:") and item["signal"] == "archive"
    assert "year" not in item
    assert growth.signal("https://publisher.example.com/", "NTKnow") == "editorial"
    assert growth.signal("https://publisher.example.com/", "More information") is None


@pytest.mark.parametrize("changes", [
    dict(rewrite="redirect"), dict(kind="source_link"), dict(attribute="src"), dict(tag="img"),
    dict(reference_role="resource"), dict(raw_reference="/issues/"), dict(extraction={"status": "rejected"}),
    dict(original_url="https://publisher.example.com/news/"), dict(hostname="other.example.org"),
    dict(source_original_url="https://other.example.org/"), dict(position=[0, 3]), dict(position=[True, 2]),
    dict(raw_reference="http://www.curator.example.org/issues/",
         original_url="http://www.curator.example.org/issues/", hostname="www.curator.example.org"),
])
def test_never_grant_transformed_incomplete_or_same_site_anchor(changes):
    assert anchor(**changes) is None


@pytest.mark.parametrize("href", [
    "mailto:publisher@example.org", "//site.example.org/issues/", "http://localhost/", "http://127.0.0.1/news",
    "https://site.example.com:8080/issues", "http://user:pwd@site.com/", "http://site..example.com/",
    "https://example.local/", "http://server.internal/news", "http://site.example.com/a/../news",
    "https://site.example.org/news?session=private", "https://site.example.org/news#jump",
    "https://site.example.org/a%2F..", "https://site.example.org//news",
])
def test_unsafe_input_is_not_a_discovery_lead(href):
    assert growth.public(href) is None


def test_cold_capture_can_restart_after_a_lost_projection(tmp_path, capsys):
    grant = dict(attempt_id="index1", provider="site", issued=2., reported=3., expires=5.,
                 reason="source_http_404", requests_max=2, bytes_max=100,
                 cost=dict(requests=2, bytes=5, unknown=False))
    run = dict(config=dict(data_kind="recorded"), grants=[grant], attempts=[], parts=[], queue=[])
    for name, body in (("events", run), ("review", {})):
        (tmp_path/(name+".json.gz")).write_bytes(gzip.compress(wire(body)))
    args = ["--state", str(tmp_path/"local"), "--capture", str(tmp_path), fingerprint(run), fingerprint({})]
    with pytest.raises(ValueError, match="untrusted"):
        growth.main([*args[:-1], fingerprint(run)])
    profile = tmp_path/"local"/"profile.json"
    assert not profile.exists()
    growth.main(args)
    first = decode(capsys.readouterr().out)
    assert first["added"] == 1 and first["stats"]["site"]["requests"] == 2
    profile.unlink()
    growth.main(args)
    again = decode(capsys.readouterr().out)
    assert again["added"] == 0 and fingerprint(decode(profile.read_bytes())) == first["profile_sha256"]
    with database(profile.with_name("growth.sqlite"), write=True) as db:
        assert not growth.record(db, "site", dict(grant, reported=6.))
        assert not growth.record(db, "site", dict(grant, cost=dict(unknown=True, requests=1)))
        with pytest.raises(ValueError, match="changed receipt"):
            growth.record(db, "site", dict(grant, issued=1.))


def test_sibling_prefetch_accounts_for_unqueued_and_inflight_items():
    owner = SimpleNamespace(learned_roots={"a": "root", "b": "root", "c": "root", "d": "other"},
                            pending={"a": [1, 2]}, page_sizes={"root": 15})
    room = directory_feed.Feed._page_room
    assert not room(owner, "b", 2, [])
    assert room(owner, "b", 3, [])
    assert not room(owner, "b", 17, ["c"])
    assert room(owner, "b", 18, ["c"])
    assert not room(owner, "b", 18, ["d"])
    assert not room(owner, "other-index", 100, ["b"])


@pytest.mark.parametrize("reason", ["service_backoff_503", "invalid_robots_redirect", "source_http_404"])
def test_lookup_failures_repair_old_debit_once_without_recharging(tmp_path, reason):
    from creeperman.d140 import directory_yield
    grant = dict(attempt_id="deny", provider="site", issued=2., reported=3., expires=5.,
                 reason=reason, requests_max=2, bytes_max=100, cost=dict(requests=1, bytes=0, unknown=False))
    with database(tmp_path/"debits", write=True, schema=growth.DDL) as db:
        assert growth.record(db, "site", grant, count_lookup_failures=False)
        assert growth.statistics(db)["site"]["failures"] == 0
        with pytest.raises(ValueError, match="changed receipt"):
            growth.record(db, "site", dict(grant, issued=1.))
        assert growth.record(db, "site", grant)
        assert not growth.record(db, "site", grant)
        assert not growth.record(db, "site", dict(grant, attempt_id="nosend", cost=dict(requests=0)))
        assert growth.record(db, "other", dict(grant, attempt_id="ok", provider="other",
                                             reason="directory_index_received"))
        stats = growth.statistics(db)
        assert stats["site"] == dict(requests=1, seconds=1., objects=0, bytes=0, distinct_pairs=0, failures=1)
        assert stats["other"]["failures"] == 0
        assert directory_yield.rank(["site", "other"], stats) == ["other", "site"]


def test_printed_archive_requires_one_literal_visible_node():
    parent = "https://books.example.com/"
    url = "https://lists.example.org/pipermail/guide/"
    stop = 23 + len(url)
    node = dict(html_position=[4, 2], visible_start=23, visible_end=stop)
    ex = dict(channel="html_visible_text", status="accepted", character_start=23, character_end=stop,
              text_nodes=[node], fragments=[[23, stop]], reconstruction=[])
    row = dict(kind="text_url", raw_reference=url, reference_value=url, source_original_url=parent,
               hostname="lists.example.org", position=["visible_character", 23], original_url=url,
               reference_role="visible_text", extraction=ex)
    lead = growth.lead(row, parent)
    assert lead["position"] == [4, 2] and lead["signal"] == "list-archive"
    for changes in (dict(reconstruction=["join"]), dict(text_nodes=[]), dict(text_nodes=[node, node]),
                    dict(channel="generated"), dict(fragments=[[23, stop-1]]), dict(character_start=22)):
        assert growth.lead(dict(row, extraction={**ex, **changes}), parent) is None
    for changes in (dict(reference_value="other"), dict(original_url=url+"?key"), dict(reference_role="asset"),
                    dict(position=[2, 23]), dict(rewrite="guessed"), dict(kind="source_link")):
        assert growth.lead({**row, **changes}, parent) is None


@pytest.mark.parametrize("suffix", [
    "%E7%94%B5/index.html", "%E7%94%B5%E8%84%91%E6%8A%A5/2001/04/index.html",
])
def test_canonical_chinese_publication_title_is_kept_verbatim(suffix):
    url = "https://example.org/"+suffix
    assert growth.public(url) == url


@pytest.mark.parametrize("suffix", [
    "%C0%AF", "%EE%82", "%E7%94%b5", "%EF%BC%8F", "%E2%80%AE", "%00",
    "%2F", "%74oken", "%E7%94%B5/%2e%2e/secret", "%E7%94%B5/../test",
    "%E7%94%B5%252F", "%E7%94%B5//x", "%E7%94%B5.pdf", "%E7%94%B5?x=1",
])
def test_escaped_path_must_be_a_canonical_title_without_encoded_ascii(suffix):
    assert growth.public("https://example.org/"+suffix) is None
