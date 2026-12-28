"""Only a paid, fresh, permanent redirect chain can supply reusable rules."""
import pytest

pytest.importorskip("zstandard")

from creeperman.d140.common import MIB, database
from d140_support import Fleet, cdx, responses

RULES = b"User-agent: *\nDisallow: /indexes/second\n"
REDIRECT = {"Location": "/home/robots.txt", "Cache-Control": "max-age=20"}


def start(tmp_path, *steps):
    f = Fleet(tmp_path)
    for name in ("first", "second"):
        f.central.enqueue(f.source(cdx(), name), provider="provider", contract="fixture", transport="https",
                          requests_max=4, bytes_max=MIB, output_max_bytes=MIB)
    w = f.restart(reuse_http=True, opener=responses(*steps))
    first = w.tick()
    assert first["state"] == "complete"
    return f, w, first


@pytest.mark.parametrize("hop,final", [(10, 30), (100, 10)])
def test_multiple_hops_expire_at_shortest_lifetime_with_per_path_decisions(tmp_path, hop, final):
    f, w, first = start(tmp_path,
        (301, REDIRECT, b""), (308, {"Location": "/rules", "Cache-Control": f"max-age={hop}"}, b""),
        (200, {"Cache-Control": f"max-age={final}"}, RULES), (200, {}, cdx()))
    assert first["cost"]["requests"] == 4
    assert first["cost"]["rules_saved"]["until"] == f.now+10
    f.now += 2
    denied = w.tick()
    assert denied["reason"] == "robots_denied" and denied["cost"]["requests"] == 0
    assert denied["cost"]["rules_from"] == first["attempt_id"]
    assert denied["cost"]["retry_after_s"] == 30
    with database(f.central.path) as db:
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 4


@pytest.mark.parametrize("code,headers,status", [
    (302, {}, 200), (303, {}, 200), (307, {}, 200), (301, {}, 404), (308, {}, 410),
    (301, {"Set-Cookie": "private"}, 200), (301, {"Vary": "Cookie"}, 200),
    (301, {"Cache-Control": "no-store"}, 200), (301, {"Cache-Control": "no-cache"}, 200),
    (301, {"Age": "20"}, 200), (301, {"Cache-Control": "max-age=0"}, 200),
])
def test_each_redirect_must_be_reusable_and_end_in_a_rules_document(tmp_path, code, headers, status):
    f, w, first = start(tmp_path, (code, {**REDIRECT, **headers}, b""),
                        (status, {}, RULES), (200, {}, cdx()), (404, {}, b""), (200, {}, cdx()))
    assert "rules_saved" not in first["cost"]
    f.now += 1
    assert w.tick()["cost"]["requests"] == 2


def test_freshness_of_first_hop_expires_even_if_final_document_still_fresh(tmp_path):
    f, w, first = start(tmp_path, (301, REDIRECT, b""), (200, {}, RULES), (200, {}, cdx()),
                        (404, {}, b""), (200, {}, cdx()))
    assert first["cost"]["rules_saved"]["until"] == f.now+20
    f.now += 20
    assert w.tick()["state"] == "complete"


def test_permanent_hop_only_when_final_varies_and_sets_cookie(tmp_path):
    # The OU listing redirects to /home/robots.txt. The final response
    # sets a cookie and varies by encoding, so must be checked again.
    private = {"Vary": "Accept-Encoding", "Set-Cookie": "private"}
    f, w, first = start(tmp_path, (301, REDIRECT, b""), (200, private, RULES), (200, {}, cdx()),
                        (200, private, b"User-agent: *\nAllow: /\n"), (200, {}, cdx()))
    assert first["cost"]["requests"] == 3 and "rules_saved" not in first["cost"]
    key = next(iter(w.http_memory.redirects))
    assert w.http_memory.redirects[key][-1] == "https://archive.example.org/home/robots.txt"
    assert not w.http_memory.rules
    f.now += 2
    second = w.tick()
    assert second["state"] == "complete" and second["cost"]["requests"] == 2
    assert "rules_saved" not in second["cost"] and "rules_from" not in second["cost"]
    assert w.http_memory.redirects[key][2] == f.now+18
    with database(f.central.path) as db:
        assert db.execute("SELECT requests FROM providers").fetchone()[0] == 5


@pytest.mark.parametrize("location", ["/robots-secret", "/x/robots.txt?session=123"])
def test_no_unrelated_path_or_query_stored_for_redirect(tmp_path, location):
    _, w, _ = start(tmp_path, (301, {"Location": location}, b""),
                     (200, {"Vary": "Accept-Encoding"}, RULES), (200, {}, cdx()))
    assert not w.http_memory.rules and not w.http_memory.redirects


def test_short_lived_rules_reread_and_denial_enforced_under_fresh_redirect(tmp_path):
    f, w, first = start(tmp_path, (301, REDIRECT, b""),
                        (200, {"Cache-Control": "max-age=1"}, b"User-agent: *\nAllow: /\n"),
                        (200, {}, cdx()), (200, {}, RULES))
    assert first["cost"]["rules_saved"]["until"] == f.now + 1
    f.now += 2
    second = w.tick()
    assert second["reason"] == "robots_denied" and second["cost"]["requests"] == 1
    assert not w.http_memory.rules and "rules_from" not in second["cost"]


def test_temporary_redirect_confers_no_reusable_route_even_when_final_is_private(tmp_path):
    f, w, _ = start(tmp_path, (302, REDIRECT, b""), (200, {"Set-Cookie": "private"}, RULES),
                     (200, {}, cdx()), (404, {}, b""), (200, {}, cdx()))
    assert not w.http_memory.redirects
    f.now += 1
    assert w.tick()["cost"]["requests"] == 2
