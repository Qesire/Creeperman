from itertools import product

from creeperman.core import url_host
from creeperman.sources import _cdxj_host


def outcome(parser, url):
    try:
        return parser(url)
    except (ValueError, TypeError, AttributeError) as exc:
        return type(exc), str(exc)


def test_index_url_fast_path_matches_normal_url_identity_and_quarantine():
    schemes = ["http://", "https://", "HTTP://", "http:/", "\x00http://", " ftp://", "ftp://", ""]
    max_host = ".".join(["a" * 63] * 3 + ["b" * 61])
    assert len(max_host) == 253
    assert _cdxj_host("http://" + max_host + ".") == max_host
    authorities = [
        "WWW.Example.org", "www.org", "www.org.", "example.org.", "example.org..",
        "127.0.0.1.", "", "1", "bad--.org", "a.b",
        "a" * 64 + ".org", max_host, max_host + ".", max_host + "..",
        max_host + "b", max_host + "b.", "a。b.com", "host\uff0f.org",
        "example.org:0", "example.org:65535", "example.org:65536", "example.org:no",
        "example.org:", "example.org:-1", "example.org:８０", "@host.org",
        "user:p@host.org", "user:@host.org", ":p@host.org", "%40host.org",
        "host.org%2F", "host.org\\more", "host.org\\@other.org", "[::1]", "[::1",
        "host\t.org", "host\r.org", "host\n.org", "host.org\x00", "\tHTTPS://host.org",
    ]
    paths = [
        "", "/", "?page", "#1", "//user:pass@tail", "/\t/foo", "/[bad", "/\uff0f",
        "/漢字", "?q=漢字", "#漢字", "/\\invalid", "\r", "\n", "\t", " with spaces",
    ]
    for scheme, authority, path in product(schemes, authorities, paths):
        url = scheme + authority + path
        assert outcome(_cdxj_host, url) == outcome(url_host, url), repr(url)
    for invalid in [None, 22, {}, []]:
        assert outcome(_cdxj_host, invalid) == outcome(url_host, invalid)
