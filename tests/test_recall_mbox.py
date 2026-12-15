"""Offline holdout cases. No raw archive fixture needed on disk."""
import gzip
import hashlib
import json

import pytest

from creeperman import recall_mbox as m


URL = "https://gcc.gnu.org/pipermail/gcc/1998-February.txt.gz"
GRASS = "https://lists.osgeo.org/pipermail/grass-user/1998-February.txt.gz"


def message(text, date="Wed, 25 Feb 1998 10:02:03 +0000"):
    return ("From anonymous at mail.org Wed Feb 25 10:02:03 1998\r\n"
            "From: Secret Person <secret.name.com+private@Mail.Example.ORG>\r\n"
            f"Date: {date}\r\nSubject: hidden.invalid.org\r\n\r\n{text}\r\n").encode()


def test_offsets_privacy_and_strongest_role():
    data = message("前言 www.teSt.org test.com 8.in-addr.arpa\r\nprivate at Mail.Example.COM")
    data += message("From a sentence in the body\r\nhttps://WWW.Test.Org/private?q=secret")
    body = gzip.compress(data)
    batch = m.extract_month(URL, body)
    rows = {r["hostname"]: r for r in batch["records"]}
    assert batch["messages"] == 2 and batch["verified_ranges"] == 4
    assert {h: r["role"] for h, r in rows.items()} == {
        "mail.example.org": "sender_domain", "www.test.org": "url_hostname",
        "mail.example.com": "address_domain", "test.com": "literal_domain"}
    assert rows["www.test.org"]["message_number"] == 2
    assert rows["www.test.org"]["raw_hostname"] == "WWW.Test.Org"
    for row in rows.values():
        assert not row["year_evidence_for_target"]
        assert row["sha256"] == hashlib.sha256(body).hexdigest()
        assert data[row["byte_offset"]:row["byte_end"]] == row["raw_hostname"].encode()
        assert data[row["date_offset"]:].startswith(b"Wed, 25 Feb")
    serialized = json.dumps(batch).lower()
    for forbidden in ("secret", "private", "person", "@", "hidden.invalid", "anonymous"):
        assert forbidden not in serialized


def test_only_observed_migration_exception():
    body = gzip.compress(message("site.org", "Wed, 14 Nov 2007 14:03:15 +0000"))
    for u in (URL, GRASS.replace("February", "January")):
        assert not m.extract_month(u, body)["records"]
    assert not m.extract_month(GRASS, body, use_envelope=False)["records"]
    row = m.extract_month(GRASS, body)["records"][0]
    assert row["header_year"] == 2007 and row["year"] == 1998
    assert row["flags"] == ["date_header_disagrees"]
    assert gzip.decompress(body)[row["date_offset"]:].startswith(b"Wed Feb")


def test_missing_date_no_body_header_or_inferred_year():
    data = message("Date: Wed, 25 Feb 1998 10:00:00\nhost.org", "not dated")
    assert not m.extract_month(URL, gzip.compress(data))["records"]
    batch = m.extract_month(URL, gzip.compress(message("host.org", "1 Mar 1998 01:00 GMT")))
    assert all("header_month_differs" in r["flags"] for r in batch["records"])


@pytest.mark.parametrize("status", [403, 429, 503, 302, 404])
def test_pause_or_skip_never_retry(status):
    calls = []
    def fetch(url):
        calls.append(url)
        return status, b""
    assert m.get(URL, fetch=fetch, sleep=pytest.fail) == (None, status)
    assert calls == [URL]
    assert m.action(status) == ("pause" if status in {403, 429, 503} else "skip")


def test_transient_transport_retry_bounded():
    calls, delays = [], []
    def fetch(url):
        calls.append(url)
        if len(calls) == 1:
            raise TimeoutError
        if len(calls) == 2:
            return 502, b""
        return 200, gzip.compress(message("www.site.org"))
    batch, status = m.get(URL, True, fetch=fetch, attempts=3, sleep=delays.append)
    assert status == 200 and batch["unique"] == 2
    assert delays == [1, 2] and calls == [URL] * 3
    assert m.get(URL, fetch=lambda _: (500, b""), attempts=1) == (None, 500)


@pytest.mark.parametrize("url", [URL + "?secret=1", URL.replace("1998", "2008"),
                                 URL.replace("gcc.gnu.org", "not-archive.org")])
def test_no_other_destination(url):
    with pytest.raises(ValueError):
        m.get(url, fetch=pytest.fail)


def test_non_mbox_truncation_and_limit(monkeypatch):
    with pytest.raises(ValueError):
        m.extract_month(URL, gzip.compress(b"<html>error</html>"))
    body = gzip.compress(message("test.org"))
    with pytest.raises((EOFError, OSError)):
        m.extract_month(URL, body[:-6])
    monkeypatch.setattr(m, "MAX_CONTENT", 64)
    with pytest.raises(ValueError):
        m.extract_month(URL, body)


def test_catalogue_boundaries_are_exact():
    assert len(set(m.ARCHIVES)) == len(m.ARCHIVES) == 52
    assert len(set(m.PLAIN)) == len(m.PLAIN) == 35
    assert set(m.ARCHIVES).isdisjoint(m.PLAIN)
    for base in m.PLAIN:
        assert m._source(base + "1996-March.txt") == (base.split("/")[-2], 1996, 3)
        with pytest.raises(ValueError):
            m._source(base + "1996-March.txt.gz")
    for base in m.ARCHIVES:
        for year in (1996, 2001):
            family, parsed, month = m._source(base + str(year) + "-March.txt.gz")
            assert (family, parsed, month) == (base.split("/")[-2], year, 3)
        for suffix in ("1995-March.txt.gz", "2002-March.txt.gz", "1999-March.txt.gz?url=1",
                       "../another/1999-March.txt.gz", "1999-March.txt.gz/"):
            with pytest.raises(ValueError):
                m._source(base + suffix)


def test_grass_development_migration_only_when_archive_and_envelope_agree():
    url = GRASS.replace("grass-user", "grass-dev")
    raw = message("site.org", "Wed Nov 14 12:00:00 2007")
    archive = gzip.compress(raw)
    row = m.extract_month(url, archive)["records"][0]
    assert row["year"] == 1998 and row["field_date"] == "1998-02"
    assert row["date_precision"] == "archive_month" and row["header_date"].startswith("2007-11-14")
    assert raw[row["header_offset"]:].startswith(b"Wed Nov 14")
    assert raw[row["date_offset"]:].startswith(b"Wed Feb")
    assert row["flags"] == ["date_header_disagrees"]
    assert not m.extract_month(url, archive, use_envelope=False)["records"]
    assert not m.extract_month(url.replace("February", "January"), archive)["records"]
    assert not m.extract_month(url.replace("grass-dev", "proj"), archive)["records"]
    assert not m.extract_month(url, gzip.compress(raw.replace(b"Nov 14", b"Nov 15")))["records"]


def test_declared_size_applies_to_actual_transport(monkeypatch):
    monkeypatch.setattr(m, "MAX_ARCHIVE", 32)
    monkeypatch.setattr(m, "MAX_CONTENT", 1024)
    plain = "https://www.ietf.org/ietf-ftp/ietf-mail-archive/ietf/1998-02.mail"
    data = message("example.org")
    assert 32 < len(data) < 1024 and m.extract_month(plain, data)["unique"]
    with pytest.raises(ValueError):
        m.extract_month(plain, data * 10)
    with pytest.raises(ValueError):
        m.extract_month(URL, gzip.compress(data))


def test_exact_timezone_crossing_keeps_local_message_year():
    url = "https://lists.balabit.hu/pipermail/syslog-ng/1997-December.txt.gz"
    raw = b"From example 1 Jan 1998 05:21:50 +0800\nDate: Thu, 1 Jan 1998 05:21:50 +0800\n\nexample.org\n"
    row, = m.extract_month(url, gzip.compress(raw))["records"]
    assert row["year"] == 1998 and row["archive_year"] == 1997 and "utc_month_boundary" in row["flags"]
    assert not m.extract_month(url, gzip.compress(raw.replace(b"+0800", b"+0000")))["records"]
    assert not m.extract_month(url, gzip.compress(raw.replace(b"+0800", b"")))["records"]


def test_literal_url_kept_instead_of_ftp_without_inventing_path():
    data = message("ftp://www.example.org/files/ http://www.example.org/libgxx/ ")
    data += message("http://www.example.org/?private=1 http://other.example.org/~someone/ ")
    rows = {r["hostname"]: r for r in m.extract_month(URL, gzip.compress(data))["records"]}
    row = rows["www.example.org"]
    assert row["literal_url"] == "http://www.example.org/libgxx/"
    assert data.startswith(row["literal_url"].encode(),row["url_offset"])
    assert not row["year_evidence_for_target"]
    assert "literal_url" not in rows["other.example.org"]
    assert "private" not in json.dumps(rows)

