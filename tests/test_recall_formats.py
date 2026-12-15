"""Synthetic monthly archives. All offsets refer to bytes, including the separators."""
import gzip
import hashlib
import json

import pytest

from creeperman.recall_mbox import extract_month


IETF = "https://www.ietf.org/ietf-ftp/ietf-mail-archive/ietf/1999-04"
BALABIT = "https://lists.balabit.hu/pipermail/syslog-ng/1999-April.txt.gz"
GCC = "https://gcc.gnu.org/pipermail/gcc/1999-April.txt.gz"
DELIM = b"\x01\x01\x01\x01\n"
ENVELOPE = b"From sender@example.invalid Thu Apr  1 12:00:00 1999\n"
SPECIAL = b"From sender@example.invalid 1 Apr 1999 12:00:00 +0200\n"
STAMP = b"Thu, 1 Apr 1999 14:23:45 +0200"
HEADERS = b"Subject: ignored.example.org\n\n"
BODY = "前言 https://WWW.Mixed.Example.Org/hidden?private=1\n".encode("utf-8")


def message(fmt, body=BODY, date=STAMP):
    headers = b"" if date is None else b"Date: " + date + b"\n"
    data = headers + HEADERS + body
    return DELIM + data + DELIM if fmt == "mmdf" else ENVELOPE + data


def assert_ranges(batch, url, original, plaintext):
    digest = hashlib.sha256(original).hexdigest()
    assert batch["sha256"] == digest
    assert batch["unique"] == batch["verified_ranges"] == len(batch["records"])
    for row in batch["records"]:
        assert row["sha256"] == digest
        assert row["source_url"] == url
        assert row["year"] == row["header_year"] == 1999
        assert row["date"] == "1999-04-01T14:23:45+02:00"
        assert plaintext[row["date_offset"]:].startswith(STAMP)
        assert plaintext[row["byte_offset"]:row["byte_end"]] == row["raw_hostname"].encode()
        assert row["year_evidence_for_target"] is False
    serialized = json.dumps(batch).lower()
    for private in ("sender@", "ignored.example.org", "hidden", "private=1"):
        assert private not in serialized


@pytest.mark.parametrize("suffix", ["", ".mail"])
@pytest.mark.parametrize("fmt", ["mmdf", "mbox"])
def test_ietf_plaintext_first_header_and_absolute_ranges(suffix, fmt):
    # A repeated hostname must point to its stronger, second occurrence.
    first = message(fmt, b"www.mixed.example.org\nsecond.example.org\n")
    raw = first + message(fmt)
    url = IETF + suffix
    batch = extract_month(url, raw, tlds={"org"})
    assert batch["format"] == fmt
    assert batch["messages"] == 2
    assert_ranges(batch, url, raw, raw)
    rows = {r["hostname"]: r for r in batch["records"]}
    assert set(rows) == {"www.mixed.example.org", "second.example.org"}
    for row in rows.values():
        assert row["source_family"] == "public_ietf_" + fmt
        assert "in plaintext" in row["locator"]
    second = rows["www.mixed.example.org"]
    assert second["role"] == "url_hostname"
    assert second["message_number"] == 2
    assert second["date_offset"] == raw.index(STAMP, len(first))
    assert second["byte_offset"] == raw.index(b"WWW.Mixed.Example.Org")
    assert rows["second.example.org"]["date_offset"] == first.index(STAMP)


@pytest.mark.parametrize("fmt", ["mmdf", "mbox"])
def test_ietf_no_date_from_body_envelope_or_adjacent_message(fmt):
    raw = message(fmt, b"Date: " + STAMP + b"\nbody.example.org\n", date=None)
    raw += message(fmt, b"wrong.example.org\n", date=b"Wed, 1 Apr 1998 12:00:00 +0200")
    raw += message(fmt, b"right.example.org\n")
    batch = extract_month(IETF, raw, tlds={"org"})
    assert [r["hostname"] for r in batch["records"]] == ["right.example.org"]
    assert batch["records"][0]["date_offset"] == raw.rindex(STAMP)


def test_balabit_day_first_separator_preserves_gzip_digest_and_header_date():
    plain = SPECIAL + b"Date: " + STAMP + b"\n" + HEADERS + BODY
    archive = gzip.compress(plain, mtime=0)
    batch = extract_month(BALABIT, archive, tlds={"org"})
    assert_ranges(batch, BALABIT, archive, plain)
    row, = batch["records"]
    assert row["hostname"] == "www.mixed.example.org"
    assert row["byte_offset"] == plain.index(b"WWW.Mixed.Example.Org")
    assert row["date_offset"] == plain.index(STAMP)
    assert "after gzip" in row["locator"]
    wrong = plain.replace(STAMP, b"Wed, 1 Apr 1998 14:23:45 +0200")
    assert not extract_month(BALABIT, gzip.compress(wrong))["records"]


@pytest.mark.parametrize("url", [IETF, IETF + ".mail", GCC])
def test_day_first_separator_is_specific_to_balabit(url):
    plain = SPECIAL + b"Date: " + STAMP + b"\n" + HEADERS + BODY
    with pytest.raises(ValueError):
        extract_month(url, gzip.compress(plain) if url == GCC else plain)


@pytest.mark.parametrize("suffix", [".mail?x=1", ".gz", "/", ".mail/other"])
def test_ietf_archive_name_must_match_exactly(suffix):
    with pytest.raises(ValueError):
        extract_month(IETF + suffix, message("mbox"))



@pytest.mark.parametrize("fmt", ["mmdf", "mbox"])
def test_ietf_two_dated_years_do_not_collide(fmt):
    from creeperman.recall_mbox import get

    raw = message(fmt) + message(fmt, date=b"Wed, 1 Apr 1998 12:00:00 +0200")
    raw += message(fmt, date=b"1 Apr 2098 12:00:00 +0200")
    batch, status = get(IETF, fetch=lambda _: (200, raw), tlds={"org"}, allow_mixed_ietf=True)
    assert status == 200
    rows = {r["year"]: r for r in batch["records"]}
    assert len(batch["records"]) == 2 and set(rows) == {1998, 1999}
    old = rows[1998]
    assert old["archive_year"] == 1999 and old["header_year"] == 1998
    assert old["flags"] == ["message_year_differs_from_container"]
    assert raw[old["date_offset"]:].startswith(b"Wed, 1 Apr 1998")
    assert batch["stats"]["mixed_year_header"] == batch["stats"]["date_not_archive_year"] == 1
    assert "archive_year" not in rows[1999]


def test_gnupg_migration_bound_to_date_list_and_envelope():
    url = "https://lists.gnupg.org/pipermail/gnupg-devel/1999-April.txt.gz"
    src = message("mbox", date=b"Tue, 7 Oct 2003 01:02:03 +0000")
    def collect(raw=src, where=url, **kwargs):
        return extract_month(where, gzip.compress(raw), tlds={"org"}, allow_mixed_ietf=True, **kwargs)["records"]
    row, = collect()
    assert row["header_year"] == 2003 and row["year"] == 1999
    assert row["header_date"].startswith("2003-10-07") and row["field_date"] == "1999-04"
    assert src[row["header_offset"]:].startswith(b"Tue, 7 Oct")
    assert src[row["date_offset"]:].startswith(b"Thu Apr")
    assert "date_header_disagrees" in row["flags"] and "2003" in row["date_semantics"]
    assert not collect(use_envelope=False)
    assert not collect(src.replace(b"7 Oct", b"8 Oct"))
    assert not collect(where=url.replace("devel", "users"))
    assert not collect(where=url.replace("April", "May"))
    assert not collect(message("mbox", date=b"Wed, 1 Apr 1998 12:00:00 +0200"))


@pytest.mark.parametrize("url", [
    'https://mail.python.org/pipermail/python-list/2001-December.txt',
    'https://mail.python.org/pipermail/tutor/2001-December.txt',
    'https://mail.python.org/pipermail/python-dev/2001-December.txt',
    'https://mail.python.org/pipermail/python-announce-list/2001-December.txt',
    'https://mail.python.org/pipermail/db-sig/2001-December.txt',
    'https://mail.python.org/pipermail/distutils-sig/2001-December.txt',
    'https://mail.python.org/pipermail/doc-sig/2001-December.txt',
    'https://mail.python.org/pipermail/image-sig/2001-December.txt',
    'https://mail.python.org/pipermail/python-bugs-list/2001-December.txt',
    'https://mail.python.org/pipermail/python-checkins/2001-December.txt',
    'https://mail.python.org/pipermail/matrix-sig/2001-October.txt',
    'https://mail.python.org/pipermail/idle-dev/2001-December.txt',
    'https://mail.python.org/pipermail/pythonmac-sig/2001-December.txt',
    'https://mail.python.org/pipermail/python-win32/2001-December.txt',
    'https://mail.python.org/pipermail/cplusplus-sig/2001-December.txt',
    'https://mail.python.org/pipermail/meta-sig/2001-December.txt',
    'https://mail.python.org/pipermail/expat-discuss/2001-December.txt',
    'https://mail.python.org/pipermail/catalog-sig/2001-December.txt',
    'https://mail.python.org/pipermail/i18n-sig/2001-December.txt',
    'https://mail.python.org/pipermail/mailman-i18n/2001-December.txt',
    'https://mail.python.org/pipermail/python-crypto/2001-December.txt',
    'https://mail.python.org/pipermail/python-uk/2001-December.txt',
    'https://mail.python.org/pipermail/mailman-announce/2001-December.txt',
    'https://mail.python.org/pipermail/compiler-sig/2001-April.txt',
    'https://mail.python.org/pipermail/import-sig/2001-December.txt',
    'https://mail.python.org/pipermail/types-sig/2001-December.txt',
    'https://mail.python.org/pipermail/scipy-user/2001-December.txt',
    'https://mail.python.org/pipermail/numpy-discussion/2001-December.txt',
    'https://mail.python.org/pipermail/scipy-dev/2001-December.txt',
    'https://mail.python.org/pipermail/patches/2001-December.txt',
    'https://mail.python.org/pipermail/expat-checkins/2001-December.txt',
    'https://lists.isc.org/pipermail/inn-patches/2001-December.txt.gz',
    'https://lists.isc.org/pipermail/inn-committers/2001-December.txt.gz',
    'https://lists.isc.org/pipermail/dhcp-announce/2001-November.txt.gz',
    'https://lists.isc.org/pipermail/dhcp-hackers/2001-December.txt.gz',
])
def test_public_additional_month_boundaries(url):
    import re
    year = re.search(r"/(199[6-9]|200[01])-", url)[1].encode()
    data = message("mbox", date=STAMP.replace(b"1999", year))
    raw = gzip.compress(data) if url.endswith(".gz") else data
    r, = extract_month(url, raw, tlds={"org"})["records"]
    assert r["year"] == int(year) and r["source_url"] == url
    assert data[r["byte_offset"]:r["byte_end"]] == r["raw_hostname"].encode()
    with pytest.raises(ValueError):
        extract_month(url + "?page=1", raw, tlds={"org"})
