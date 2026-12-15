"""Public historical archives with extensionless month and weekly gzip labels."""
import gzip
import hashlib
import json

import pytest

from creeperman import recall_mbox as m


def message(date):
    return (b"From private@example.invalid Sat Dec 30 01:00:00 2000\n"
            b"Date: " + date + b" 23:47:21 +0800\n"
            b"Subject: do.not.use.org\n\n"
            b"http://WWW.Sample.org/path\n")


@pytest.mark.parametrize("base", m.WEEKLY)
def test_iso_week_cross_year_distinct_keys(base):
    stamps = (b"26 Dec 1997", b"29 Dec 1997", b"1 Jan 1998", b"5 Jan 1998")
    data = b"".join(message(s) for s in stamps)
    blob = gzip.compress(data, mtime=0)
    url = base + "Week-of-Mon-19971229.txt.gz"
    batch = m.extract_month(url, blob)
    assert batch["stats"]["outside_archive_week_or_period"] == 2
    assert batch["sha256"] == hashlib.sha256(blob).hexdigest()
    assert [r["year"] for r in batch["records"]] == [1997, 1998]
    assert batch["records"][1]["archive_year"] == 1997
    for r in batch["records"]:
        assert r["archive_week"] == "1997-12-29"
        assert r["year"] == r["header_year"]
        assert data[r["byte_offset"]:r["byte_end"]] == b"WWW.Sample.org"
        assert data[r["date_offset"]:].startswith(stamps[r["message_number"] - 1])
    assert "private" not in json.dumps(batch)


def test_only_registered_week_and_covered_year():
    blob = gzip.compress(message(b"26 Oct 2000"))
    suffix = "Week-of-Mon-20001024.txt.gz"
    assert m.extract_month("https://lists.horde.org/archives/dev/" + suffix, blob)["unique"] == 1
    with pytest.raises(ValueError):
        m._source("https://lists.horde.org/archives/imp/" + suffix)
    assert m.extract_month(m.WEEKLY[0] + "Week-of-Mon-20011231.txt.gz",
                           gzip.compress(message(b"1 Jan 2002")))["unique"] == 0


@pytest.mark.parametrize("base", m.GNU)
def test_plain_numeric_month_bounded_and_strict(base):
    url = base + "2000-12"
    plain = message(b"31 Dec 2000") + message(b"1 Jan 2001")
    batch = m.extract_month(url, plain)
    assert batch["unique"] == 1 and batch["compression"] == "none"
    assert batch["records"][0]["date_offset"] == plain.index(b"31 Dec")
    assert batch["records"][0]["source_url"] == url
    assert m.download_limit(url) == m.MAX_CONTENT
    with pytest.raises(ValueError):
        m.extract_month(url, gzip.compress(plain))
    for bad in ["2000-13", "1995-01", "2002-01", "2000-09.mail", "2000-09?x", "2000-9"]:
        with pytest.raises(ValueError):
            m._source(base + bad)


def test_directory_formats_do_not_bleed_into_each_other():
    assert len(set(m.GNU)) == 29 and len(set(m.WEEKLY)) == 3
    for invalid in [m.WEEKLY[0] + "2000-01", m.GNU[0] + "Week-of-Mon-20001225.txt.gz",
                    m.WEEKLY[0] + "Week-of-Mon-20000230.txt.gz", "https://example.org/2000-01"]:
        with pytest.raises(ValueError):
            m._source(invalid)

