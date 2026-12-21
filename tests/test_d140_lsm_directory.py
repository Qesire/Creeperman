import gzip
import hashlib
from datetime import date

import pytest

from creeperman.d140.lsm_directory import ARCHIVE, read_edition, revision, named_entries


def test_typed_distribution_site_and_offsets_not_free_text(tmp_path):
    body = (b"Begin3\r\nTitle: Kit\r\nEntered-date: 28JUL99\r\nDescription: http://other.org/\r\n"
            b"Primary-site: ftp://ftp.site.com/ http://www.site.com/\r\n"
            b"Alternate-site: https://software.org/index.html\r\n"
            b"Original-site: http://site.org:8080/d.zip\r\n"
            b"Author: http://name.com/\r\nEnd\r\n"
            b"Begin3\nTitle: Other\nEntered-Date: 08/09/98\nPrimary-site: http://user@site.org/\nEnd\n")
    file = tmp_path / "LSM.1999-08-29.gz"
    file.write_bytes(gzip.compress(body))
    index = tmp_path/"index.html"
    index.write_bytes(b'<a href="LSM.1999-08-29.gz">archive</a>')
    digest = lambda raw: hashlib.sha256(raw).hexdigest()
    args = dict(url=ARCHIVE+file.name, original=dict(bytes=file.stat().st_size, sha256=digest(file.read_bytes())),
                catalog_sha256=digest(index.read_bytes()), expanded=len(body))
    entries = list(read_edition(file, index, **args))
    assert [e["hostname"] for e in entries] == ["software.org", "site.org"]
    for item in entries:
        assert item["entry_sha256"] == digest(body[item["start"]:item["end"]])
        assert body[item["url_offset"]:].startswith(item["original_url"].encode())
    for k, value in (("url", ARCHIVE+"current.gz"), ("catalog_sha256", "0"*64), ("expanded", 1)):
        with pytest.raises(ValueError):
            list(read_edition(file, index, **{**args, k:value}))
    file.write_bytes(gzip.compress(body + b" "))
    with pytest.raises(ValueError):
        list(read_edition(file, index, **args))


def test_ambiguous_or_stale_revision_is_not_an_observation_year():
    assert not revision("1/4/99")
    assert revision("06/06/01") == date(2001, 6, 6)
    assert revision("July 18, 2001") == date(2001, 7, 18)
    assert not list(named_entries(b"Title: X\nEntered-date: 07JAN99\nPrimary-site: http://example.org\nEnd",
                                  date(1999, 7, 3)))
    text = b"Begin3\nTitle: D\nEntered-date: 07JAN99\nPrimary-site: http://example.org\nEnd"
    entry, = named_entries(text, date(2001, 8, 1))
    assert entry["edition"] != entry["revision"] and "year" not in entry
