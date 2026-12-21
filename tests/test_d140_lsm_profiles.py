"""Replay LSM v2 at the entry, parser and operator boundaries."""
import gzip
import hashlib
from datetime import date

import pytest

from creeperman import source_review
from creeperman.d140 import directory_bot, edition_awards, lsm_directory as ls
from creeperman.d140.common import fingerprint
from creeperman.source_text import literal_rows


URL = ls.ARCHIVE + "LSM.2001-12-01.gz"


def sha(data):
    return hashlib.sha256(data).hexdigest()


def entry(entered=b"12/10/99", role=b"Home-page", link=b"http://host.org/path"):
    return b"Begin3\r\nTitle: Caf\xe9\r\nEntered-date: " + entered + b"\r\n" + role + b": " + link + b"\r\nEnd"


def decisions(body, *, bound=None, counts=None):
    return list(ls.site_decisions(body, source_url=URL, input_sha256=sha(gzip.compress(body, mtime=0)),
                                  catalog_sha256="c"*64, catalog_date=bound, counts=counts))


@pytest.mark.parametrize("text,edition", [
    ("1/4/99", "1999"), ("06/06/01", "2001-06-06"), ("07/28/1997", "1997-07-28"),
    ("Tue Feb 29 16:07:18 PST 2000", "2000-02-29"), ("Sep98", "1998-09"),
    ("23rd March 1997", "1997-03-23"), ("15th December 1999", "1999-12-15"),
    ("Thu 14 Dec 2000 07:47:36 PM EET", "2000-12-14"), ("01-11-01", "2001"),
    ("2000-01", "2000-01"), ("Jun 1998", "1998-06"), ("1996", "1996"),
    ("1998 Oct 04.", "1998-10-04"), ("00-Apr-00", "2000-04"), ("1998 Mar", "1998-03"),
    ("23.11.1999 (11/23/1999)", "1999-11-23"), ("990314", "1999-03-14"),
    ("052598", "1998-05-25"), ("20010118", "2001-01-18"), ("01 DEC 97", "1997-12-01"),
    ("$Date: 1998/08/12 11:46:58 $", "1998-08-12"),
    ("Thu Aug 26 15:28:42 EEST 1999", "1999-08-26"), ("1999-11-14 version 3.0", "1999-11-14"),
])
def test_revision_precision(text, edition):
    assert ls.revision_year(text) == int(edition[:4])
    item, = decisions(entry(text.encode()))
    w = item["witness"]
    assert w["edition"] == edition and w["entered"] == text
    assert w["date_precision"] == {4: "year", 7: "month", 10: "day"}[len(edition)]
    assert item["year"] == int(edition[:4])


@pytest.mark.parametrize("text", ["1995", "2002", "1997-02-29", "1998-14", "31/02/99", "", "1999/2000",
                                  "1998-08-29 (1999-08-29)", "LSM.2001-01-01.gz", "010204", "070301",
                                  "30APR101", "April 01", "31-Nov-2001", "maybe 1998", "1999-01-01 - 2000"])
def test_unresolved_dates_never_inherit_archive_year(text):
    assert ls.revision_year(text) is None
    assert not decisions(entry(text.encode()), bound=date(2001, 12, 1))


def test_field_scope_absolute_offsets_and_legacy_replay():
    body = (entry(b"11/04/99", b"Original-Site", b"ftp://ftp.mirror.org/ http://mirror.org/") +
            entry(b"April 1997", b"Primary-site", b"sunsite.unc.edu\r\n   https://web.example.org:8443/foo") +
            b"\r\n" + entry(b"15th December 1999", b"Web Page", b"<URL:http://Host.org/>"))
    items = decisions(body)
    assert [(d["year"], d["selector"]["hostname"]) for d in items] == [
        (1999, "mirror.org"), (1997, "web.example.org"), (1999, "host.org")]
    assert items[0]["witness"]["date_alternatives"] == ["1999-04-11", "1999-11-04"]
    for item in items:
        w = item["witness"]
        assert w["listing"] == "Café" and w["entry_sha256"] == sha(body[w["start"]:w["end"]])
        assert body[w["field_offset"]:].lower().startswith(w["field"].encode())
        assert body[w["date_field_offset"]:].startswith(b"Entered-date:")
        assert body[w["url_offset"]:].startswith(w["original_url"].encode())
        assert item["selector"]["position"] == ["character", w["url_offset"]]
    assert ls.revision("11/04/99") is None


@pytest.mark.parametrize("field,url", [
    ("Author", "http://personal.org/"), ("Maintained-by", "http://example.org/"),
    ("Description", "text\r\n  URL: http://example.org/"), ("Keywords", "http://www.key.org"),
    ("Primary-site", "ftp://ftp.example.org/"), ("Original-site", "http://me@example.org/"),
    ("Primary-site", "support: http://example.org"), ("Web-site", "www.addr.com"),
    ("Primary-site", "not available at http://one.org http://two.org"),
    ("Alternate-site", "ftp://ftp.example.org/x\r\n  Description: http://x.example.org"),
    ("Alternate-site", "ftp://ftp.example.org/x\r\n  other words http://x.example.org"),
    ("Homepage", "ftp://ftp.example.org/site?at=http://website.org/"),
])
def test_no_ftp_host_free_prose_or_invented_scheme(field, url):
    body = entry(role=field.encode(), link=url.encode())
    assert not decisions(body)
    assert not list(ls.site_observations(body, source_url=URL))


def test_duplicate_dates_and_unfinished_records():
    bad = entry(b"15MAR99\r\nEntered-date: 15MAR98")
    ok = entry(b"15MAR98\r\nEntered-date: 01APR98")
    partial = entry()[:-3]
    multiple_titles = entry().replace(b"Title: ", b"Title: Extra\r\nTitle: ")
    counts = {}
    item, = decisions(b"\r\n".join([partial, bad, multiple_titles, ok]), counts=counts)
    assert item["year"] == 1998 and item["witness"]["edition"] == "1998"
    assert len(item["witness"]["date_fields"]) == 2
    assert counts["conflicting_years"] == counts["missing_or_multiple_titles"] == 1
    assert not decisions(partial)


def test_manifest_is_only_a_veto_and_never_a_date_source(tmp_path):
    body = b"\n".join([entry(b"1999"), entry(b""), entry(b"2001-11-03"), entry(b"010204")])
    file = tmp_path / URL.split("/")[-1]
    file.write_bytes(gzip.compress(body))
    index = tmp_path / "index.html"
    listing = b'<tr><td><a href="LSM.2001-12-01.gz">x</a></td><td>2001-11-02 10:11</td></tr>'
    index.write_bytes(listing)
    args = dict(url=URL, original=dict(bytes=file.stat().st_size, sha256=sha(file.read_bytes())),
                catalog_sha256=sha(listing), expanded=len(body))
    item, = ls.read_site_decisions(file, index, **args)
    assert item["year"] == 1999 and item["witness"]["catalog_date"] == "2001-11-02"
    for k, value in (("url", URL + ".old"), ("catalog_sha256", "0"*64), ("expanded", len(body)-1)):
        with pytest.raises(ValueError):
            list(ls.read_site_decisions(file, index, **{**args, k: value}))
    index.write_bytes(listing + listing)
    with pytest.raises(ValueError):
        list(ls.read_site_decisions(file, index, **{**args, "catalog_sha256": sha(index.read_bytes())}))
    file.write_bytes(gzip.compress(body + b" "))
    with pytest.raises(ValueError):
        list(ls.read_site_decisions(file, index, **args))


def test_indented_archive_file_is_not_part_of_http_url():
    body = entry(link=b"http://host.org/\r\n                tiny-1.2.tar.gz")
    assert next(literal_rows(body.decode("latin1")))["extraction"]["status"] == "ambiguous"
    record, = ls.site_observations(body, source_url=URL)
    item, = decisions(body)
    at = body.index(b"http")
    assert source_review.directory_entry_selector(record) == item["selector"]
    assert record["extraction"]["fragments"] == [[at, at + len(b"http://host.org/")]]
    assert record["extraction"]["character_start"] == at
    assert not record["year_evidence_for_target"] and record["observed_year"] is None
    assert record["raw_reference"] == "http://host.org/"
    with pytest.raises(ValueError):
        list(ls.site_observations(body, source_url="https://example.org/LSM.2001-12-01.gz"))


def test_operator_adoption_and_exact_line_binding():
    body = entry()
    item, = decisions(body)
    record, = ls.site_observations(body, source_url=URL)
    positive, negative = fingerprint("good"), fingerprint("bad")
    authority, policy, result = fingerprint("authority"), fingerprint("policy"), fingerprint(item)
    release = directory_bot.freeze(ls.SITE_RECIPE, authority=authority, review=policy,
                                   reference=fingerprint("labels"), development=[fingerprint("train")],
                                   holdout=[positive, negative], checks=[
                                       dict(group=positive, input=sha(body), expected=result, actual=result),
                                       dict(group=negative, input=sha(b"ftp"), expected=None, actual=None)])
    packet = dict(batch=fingerprint("batch"), version=fingerprint("review"), parser=fingerprint("parser"),
                  authority=authority, policy=policy, freeze=fingerprint("freeze"), rule_version="test",
                  source=dict(source_url=URL, source_id="synthetic-lsm", data_kind="synthetic_fixture",
                              input=dict(sha256=item["witness"]["input_sha256"])),
                  rows=[[12, fingerprint(record), source_review.directory_entry_selector(record), "accepted"]])
    args = dict(approval=fingerprint(release), reviewer="fixture-reviewer")
    plan, = directory_bot.compile_plans([packet], [item], release, **args)
    assert plan["trial"] == "T6" and plan["spec"]["edition_year"] == 1999
    assert plan["entries"][0]["line"] == 12 and plan["entries"][0]["row_sha256"] == fingerprint(record)

    class Context:
        binding = {"id": authority}
        data_kind = "synthetic_fixture"
        rule_version = "test"
        policy_sha256 = policy

    assert len(edition_awards.validate(plan, Context(), packet["freeze"])) == 1
    for bad in ([], [packet, packet], [{**packet, "policy": "a"*64}]):
        with pytest.raises(ValueError):
            directory_bot.compile_plans(bad, [item], release, **args)
    with pytest.raises(ValueError):
        directory_bot.compile_plans([packet], [item, item], release, **args)
    packet["rows"][0][-1] = "ambiguous"
    with pytest.raises(ValueError):
        directory_bot.compile_plans([packet], [item], release, **args)
