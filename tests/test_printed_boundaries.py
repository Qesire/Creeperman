from copy import deepcopy

import pytest

pytest.importorskip("zstandard")
from d140_document_support import Documents
from test_d140_periodical_lists import FIELD
from test_d140_printed_sites import _context, _packet, _records
from creeperman import source_review
from creeperman.d140 import edition_awards, native, printed_sites
from creeperman.d140.common import sha


@pytest.fixture(autouse=True)
def submit_original_v3(monkeypatch):
    """Keep the historical nested tokens that V4 filters at extraction time."""
    submit, version = Documents.submit, native.version

    def original(fleet, *args, **kwargs):
        with monkeypatch.context() as ctx:
            ctx.setattr(native, "version", lambda fmt: native.EDITION_V3 if fmt == "periodical" else version(fmt))
            return submit(fleet, *args, **kwargs)

    monkeypatch.setattr(Documents, "submit", original)


def test_printed_approval_checks_the_enclosing_uri_even_if_not_selected(tmp_path):
    column = FIELD.replace("Test.", "Ä ftp://www.store.org/files").encode()
    text = b"Web: www2.real.org\nhttps://legit.org/files/www.backup.org/data.gz\n" + column
    settings, inbox, item, body, _ = _packet(tmp_path, text)
    rows = dict(_records(item))
    records = [r for _, _, r in rows.values()]
    blocked = {body.index(b"www.backup.org"), body.index(b"www.store.org")}
    assert printed_sites.embedded_offsets(item["task"], records) == blocked
    assert printed_sites.embedded_offsets(item["task"], records, body=body) == blocked
    assert "ftp://" in rows["www.acme.com"][2]["ocr"]["entry_context"]
    prior = {(1999, "legit.org"), (1999, "www.acme.com")}
    frozen = sha(inbox.root / "authority/frozen.json")
    with _context(settings, inbox) as context:
        plan = printed_sites.compile_plan(item, context, frozen, prior)
        decision, = edition_awards.decisions(item, plan, context, frozen)
        assert (decision["hostname"], decision["year"]) == ("www2.real.org", 1999)
        # An old or hand-picked plan can contain just the false inner row.
        for host in ("www.backup.org", "www.store.org"):
            line, digest, record = rows[host]
            legacy = deepcopy(plan)
            legacy["entries"] = [dict(selector=source_review.directory_entry_selector(record),
                                      witness=printed_sites.witness(item["task"], record),
                                      line=line, row_sha256=digest)]
            with pytest.raises(ValueError, match="embedded in another URI"):
                edition_awards.decisions(item, legacy, context, frozen)


def test_ftp_requires_actual_prefix_and_suppresses_only_that_occurrence(tmp_path):
    text = (b"FTP://www.store.org/files\nwww.real.org\n"
            b"https://other.org/?path=www.embedded.org\n"
            b"https://www.actual.org/files/www.extra.org\nwww.extra.org\n")
    _, _, item, body, _ = _packet(tmp_path, text)
    rows = dict(_records(item))
    records = [r for _, _, r in rows.values()]
    task = item["task"]
    start = body.index(b"www.extra.org")
    assert printed_sites.embedded_offsets(task, records) == {start}
    # Prefix and query text were discarded by this historical parser. Only
    # the same retained original can demonstrate those additional conflicts.
    expected = {start, body.index(b"www.store.org"), body.index(b"www.embedded.org")}
    assert printed_sites.embedded_offsets(task, records, body=body) == expected
    assert body.rindex(b"www.extra.org") not in expected
    with pytest.raises(ValueError, match="wrong original OCR"):
        printed_sites.embedded_offsets(task, records, body=body.replace(b"FTP:", b"Web:"))
    for field, value in [("sha256", "f" * 64), ("source_file", "elsewhere.txt")]:
        foreign = deepcopy(records)
        for r in foreign:
            if r["hostname"] == "www.actual.org":
                r["ocr"][field] = value
        assert not printed_sites.embedded_offsets(task, foreign)
