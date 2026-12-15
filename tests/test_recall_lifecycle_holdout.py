"""Independent, offline acceptance cases for the source-only OCR ledger."""
import hashlib
import json
import os
from pathlib import Path

import pytest

from creeperman.recall_lifecycle import SourceLedger


ITEM = "holdout-monthly-1998-02"
DATE = "1998-02-25"
BODY = "第七期\r\nM1sread.Example.ORG, office@Sub.Example.NET\r\n".encode()
INVALID = (ValueError, OSError, RuntimeError, TypeError)


def sha(blob):
    return hashlib.sha256(blob).hexdigest()


def issue(root, item=ITEM, *, body=BODY):
    """Make the two originals independently of any ledger serialization."""
    root.mkdir(exist_ok=True)
    filename = item + "_djvu.txt"
    document = {
        "metadata": {"identifier": item, "date": DATE},
        "files": [{"name": filename, "sha1": hashlib.sha1(body).hexdigest()}],
    }
    original = root / (item + ".ocr")
    catalog = root / (item + ".meta")
    original.write_bytes(body)
    catalog.write_bytes(json.dumps(document, indent=2).encode() + b"\n")
    meta = dict(edition=item, year=1998, field_date=DATE, source_file=filename,
                series="Holdout Monthly", sha256=sha(body),
                source_url=f"https://archive.org/download/{item}/{filename}",
                date_url=f"https://archive.org/metadata/{item}",
                date_sha256=sha(catalog.read_bytes()))
    rows = []
    for token, role in (("M1sread.Example.ORG", "literal_name"),
                        ("Sub.Example.NET", "address_domain_only")):
        pos = body.index(token.encode())
        rows.append(dict(meta, hostname=token.lower(), raw_token=token, byte_offset=pos,
                         role=role, locator=f"{filename}:byte:{pos}"))
    return original, catalog, meta, rows


def check_rows(ledger, expected):
    actual = list(ledger.rows())
    assert len(actual) == len(expected)
    for row in expected:
        assert sum(all(got.get(k) == v for k, v in row.items()) for got in actual) == 1


def test_holdout_reopen_preserves_byte_exact_ocr_and_address_domain(tmp_path):
    original, catalog, meta, rows = issue(tmp_path)
    assert rows[0]["byte_offset"] != BODY.decode().index(rows[0]["raw_token"])
    expected = [dict(r) for r in rows]
    with SourceLedger(tmp_path) as ledger:
        assert not ledger.has(ITEM)
        ledger.commit(ITEM, meta, rows)
        assert ledger.has(ITEM)
        assert not original.exists() and not catalog.exists()
    with SourceLedger(tmp_path) as reopened:
        assert reopened.has(ITEM)
        check_rows(reopened, expected)
        reopened.release(ITEM)
        reopened.release(ITEM)
        check_rows(reopened, expected)


def test_holdout_empty_batch_is_a_durable_completed_item(tmp_path):
    original, catalog, meta, _ = issue(tmp_path)
    with SourceLedger(tmp_path) as ledger:
        ledger.commit(ITEM, meta, [])
        assert not original.exists() and not catalog.exists()
    with SourceLedger(tmp_path) as ledger:
        assert ledger.has(ITEM)
        check_rows(ledger, [])


@pytest.mark.parametrize("field,value", [
    ("source_url", ""), ("date_url", ""), ("sha256", "f" * 64),
    ("date_sha256", "0" * 64), ("year", 1999), ("field_date", "1998-03-25"),
    ("edition", "another-edition"), ("source_file", "../not-the-source.txt"),
])
def test_holdout_even_empty_batches_require_bound_source(tmp_path, field, value):
    original, catalog, meta, _ = issue(tmp_path)
    snapshot = original.read_bytes(), catalog.read_bytes()
    meta[field] = value
    with SourceLedger(tmp_path) as ledger:
        with pytest.raises(INVALID):
            ledger.commit(ITEM, meta, [])
        assert not ledger.has(ITEM)
        check_rows(ledger, [])
    assert (original.read_bytes(), catalog.read_bytes()) == snapshot


@pytest.mark.parametrize("problem", ["id", "date", "file", "sha1"])
def test_holdout_rehashed_wrong_catalog_is_still_wrong(tmp_path, problem):
    original, catalog, meta, _ = issue(tmp_path)
    data = json.loads(catalog.read_bytes())
    if problem == "id":
        data["metadata"]["identifier"] = ITEM + "-other"
    elif problem == "date":
        data["metadata"]["date"] = "1998-03-25"
    elif problem == "file":
        data["files"][0]["name"] = "another_djvu.txt"
    else:
        data["files"][0]["sha1"] = hashlib.sha1(BODY + b"!").hexdigest()
    blob = json.dumps(data).encode()
    catalog.write_bytes(blob)
    meta["date_sha256"] = sha(blob)
    with SourceLedger(tmp_path) as ledger:
        with pytest.raises(INVALID):
            ledger.commit(ITEM, meta, [])
        assert not ledger.has(ITEM)
    assert original.read_bytes() == BODY and catalog.read_bytes() == blob


@pytest.mark.parametrize("problem", [
    "negative", "character_position", "past_end", "locator", "token", "hostname",
    "source_url", "date_sha256", "sha256", "year",
])
def test_holdout_late_invalid_row_rolls_back_then_valid_retry(tmp_path, problem):
    original, catalog, meta, rows = issue(tmp_path)
    bad = dict(rows[-1])
    if problem in {"negative", "character_position", "past_end"}:
        bad["byte_offset"] = {"negative": -1, "past_end": len(BODY),
                              "character_position": BODY.decode().index(bad["raw_token"])}[problem]
        bad["locator"] = f"{meta['source_file']}:byte:{bad['byte_offset']}"
    else:
        key = "raw_token" if problem == "token" else problem
        bad[key] = {"locator": rows[0]["locator"], "token": "Other.Example.NET",
                    "hostname": "other.example.net", "source_url": "",
                    "date_sha256": "a" * 64, "sha256": "b" * 64, "year": 1999}[problem]
    with SourceLedger(tmp_path) as ledger:
        with pytest.raises(INVALID):
            ledger.commit(ITEM, meta, [rows[0], bad])
        assert not ledger.has(ITEM)
        check_rows(ledger, [])
        assert original.read_bytes() == BODY and sha(catalog.read_bytes()) == meta["date_sha256"]
    with SourceLedger(tmp_path) as ledger:
        ledger.commit(ITEM, meta, rows)
        check_rows(ledger, rows)


@pytest.mark.parametrize("which", [0, 1])
def test_holdout_missing_or_changed_original_keeps_remaining_bytes(tmp_path, which):
    original, catalog, meta, rows = issue(tmp_path)
    target, other = (original, catalog)[which], (original, catalog)[1 - which]
    untouched = other.read_bytes()
    previous = target.read_bytes()
    target.unlink()
    with SourceLedger(tmp_path) as ledger:
        with pytest.raises(INVALID):
            ledger.commit(ITEM, meta, rows)
        assert other.read_bytes() == untouched
        target.write_bytes(previous + b" ")
        with pytest.raises(INVALID):
            ledger.commit(ITEM, meta, rows)
        assert not ledger.has(ITEM)
        assert target.read_bytes() == previous + b" " and other.read_bytes() == untouched


def test_holdout_same_host_year_distinct_sources_do_not_erase_provenance(tmp_path):
    expected = []
    with SourceLedger(tmp_path) as ledger:
        for name in [ITEM, ITEM + "-supplement"]:
            _, _, meta, rows = issue(tmp_path, name)
            expected.extend(dict(r) for r in rows)
            ledger.commit(name, meta, rows)
        check_rows(ledger, expected)


def test_holdout_changed_replacement_is_not_disposed_or_committed(tmp_path):
    _, _, meta, rows = issue(tmp_path)
    expected = [dict(r) for r in rows]
    with SourceLedger(tmp_path) as ledger:
        ledger.commit(ITEM, meta, rows)
    replacement = b"new material\r\n" + BODY
    original, catalog, changed, new_rows = issue(tmp_path, body=replacement)
    saved = catalog.read_bytes()
    with SourceLedger(tmp_path) as ledger:
        for operation in (lambda: ledger.release(ITEM),
                          lambda: ledger.commit(ITEM, changed, new_rows)):
            with pytest.raises(INVALID):
                operation()
            assert original.read_bytes() == replacement and catalog.read_bytes() == saved
            check_rows(ledger, expected)


@pytest.mark.parametrize("which", [0, 1])
def test_holdout_symlink_even_to_matching_bytes_must_not_be_consumed(tmp_path, which):
    root = tmp_path / "vault"
    original, catalog, meta, rows = issue(root)
    outside = tmp_path / "separate-file"
    selected = (original, catalog)[which]
    selected.rename(outside)
    saved = outside.read_bytes()
    try:
        selected.symlink_to(outside)
    except (NotImplementedError, OSError) as exc:
        pytest.skip(f"filesystem lacks symlink privileges: {exc}")
    with SourceLedger(root) as ledger:
        with pytest.raises(INVALID):
            ledger.commit(ITEM, meta, rows)
        assert not ledger.has(ITEM)
        assert selected.is_symlink() and outside.read_bytes() == saved
        assert original.exists() and catalog.exists()


@pytest.mark.parametrize("escape", ["../escape", "absolute"])
def test_holdout_path_escape_never_consumes_external_files(tmp_path, escape):
    root = tmp_path / "vault"
    root.mkdir()
    original, catalog, meta, rows = issue(tmp_path, "escape")
    before = original.read_bytes(), catalog.read_bytes()
    item = str(tmp_path / "escape") if escape == "absolute" else escape
    with SourceLedger(root) as ledger:
        with pytest.raises(INVALID):
            ledger.commit(item, meta, rows)
        with pytest.raises(INVALID):
            ledger.release(item)
        check_rows(ledger, [])
    assert before == (original.read_bytes(), catalog.read_bytes())


def test_holdout_unlink_failure_keeps_a_recoverable_committed_batch(tmp_path, monkeypatch):
    original, catalog, meta, rows = issue(tmp_path)
    expected = [dict(r) for r in rows]
    old_unlink, old_remove = os.unlink, os.remove
    failures = []

    def intercept(real):
        def guarded(path, *args, **kwargs):
            if Path(os.fsdecode(path)).name in {original.name, catalog.name}:
                failures.append(True)
                raise PermissionError("simulated interruption during disposal")
            return real(path, *args, **kwargs)
        return guarded

    with SourceLedger(tmp_path) as ledger:
        with monkeypatch.context() as m:
            m.setattr(os, "unlink", intercept(old_unlink))
            m.setattr(os, "remove", intercept(old_remove))
            try:
                ledger.commit(ITEM, meta, rows)
            except (OSError, RuntimeError):
                pass
        assert ledger.has(ITEM)
        check_rows(ledger, expected)
        if failures:
            assert original.exists() or catalog.exists()
    with SourceLedger(tmp_path) as ledger:
        ledger.release(ITEM)
        ledger.release(ITEM)
        assert not original.exists() and not catalog.exists()
        check_rows(ledger, expected)
