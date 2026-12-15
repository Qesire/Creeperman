"""Exercise the saved registry adapter without any live network dependency."""
import gzip
import hashlib
import importlib.util
import json
from pathlib import Path

import pytest

from creeperman.core import bit, canonical

spec = importlib.util.spec_from_file_location("fi", Path(__file__).resolve().parents[1] / "scripts/recall_fi_register.py")
fi = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fi)


def archive(p, first="one", second="two", *, date="1997-01-01T00:15:00+02:00", count=2):
    urls = [fi.START, fi.START + "&%24skip=1"]
    records = []
    for i, label in enumerate((first, second)):
        name = f"{i:04}.json"
        page = {"@odata.count": count, "value": [{"Name": label, "GrantDate": date}]}
        if not i:
            page["@odata.nextLink"] = urls[1]
        b = canonical(page)
        (p/name).write_bytes(b)
        records.append(dict(page=name, url=urls[i], sha256=hashlib.sha256(b).hexdigest(), count=1))
    (p/"sources.json").write_bytes(canonical(records))


def test_only_local_grant_year_and_raw_field_preserved(tmp_path):
    archive(tmp_path, first="ONE")
    rows = fi.read_source(tmp_path)
    assert [x["year"] for x in rows] == [1997, 1997]
    masks = {"one.fi": bit(1996) | bit(1998), "two.fi": bit(1997)}
    inbox = tmp_path/"inbox"
    result = fi.emit(rows, masks, inbox)
    assert result["outside_baseline"] == 1
    assert fi.emit(rows, masks, inbox) == result
    f, = inbox.iterdir()
    record = json.loads(gzip.decompress(f.read_bytes()))
    assert record["raw_field"] == "ONE"
    assert record["hostname"] == "one.fi"
    assert record["years_in_baseline"] == [1996, 1998]
    assert record["locator"] == "$.value[0]"
    assert record["evidence"] == "registration_date"
    assert record["status"] == "unreviewed"


@pytest.mark.parametrize("bad", [dict(second="ONE"), dict(first="one.fi"), dict(count=3),
                                 dict(date="1994-01-01T12:00:00Z"), dict(date="1996-11-11")])
def test_invalid_snapshot(tmp_path, bad):
    archive(tmp_path, **bad)
    with pytest.raises(ValueError):
        fi.read_source(tmp_path)


def test_changed_page(tmp_path):
    archive(tmp_path)
    with (tmp_path/"0000.json").open("ab") as f:
        f.write(b" ")
    with pytest.raises(ValueError, match="digest"):
        fi.read_source(tmp_path)


def test_only_original_two_fields_and_endpoint():
    for url in (fi.START.replace("Name%2CGrantDate", "Other"), fi.START.replace("domain.fi", "example.org"),
                fi.START + "&$skip=200"):
        with pytest.raises(ValueError):
            fi.check_url(url, 0)
