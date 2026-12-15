import json
from copy import deepcopy

import pytest

from creeperman.recall_delta import restore_rows, summary_hash, transfer_rows


def fixture():
    rows = [
        dict(hostname="undated.org", year=None, observations=2, scope="undated_or_other_year"),
        dict(hostname="new.org", year=1998, observations=1, scope="unreviewed_year"),
        dict(hostname="old.org", year=2001, observations=9, scope="unreviewed_year",
             baseline_mask=17, reviewed_mask=5, weight_if_approved="0.71"),
    ]
    prior = [dict(rows[0], observations=1), dict(rows[2], first={"raw": 9}, line=2)]
    return rows, prior, {(1998, "new.org")}


def test_only_prior_dated_rows_are_reused():
    rows, old, keys = fixture()
    data = transfer_rows(rows, keys, summary_hash(old[1:]))
    assert data["mode"] == "increment" and data["rows"] == rows[:2]
    result = restore_rows(data, old, summary_hash(rows))
    assert result[-1]["first"] == {"raw": 9}
    assert result[0]["observations"] == 2


@pytest.mark.parametrize("field", ["observations", "weight_if_approved", "baseline_mask",
                                   "reviewed_mask", "scope", "future_column"])
def test_unexpected_changes_fall_back_to_full(field):
    rows, old, keys = fixture()
    rows[2][field] = 123
    packet = transfer_rows(rows, keys, summary_hash(old[1:]))
    assert packet["mode"] == "full"
    assert restore_rows(packet, old, summary_hash(rows)) == rows


def test_corruption_rejected_even_if_keys_unchanged():
    rows, old, keys = fixture()
    packet = deepcopy(transfer_rows(rows, keys, summary_hash(old[1:])))
    packet["rows"][1]["observations"] = 18
    with pytest.raises(ValueError, match="changed publication"):
        restore_rows(packet, old, summary_hash(rows))
    old[1]["reviewed_mask"] = 0
    with pytest.raises(ValueError, match="starting snapshot"):
        restore_rows(packet, old, summary_hash(rows))



def encoded(rows):
    import gzip
    return gzip.compress(b"".join((json.dumps(r, sort_keys=True, separators=(",", ":")) + "\n").encode()
                                for r in rows))


@pytest.mark.parametrize("changed", [True, False])
def test_stream_rows_keep_complete_proof(changed):
    import hashlib
    from creeperman.recall_delta import stream_batch
    rows, old, keys = fixture()
    if changed:
        rows[-1]["observations"] += 1
    (packet, checksum, signature), missing = stream_batch(encoded(rows), keys, summary_hash(old[1:]))
    assert not missing and packet["mode"] == ("full" if changed else "increment")
    assert checksum == summary_hash(rows)
    assert signature == hashlib.sha256(b"1998 new.org\n2001 old.org\n").hexdigest()
    assert summary_hash(restore_rows(packet, old, checksum)) == checksum


def test_stream_batch_never_hides_gaps_or_reversed_rows():
    from creeperman.recall_delta import stream_batch
    rows, old, keys = fixture()
    _, missing = stream_batch(encoded(rows), keys | {(2000, "missing.org")}, summary_hash(old[1:]))
    assert missing == {(2000, "missing.org")}
    with pytest.raises(ValueError):
        stream_batch(encoded(rows[::-1]), keys, summary_hash(old[1:]))
