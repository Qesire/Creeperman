"""Synthetic Git receipts and disposable cache files."""
import hashlib
import json

import pytest

from creeperman.recall_snapshot import check_observation, release_cache, verify_source


def sha(data):
    return hashlib.sha256(data).hexdigest()


def sample():
    identity = "a" * 40
    date = "1999-12-31T23:59:59Z"
    meta = json.dumps([dict(sha=identity, commit=dict(committer=dict(date=date),
                                                     tree=dict(sha="b" * 40)))]).encode()
    url = "https://codeload.github.com/NetBSD/pkgsrc/tar.gz/" + identity
    origin = "https://github.com/NetBSD/pkgsrc/commit/" + identity
    api = "https://api.github.com/repos/NetBSD/pkgsrc/commits?until=2000-01-01"
    ref = dict(commit_date=date, tree_sha="b"*40, commit_sha=identity, commit_url=origin,
               archive=dict(url=url, sha256=sha(b"tar")),
               metadata=dict(url=api, size=len(meta), sha256=sha(meta)))
    src = dict(year=1999, source_id="nb1999", commit_sha=identity, commit_url=origin,
               date_locator="[0].commit.committer.date", date_url=api, date_sha256=sha(meta),
               sha256=sha(b"tar"), source_url=url, field_date=date)
    row = dict(src, member="dir/file.gz", nested_gzip=True, byte_offset=8, hostname="ab.org",
               raw_token="AB.org", locator="dir/file.gz!gunzip:byte:8", member_sha256=sha(b"data"))
    return src, ref, meta, row


def test_release_only_published_source(tmp_path):
    src, ref, meta, row = sample()
    binding = verify_source("nb1999", src, ref, meta)
    f = tmp_path / "nb1999"
    f.write_bytes(b"tar")
    args = (tmp_path, "nb1999", binding, 3, [row], {(1999,"ab.org")})
    assert release_cache(*args) == 3 and f.exists()
    assert release_cache(*args, commit=True) == 3 and not f.exists()


@pytest.mark.parametrize("fault", ["metadata", "year", "archive", "tree", "traversal"])
def test_snapshot_must_match_source(fault):
    src, ref, meta, _ = sample()
    key = "nb1999"
    if fault == "metadata":
        meta += b" "
    if fault == "year":
        src["year"] = 2000
    if fault == "archive":
        ref["archive"]["url"] += ".other"
    if fault == "tree":
        ref["tree_sha"] = "d"*40
    if fault == "traversal":
        key = "../nb1999"
    with pytest.raises(ValueError):
        verify_source(key, src, ref, meta)


@pytest.mark.parametrize("field,value", [("byte_offset", -1), ("locator","file"),
                                         ("year", 1998), ("raw_token", "aaaa.org")])
def test_reject_wrong_observation(field, value):
    src, _, _, row = sample()
    row[field] = value
    with pytest.raises(ValueError):
        check_observation(row, src)


@pytest.mark.parametrize("fault", ["empty", "absent", "repeated", "changed"])
def test_preserve_unconfirmed_files(fault, tmp_path):
    src, _, _, row = sample()
    f = tmp_path / "nb1999"
    f.write_bytes(b"bad" if fault == "changed" else b"tar")
    rows = [] if fault == "empty" else [row] * (2 if fault == "repeated" else 1)
    with pytest.raises(ValueError):
        release_cache(tmp_path, "nb1999", src, 3, rows,
                      set() if fault == "absent" else {(1999, "ab.org")}, commit=True)
    assert f.exists()



def test_empty_release_needs_a_matching_zero_receipt(tmp_path):
    src, _, _, _ = sample()
    f = tmp_path / "nb1999"
    f.write_bytes(b"tar")
    args = (tmp_path, "nb1999", src, 3, [], set())
    for proof in (dict(src, retained_keys=1), dict(src, sha256="c"*64, retained_keys=0),
                  dict(src, retained_keys=False), {}):
        with pytest.raises(ValueError):
            release_cache(*args, commit=True, empty_proof=proof)
        assert f.exists()
    assert release_cache(*args, commit=True, empty_proof=dict(src, retained_keys=0)) == 3
    assert not f.exists()
