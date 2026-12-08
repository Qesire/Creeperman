"""Exercise the member-only path through a populated cache and an ISO fixture."""
import re

import pytest

from creeperman.media_reader import ISOReader, RangeReader, sha256
from creeperman import source_member_evidence
from creeperman.source_member_evidence import KOMPUTER, _IMPRINT, _inspect
from test_source_media import iso_file


def test_selected_member_evidence_does_not_read_unrelated_original(tmp_path, monkeypatch):
    imprint = [""] * 104
    for number, text in _IMPRINT.items():
        imprint[number - 1] = text
    ini = ("\r\n".join(imprint) + "\r\n").encode("cp1252")
    html = (b'<a href="http://new.com/one">One</a><a href="http://new.com/two">Two</a>'
            b'<a href="index.htm">Navigation</a><img src="http://asset.com/icon.gif">')
    image = iso_file(tmp_path, [(KOMPUTER["publisher"]["path"], ini), (KOMPUTER["directory"]["path"], html),
                                ("/OTHER/DATA.BIN;1", b"x" * (1024 * 1024))])
    payload = image.read_bytes()
    source = {**KOMPUTER, "object_bytes": len(payload)}
    with image.open("rb") as stream:
        iso = ISOReader(stream)
        unrelated = iso.member_info("/OTHER/DATA.BIN;1")
        for label, raw in (("publisher", ini), ("directory", html)):
            path = source[label]["path"]
            loc = iso.member_info(path)
            source[label] = {"path": path, "byte_offset": loc["byte_offset"],
                             "bytes": len(raw), "sha256": sha256(raw)}

    issued = []

    def transport(url, headers, cap):
        assert url == source["source_url"]
        start, stop = map(int, re.fullmatch(r"bytes=(\d+)-(\d+)", headers["Range"]).groups())
        assert (stop < unrelated["byte_offset"]
                or start >= unrelated["byte_offset"] + unrelated["bytes"])
        raw = payload[start:stop + 1]
        assert len(raw) <= cap
        issued.append((start, stop))
        return 206, {"etag": source["etag"],
                     "content-range": f"bytes {start}-{stop}/{len(payload)}"}, raw

    cache = tmp_path / "sparse.sqlite"
    with RangeReader(source["source_url"], len(payload), cache, block_size=2048,
                     max_bytes=32 * 1024, max_requests=12, interval=0, transport=transport) as ranges:
        iso = ISOReader(ranges)
        for _, raw in iso.read_files([source["publisher"]["path"], source["directory"]["path"]]):
            assert raw
    assert issued and sum(stop - start + 1 for start, stop in issued) < 32 * 1024
    evidence = _inspect(cache, source, block_size=2048)
    assert evidence["http_requests"] == 0
    assert evidence["source"]["coverage"] == "selected_iso_members"
    assert evidence["publisher"]["issue_year"] == 1997 and evidence["publisher"]["issue_month"] == 8
    assert len(evidence["publisher"]["witnesses"]) == 2
    assert evidence["candidate_count"] == 2
    assert [row["original_url"] for row in evidence["candidates"]] == ["http://new.com/one", "http://new.com/two"]
    assert all(row["observed_year"] is None and row["year_evidence_for_target"] is False
               for row in evidence["candidates"])
    assert evidence["qualified_new_eed"] is None
    with pytest.raises(ValueError, match="representation"):
        _inspect(cache, {**source, "etag": '"other"'}, block_size=2048)
    with pytest.raises(ValueError, match="digest"):
        _inspect(cache, {**source, "directory": {**source["directory"], "sha256": "0" * 64}}, block_size=2048)

    monkeypatch.setattr(source_member_evidence, "KOMPUTER", source)
    publisher_file, directory_file = tmp_path / "K.INI", tmp_path / "ONLINE1.HTM"
    publisher_file.write_bytes(ini)
    directory_file.write_bytes(html)
    retained = source_member_evidence.komputer_retained_evidence(publisher_file, directory_file)
    assert retained["source"]["member_verification"] == "retained_member_digest"
    assert retained["candidates"] == evidence["candidates"]
    directory_file.write_bytes(html + b"\n")
    with pytest.raises(ValueError, match="digest"):
        source_member_evidence.komputer_retained_evidence(publisher_file, directory_file)
