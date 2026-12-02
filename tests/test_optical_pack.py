import gzip
import hashlib
import json

import pytest

from creeperman import optical_pack as pack


def task(body, token="first"):
    return {"sha": hashlib.sha256(body).hexdigest(), "size": len(body), "token": token,
            "url": "https://example.org/é", "root": "https://example.org/", "content_type": "text/plain"}


def plain(items, objects, payload=b"", ttl=120):
    manifest = json.dumps({"items": items, "objects": objects, "lease_seconds": ttl}).encode()
    return pack.HEADER.pack(pack.MAGIC, len(manifest)) + manifest + payload


@pytest.mark.parametrize("codec", pack.available_codecs())
def test_pack_roundtrip_mixed_cache_hits_duplicates_and_empty_objects(codec):
    first = bytes(range(256)) * 192
    tasks = [task(first), task(first, "second"), task(b"cached"), task(b"")]
    objects = {tasks[0]["sha"]: first, tasks[-1]["sha"]: b""}
    entity, encoding = pack.encode_pack(tasks, objects, 120, codec)
    assert encoding == codec
    assert pack.decode_pack(entity, encoding) == (tasks, objects, 120)
    material = pack._unpack_entity(entity, encoding)
    assert material.count(first) == 1
    assert material.endswith(first)
    assert b"body_b64" not in material


def test_empty_pack_does_not_expand_and_optional_codec_depends_on_both_ends(monkeypatch):
    entity, encoding = pack.encode_pack([], {}, 120, "gzip")
    assert encoding == "identity"
    assert pack.decode_pack(entity, encoding) == ([], {}, 120)
    monkeypatch.setattr(pack, "ZSTD_AVAILABLE", False)
    assert pack.available_codecs() == ("gzip", "identity")
    with pytest.raises(ValueError):
        pack.encode_pack([], {}, 120, "zstd")
    with pytest.raises(ValueError):
        pack.decode_pack(entity, "zstd")


def test_manifest_only_and_maximum_credit():
    item = task(b"original")
    encoded, encoding = pack.encode_pack([item], {}, 3600)
    assert pack.decode_pack(encoded, encoding) == ([item], {}, 3600)
    bogus = {**item, "size": pack.MAX_CLAIM_BYTES // 2 + 1}
    with pytest.raises(ValueError, match="claim limit"):
        pack.decode_pack(plain([bogus, bogus], []))


@pytest.mark.parametrize("change", ["invalid_magic", "large_header", "short_header", "malformed_json",
                                    "no_header", "bad_size", "bad_sha", "duplicate", "extra_body",
                                    "short_body", "different_body", "unknown_sha", "too_many", "invalid_ttl"])
def test_pack_checks_contents_and_rejects_invalid_entities(change):
    item = task(b"abc")
    sha = item["sha"]
    cases = {
        "invalid_magic": b"WRONG" + plain([], [])[5:],
        "large_header": pack.HEADER.pack(pack.MAGIC, pack.MAX_MANIFEST_BYTES + 1),
        "short_header": pack.HEADER.pack(pack.MAGIC, 17) + b"{",
        "malformed_json": pack.HEADER.pack(pack.MAGIC, 3) + b"{{{",
        "no_header": b"",
        "bad_size": plain([item, {**item, "size": 7}], []),
        "bad_sha": plain([{**item, "sha": "z" * 64}], []),
        "duplicate": plain([item, task(b"def")], [sha, sha], b"abcabc"),
        "extra_body": plain([item], [sha], b"abc!"),
        "short_body": plain([item], [sha], b"ab"),
        "different_body": plain([item], [sha], b"xyz"),
        "unknown_sha": plain([item], ["b" * 64]),
        "too_many": plain([item] * (pack.MAX_ITEMS + 1), []),
        "invalid_ttl": plain([], [], ttl=0),
    }
    with pytest.raises(ValueError):
        pack.decode_pack(cases[change])


@pytest.mark.parametrize("codec", [c for c in pack.available_codecs() if c != "identity"])
def test_rejects_truncated_nested_or_trailing_compressed_frames(codec):
    raw = b"a" * 42_000
    item = task(raw)
    frame, encoding = pack.encode_pack([item], {item["sha"]: raw}, 120, codec)
    assert encoding == codec
    for corrupt in (frame[:-1], frame + frame, frame + b"trailing"):
        with pytest.raises(ValueError):
            pack.decode_pack(corrupt, codec)


@pytest.mark.parametrize("codec", [c for c in pack.available_codecs() if c != "identity"])
def test_decoded_limit_prevents_oversize_frame(codec):
    large = b"a" * (pack.MAX_PACK_BYTES + 1)
    frame = gzip.compress(large, compresslevel=1) if codec == "gzip" else pack.zstd.ZstdCompressor().compress(large)
    with pytest.raises(ValueError):
        pack.decode_pack(frame, codec)


@pytest.mark.skipif(not pack.ZSTD_AVAILABLE, reason="requires zstandard")
def test_zstd_frames_require_a_declared_bounded_content_size():
    frame = pack.zstd.ZstdCompressor(write_content_size=False).compress(plain([], []))
    with pytest.raises(ValueError):
        pack.decode_pack(frame, "zstd")


@pytest.mark.skipif(not pack.ZSTD_AVAILABLE, reason="requires zstandard")
def test_dense_profile_uses_standard_zstd_on_wire():
    raw = b"<a href='https://example.org/guide/'>Guide</a>" * 1000
    item = task(raw)
    objects = {item["sha"]: raw}
    entity, encoding = pack.encode_pack([item], objects, 120, "zstd-dense")
    assert encoding == "zstd" and "zstd-dense" not in pack.available_codecs()
    assert pack.decode_pack(entity, encoding) == ([item], objects, 120)
