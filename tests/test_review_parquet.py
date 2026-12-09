import hashlib

import pytest

from creeperman import review_parquet

pa = pytest.importorskip("pyarrow")
pq = pytest.importorskip("pyarrow.parquet")


def ref(data):
    return {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}


@pytest.mark.parametrize("body", [
    b"",
    b'{"str":"a\\tb"}\r\n{ "b": 2, "a": 1 }\n{"last":true}',
    b'{}\n' * (review_parquet.GROUP_ROWS * 2 + 1),
])
def test_review_parquet_round_trip_preserves_exact_bytes(tmp_path, body):
    source, packed, restored = (tmp_path / name for name in ("review.jsonl", "review.parquet", "restored.jsonl"))
    source.write_bytes(body)
    packed_ref = review_parquet.encode(source, packed, ref(body))
    assert packed_ref == ref(packed.read_bytes())
    assert review_parquet.decode(packed, restored, ref(body), packed_ref) == ref(body)
    assert restored.read_bytes() == body
    assert all(pq.ParquetFile(packed).metadata.row_group(i).num_rows <= review_parquet.GROUP_ROWS
               for i in range(pq.ParquetFile(packed).num_row_groups))


def test_review_parquet_rejects_mismatched_receipts_and_preserves_destination(tmp_path):
    body = b'{"present":1}\n'
    source, packed, restored = (tmp_path / name for name in ("review.jsonl", "review.parquet", "restored.jsonl"))
    source.write_bytes(body)
    packed.write_bytes(b"keep packed")
    restored.write_bytes(b"keep restored")
    with pytest.raises(ValueError, match="differs"):
        review_parquet.encode(source, packed, ref(b"x" * len(body)))
    assert packed.read_bytes() == b"keep packed"
    packed_ref = review_parquet.encode(source, packed, ref(body))
    with pytest.raises(ValueError, match="bound JSONL receipt"):
        review_parquet.decode(packed, restored, ref(b"x" * len(body)), packed_ref)
    with pytest.raises(ValueError, match="artifact differs"):
        review_parquet.decode(packed, restored, ref(body), ref(b"x" * packed_ref["bytes"]))
    assert restored.read_bytes() == b"keep restored"


def test_review_parquet_verifies_decoded_payload_with_correctly_bound_header(tmp_path):
    original, substituted = b'{"a":1}\n', b'{"a":2}\n'
    assert len(original) == len(substituted)
    packed, restored = tmp_path / "packed.parquet", tmp_path / "restored.jsonl"
    schema = review_parquet._schema(pa, ref(original))
    pq.write_table(pa.Table.from_arrays([pa.array([substituted])], schema=schema), packed)
    with pytest.raises(ValueError, match="decoded JSONL differs"):
        review_parquet.decode(packed, restored, ref(original), ref(packed.read_bytes()))
    assert not restored.exists()
