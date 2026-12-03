"""Synthetic descriptor fixtures only; no production inventory or HTTP access."""
from contextlib import contextmanager
import json

from creeperman.core import canonical
from creeperman.source_blocker_inventory import inventory
from creeperman.source_frontier import Frontier
from creeperman.source_queue import SourceQueue


def descriptor(record, flavor, size=None, *, url=None, **fields):
    name = f"synthetic-{record}-{flavor}.tar.gz"
    return {"url": url or f"https://zenodo.org/records/{record}/files/{name}",
            "record_id": str(record), "file_name": name, "size": size,
            "description": "synthetic web archive derivative metadata", **fields}


@contextmanager
def persisted_blockers(tmp_path, *batches):
    frontier = Frontier(tmp_path / "source.sqlite")
    queue = None
    try:
        for number, batch in enumerate(batches):
            with frontier.db:
                frontier.import_document_bytes(b"".join(canonical(row) for row in batch), "file-descriptors",
                    f"https://metadata.example.org/synthetic-{number}", "synthetic-web-archive")
        queue = SourceQueue(tmp_path / "hub", tmp_path / "source.sqlite", clock=lambda: 100)
        with queue.db:
            queue.db.executemany("INSERT INTO source_blockers VALUES(?,?,?)", (
                (row["id"], json.dumps({"candidate_id": row["id"], "reasons": ["parser_required"]}), 90)
                for row in frontier.db.execute("SELECT id FROM source_candidates")))
        # SQLite enforces the report's no-write boundary on both live handles.
        frontier.db.execute("PRAGMA query_only=ON")
        queue.db.execute("PRAGMA query_only=ON")
        yield frontier, queue
    finally:
        if queue is not None:
            queue.close()
        frontier.close()


def test_record_pair_counts_and_exact_cost_ignore_duplicate_witnesses_and_sample_limit(tmp_path):
    large = 2**53 + 7
    rows = [descriptor(101, "auk", 10), descriptor(101, "parquet", 30),
            descriptor(202, "parquet", large), descriptor(303, "auk", 0)]
    # Same file/version with another format declaration: two descriptor groups,
    # but still one candidate and one contribution to record-level bytes.
    second_witness = {**rows[0], "format": "archive-tar"}
    with persisted_blockers(tmp_path, rows, [second_witness]) as (frontier, queue):
        before = frontier.db.total_changes, queue.db.total_changes
        report = inventory(frontier.db, queue.db, sample_limit=1)
        no_examples = inventory(frontier.db, queue.db, sample_limit=0)
        assert before == (frontier.db.total_changes, queue.db.total_changes)
        assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 0
        assert queue.db.execute("SELECT count(*) FROM source_blockers").fetchone()[0] == 4
    assert report["persisted_blockers"] == report["joined_candidates"] == 4
    assert report["candidate_declared_sizes"]["declared_bytes_total"] == large + 40
    assert sum(row["declared_bytes_sum"] for row in report["by_observed_descriptor"]) == large + 50
    records = report["record_inventory"]
    assert records["unique_records"] == 3
    assert records["identified_candidates"] == 4
    assert records["candidates_by_flavor"] == {"auk": 2, "parquet": 2}
    assert records["records_by_flavor"] == {"auk": 2, "parquet": 2}
    assert records["paired_auk_parquet_records"] == 1
    assert records["auk_without_parquet_records"] == records["parquet_without_auk_records"] == 1
    assert records["declared_sizes"]["declared_bytes_total"] == large + 40
    cost = records["one_candidate_per_record"]
    assert cost["records_with_known_size_candidate"] == 3
    assert cost["records_without_known_size_candidate"] == cost["records_with_unresolved_candidate_sizes"] == 0
    assert cost["known_size_choice_bytes_total"] == cost["minimum_declared_bytes_total"] == large + 10
    assert type(cost["minimum_declared_bytes_total"]) is int
    assert len(records["cost_order_examples"]) == len(report["examples"]) == 1
    assert records["cost_order_examples"][0]["record_id"] == "303"
    assert records["cost_order_examples"][0]["smallest_known_candidate"]["declared_bytes"] == 0
    assert no_examples["record_inventory"]["cost_order_examples"] == []
    for key in ("unique_records", "identified_candidates", "candidates_by_flavor", "records_by_flavor",
                "one_candidate_per_record", "declared_sizes"):
        assert no_examples["record_inventory"][key] == records[key]


def test_unknown_size_neither_becomes_zero_nor_proves_the_minimum(tmp_path):
    rows = [descriptor(11, "auk", 60), descriptor(11, "parquet"),
            descriptor(22, "parquet"), descriptor(33, "auk", 0)]
    with persisted_blockers(tmp_path, rows) as (frontier, queue):
        report = inventory(frontier.db, queue.db)
    sizes = report["candidate_declared_sizes"]
    assert sizes["declared_bytes_sum"] == 60 and sizes["declared_bytes_total"] is None
    assert sizes["known_declared_size_candidates"] == sizes["unknown_declared_size_candidates"] == 2
    cost = report["record_inventory"]["one_candidate_per_record"]
    assert cost == {"records_with_known_size_candidate": 2, "records_without_known_size_candidate": 1,
                    "records_with_unresolved_candidate_sizes": 2, "known_size_choice_bytes_sum": 60,
                    "known_size_choice_bytes_total": None, "minimum_declared_bytes_total": None}
    examples = report["record_inventory"]["cost_order_examples"]
    assert [row["record_id"] for row in examples] == ["33", "11", "22"]
    assert examples[0]["minimum_declared_bytes"] == 0
    assert examples[1]["smallest_known_candidate"]["declared_bytes"] == 60
    assert examples[1]["minimum_declared_bytes"] is None
    assert examples[2]["smallest_known_candidate"] is None


def test_known_choice_covering_all_records_still_is_not_minimum_with_unpriced_alternative(tmp_path):
    with persisted_blockers(tmp_path, [descriptor(11, "auk", 60), descriptor(11, "parquet")]) as (frontier, queue):
        records = inventory(frontier.db, queue.db)["record_inventory"]
    cost = records["one_candidate_per_record"]
    assert cost["records_with_known_size_candidate"] == 1
    assert cost["known_size_choice_bytes_total"] == 60
    assert cost["minimum_declared_bytes_total"] is None


def test_conflicting_and_invalid_sizes_stay_unresolved(tmp_path):
    first = descriptor(44, "parquet", 5)
    rows = [first, descriptor(55, "auk", True), descriptor(66, "parquet", 2)]
    with persisted_blockers(tmp_path, rows, [{**first, "size": 8}]) as (frontier, queue):
        report = inventory(frontier.db, queue.db)
    sizes = report["candidate_declared_sizes"]
    assert sizes["candidates"] == 3
    assert sizes["conflicting_declared_size_candidates"] == 2
    assert sizes["unknown_declared_size_candidates"] == 0
    assert sizes["declared_bytes_sum"] == 2 and sizes["declared_bytes_total"] is None
    cost = report["record_inventory"]["one_candidate_per_record"]
    assert cost["records_without_known_size_candidate"] == 2
    assert cost["known_size_choice_bytes_sum"] == 2
    assert cost["minimum_declared_bytes_total"] is None


def test_all_witness_identity_conflicts_are_exposed_without_first_witness_assignment(tmp_path):
    bucket = "https://zenodo.org/api/files/synthetic-bucket/shared-auk.tar.gz"
    first = descriptor(101, "auk", 10, url=bucket)
    second = {**first, "record_id": "202"}
    mismatch = {**descriptor(303, "parquet", 30), "record_id": "404"}
    invalid = {**descriptor(505, "auk", 50), "record_id": "invalid-record"}
    valid = descriptor(606, "parquet", 60)
    third_party = descriptor(707, "auk", 70, url="https://data.example.org/synthetic-auk.tar.gz")
    unidentified = {**descriptor(808, "parquet", 80, url="https://zenodo.org/api/files/synthetic-bucket/other-parquet.tar.gz"),
                    "record_id": None}
    with persisted_blockers(tmp_path, [first, mismatch, invalid, valid, third_party, unidentified], [second]) as (frontier, queue):
        report = inventory(frontier.db, queue.db, sample_limit=10)
    assert report["joined_candidates"] == 6
    records = report["record_inventory"]
    assert records["identified_candidates"] == records["unique_records"] == 1
    assert records["unknown_identity_candidates"] == 2
    assert records["conflicting_identity_candidates"] == 3
    assert records["identity_conflicts_by_reason"] == {"inconsistent_witness_records": 1,
        "invalid_declared_record_id": 1, "record_id_mismatch": 1}
    assert records["declared_sizes"]["declared_bytes_total"] == 60
    assert [row["record_id"] for row in records["cost_order_examples"]] == ["606"]
    unresolved = records["unresolved_identity_examples"]
    assert len(unresolved) == 5
    conflict = next(row for row in unresolved if "inconsistent_witness_records" in row["reasons"])
    assert conflict["identity"] is None
    assert conflict["record_keys"] == ["zenodo:record:101", "zenodo:record:202"]
    assert records["one_candidate_per_record"]["minimum_declared_bytes_total"] == 60


def test_one_candidate_with_conflicting_flavor_witnesses_does_not_create_a_pair(tmp_path):
    row = descriptor(909, "auk", 9, url="https://zenodo.org/api/files/synthetic-bucket/shared.tar.gz")
    other = {**row, "file_name": "synthetic-909-parquet.tar.gz"}
    with persisted_blockers(tmp_path, [row], [other]) as (frontier, queue):
        report = inventory(frontier.db, queue.db)
    records = report["record_inventory"]
    assert records["identified_candidates"] == records["unique_records"] == 1
    assert records["conflicting_flavor_candidates"] == 1
    assert records["candidates_by_flavor"] == records["records_by_flavor"] == {"<unknown>": 1}
    assert records["paired_auk_parquet_records"] == 0
    assert records["unknown_flavor_records"] == 1
    assert records["declared_sizes"]["declared_bytes_total"] == 9


def test_separate_file_versions_remain_candidates_within_same_record(tmp_path):
    row = descriptor(999, "parquet", 12, declared_md5="a" * 32)
    newer = {**row, "size": 15, "declared_md5": "b" * 32}
    with persisted_blockers(tmp_path, [row, newer]) as (frontier, queue):
        report = inventory(frontier.db, queue.db)
    records = report["record_inventory"]
    assert report["joined_candidates"] == records["identified_candidates"] == 2
    assert records["unique_records"] == 1
    assert records["candidates_by_flavor"] == {"parquet": 2}
    assert records["declared_sizes"]["declared_bytes_total"] == 27
    assert records["one_candidate_per_record"]["minimum_declared_bytes_total"] == 12
