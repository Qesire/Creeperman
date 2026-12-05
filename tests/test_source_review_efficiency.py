"""Count retained-result reads, not wall-clock effects of the filesystem cache."""
from copy import deepcopy
from pathlib import Path

import pytest

from creeperman import source_review
from test_source_original_retention import completed_source
from test_source_review import cdx, fixture_config, parsed, rule


class CountedReader:
    def __init__(self, stream, counts):
        self.stream, self.counts = stream, counts

    def __enter__(self):
        self.stream.__enter__()
        return self

    def __exit__(self, *args):
        return self.stream.__exit__(*args)

    def __getattr__(self, name):
        return getattr(self.stream, name)

    def read(self, *args):
        value = self.stream.read(*args)
        self.counts["bytes"] += len(value)
        return value

    def readline(self, *args):
        value = self.stream.readline(*args)
        self.counts["bytes"] += len(value)
        return value

    def readinto(self, buffer):
        count = self.stream.readinto(buffer)
        self.counts["bytes"] += count
        return count


def count_reads(monkeypatch, target):
    opened = Path.open
    counts = {"opens": 0, "bytes": 0}

    def tracked(path, mode="r", *args, **kwargs):
        stream = opened(path, mode, *args, **kwargs)
        if path == target and mode == "rb":
            counts["opens"] += 1
            return CountedReader(stream, counts)
        return stream

    monkeypatch.setattr(Path, "open", tracked)
    return counts


def test_released_original_rereview_reads_parser_once_then_reuses_completed_review(tmp_path, monkeypatch):
    parts = completed_source(tmp_path)
    task, manifest, parser, original, proof, job, config = parts
    original.unlink()
    configured = deepcopy(config)
    configured["source_review"]["rules"] = [rule()]
    output = parser.parent / "rereview" / "review.jsonl"
    counts = count_reads(monkeypatch, parser)

    def run():
        return source_review.review_to_file(task, manifest, parser, original, output,
            worker="synthetic-worker", config=configured, parsed_verification=proof["parsed"],
            committed_source=job)

    reviewed = run()
    assert counts == {"opens": 1, "bytes": manifest["result"]["bytes"]}
    assert reviewed["stats"]["local_new_keys"] == 2
    source_review.validate_review_manifest(task, manifest, reviewed, output)
    counts.update(opens=0, bytes=0)
    assert run() == reviewed
    assert counts == {"opens": 0, "bytes": 0}


def test_interrupted_rereview_verifies_prefix_and_continuation_in_one_read(tmp_path, monkeypatch):
    task, manifest, parser, original, proof, job, config = completed_source(tmp_path)
    original.unlink()
    configured = deepcopy(config)
    configured["source_review"]["rules"] = [rule()]
    output = parser.parent / "rereview" / "review.jsonl"
    monkeypatch.setattr(source_review, "CHECKPOINT_RECORDS", 1)

    def run(progress=None):
        return source_review.review_to_file(task, manifest, parser, original, output,
            worker="synthetic-worker", config=configured, parsed_verification=proof["parsed"],
            committed_source=job, progress=progress)

    def stop(phase, counters):
        raise InterruptedError("synthetic checkpoint stop")

    with pytest.raises(InterruptedError, match="checkpoint stop"):
        run(stop)
    counts = count_reads(monkeypatch, parser)
    reviewed = run()
    assert counts == {"opens": 1, "bytes": manifest["result"]["bytes"]}
    assert reviewed["stats"]["reviewed_records"] == 2
    source_review.validate_review_manifest(task, manifest, reviewed, output)


def test_changed_parser_drops_old_grouping_checkpoint_before_rereview(tmp_path, monkeypatch):
    task, manifest, parser, original, proof, job, config = completed_source(tmp_path)
    original.unlink()
    output = parser.parent / "rereview" / "review.jsonl"
    monkeypatch.setattr(source_review, "CHECKPOINT_RECORDS", 1)

    def run(progress=None):
        return source_review.review_to_file(task, manifest, parser, original, output,
            worker="synthetic-worker", config=config, parsed_verification=proof["parsed"],
            committed_source=job, progress=progress)

    def stop(phase, counters):
        raise InterruptedError("synthetic checkpoint stop")

    with pytest.raises(InterruptedError, match="checkpoint stop"):
        run(stop)
    # Replacing the same bytes changes identity. The old grouping prefix is
    # rebuilt rather than mixed with the replacement, even if its hash agrees.
    replacement = parser.with_name("replacement.jsonl")
    replacement.write_bytes(parser.read_bytes())
    replacement.replace(parser)
    reviewed = run()
    assert reviewed["stats"]["reviewed_records"] == 2
    source_review.validate_review_manifest(task, manifest, reviewed, output)


def test_task_binding_hash_is_computed_once_for_many_qualified_records(tmp_path, monkeypatch):
    config = fixture_config(tmp_path)
    config["source_review"]["rules"] = [rule()]
    task, manifest, parser, original, proof = parsed(tmp_path / "many",
        b"".join(cdx(f"unique-{i}.com") for i in range(256)))
    digest = source_review._digest
    calls = []

    def counted(value):
        if value is task:
            calls.append(value)
        return digest(value)

    monkeypatch.setattr(source_review, "_digest", counted)
    output = parser.parent / "review.jsonl"
    reviewed = source_review.review_to_file(task, manifest, parser, original, output,
        worker="synthetic-worker", config=config,
        original_verification=proof["original"], parsed_verification=proof["parsed"])
    assert len(calls) == 1
    assert reviewed["stats"]["source_reviewable_keys"] == 256
    source_review.validate_review_manifest(task, manifest, reviewed, output)
