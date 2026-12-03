"""Synthetic local-file proofs; no provider requests or production evidence."""
from contextlib import contextmanager
from copy import deepcopy
import gzip
import hashlib
import json
import os
from types import SimpleNamespace

import pytest

from creeperman import source_execution


def _fixture(tmp_path, raw=b"http://example.org/\n"):
    original, result = tmp_path / "original", tmp_path / "result.jsonl"
    original.write_bytes(raw)
    task = {
        "schema": "source-execution-v1", "source_id": "synthetic-local-proof",
        "origin_family": "synthetic-fixture", "source_url": "https://source.example.org/urls",
        "format": "urls", "input": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)},
    }
    proof = {
        "schema": source_execution.LOCAL_ORIGINAL_VERIFICATION_SCHEMA,
        "path": str(original.resolve()), "ref": dict(task["input"]),
        "identity": list(source_execution._fingerprint(original.stat())),
    }
    return task, original, result, proof


def _count_full_reads(monkeypatch):
    calls, original = [], source_execution._original

    def counted(path, report):
        calls.append(path)
        return original(path, report)

    monkeypatch.setattr(source_execution, "_original", counted)
    return calls


@pytest.mark.parametrize("compressed", [False, True])
def test_verified_published_object_avoids_duplicate_hash_and_preserves_compression(tmp_path, monkeypatch, compressed):
    raw = b"http://example.org/\n"
    if compressed:
        raw = gzip.compress(raw, mtime=0)
    task, original, output, proof = _fixture(tmp_path, raw)

    def forbidden(*args, **kwargs):
        raise AssertionError("a matching local proof must avoid the duplicate full hash read")

    monkeypatch.setattr(source_execution, "_original", forbidden)
    verification, events = {}, []
    manifest = source_execution.parse_to_file(
        task, original, output, original_verification=proof, verification=verification,
        progress=lambda phase, counters: events.append(phase),
    )
    assert manifest["compression"] == ("gzip" if compressed else None)
    assert manifest["input"] == task["input"]
    assert manifest["stats"]["observations"] == 1
    assert json.loads(output.read_bytes())["record"]["hostname"] == "example.org"
    assert verification["original"] == proof
    assert "input_verified" in events and "verifying_input" not in events


def test_local_proof_is_checked_inside_original_guard(tmp_path, monkeypatch):
    task, original, output, proof = _fixture(tmp_path)
    protected, reuse = source_execution._protected_original, source_execution._reuse_original
    guarded = False

    @contextmanager
    def guard(path):
        nonlocal guarded
        with protected(path):
            guarded = True
            try:
                yield
            finally:
                guarded = False

    def check(*args):
        assert guarded
        return reuse(*args)

    monkeypatch.setattr(source_execution, "_protected_original", guard)
    monkeypatch.setattr(source_execution, "_reuse_original", check)
    source_execution.parse_to_file(task, original, output, original_verification=proof)
    assert not guarded


@pytest.mark.parametrize("invalid", [
    "missing", "wrong_schema", "legacy_review_proof", "missing_path", "different_path",
    "different_digest", "different_size", "boolean_size", "tuple_identity", "short_identity",
    "boolean_identity", "device", "inode", "size", "mtime", "ctime",
])
def test_invalid_or_stale_local_proof_falls_back_to_full_verification(tmp_path, monkeypatch, invalid):
    task, original, output, proof = _fixture(tmp_path)
    if invalid == "missing":
        proof = None
    elif invalid == "wrong_schema":
        proof["schema"] = "remote-assertion"
    elif invalid == "legacy_review_proof":
        proof.pop("schema")
        proof.pop("path")
    elif invalid == "missing_path":
        proof.pop("path")
    elif invalid == "different_path":
        proof["path"] = str((tmp_path / "other-original").resolve())
    elif invalid == "different_digest":
        proof["ref"]["sha256"] = "0" * 64
    elif invalid == "different_size":
        proof["ref"]["bytes"] += 1
    elif invalid == "boolean_size":
        proof["ref"]["bytes"] = True
    elif invalid == "tuple_identity":
        proof["identity"] = tuple(proof["identity"])
    elif invalid == "short_identity":
        proof["identity"].pop()
    elif invalid == "boolean_identity":
        proof["identity"][0] = True
    else:
        proof["identity"][["device", "inode", "size", "mtime", "ctime"].index(invalid)] += 1
    calls = _count_full_reads(monkeypatch)
    result = source_execution.parse_to_file(task, original, output, original_verification=proof)
    assert calls == [original]
    assert result["input"] == task["input"]


def test_proof_in_task_is_not_a_trusted_local_api_argument(tmp_path, monkeypatch):
    task, original, output, proof = _fixture(tmp_path)
    task["original_verification"] = proof
    calls = _count_full_reads(monkeypatch)
    source_execution.parse_to_file(task, original, output)
    assert calls == [original]


def test_local_proof_does_not_override_task_hash_binding(tmp_path, monkeypatch):
    task, original, output, proof = _fixture(tmp_path)
    task["input"]["sha256"] = "0" * 64
    calls = _count_full_reads(monkeypatch)
    with pytest.raises(ValueError, match="SHA-256 or byte size mismatch"):
        source_execution.parse_to_file(task, original, output, original_verification=proof)
    assert calls == [original]
    assert not output.exists()


def test_changed_original_with_stale_proof_is_actually_hashed_and_rejected(tmp_path, monkeypatch):
    task, original, output, proof = _fixture(tmp_path)
    changed = b"http://changed.org/\n"
    assert len(changed) == task["input"]["bytes"]
    original.write_bytes(changed)
    # Make the mutation visible even on coarse-clock filesystems; byte size
    # deliberately stays equal, so rejecting on size alone is insufficient.
    stat = original.stat()
    os.utime(original, ns=(stat.st_atime_ns, proof["identity"][3] + 2_000_000_000))
    calls = _count_full_reads(monkeypatch)
    with pytest.raises(ValueError, match="SHA-256 or byte size mismatch"):
        source_execution.parse_to_file(task, original, output, original_verification=proof)
    assert calls == [original]
    assert not output.exists()


def test_opened_object_identity_is_checked_not_only_path_stat(tmp_path, monkeypatch):
    task, original, output, proof = _fixture(tmp_path)
    real_fstat, checked = os.fstat, []

    def opened_identity(fd):
        stat = real_fstat(fd)
        checked.append(fd)
        if len(checked) == 1:
            return SimpleNamespace(st_dev=stat.st_dev, st_ino=stat.st_ino + 1, st_size=stat.st_size,
                                   st_mtime_ns=stat.st_mtime_ns, st_ctime_ns=stat.st_ctime_ns)
        return stat

    monkeypatch.setattr(source_execution.os, "fstat", opened_identity)
    calls = _count_full_reads(monkeypatch)
    source_execution.parse_to_file(task, original, output, original_verification=proof)
    assert len(checked) >= 3 and calls == [original]


def test_fresh_full_verification_produces_reusable_proof(tmp_path, monkeypatch):
    task, original, output, expected = _fixture(tmp_path)
    verification = {}
    calls = _count_full_reads(monkeypatch)
    first = source_execution.parse_to_file(task, original, output, verification=verification)
    assert calls == [original]
    assert verification["original"] == expected
    second = source_execution.parse_to_file(task, original, tmp_path / "second.jsonl",
                                            original_verification=verification["original"])
    assert calls == [original]
    assert first == second


def test_parse_end_identity_check_remains_enabled_with_reused_proof(tmp_path, monkeypatch):
    task, original, output, proof = _fixture(tmp_path)
    copied = deepcopy(proof)
    denied = []

    def mutate(phase, counters):
        if phase == "input_verified":
            try:
                original.write_bytes(b"http://changed.org/\n")
            except PermissionError:
                if os.name != "nt":
                    raise
                denied.append(True)

    if os.name == "nt":
        source_execution.parse_to_file(task, original, output, original_verification=proof, progress=mutate)
        assert denied
        assert json.loads(output.read_bytes())["record"]["hostname"] == "example.org"
    else:
        with pytest.raises(ValueError, match="changed during parsing"):
            source_execution.parse_to_file(task, original, output, original_verification=proof, progress=mutate)
        assert not output.exists()
    assert proof == copied  # The caller's certificate is not mutated in place.
