"""Retry scheduling with immutable acquisition and failure receipts."""
import pytest
from test_source_iso_version_backoff import SourceQueue, closing, attempt, task

ZIP = ("archive-zip", "download", "File is not a zip file")
PDF = ("pdf", "parse", "encrypted PDF requires an explicitly accessible original")


@pytest.mark.parametrize("spec", [ZIP, PDF])
@pytest.mark.parametrize("case", ["exact", "missing", "different", "reason", "delay", "phase"])
def test_deterministic_retry(tmp_path, spec, case):
    fmt, phase, message = spec
    clock = [100.]
    with closing(SourceQueue(tmp_path, clock=lambda: clock[0])) as queue:
        old, _ = queue.enqueue(task(fmt))
        normal = [60, 60, 60] if spec == ZIP else [60, 120, 240]
        waits = []
        for i in range(3):
            body = b"aaa"
            if i == 1 and case in ("missing", "different"):
                body = None if case == "missing" else b"bbb"
            waits.append(attempt(queue, clock, i, body=body, fmt=fmt,
                                 reason=message + (" extra" if case == "reason" else ""),
                                 phase="review" if case == "phase" else phase,
                                 delay=93 if case == "delay" else 60))
        if case == "exact":
            assert waits == normal[:2] + [21600]
            clock[0] -= 21599
            assert not queue.claim("reader", 1, [fmt], "cool")["items"]
            fresh, _ = queue.enqueue(task(fmt, version="v2"))
            assert fresh != old
            assert queue.claim("reader", 1, [fmt], "fresh")["items"][0]["id"] == fresh
        else:
            assert waits == {"delay": [93]*3, "phase": [60]*3}.get(case, normal)
        assert queue.db.execute("SELECT count(*) FROM source_failures").fetchone()[0] == 3
