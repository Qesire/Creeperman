"""Run one parser beside its admitted download, publishing only verified input.

The producer owns the original and HTTP receipts. This process reads the same
growing disk object and may prepare private parser records, but the completed
original identity is required before a result, review or completion can escape.
"""
from __future__ import annotations

import hashlib
import time
from pathlib import Path

from .core import canonical
from .source_execution import SCHEMA
from .source_storage_space import SpaceReservations, StoragePressure


def parse_job(task, original, terminal, output, cancel_file, shutdown_file=None,
              review_config=None, review_cache=None, worker_id="source-worker",
              storage_root=None, storage_group=None, parent_identity=None):
    # Import the worker lazily: it submits this top-level function through a
    # spawn pool, and its existing review/checkpoint path remains authoritative.
    from .source_worker import WorkStopped, _disk_full, _json, _parse_job, _snapshot
    from .source_stream_parser import parse_stream_to_file
    from .source_stream_transport import GrowingOriginal, StreamStopped

    output, terminal = Path(output), Path(terminal)
    progress_io = {"write_errors": 0, "last_write_error": None}
    started_at, begin, cpu_begin = time.time(), time.monotonic(), time.process_time()

    def progress(phase, counters):
        if (cancel_file and Path(cancel_file).exists()
                or shutdown_file and Path(shutdown_file).exists()):
            raise WorkStopped("streaming source parser stop requested")
        error = _snapshot(output.parent / "progress.json",
                          {"phase": phase, **counters, "at": time.time(),
                           "streaming": True, "progress_io": progress_io})
        if error:
            progress_io["write_errors"] += 1
            progress_io["last_write_error"] = error

    storage = SpaceReservations(storage_root, group=storage_group) if storage_root else None

    def workspace_reserve(size):
        import uuid
        return storage.reserve("stream-parser:" + uuid.uuid4().hex, size,
                               kind="result" if size is None else "workspace")

    proof, completed, stream_metrics = {}, {}, {}
    with GrowingOriginal(original, terminal, stop_file=cancel_file,
                         shutdown_file=shutdown_file, parent_identity=parent_identity) as source:
        def finalize():
            value = source.finalize_input()
            # Preserve the existing negative input classification (for example
            # HTML posing as ARC) on the verified complete original as well.
            from .source_input_validation import validate_original
            validate_original(task, value["path"])
            completed.update(value)
            return value

        screen = None
        if review_config is not None and review_cache is not None:
            try:
                from .source_review import _context
                from .year_masks import MembershipScreen
                context = _context(review_config, review_cache)
                if context.index is not None:
                    screen = MembershipScreen(index=context.index)
            except (OSError, ValueError, KeyError, TypeError):
                screen = None
        try:
            manifest = parse_stream_to_file(task, source, output, finalize_input=finalize,
                progress=progress, verification=proof, metrics=stream_metrics, membership=screen,
                **({"workspace_reserve": workspace_reserve} if storage is not None else {}))
        except (WorkStopped, StreamStopped) as exc:
            raise WorkStopped("streaming source parser stop requested") from exc
        except Exception as exc:
            if isinstance(exc, StoragePressure) or _disk_full(exc):
                raise
            # Early parser errors do not stop original retention. Once its
            # producer completes, let the established input checker distinguish
            # a positive HTML mismatch from a generic malformed archive.
            try:
                value = source.wait_complete()
            except StreamStopped as stopped:
                raise WorkStopped("streaming source parser stop requested") from stopped
            from .source_input_validation import validate_original
            validate_original(task, value["path"])
            raise
        if screen is not None:
            manifest["membership_profile"] = screen.finalize()
        waited = source.input_wait_seconds
    elapsed = time.monotonic() - begin
    manifest["timings"] = {"started_at": started_at, "finished_at": time.time(),
        "active_seconds": max(0., elapsed - waited), "elapsed_seconds": elapsed,
        "input_wait_seconds": waited, "cpu_seconds": time.process_time() - cpu_begin,
        "semantics": "elapsed_parser_work_excluding_wait_for_growing_original"}
    manifest["streaming"] = stream_metrics
    bound = {**task, "schema": SCHEMA, "input": completed["ref"]}
    if manifest["task_sha256"] != hashlib.sha256(canonical(bound)).hexdigest():
        raise ValueError("streamed result does not bind its completed source task")
    _json(output.with_suffix(".manifest.json"), {"manifest": manifest, "verification": proof})
    result = _parse_job(bound, completed["path"], output, cancel_file, shutdown_file,
                       review_config, review_cache, worker_id, storage_root, storage_group)
    prior = result.get("progress_io", {})
    result["progress_io"] = {"write_errors": progress_io["write_errors"] + prior.get("write_errors", 0),
        "last_write_error": prior.get("last_write_error") or progress_io["last_write_error"]}
    result["streaming"] = {**stream_metrics, "input_wait_seconds": waited, "elapsed_seconds": elapsed,
                           "active_seconds": manifest["timings"]["active_seconds"]}
    return result
