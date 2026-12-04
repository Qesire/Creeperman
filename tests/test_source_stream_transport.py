"""Growing local originals; fixtures never enter production evidence stores."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
import os
from pathlib import Path
import threading
import time

import pytest

from creeperman import source_stream_transport as transport


def terminal(path, value):
    temporary = path.with_suffix(".next")
    temporary.write_text(json.dumps(value), encoding="utf-8")
    os.replace(temporary, path)


def complete(state, original, raw):
    value = {"state": "complete", "path": str(original),
             "ref": {"sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw)},
             "proof": {"synthetic_fixture": True}}
    terminal(state, value)
    return value


def test_growing_original_does_not_confuse_temporary_eof_with_completion(tmp_path):
    partial, state, final = (tmp_path / n for n in ("original.partial", "state.json", "original"))
    first, last = b"first fixture\n", b"second fixture\n"
    partial.write_bytes(first)
    with transport.GrowingOriginal(partial, state, poll_interval=.002) as reader:
        assert reader.read(len(first)) == first
        assert reader.tell() == len(first)
        waiting = threading.Event()

        def tail():
            waiting.set()
            return reader.read(len(last))

        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(tail)
            try:
                assert waiting.wait(2)
                time.sleep(.02)
                assert not future.done()
                with partial.open("ab") as output:
                    output.write(last)
                    output.flush()
                    os.fsync(output.fileno())
                assert future.result(timeout=2) == last
                os.replace(partial, final)
                expected = complete(state, final, first + last)
                assert reader.read(1) == b""
                assert reader.finalize_input() == expected
                assert reader.input_wait_seconds > 0
            finally:
                if not state.exists():
                    terminal(state, {"state": "error", "error": "fixture cleanup"})


def test_reader_opens_published_path_when_producer_finished_before_child_started(tmp_path):
    partial, state, final = (tmp_path / n for n in ("missing.partial", "state.json", "original"))
    raw = b"already durable fixture"
    final.write_bytes(raw)
    expected = complete(state, final, raw)
    reader = transport.GrowingOriginal(partial, state)
    with io.BufferedReader(reader, buffer_size=7) as buffered:
        assert buffered.read() == raw
    assert reader.closed
    assert reader.finalize_input() == expected
    assert reader.input_wait_seconds == 0


def test_complete_empty_original_has_real_eof(tmp_path):
    original, state = tmp_path / "original", tmp_path / "state.json"
    original.write_bytes(b"")
    complete(state, original, b"")
    with transport.GrowingOriginal(original, state) as reader:
        assert reader.read(0) == b""
        assert reader.read(1) == b""
        assert reader.finalize_input()["ref"]["bytes"] == 0


def test_same_bytes_published_by_peer_allow_partial_unlink_while_reader_is_open(tmp_path):
    partial, state, final = (tmp_path / n for n in ("original.partial", "state.json", "existing"))
    raw = b"same fixture object" * 4
    partial.write_bytes(raw)
    final.write_bytes(raw)
    with transport.GrowingOriginal(partial, state) as reader:
        assert reader.read(3) == raw[:3]
        partial.unlink()
        complete(state, final, raw)
        assert reader.read() == raw[3:]
        assert reader.finalize_input()["path"] == str(final)


def test_producer_failure_aborts_waiting_reader_instead_of_publishing_prefix(tmp_path):
    partial, state = tmp_path / "original.partial", tmp_path / "state.json"
    partial.write_bytes(b"prefix")
    with transport.GrowingOriginal(partial, state, poll_interval=.002) as reader:
        assert reader.read(6) == b"prefix"
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(reader.read, 1)
            terminal(state, {"state": "error", "error": "declared md5 mismatch"})
            with pytest.raises(transport.StreamAborted, match="md5 mismatch"):
                future.result(timeout=2)
        with pytest.raises(transport.StreamAborted):
            reader.finalize_input()


@pytest.mark.parametrize("control", ["stop_file", "shutdown_file"])
def test_stop_cancels_reader_waiting_for_first_byte(tmp_path, control):
    stop = tmp_path / "stop"
    with transport.GrowingOriginal(tmp_path / "missing", tmp_path / "state", **{control: stop},
                                   poll_interval=.002) as reader:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(reader.read, 1)
            stop.touch()
            with pytest.raises(transport.StreamStopped):
                future.result(timeout=2)


def test_dead_parent_without_terminal_does_not_leave_parser_waiting(tmp_path, monkeypatch):
    monkeypatch.setattr(transport, "process_running", lambda identity: False)
    with transport.GrowingOriginal(tmp_path / "missing", tmp_path / "state", parent_identity={"pid": 9}) as reader:
        with pytest.raises(transport.StreamAborted, match="no longer running"):
            reader.read(1)


def test_successful_terminal_survives_parent_exit(tmp_path, monkeypatch):
    original, state = tmp_path / "original", tmp_path / "state.json"
    raw = b"durable completed fixture"
    original.write_bytes(raw)
    complete(state, original, raw)
    monkeypatch.setattr(transport, "process_running", lambda identity: False)
    with transport.GrowingOriginal(original, state, parent_identity={"pid": 9}) as reader:
        assert reader.read() == raw
        assert reader.finalize_input()["ref"]["bytes"] == len(raw)


def test_truncated_open_original_fails(tmp_path):
    original, state = tmp_path / "original", tmp_path / "state.json"
    original.write_bytes(b"long fixture")
    with transport.GrowingOriginal(original, state) as reader:
        assert reader.read(5) == b"long "
        original.write_bytes(b"x")
        with pytest.raises(transport.StreamAborted, match="truncated"):
            reader.read(1)


@pytest.mark.parametrize("delta", [-1, 1])
def test_terminal_size_mismatch_fails(tmp_path, delta):
    original, state = tmp_path / "original", tmp_path / "state.json"
    raw = b"fixture"
    original.write_bytes(raw)
    value = complete(state, original, raw)
    value["ref"]["bytes"] += delta
    terminal(state, value)
    with transport.GrowingOriginal(original, state) as reader:
        assert reader.read(len(raw)) == raw
        with pytest.raises(transport.StreamAborted, match="byte count"):
            reader.read(1)


def test_terminal_is_not_enough_until_input_was_consumed(tmp_path):
    original, state = tmp_path / "original", tmp_path / "state.json"
    original.write_bytes(b"fixture")
    complete(state, original, b"fixture")
    with transport.GrowingOriginal(original, state) as reader:
        with pytest.raises(transport.StreamAborted, match="complete EOF"):
            reader.finalize_input()
        assert not reader.seekable()
        with pytest.raises(io.UnsupportedOperation):
            reader.seek(0)


def test_wait_complete_preserves_early_error_diagnosis_without_claiming_full_parse(tmp_path):
    original, state = tmp_path / "original", tmp_path / "state.json"
    raw = b"<html>placeholder fixture</html>"
    original.write_bytes(raw)
    with transport.GrowingOriginal(original, state, poll_interval=.002) as reader:
        assert reader.read(6) == b"<html>"
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(reader.wait_complete)
            expected = complete(state, original, raw)
            assert future.result(timeout=2) == expected
        with pytest.raises(transport.StreamAborted, match="complete EOF"):
            reader.finalize_input()


def test_terminal_replacement_works_while_shared_reader_is_open(tmp_path):
    state = tmp_path / "state.json"
    terminal(state, {"state": "streaming"})
    with transport._open_shared_binary(state) as held:
        terminal(state, {"state": "error", "error": "fixture"})
        assert json.loads(held.read()) == {"state": "streaming"}
    assert json.loads(state.read_text())["state"] == "error"


def test_publish_between_read_eof_and_stat_is_retried(tmp_path, monkeypatch):
    original, state = tmp_path / "original", tmp_path / "state.json"
    original.write_bytes(b"prefix")
    real_open = transport._open_shared_binary

    class RacingSource:
        def __init__(self, inner):
            self.inner, self.added = inner, False

        def fileno(self):
            return self.inner.fileno()

        def readinto(self, view):
            result = self.inner.readinto(view)
            if result == 0 and not self.added:
                self.added = True
                with original.open("ab") as writer:
                    writer.write(b"tail")
                complete(state, original, b"prefixtail")
            return result

        def close(self):
            self.inner.close()

    monkeypatch.setattr(transport, "_open_shared_binary", lambda p: RacingSource(real_open(p))
                        if Path(p) == original else real_open(p))
    with transport.GrowingOriginal(original, state) as reader:
        assert reader.read(6) == b"prefix"
        assert reader.read(4) == b"tail"
        assert reader.read(1) == b""
        assert reader.finalize_input()["ref"]["bytes"] == 10


def test_eof_polling_backs_off_and_resets_on_real_bytes(tmp_path, monkeypatch):
    original, state = tmp_path / "original", tmp_path / "state.json"
    original.write_bytes(b"")
    sleeps = []

    def producer(delay):
        sleeps.append(delay)
        if len(sleeps) in (5, 6):
            with original.open("ab") as output:
                output.write(b"x" if len(sleeps) == 5 else b"y")
        if len(sleeps) == 6:
            complete(state, original, b"xy")

    monkeypatch.setattr(transport.time, "sleep", producer)
    with transport.GrowingOriginal(original, state) as reader:
        assert reader.read(1) == b"x"
        assert reader.read(1) == b"y"
        assert reader.read(1) == b""
    assert sleeps == [.02, .04, .08, .16, .25, .02]
