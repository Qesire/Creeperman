"""Parse a downloading original while keeping every result provisional.

The producer retains the original once. Sequential adapters borrow its blocking
stream; EOF means the producer has completed successfully, never temporary lack
of bytes. Known-length inputs can bind the final SHA in place in their private
result. If length is unknown, canonical record fragments are spooled and then
bound in a sequential copy without another JSON decode or parse.
"""
from contextlib import ExitStack, nullcontext
import gzip
import hashlib
import io
import mmap
import os
from pathlib import Path
import tempfile

from .core import YEARS, canonical
from .source_formats import FORMATS
from .source_precheck import LENGTHS, checksum, size_value
from .source_stream_io import opened


SEEK_REQUIRED = frozenset(("iso9660", "pdf", "winhelp", "installshield-v3", "archive-parquet", "archive-zip", "usenet-zip"))
STREAM_FORMATS = tuple(fmt for fmt in FORMATS if fmt not in SEEK_REQUIRED)
CHUNK_BYTES = 1024 * 1024
BIND_WINDOW_BYTES = 4 * 1024 * 1024
_TAGS = {"observation": b"O", "source_link": b"L", "rejection": b"R"}
_KINDS = {value: key for key, value in _TAGS.items()}


def stream_capable(task):
    """Whether the adapter can consume one forward-only original stream."""
    return isinstance(task, dict) and task.get("format") in STREAM_FORMATS


class InputMismatch(ValueError):
    """The complete stream contradicts its declared original identity."""


class _HashedInput(io.RawIOBase):
    def __init__(self, stream, algorithms):
        super().__init__()
        self.stream = stream
        self.hashes = {name: hashlib.new(name, usedforsecurity=False) for name in {"sha256", *algorithms}}
        self.size = 0
        self.eof = False

    def readable(self):
        return True

    def readinto(self, target):
        self._checkClosed()
        count = self.stream.readinto(target)
        if count is None:
            raise BlockingIOError("source parser requires a blocking input stream")
        if count < 0 or count > len(target):
            raise ValueError("invalid source stream read size")
        if count:
            value = memoryview(target)[:count]
            for digest in self.hashes.values():
                digest.update(value)
            self.size += count
        else:
            self.eof = True
        return count

    @property
    def ref(self):
        return {"sha256": self.hashes["sha256"].hexdigest(), "bytes": self.size}


class _PrefixInput(io.RawIOBase):
    """Replay a tiny consumed signature without seeking the downloading file."""

    def __init__(self, prefix, stream):
        super().__init__()
        self.prefix, self.stream = prefix, stream

    def readable(self):
        return True

    def readinto(self, target):
        self._checkClosed()
        if self.prefix:
            size = min(len(target), len(self.prefix))
            target[:size] = self.prefix[:size]
            self.prefix = self.prefix[size:]
            return size
        return self.stream.readinto(target)


def _checks(task, additional=None, expected_bytes=None):
    additional = {} if additional is None else additional
    declared = task.get("checksums") or {}
    if not isinstance(declared, dict) or not isinstance(additional, dict):
        raise ValueError("invalid source checksum claims")
    claims = dict(additional)
    for key, value in declared.items():
        if key in claims and claims[key] != value:
            raise ValueError("conflicting source checksum claims")
        claims[key] = value
    if any(key not in LENGTHS for key in claims):
        raise ValueError("invalid source checksum claims")
    checks = {algorithm: checksum(value, algorithm) for algorithm, value in claims.items()}
    size = size_value(task["expected_bytes"]) if task.get("expected_bytes") is not None else None
    if expected_bytes is not None:
        local_size = size_value(expected_bytes)
        if size is not None and size != local_size:
            raise InputMismatch("inconsistent source original byte size")
        size = local_size
    ref = task.get("input")
    if ref is not None:
        if checks.get("sha256", ref["sha256"]) != ref["sha256"] or size is not None and size != ref["bytes"]:
            raise InputMismatch("inconsistent source original binding")
        checks["sha256"], size = ref["sha256"], ref["bytes"]
    return checks, size


def _records(task, stream, report, *, temp_dir, workspace_reserve):
    from .source_execution import SOURCE_FORMATS, _member_parsed
    from .sources import records

    # Each established adapter may close its own text/buffer wrappers. Borrow
    # the decoded stream so the outer layer can still drain gzip trailers.
    with opened(Path("stream"), stream=stream) as borrowed:
        if task["format"] in ("archive-tar", "archive-auk"):
            from .source_packages import stream_records
            yield from stream_records(borrowed, task, progress=report, temp_dir=temp_dir,
                                      workspace_reserve=workspace_reserve, parse_member=_member_parsed)
        elif task["format"] in SOURCE_FORMATS:
            for line, row, error in records(Path("stream"), task["format"], stream=borrowed):
                if error is not None:
                    yield "rejection", {"reason": error, "input_record_line": line}
                elif row is not None:
                    yield "observation", row
        else:
            yield from _member_parsed(borrowed, task, report)


def _profile():
    return {"schema": "source-observation-profile-v1", "with_observed_year": 0,
            "without_observed_year": 0, "core_year_records": 0,
            "outside_core_year_records": 0, "explicit_reference_only_records": 0,
            "dated_reference_only_records": 0}


def _prepared(task, kind, record, profile):
    if kind == "observation":
        record = {**record, "source_id": task["source_id"], "origin_family": task["origin_family"]}
        year = record.get("observed_year")
        profile["without_observed_year" if year is None else "with_observed_year"] += 1
        if year is not None:
            profile["core_year_records" if year in YEARS else "outside_core_year_records"] += 1
        if record.get("year_evidence_for_target") is False:
            profile["explicit_reference_only_records"] += 1
            profile["dated_reference_only_records"] += int(year is not None)
    return canonical(record)


def _bind_input_sha(output, size, original, actual, expected_records, report):
    """Patch only each private line's fixed input SHA using bounded mmap views.

    The bytes field is already verified and has identical width. A tiny view
    overlap permits a 64-byte SHA to straddle the next aligned window. Each
    output byte is hashed once after patching; no offset list, per-row seek/write
    system calls, JSON decode or second full result file is needed.
    """
    prefix = canonical({"input": original})[:-2] + b',"record":'
    sha_offset = prefix.index(b'"sha256":"') + len(b'"sha256":"')
    replacement = actual["sha256"].encode("ascii")
    if len(replacement) != 64 or actual["bytes"] != original["bytes"]:
        raise ValueError("late source identity cannot use fixed-width binding")
    quantum = mmap.ALLOCATIONGRANULARITY
    window = max(quantum, (BIND_WINDOW_BYTES // quantum) * quantum)
    digest, at_line_start, records = hashlib.sha256(), True, 0
    for offset in range(0, size, window):
        amount = min(window, size - offset)
        length = min(amount + len(prefix), size - offset)
        with mmap.mmap(output.fileno(), length, access=mmap.ACCESS_WRITE, offset=offset) as view:
            position = 0
            while position < amount:
                if at_line_start:
                    if view[position:position + len(prefix)] != prefix:
                        raise ValueError("private result input binding prefix changed")
                    start = position + sha_offset
                    view[start:start + 64] = replacement
                    records += 1
                end = view.find(b"\n", position, amount)
                if end < 0:
                    at_line_start = False
                    break
                position, at_line_start = end + 1, True
            # Windows requires FlushViewOfFile before FlushFileBuffers; the
            # surrounding atomic writer fsyncs the descriptor after all views.
            view.flush()
            with memoryview(view) as mapped, mapped[:amount] as core:
                digest.update(core)
        report("binding_input", {"bound_result_bytes": offset + amount,
                                 "bound_records": records})
    if not at_line_start or records != expected_records:
        raise ValueError("private result record framing changed during input binding")
    return digest.hexdigest()


def parse_stream_to_file(task, stream, output_path, *, finalize_input, progress=None,
                         verification=None, workspace_reserve=None, metrics=None, membership=None,
                         additional_checksums=None, expected_bytes=None, observed=None):
    """Parse a blocking raw original and publish only after verified completion.

    ``finalize_input()`` returns ``{path, ref: {sha256, bytes}, verification?}``
    for the producer's durable original. ``verification`` may be its trusted
    local original certificate (or an ``original`` certificate in a mapping).
    An absent/stale certificate causes a full retained-original hash fallback.

    ``stream`` is owned by the caller and must implement ``readinto``; closing
    adapter wrappers does not close it. All original bytes, gzip trailers and
    declared digests are checked. Output and certificates become visible only
    after that barrier. Unknown task.input is filled in the returned manifest's
    task identity, without mutating the task supplied by the caller.

    Each call to ``workspace_reserve`` must create an independent reservation:
    unknown-identity record spool, final result and a Parquet member may coexist.
    The spool's physical bytes remain charged until the file is unlinked.
    A known input length permits a private fixed-width SHA placeholder followed
    by bounded in-place binding; no second result-sized spool is needed. If both
    length and SHA are unknown, canonical fragments use a separate record spool.
    ``metrics`` receives measured input/spool/final-binding bytes on success;
    it is a separate operational side channel, not a change to result identity.
    Additional checksums, local expected bytes and observed digests likewise never enter task identity.
    """
    from .source_execution import (_fingerprint, _original, _protected_original, _reporter,
                                   _reuse_original, _validate, _write_result)
    _validate(task, require_input=False)
    if metrics is not None and not isinstance(metrics, dict):
        raise TypeError("source stream metrics must be a dictionary")
    if not stream_capable(task):
        raise ValueError("source format requires a complete seekable original")
    checks, expected_size = _checks(task, additional_checksums, expected_bytes)
    destination = Path(output_path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    report, metadata = _reporter(progress)
    hashed = _HashedInput(stream, checks)
    final = {}
    with ExitStack() as stack:
        buffered = stack.enter_context(io.BufferedReader(hashed, buffer_size=64 * 1024))
        # BufferedReader.peek may legally return just one currently available
        # byte; read(2) waits for the complete signature (or verified EOF).
        prefix = buffered.read(2)
        framed = stack.enter_context(io.BufferedReader(_PrefixInput(prefix, buffered)))
        compressed = prefix == b"\x1f\x8b"
        decoded = stack.enter_context(gzip.GzipFile(fileobj=framed)) if compressed else framed

        def decoded_records(callback, member_space):
            yield from _records(task, decoded, callback, temp_dir=destination.parent,
                                workspace_reserve=member_space)
            # Some formats finish at an archive terminator or an explicit
            # unsupported-schema diagnostic. Never accept an unverified tail.
            while decoded.read(CHUNK_BYTES):
                pass
            while framed.read(CHUNK_BYTES):
                pass
            while buffered.read(CHUNK_BYTES):
                pass

        def finish():
            if final:
                source, fingerprint = final["path"], final["fingerprint"]
                if fingerprint != _fingerprint(source.stat()):
                    raise ValueError("source original changed during parsing")
                return source, fingerprint
            if not hashed.eof:
                raise ValueError("source stream has not reached verified EOF")
            if expected_size is not None and hashed.size != expected_size:
                raise InputMismatch("source original SHA-256 or byte size mismatch")
            if any(hashed.hashes[name].hexdigest() != value for name, value in checks.items()):
                raise InputMismatch("source original declared checksum mismatch")
            if observed is not None:
                observed.update(ref=hashed.ref,
                                checksums={name: digest.hexdigest() for name, digest in hashed.hashes.items()})
            completed = finalize_input()
            if not isinstance(completed, dict) or completed.get("ref") != hashed.ref:
                raise ValueError("producer original identity does not match parsed stream")
            source = Path(completed["path"])
            if source.resolve() == destination.resolve():
                raise ValueError("source original and execution output must be different files")
            stack.enter_context(_protected_original(source))
            proof = completed.get("verification")
            if isinstance(proof, dict) and "original" in proof:
                proof = proof["original"]
            reused = _reuse_original(source, hashed.ref, proof)
            actual, fingerprint, actual_compressed = reused if reused is not None else _original(source, report)
            if actual != hashed.ref or actual_compressed != compressed:
                raise ValueError("retained original does not match parsed stream")
            final.update(path=source, fingerprint=fingerprint)
            report("input_verified", {"input_bytes": hashed.size}, force=True)
            return source, fingerprint

        known = task.get("input")
        if known is not None:
            manifest = _write_result(task, destination, hashlib.sha256(canonical(task)).hexdigest(),
                                     {key: known[key] for key in ("sha256", "bytes")}, compressed,
                                     record_source=decoded_records,
                                     verified_source=finish, report=report, metadata=metadata,
                                     progress=progress, verification=verification,
                                     workspace_reserve=workspace_reserve, membership=membership)
            if metrics is not None:
                metrics.update(mode="direct", input_bytes=hashed.size, provisional_spool_bytes=0,
                               final_binding_bytes=0, patched_input_sha256_bytes=0, **manifest["stats"])
            return manifest

        if expected_size is not None:
            # A zero digest exists only in the private atomic staging file.
            # It is never a source claim, manifest, journal or published output.
            # A declared size binds the integer field's exact canonical width;
            # all actual bytes/digests must agree before the SHA is patched.
            provisional = {"sha256": "0" * 64, "bytes": expected_size}
            provisional_task = {**task, "input": provisional}

            def bind_output(output, size, records):
                actual = hashed.ref
                digest = _bind_input_sha(output, size, provisional, actual, records, report)
                bound_task = {**task, "input": actual}
                return actual, hashlib.sha256(canonical(bound_task)).hexdigest(), digest

            manifest = _write_result(provisional_task, destination, None, provisional, compressed,
                                     record_source=decoded_records, verified_source=finish,
                                     report=report, metadata=metadata, progress=progress,
                                     verification=verification, workspace_reserve=workspace_reserve,
                                     finalize_output=bind_output, membership=membership)
            if metrics is not None:
                metrics.update(mode="in_place_binding", input_bytes=hashed.size, provisional_spool_bytes=0,
                               final_binding_bytes=manifest["result"]["bytes"],
                               patched_input_sha256_bytes=64 * manifest["stats"]["records"], **manifest["stats"])
            return manifest

        # Without input SHA or size no final envelope can truthfully be produced.
        # Retain only the already encoded dynamic record, not a second raw
        # original or an in-memory list. JSON strings escape embedded newlines,
        # so one type byte + canonical(record) is an unambiguous private frame.
        fd, name = tempfile.mkstemp(prefix=".source-records-", suffix=".spool", dir=destination.parent)
        spool = Path(name)
        profile, amount, consumed = _profile(), 0, 0
        from .source_equivalence import ReferenceSignature
        reference_content = ReferenceSignature()
        counts = {"records": 0, "observations": 0, "source_links": 0, "rejected": 0}
        count_key = {"observation": "observations", "source_link": "source_links", "rejection": "rejected"}
        # Own the descriptor before reservation entry: even failed admission
        # must close and remove this private provisional file.
        with os.fdopen(fd, "wb") as spool_output:
            try:
                with ExitStack() as temporary:
                    space = temporary.enter_context(workspace_reserve(None) if workspace_reserve else nullcontext())
                    output = spool_output
                    def discard_spool():
                        output.close()
                        spool.unlink(missing_ok=True)
                    temporary.callback(discard_spool)
                    def member_space(size):
                        nonlocal consumed
                        if space is not None:
                            output.flush()
                            if amount != consumed:
                                space.consume(amount)
                                consumed = amount
                            space.trim()
                        return workspace_reserve(size)

                    for kind, record in decoded_records(report, member_space if workspace_reserve else None):
                        if kind == "observation":
                            reference_content.add(record)
                            if membership is not None:
                                membership.observe(record.get("hostname"), record.get("observed_year"))
                        raw = _TAGS[kind] + _prepared(task, kind, record, profile)
                        if space is not None:
                            if amount > consumed and amount + len(raw) > space.reserved:
                                output.flush()
                                space.consume(amount)
                                consumed = amount
                            space.ensure(amount + len(raw))
                        output.write(raw)
                        amount += len(raw)
                        counts["records"] += 1
                        counts[count_key[kind]] += 1
                        if space is not None and amount - consumed >= 8 * CHUNK_BYTES:
                            output.flush()
                            space.consume(amount)
                            consumed = amount
                        if progress is not None:
                            report("parsing", {**counts, "provisional_spool_bytes": amount,
                                               "stream_input_bytes": hashed.size})
                    output.flush()
                    if space is not None:
                        if amount != consumed:
                            space.consume(amount)
                        space.trim()
                    output.close()
                    finish()
                    bound_task = {**task, "input": hashed.ref}

                    def encoded_records(callback, member_space):
                        with spool.open("rb") as source:
                            for line in source:
                                yield _KINDS[line[:1]], line[1:-1]

                    manifest = _write_result(bound_task, destination, hashlib.sha256(canonical(bound_task)).hexdigest(),
                                             hashed.ref, compressed, record_source=encoded_records,
                                             verified_source=finish, report=report, metadata=metadata,
                                             progress=progress, verification=verification,
                                             workspace_reserve=workspace_reserve,
                                             encoded_records=True, prepared_profile=profile,
                                             prepared_reference_content=reference_content.report())
                    if metrics is not None:
                        metrics.update(mode="record_spool", input_bytes=hashed.size,
                                       provisional_spool_bytes=amount,
                                       final_binding_bytes=manifest["result"]["bytes"],
                                       patched_input_sha256_bytes=0, **manifest["stats"])
                    return manifest
            finally:
                spool_output.close()
                spool.unlink(missing_ok=True)
