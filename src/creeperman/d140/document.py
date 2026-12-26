"""Whole, bounded source acquisition and production parsing. No network in the parser."""
from __future__ import annotations

import gzip
import hashlib
import io
import os
import xml.etree.ElementTree as ET
from contextlib import contextmanager, nullcontext

from .. import source_execution as execution
from ..core import canonical
from ..source_input_validation import (
    PROBE_BYTES,
    _html_signature,
    _text_prefix,
    validate_original,
)
from . import cdxj, evidence, native, ocr
from .acquire import Acquisition, Stop, open_source
from .common import CHUNK, fingerprint, require, sync
from .outbox import description
from .. import source_stream_parser


class _Space:
    """Bound the production writer's private result to the reserved scratch."""
    def __init__(self, size, members=0):
        self.reserved = size
        self.members = members

    @contextmanager
    def reserve(self, expected):
        if expected is None:
            yield self
            return
        if type(expected) is not int or not 0 <= expected <= self.members or not self.members:
            raise Stop("member_exceeds_reservation", "blocked")
        self.members -= expected
        try:
            yield _Space(expected)
        finally:
            self.members += expected

    def ensure(self, value):
        if value > self.reserved:
            raise Stop("parser_result_exceeds_reservation", "blocked")

    consume = ensure

    def trim(self):
        pass


def _text_content(task, prefix):
    """Reject positive type contradictions without guessing quality or dates."""
    if task["format"] not in ("html", "tei") and _html_signature(prefix) in (
            "<!doctype html", "<html", "<head", "<body"):
        raise Stop("unexpected_html_original", "blocked")
    if prefix.startswith((b"%PDF-", b"PK\x03\x04", b"\x89PNG\r\n\x1a\n", b"GIF87a", b"GIF89a",
                          b"\x7fELF", b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1")):
        raise Stop("unexpected_binary_original", "blocked")
    if "\x00" in _text_prefix(prefix):
        charset = str(task["options"].get("charset", "")).lower().replace("-", "")
        if not charset.startswith(("utf16", "utf32")) and prefix.count(b"\x00") >= max(4, len(prefix) // 4):
            raise Stop("unexpected_binary_original", "blocked")


def _verify(path, task, progress, ranges=()):
    checks = {k: hashlib.new(k, usedforsecurity=False)
              for k in {"sha256", *task["acquisition"]["checksums"]}}
    size = 0
    with path.open("rb") as stream:
        identity = execution._fingerprint(os.fstat(stream.fileno()))
        compressed = stream.peek(2)[:2] == b"\x1f\x8b"
        # Check the assembled bytes against each transfer receipt in the
        # same pass as the whole-file checks, even without a prior digest.
        for part in ranges or (None,):
            if part:
                segment = hashlib.sha256()
            while not part or size < part["end"]:
                chunk = stream.read(min(CHUNK, part["end"] - size) if part else CHUNK)
                if not chunk:
                    break
                size += len(chunk)
                if size > native.bound(task):
                    raise Stop("source_version_changed", "blocked")
                for h in checks.values():
                    h.update(chunk)
                if part:
                    segment.update(chunk)
                progress("verify", size)
            if part and (size != part["end"] or segment.hexdigest() != part["sha256"]):
                raise Stop("range_content_changed", "blocked")
        if ranges and stream.read(1):
            raise Stop("source_version_changed", "blocked")
    actual = {k: h.hexdigest() for k, h in checks.items()}
    if (task["input"]["bytes"] not in (None, size)
            or any(actual[k] != v for k, v in task["acquisition"]["checksums"].items())):
        raise Stop("source_version_changed", "blocked")
    validate_original(task, path)
    if compressed:
        # A small compressed body cannot authorize unbounded parser memory or CPU.
        with gzip.open(path, "rb") as stream:
            prefix = stream.read(PROBE_BYTES)
            expanded = len(prefix)
            while chunk := stream.read(CHUNK):
                expanded += len(chunk)
                if expanded > (512 * native.MIB if task["format"] in ("warc", "arc") else native.MAX_OBJECT):
                    raise Stop("inflated_document_too_large", "blocked")
    else:
        with path.open("rb") as stream:
            prefix = stream.read(PROBE_BYTES)
    if task["format"] in ("warc", "arc"):
        pass  # The archive reader processes native binary headers and compressed members.
    elif task["format"] == "iso9660":
        require(not compressed, "ISO requires uncompressed media")
    elif task["format"] == "pdf":
        require(not compressed and prefix.startswith(b"%PDF-"), "not a PDF member")
    else:
        _text_content(task, prefix)
    require(identity == execution._fingerprint(path.stat()), "source changed during verification")
    return {"sha256": actual["sha256"], "bytes": size}, actual, identity, compressed


class _Probe(io.FileIO):
    """Never supply a synthetic EOF to the original format adapter."""
    max_bytes = native.MAX_INSPECT

    def read(self, size=-1):
        if size and self.tell() >= self.max_bytes:
            raise Stop("inspection_prefix_inconclusive", "blocked")
        return super().read(size)


class _Segment:
    def __init__(self, stream):
        self.stream, self.digest = stream, hashlib.sha256()

    def write(self, block):
        self.digest.update(block)
        self.stream.write(block)


def _ranges(task, transfer, scratch):
    """Read at most the inspection budget until a real in-scope record is observed."""
    total, url, etag = task["input"]["bytes"], task["source_url"], native.validator(task)
    receipts = []
    transfer.authorize(url)
    for start, end in ((0, native.MAX_INSPECT), (native.MAX_INSPECT, total)):
        with scratch.open("ab" if start else "xb") as stream:
            require(stream.tell() == start, "unexpected range cursor")
            segment = _Segment(stream)
            _, headers = transfer.get(url, segment, end-start, byte_range=(start, end, total),
                                       validators={"If-Match": etag} if etag else None)
            sync(stream)
        etag = headers["etag"]
        receipts.append({"start": start, "end": end, "etag": etag, "sha256": segment.digest.hexdigest()})
        native.validate_ranges(task, receipts)
        transfer.cost["ranges"] = receipts
        transfer.persist(transfer.cost)
        if not start:
            with scratch.open("rb") as stream:
                prefix = stream.read(PROBE_BYTES)
            if prefix.startswith(b"\x1f\x8b"):
                raise Stop("compressed_range_inspection_unsupported", "blocked")
            _text_content(task, prefix)
            with _Probe(scratch, "rb") as stream:
                trial = _trial(stream, task, native.execution_task(task, None, url), None)
            if trial["state"] != "scope_observed":
                raise Stop("inspection_prefix_inconclusive", "blocked")
    return {"retrieval_sha256": fingerprint(url), "ranges": receipts, "inspection": trial}


def _inspect(path, task, execution_task, on_progress):
    if task["action"] != "inspect":
        return None
    with path.open("rb") as stream:
        return _trial(stream, task, execution_task, on_progress)


def _trial(stream, task, execution_task, on_progress):
    from ..source_native_trial import inspect

    report = inspect(stream, {**execution_task, "inspection_prior": task["inspection_prior"]},
                     report=on_progress)
    require(report["state"] == "scope_observed" or
            (report["inspection_complete"] and report["state"] == "complete_without_scope"),
            "incomplete native inspection")
    # The trial's optional lead list is not evidence of complete extraction.
    return {k: report[k] for k in ("schema", "state", "inspection_complete", "evidence", "records",
                                    "stream_read_bytes", "cursor", "coverage_gaps")}


def _parse(path, output, task, parser, progress, limits, identity, compressed, fetched, proof):
    def on_progress(phase, counters, **kwargs):
        amount = counters.get("result_bytes") or counters.get("records")
        if type(amount) is int and amount:
            progress("parse", min(amount, limits.uncompressed))

    if "inspection" not in proof:
        proof["inspection"] = _inspect(path, task, parser, on_progress)
    space = _Space(limits.uncompressed, native.ISO_MEMBER_SPACE if task["format"] == "iso9660" else 0)
    if task["format"] in ("periodical", "cdxj", "warc", "arc"):
        def read(report, member_space):
            if task["format"] in ("warc", "arc"):
                from .captures import captures
                yield from captures(path, task["format"])
                return
            if fetched is not None:
                yield from ocr.observations(fetched)
                return
            for ordinal, raw in enumerate(cdxj.physical_lines(path, limits.line), 1):
                value = cdxj.observation(raw, ordinal)
                kind = value.pop("type")
                yield kind, value

        report, metadata = execution._reporter(on_progress)
        manifest = execution._write_result(
            parser, output, hashlib.sha256(canonical(parser)).hexdigest(), parser["input"], compressed,
            record_source=read, verified_source=lambda: (path, identity), report=report, metadata=metadata,
            progress=on_progress, verification=None, workspace_reserve=space.reserve)
    else:
        verification = {"schema": execution.LOCAL_ORIGINAL_VERIFICATION_SCHEMA, "ref": parser["input"],
                        "identity": list(identity), "path": str(path.resolve())}
        manifest = execution.parse_to_file(parser, path, output, progress=on_progress,
                                           workspace_reserve=space.reserve, original_verification=verification)
    if task["format"] == "iso9660":
        native.iso_result(manifest, view_only=task["contract"] == "retained-iso9660-view-v1")
    proof["parser"] = manifest


_STREAM_FORMATS = frozenset(("text", "html", "tei", "json-metadata", "urls", "hosts", "cdx"))
_STREAM_SCHEMA = "d140-stream-parse-v1"


def _streamable(task, path):
    if task["format"] not in _STREAM_FORMATS or task["action"] != "consume" or native.ranged(task):
        return False
    with path.open("rb") as stream:
        return stream.read(2) != b"\x1f\x8b"


def _parse_stream(path, output, task, url, progress, limits, proof):
    claimed = task["input"] if all(task["input"].get(key) is not None for key in ("sha256", "bytes")) else None
    parser = native.execution_task(task, claimed, url)
    observed, metrics = {}, {}
    space = _Space(limits.uncompressed)

    def on_progress(phase, counters, **kwargs):
        amount = counters.get("result_bytes") or counters.get("records")
        if type(amount) is int and amount:
            progress("parse", min(amount, limits.uncompressed))

    with path.open("rb") as stream:
        identity = execution._fingerprint(os.fstat(stream.fileno()))
        require(identity == execution._fingerprint(path.stat()), "source changed before parsing")

        def finalize():
            ref = dict(observed.get("ref") or {})
            if set(ref) != {"sha256", "bytes"} or ref["bytes"] > native.bound(task):
                raise Stop("source_version_changed", "blocked")
            require(identity == execution._fingerprint(os.fstat(stream.fileno()))
                    == execution._fingerprint(path.stat()), "source changed during parsing")
            with path.open("rb") as probe:
                _text_content(task, probe.read(PROBE_BYTES))
            validate_original(task, path)
            certificate = {"schema": execution.LOCAL_ORIGINAL_VERIFICATION_SCHEMA,
                           "ref": ref, "identity": list(identity), "path": str(path.resolve())}
            return {"path": path, "ref": ref, "verification": certificate}

        try:
            manifest = source_stream_parser.parse_stream_to_file(
                parser, stream, output, finalize_input=finalize, progress=on_progress,
                workspace_reserve=space.reserve, metrics=metrics, observed=observed,
                additional_checksums=task["acquisition"]["checksums"], expected_bytes=identity[2])
        except source_stream_parser.InputMismatch as exc:
            raise Stop("source_version_changed", "blocked") from exc
    proof["inspection"] = None
    proof["parser"] = manifest
    proof["stream"] = {"schema": _STREAM_SCHEMA, "mode": metrics["mode"],
                       "input_bytes": metrics["input_bytes"]}
    ref = manifest["input"]
    verified = observed["checksums"]
    return ref, verified, identity


def _input(task, worker, transfer, scratch):
    etag = native.validator(task)
    if "container" in task["acquisition"]["qualifiers"]:
        from .member_ranges import fetch
        return scratch, None, {}, {"member_ranges": fetch(task, transfer, scratch)}
    if task["format"] == "periodical":
        fetched, checks, proof = ocr.fetch(task, worker.inputs, transfer, worker.ocr_labels)
        with scratch.open("xb") as stream:
            stream.write(fetched[0])
            sync(stream)
        return scratch, fetched, checks, {"edition": proof}
    if native.ranged(task):
        return scratch, None, {}, _ranges(task, transfer, scratch)
    if transfer:
        with scratch.open("xb") as stream:
            final, _ = transfer.read(task["source_url"], stream, native.bound(task),
                                     exact=task["input"]["bytes"] is not None, etag=etag)
            sync(stream)
        return scratch, None, {}, {"retrieval_sha256": fingerprint(final)}
    if not worker.inputs:
        raise Stop("retained_input_unavailable", "blocked")
    path = worker.inputs / task["input"]["sha256"]
    if not path.is_file() and task["origin_family"] == "pastinter" and task["format"] == "html":
        # The publisher store is already content-addressed. Reuse the
        # original in place with all the usual input and digest checks.
        path = path.with_suffix(".body")
    if not path.is_file():
        raise Stop("retained_input_unavailable", "blocked")
    return path, None, {}, {}


def process(worker, lease, cost, progress):
    task = description(lease)
    transfer = None
    if task["transport"] == "https":
        if worker.box.kind == "synthetic_fixture" and worker.opener is open_source:
            raise Stop("fixture_network_disabled", "blocked")
        transfer = Acquisition(lease, cost, worker.box.update_cost, agent=worker.agent,
                               opener=worker.opener, clock=worker.clock, timeout=worker.limits.timeout,
                               progress=progress)
    scratch = worker.box.scratch / (lease["attempt_id"] + ".part")
    output = worker.box.scratch / (lease["attempt_id"] + ".result.part")
    try:
        with transfer.connections() if transfer else nullcontext():
            path, fetched, checks, proof = _input(task, worker, transfer, scratch)
        require(not path.is_symlink(), "symlink is not an original")
        with execution._protected_original(path):
            url = fetched[1]["source_url"] if fetched else task["source_url"]
            if _streamable(task, path):
                ref, verified, identity = _parse_stream(
                    path, output, task, url, progress, worker.limits, proof)
            else:
                ref, verified, identity, compressed = _verify(path, task, progress, proof.get("ranges"))
                parser = native.execution_task(task, ref, url)
                _parse(path, output, task, parser, progress, worker.limits, identity, compressed, fetched, proof)
            if checks and checks["sha256"] != ref["sha256"]:
                raise Stop("original_changed", "blocked")
            if task.get("recovery_input", ref) != ref:
                raise Stop("recovery_content_changed", "blocked")
            require(execution._fingerprint(path.stat()) == identity, "source changed during parse")
        manifest = proof["parser"]
        binding = {"input": ref, "checksums": {**checks, **verified}, "url": url,
                   "etag": proof["ranges"][0]["etag"] if "ranges" in proof else native.validator(task),
                   "proof": fingerprint(proof),
                   "result": manifest["result"], "records": manifest["stats"]["records"],
                   "inspection": (proof["inspection"] or {}).get("state")}
        if "member_ranges" in proof:
            from .member_ranges import totals
            binding.update(totals(proof["member_ranges"]))
        native.validate_binding(task, binding)
        cost["input_verified_bytes"] = ref["bytes"]
        worker.box.update_cost(cost)
        evidence.pack_document(worker, lease, task, output, binding, proof, progress)
        return "complete", "document_verified"
    except ET.ParseError as exc:
        raise Stop("invalid_source_xml", "blocked") from exc
    except LookupError as exc:
        # ElementTree raises a plain LookupError for unknown XML encodings.
        # Do not hide unrelated KeyError or IndexError failures.
        if task["format"] != "tei" or type(exc) is not LookupError:
            raise
        raise Stop("invalid_source_xml", "blocked") from exc
    finally:
        output.unlink(missing_ok=True)
        scratch.unlink(missing_ok=True)
