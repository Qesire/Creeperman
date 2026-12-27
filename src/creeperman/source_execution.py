"""Parse bound source originals locally, without a baseline or network access.

The JSONL result is transportable evidence for central review, not a qualified
host-year batch.  A worker needs the original and its task binding only; neither
Bloom matches nor a missing baseline may suppress an observation here.
"""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
from functools import partial
import gzip
import hashlib
import importlib.util
import io
import os
import re
import tempfile
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from .core import YEARS, canonical
from .extract import References, resolved_html_clues
from .source_candidates import COMMON_CRAWL, common_source_url
from .source_document_metadata import DocumentLinks, DocumentMetadata
from .source_frontier import LinkParser, normalize_doi, safe_url
from .sources import FORMATS as SOURCE_FORMATS, records
from .source_formats import FORMATS
from .source_text import LiteralScanner, decoded_chunks, observation as literal_observation, query_url

SCHEMA = "source-execution-v1"
RESULT_SCHEMA = "source-execution-result-v1"
LOCAL_ORIGINAL_VERIFICATION_SCHEMA = "source-original-local-verification-v1"
CHUNK_BYTES = 1024 * 1024
_HTML_MEMBER_START = re.compile(br"(?:\xef\xbb\xbf)?\s*<(?:html[\s>]|!doctype\s+html[\s>])", re.I)


def parser_capabilities():
    """Advertise adapters available in this environment, before acquiring bytes."""
    unavailable = {}
    containers = ("iso9660", "archive-tar", "archive-zip")
    dependencies = (("warcio.archiveiterator", ("warc", "arc", *containers), "archive"),
                    ("pycdlib", ("iso9660",), "media"),
                    ("ijson", ("json-metadata", *containers), "source"),
                    ("pypdf", ("pdf", *containers), "source"),
                    ("pyarrow.parquet", ("archive-parquet", *containers), "parquet"),
                    ("dclimplode", ("installshield-v3", *containers), "source"))
    for module, formats, extra in dependencies:
        try:
            available = importlib.util.find_spec(module) is not None
        except (ImportError, ValueError, AttributeError):
            available = False
        if not available:
            for fmt in formats:
                unavailable[fmt] = module + " is unavailable; install creeperman[" + extra + "]"
    from .source_equivalence import parser_code, parser_view
    try:
        from .source_hfs import reader_identity
    except ImportError:
        hfs = {"available": False, "backend": "diskarc-classic-hfs", "revision": "unavailable"}
    else:
        hfs = reader_identity()
    return {"reader_capabilities": {"classic_hfs": hfs}, "formats": [fmt for fmt in FORMATS if fmt not in unavailable], "unavailable_formats": unavailable,
            "parser_view": parser_view(), "parser_code": parser_code()}


class _SourcePath(os.PathLike):
    """Give existing adapters gzip identity even for a hash-named object."""

    def __init__(self, path, compressed):
        self.path = path
        self.suffix = ".gz" if compressed else ""

    def __fspath__(self):
        return os.fspath(self.path)

    def open(self, *args, **kwargs):
        return self.path.open(*args, **kwargs)


def _fingerprint(stat):
    # Windows descriptor and path stats can disagree on st_ctime's meaning.
    change_time = stat.st_birthtime_ns if os.name == "nt" and hasattr(stat, "st_birthtime_ns") else stat.st_ctime_ns
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, change_time


@contextmanager
def _protected_original(path):
    """Keep Windows input bytes fixed while path-based adapters reopen them.

    FILE_SHARE_READ permits every existing reader, but does not permit a writer
    or delete/replace handle. The protection spans verification and publication;
    unlike timestamp checks, it also works for same-sized writes in one tick.
    POSIX keeps its existing identity checks and incurs no second full read.
    """
    if os.name != "nt":
        yield
        return
    import ctypes
    from ctypes import wintypes
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    create = kernel.CreateFileW
    create.argtypes = (wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD,
                       wintypes.LPVOID, wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE)
    create.restype = wintypes.HANDLE  # Do not truncate a 64-bit native HANDLE.
    close = kernel.CloseHandle
    close.argtypes, close.restype = (wintypes.HANDLE,), wintypes.BOOL
    handle = create(str(path.resolve()), 0x80000000, 0x00000001, None, 3, 0x80, None)
    if handle == ctypes.c_void_p(-1).value:
        error = ctypes.WinError(ctypes.get_last_error())
        error.filename = os.fspath(path)
        raise error
    try:
        yield
    finally:
        if not close(handle):
            raise ctypes.WinError(ctypes.get_last_error())


def _validate(task, *, require_input=True):
    if not isinstance(task, dict) or task.get("schema") != SCHEMA:
        raise ValueError("invalid source execution task schema")
    for key in ("source_id", "origin_family", "source_url"):
        if not isinstance(task.get(key), str) or not task[key].strip():
            raise ValueError(f"source execution requires {key}")
    if not safe_url(task["source_url"]):
        raise ValueError("invalid source execution source URL")
    if COMMON_CRAWL.search(task["origin_family"]) or common_source_url(urlsplit(task["source_url"])):
        raise ValueError("Common Crawl source is excluded")
    if task.get("format") not in FORMATS:
        raise ValueError("unsupported source execution format")
    ref = task.get("input")
    if not require_input and ref is None:
        return
    if (not isinstance(ref, dict) or not isinstance(ref.get("sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", ref["sha256"])
            or type(ref.get("bytes")) is not int or ref["bytes"] < 0):
        raise ValueError("source execution requires the original SHA-256 and byte size")


def _original(path, report):
    digest, size = hashlib.sha256(), 0
    with path.open("rb") as source:
        before = _fingerprint(os.fstat(source.fileno()))
        magic = source.read(2)
        source.seek(0)
        while chunk := source.read(CHUNK_BYTES):
            digest.update(chunk)
            size += len(chunk)
            report("verifying_input", {"input_bytes": size})
        after = _fingerprint(os.fstat(source.fileno()))
    if before != after or after != _fingerprint(path.stat()):
        raise ValueError("source original changed during verification")
    return {"sha256": digest.hexdigest(), "bytes": size}, after, magic == b"\x1f\x8b"


def _reuse_original(path, expected, proof):
    """Reuse a local completed read only for the same final filesystem object.

    The caller creates this certificate after verifying and publishing bytes;
    it is never read from an execution task or a remote worker's manifest.
    Invalid or stale certificates merely lose the optimization. The normal
    full SHA-256 verification remains the fallback.
    """
    if not isinstance(proof, dict) or proof.get("schema") != LOCAL_ORIGINAL_VERIFICATION_SCHEMA:
        return None
    identity = proof.get("identity")
    ref = proof.get("ref")
    if (not isinstance(identity, list) or len(identity) != 5
            or any(type(value) is not int for value in identity)
            or not isinstance(ref, dict) or type(ref.get("bytes")) is not int
            or ref != expected or identity[2] != expected["bytes"]
            or not isinstance(proof.get("path"), str)
            or proof["path"] != str(path.resolve())):
        return None
    fingerprint = tuple(identity)
    if fingerprint != _fingerprint(path.stat()):
        return None
    # Validate the opened object as well as the pathname. Reading the magic is
    # necessary because hash-addressed originals have no reliable suffix.
    with path.open("rb") as source:
        if fingerprint != _fingerprint(os.fstat(source.fileno())):
            return None
        magic = source.read(2)
        if fingerprint != _fingerprint(os.fstat(source.fileno())):
            return None
    if fingerprint != _fingerprint(path.stat()):
        return None
    return dict(expected), fingerprint, magic == b"\x1f\x8b"


def _resolved_link(base, raw):
    # urljoin parses the authority before safe_url can validate it. A
    # malformed address in prose must not discard the surrounding document.
    try:
        resolved = urljoin(base, raw)
    except ValueError:
        return None
    return safe_url(resolved)


def _link(raw, source_url, context, position, **detail):
    if not raw or raw.startswith(("#", "mailto:", "javascript:")):
        return None
    doi = normalize_doi(raw)
    url = "https://doi.org/" + doi if doi else _resolved_link(source_url, raw)
    if not url:
        return None
    return {"url": url, "raw_url": raw, "context": context,
            "position": list(position), "surrounding_context": "", **detail}


def _literal_records(literal, task, locator):
    if literal["extraction"]["status"] != "accepted":
        yield "rejection", {**literal, "locator": locator}
        return
    row = literal_observation(literal, None, locator)
    if row is not None:
        row.update(year_evidence_for_target=False,
                   source_date_semantics="undated_document_reference",
                   source_observed_year=None, source_original_url=task["source_url"],
                   reference_role=row.get("reference_role", "text_reference"))
        yield "observation", row
    value = query_url(literal) if row is not None else literal["reference_value"]
    # Source relevance uses the literal's own line. Borrowing a neighbouring
    # line's "web archive" label can wrongly turn a contact link into a source.
    relation_context = literal.get("line_context", literal["context"])
    link = _link(value, task["source_url"], relation_context, literal["position"])
    if link:
        link.update(raw_url=literal["raw_reference"], extraction=literal["extraction"],
                    surrounding_context=relation_context, occurrence_context=literal["context"],
                    observed_url=literal.get("original_url"))
        if literal.get("kind") == "literal_www":
            link["query_assumption"] = "http_scheme_for_literal_www"
        yield "source_link", link


def _decode_rejections(state, locator):
    if state.get("issue"):
        yield "rejection", {"reason": state["issue"], "locator": locator,
                            "encoding": state.get("encoding"), "declared_encoding": state.get("declared_encoding")}
    if state.get("errors"):
        yield "rejection", {"reason": "text_decode_errors", "locator": locator,
                            "encoding": state["encoding"], "error_count": state["errors"],
                            "byte_spans": state["error_spans"]}


def _html(stream, task, report, *, text_observer=None):
    # Attribute resolution retains the established late-base/replay semantics.
    # Visible literals use the same state machine as TXT and inspect.
    links = (LinkParser(task["source_url"]) if task.get("archive_member") else
             DocumentLinks(task["source_url"], task.get("charset") or "utf-8"))
    refs = References()
    locator = task.get("record_locator") or "document"
    chars, visible_chars, decoding = 0, 0, {}
    try:
        for chunk in decoded_chunks(stream, task.get("charset"), report=report, diagnostics=decoding):
            links.feed(chunk)
            refs.feed(chunk)
            for literal in refs.drain_literals():
                yield from _literal_records(literal, task, locator)
            visible = refs.take_visible_text()
            if text_observer is not None and visible:
                text_observer(visible, locator, {"document_format": "html_visible_text",
                    "character_offset": visible_chars, "literal_extraction": "shared_records"})
            visible_chars += len(visible)
            chars += len(chunk)
            report("parsing", {"input_characters": chars})
        links.close()
        refs.close()
        for literal in refs.drain_literals():
            yield from _literal_records(literal, task, locator)
        visible = refs.take_visible_text()
        if text_observer is not None and visible:
            text_observer(visible, locator, {"document_format": "html_visible_text",
                "character_offset": visible_chars, "literal_extraction": "shared_records"})
        yield from _decode_rejections(decoding, locator)
        document = links.document_metadata.finish() if isinstance(links, DocumentLinks) else None
        if document:
            report("parsing", {"document_metadata": document})
        for row in resolved_html_clues(refs, task["source_url"], None, locator):
            row["year_evidence_for_target"] = False
            row["source_date_semantics"] = "undated_document_reference"
            yield "observation", row
        source_url = task["source_url"]
        if links.base_href:
            source_url = _resolved_link(source_url, links.base_href) or source_url
        for raw, anchor, position in links.links:
            headings, item, region, rel = links.structure.get(tuple(position), ([], None, "", ""))
            row = _link(raw, source_url, anchor, position,
                        surrounding_context=links.contexts.get(tuple(position), ""),
                        section_headings=headings,
                        item_context=" ".join(item["text"].split()) if item else "",
                        primary_item_link=bool(item and item["first"] == tuple(position)),
                        item_element=item["element"] if item else "", html_region=region, link_rel=rel)
            if row:
                yield "source_link", row
    finally:
        report("parsing", {"extraction_metadata": {**refs.literal_scanner.counts,
            "pending_continuation": refs.literal_scanner.pending,
            "complete": refs.literal_scanner.finished, "channel": "html_visible_text",
            "ignored_nonvisible_characters": refs.ignored_characters}})


def _text(stream, task, report, *, text_observer=None):
    locator = task.get("record_locator") or "document"
    scanner = LiteralScanner()
    document = None if task.get("archive_member") else DocumentMetadata("text")
    decoding, chars = {}, 0
    rule = task.get("text_rule")
    rule_parts = [] if isinstance(rule, dict) else None
    limit = ((rule.get("limits") or {}).get("max_input_bytes", 8 * 1024 * 1024)
             if isinstance(rule, dict) and isinstance(rule.get("limits", {}), dict) else 8 * 1024 * 1024)
    if type(limit) is not int or limit <= 0:
        limit = 8 * 1024 * 1024
    oversized_rule = False
    try:
        for chunk in decoded_chunks(stream, task.get("charset"), report=report, diagnostics=decoding):
            if document is not None:
                document.feed(chunk)
            if rule_parts is not None and not oversized_rule:
                if decoding["input_bytes"] > limit:
                    oversized_rule, rule_parts = True, []
                else:
                    rule_parts.append(chunk)
            for literal in scanner.feed(chunk):
                yield from _literal_records(literal, task, locator)
            if text_observer is not None:
                text_observer(chunk, locator, {"document_format": "text", "character_offset": chars,
                                               "literal_extraction": "shared_records"})
            chars += len(chunk)
            report("parsing", {"input_characters": chars})
        for literal in scanner.finish():
            yield from _literal_records(literal, task, locator)
        yield from _decode_rejections(decoding, locator)
        if document is not None:
            summary = document.finish()
            if summary:
                report("parsing", {"document_metadata": summary})
        if rule_parts is not None:
            yield from _text_rule_records(None if oversized_rule else "".join(rule_parts), task, report,
                                          input_bytes=decoding["input_bytes"])
    finally:
        report("parsing", {"extraction_metadata": {**scanner.counts,
            "pending_continuation": scanner.pending, "complete": scanner.finished, "channel": "text"}})


def _tei(stream, source_url, report):
    stack, selected, active, ordinal = [], {}, 0, 0
    for event, element in ET.iterparse(stream, events=("start", "end")):
        tag = element.tag.rsplit("}", 1)[-1]
        if event == "start":
            target = element.attrib.get("target") or element.attrib.get("ref")
            is_doi = tag == "idno" and element.attrib.get("type", "").lower() == "doi"
            if (tag in ("ref", "ptr") and target) or is_doi:
                selected[id(element)] = (ordinal, target, is_doi)
                active += 1
            stack.append(element)
            ordinal += 1
        else:
            choice = selected.pop(id(element), None)
            if choice:
                n, target, is_doi = choice
                content = "".join(element.itertext())
                for raw in ([content] if is_doi else target.split()):
                    row = _link(raw, source_url, "TEI DOI" if is_doi else content[:400], ("element", n))
                    if row:
                        yield "source_link", row
                active -= 1
            stack.pop()
            if not active:
                if stack:
                    stack[-1].remove(element)
                element.clear()
            report("parsing", {"input_elements": ordinal})


def _text_rule_records(body, task, report, *, input_bytes):
    """Run one adopted, task-bound text rule over a decoded text member."""
    from .parser_factory import text_qa, text_rules
    try:
        rule = text_rules.validate_spec(task["text_rule"])
    except (ValueError, TypeError, KeyError) as exc:
        yield "rejection", {"reason": "text_rule_invalid", "locator": task.get("record_locator") or "document",
                            "detail": str(exc)}
        return
    member_path = text_qa.member_path(task)
    locator = task.get("record_locator") or "document"
    release = task.get("text_rule_release")
    if release is not None:
        try:
            text_qa.verify_binding(rule, release, task)
        except ValueError as exc:
            yield "rejection", {"reason": "text_rule_release_mismatch", "locator": locator,
                                "detail": str(exc)[:256]}
            return
    if not text_rules.applies(rule, task["origin_family"], member_path if isinstance(member_path, str) else None):
        yield "rejection", {"reason": "text_rule_scope_mismatch", "locator": locator}
        return
    limit = (rule.get("limits") or {}).get("max_input_bytes", 8 * 1024 * 1024)
    if body is None or input_bytes > limit:
        yield "rejection", {"reason": "text_rule_input_limit_exceeded", "locator": locator}
        return
    context = {"source_url": task["source_url"], "origin_family": task["origin_family"],
               "member_path": member_path if isinstance(member_path, str) else None,
               "record_locator": locator, "input_sha256": (task.get("input") or {}).get("sha256")}
    result = text_rules.run_rule(rule, body, context)
    if result["status"] == "failed_contract":
        yield "rejection", {"reason": "text_rule_contract_failure", "locator": locator,
                            "detail": result.get("error")}
        return
    for row in result["records"]:
        row.setdefault("position", ["text_rule", row.get("record_ordinal")])
        yield "observation", row
    for skip in result["skipped"]:
        yield "rejection", {"reason": "text_rule_record_skipped", **skip}
    report("parsing", {"text_rule_records": len(result["records"]), "text_rule_skipped": len(result["skipped"])})


def _csv_companion(stream, task, report, *, text_observer=None):
    """Keep native CSV evidence while a text rule shares its single decode."""
    from .source_csv import csv_records
    rule = task.get("text_rule")
    if not isinstance(rule, dict):
        yield from csv_records(stream, task, report)
        return
    limit = ((rule.get("limits") or {}).get("max_input_bytes", 8 * 1024 * 1024)
             if isinstance(rule.get("limits", {}), dict) else 8 * 1024 * 1024)
    if type(limit) is not int or limit <= 0:
        limit = 8 * 1024 * 1024
    decoding, pieces, chars, oversized, csv_complete = {}, [], 0, False, False
    locator = task.get("record_locator") or "document"
    document = None if task.get("archive_member") else DocumentMetadata("text")

    def observe(chunk):
        nonlocal chars, oversized
        if document is not None:
            document.feed(chunk)
        if not oversized:
            if decoding["input_bytes"] > limit:
                oversized = True
                pieces.clear()
            else:
                pieces.append(chunk)
        if text_observer is not None:
            text_observer(chunk, locator, {"document_format": "text", "character_offset": chars,
                                          "literal_extraction": "shared_records"})
        chars += len(chunk)
        report("parsing", {"input_characters": chars})

    def progress(phase, counters):
        nonlocal csv_complete
        if "csv_metadata" in counters:
            csv_complete = counters["csv_metadata"].get("complete") is True
        report(phase, counters)

    yield from csv_records(stream, task, progress, decoded_observer=observe, decoding=decoding)
    if not decoding.get("complete") or not csv_complete:
        yield "rejection", {"reason": "text_rule_input_incomplete", "locator": locator,
                            "detail": "native CSV framing or decoded input is incomplete"}
        return
    if document is not None:
        summary = document.finish()
        if summary:
            report("parsing", {"document_metadata": summary})
    yield from _text_rule_records(None if oversized else "".join(pieces), task, report,
                                  input_bytes=decoding["input_bytes"])


def _member_parsed(stream, task, report, *, text_observer=None):
    """Consume one already opened member without turning its carrier into a URL."""
    fmt = task["format"]
    if task.get("member_compression") == "gzip":
        with gzip.GzipFile(fileobj=stream) as decoded:
            yield from _member_parsed(decoded, {**task, "member_compression": None}, report,
                                      text_observer=text_observer)
        return
    if fmt in ("pdf", "winhelp"):
        try:
            if fmt == "pdf":
                from .source_pdf import pdf_records
                yield from pdf_records(stream, task, report,
                                       first_page_only=task.get("pdf_first_page_only", False),
                                       text_observer=text_observer)
            else:
                from .source_help import help_records
                yield from help_records(stream, task, report, text_observer=text_observer)
        except (OSError, MemoryError):
            raise
        except Exception as exc:
            # A broken or encrypted member must not force every other review
            # on the disc/package to be parsed again. Transport/extent errors
            # still propagate; the failing member remains an explicit result.
            if not (task.get("media_member") or task.get("archive_member")):
                raise
            yield "rejection", {"reason": fmt + "_member_unreadable", "locator": task.get("record_locator"),
                                "error_type": type(exc).__name__, "detail": str(exc)}
    elif fmt == "installshield-v3":
        from .source_installshield import installshield_records
        yield from installshield_records(stream, task, report,
            parse_member=partial(_member_parsed, text_observer=text_observer))
    elif (fmt in ("arc", "warc") and (task.get("media_member") or task.get("archive_member"))
          and hasattr(stream, "peek") and _HTML_MEMBER_START.match(stream.peek(256)[:256])):
        # Historical mirror filenames can end in .arc even for literal HTML.
        # Preserve the carrier locator and treat its links as HTML references.
        for kind, row in _html(stream, task, report, text_observer=text_observer):
            yield kind, {**row, "member_format_detection": {"declared": fmt, "parsed_as": "html",
                                                             "basis": "html_document_prefix"}}
    elif fmt in SOURCE_FORMATS:
        nested = bool(task.get("media_member") or task.get("archive_member"))
        format_errors = (UnicodeDecodeError,)
        if nested and fmt in ("arc", "warc"):
            from warcio.exceptions import ArchiveLoadFailed
            format_errors += (ArchiveLoadFailed,)
        try:
            if (nested and fmt in ("cdx", "cdxj") and hasattr(stream, "peek")
                    and b"\x00" in stream.peek(256)[:256]):
                yield "rejection", {"reason": "source_index_member_unreadable", "member_format": fmt,
                                    "locator": task.get("record_locator"), "detail": "binary member with a text index suffix"}
                return
            for line, row, error in records(Path("member"), fmt, stream=stream, hosts_comments=nested):
                if error is not None:
                    yield "rejection", {"reason": error, "input_record_line": line}
                elif row is not None:
                    yield "observation", row
        except format_errors as exc:
            if not nested:
                raise
            yield "rejection", {"reason": "source_index_member_unreadable", "member_format": fmt,
                                "locator": task.get("record_locator"), "detail": str(exc)}
    elif fmt in ("archive-parquet", "archive-auk"):
        from .source_packages import member_records
        yield from member_records(stream, task, progress=report,
                                  location={"locator": task.get("record_locator", "member")})
    elif fmt == "html":
        yield from _html(stream, task, report, text_observer=text_observer)
    elif fmt == "tei":
        yield from _tei(stream, task["source_url"], report)
    elif fmt == "json-metadata":
        from .source_media import json_records
        yield from json_records(stream, task, report)
    else:
        from .source_csv import csv_format
        if fmt == "text" and csv_format(task) is not None:
            yield from _csv_companion(stream, task, report, text_observer=text_observer)
        else:
            yield from _text(stream, task, report, text_observer=text_observer)


def _parsed(task, path, compressed, report, *, temp_dir=None, workspace_reserve=None):
    fmt = task["format"]
    if fmt == "installshield-v3":
        if compressed:
            raise ValueError("compressed InstallShield input requires a separate decompression binding")
        from .source_installshield import installshield_records
        with open(path, "rb") as stream:
            yield from installshield_records(stream, task, report, parse_member=_member_parsed,
                                            temp_dir=temp_dir, workspace_reserve=workspace_reserve)
        return
    if fmt in ("pdf", "winhelp"):
        # Seek-based documents need their internal tables. Do not repeatedly
        # decompress a gzip carrier to satisfy random seeks or stage a second
        # original implicitly; such a carrier needs an explicit input binding.
        if compressed:
            raise ValueError("compressed " + ("PDF" if fmt == "pdf" else "WinHelp")
                             + " input requires a separate decompression binding")
        with open(path, "rb") as stream:
            yield from _member_parsed(stream, task, report)
        return
    if fmt in ("archive-tar", "archive-zip", "archive-parquet", "archive-auk"):
        from .source_packages import records as package_records
        yield from package_records(path, task, progress=report, temp_dir=temp_dir,
                                   workspace_reserve=workspace_reserve, parse_member=_member_parsed)
        return
    if fmt == "iso9660":
        from .source_media import iso_records
        if compressed:
            raise ValueError("compressed ISO input requires a separate decompression binding")
        yield from iso_records(path, task, report, parse_member=_member_parsed,
                               temp_dir=temp_dir, workspace_reserve=workspace_reserve)
        return
    if fmt in SOURCE_FORMATS:
        for line, row, error in records(_SourcePath(path, compressed), fmt):
            if error is not None:
                yield "rejection", {"reason": error, "input_record_line": line}
            elif row is not None:
                yield "observation", row
        return
    opener = gzip.open if compressed else open
    with opener(path, "rb") as stream:
        yield from _member_parsed(stream, task, report)


def parse_to_file(task: dict, input_path: Path, output_path: Path, *, progress=None, verification=None,
                  workspace_reserve=None, original_verification=None, membership=None) -> dict:
    """Verify and parse an original into an atomically published JSONL result.

    ``input`` is the hash and size of the exact stored/downloaded bytes, including
    gzip framing.  All existing source adapters plus HTML/TEI/text are accepted.
    Progress receives ``(phase, counters)`` periodically and at phase boundaries.
    An exception preserves any previous output; the caller owns retry receipts.
    The result is deterministic and never reads a baseline, Bloom or audit file.
    ``original_verification`` may contain a trusted local certificate produced
    after hashing the exact published input. It is an independent API argument,
    never a task field; matching path, hash, size and full filesystem identity
    avoid a duplicate input hash scan. Stale certificates trigger a full scan.
    ``membership`` is an optional caller-owned classification sidecar (see
    year_masks.MembershipScreen); it observes keys but never suppresses output.
    """
    _validate(task)
    task_sha = hashlib.sha256(canonical(task)).hexdigest()
    source, destination = Path(input_path), Path(output_path)
    if source.resolve() == destination.resolve():
        raise ValueError("source original and execution output must be different files")
    with _protected_original(source):
        return _parse_protected(task, source, destination, task_sha,
                                progress=progress, verification=verification,
                                workspace_reserve=workspace_reserve,
                                original_verification=original_verification,
                                membership=membership)


def _result_encoder(original, source_url, binding):
    """Compile the immutable part of each canonical JSONL envelope once.

    Every fragment is produced by our existing canonical encoder, never by
    accepting pre-encoded source input. Variable records retain the same JSON
    number/string behavior and key ordering, including arbitrary metadata.
    The envelope bytes and therefore all existing result digests are unchanged.
    """
    prefix = canonical({"input": original})[:-2] + b',"record":'
    tails = {kind: b"," + canonical({"record_type": kind, "source_url": source_url, **binding})[1:]
             for kind in ("observation", "source_link", "rejection")}

    def encode(kind, ordinal, record, *, encoded=False):
        return (prefix + (record if encoded else canonical(record)[:-1]) + b',"record_line":'
                + str(ordinal).encode("ascii") + tails[kind])

    return encode


def _parse_protected(task, source, destination, task_sha, *, progress, verification, workspace_reserve,
                     original_verification, membership=None):
    report, metadata = _reporter(progress)
    expected = {key: task["input"][key] for key in ("sha256", "bytes")}
    reused = _reuse_original(source, expected, original_verification)
    original, fingerprint, compressed = reused if reused is not None else _original(source, report)
    if original != expected:
        raise ValueError("source original SHA-256 or byte size mismatch")
    report("input_verified", {"input_bytes": original["bytes"]}, force=True)

    def record_source(report, member_space):
        yield from _parsed(task, source, compressed, report, temp_dir=destination.parent,
                           workspace_reserve=member_space)

    def verified_source():
        if fingerprint != _fingerprint(source.stat()):
            raise ValueError("source original changed during parsing")
        return source, fingerprint

    return _write_result(task, destination, task_sha, original, compressed,
                         record_source=record_source, verified_source=verified_source,
                         report=report, metadata=metadata, progress=progress,
                         verification=verification, workspace_reserve=workspace_reserve,
                         membership=membership)


def _reporter(progress):
    last_report = 0.0
    metadata = {}

    def report(phase, counters, *, force=False, result_bytes=None):
        nonlocal last_report
        if "hfs_metadata" in counters:
            # One carrier can contain several Apple partitions. Retain every
            # view, including partial/corrupt views, rather than only the last.
            value = counters["hfs_metadata"]
            bundle = metadata.setdefault("hfs_metadata", {"schema": "hfs-views-metadata-v1", "views": []})
            view = value.get("filesystem_view", {})
            bundle["views"] = [row for row in bundle["views"]
                               if row.get("filesystem_view", {}) != view] + [value]
            if progress is not None:
                progress(phase, {"hfs_metadata": value})
            return
        for name in ("decode_metadata", "extraction_metadata", "optical_metadata"):
            if name in counters:
                metadata[name] = counters[name]
                if progress is not None:
                    progress(phase, {name: counters[name]})
                return
        if "iso_metadata" in counters:
            # Volume metadata is shared by every member; retain it once in the
            # manifest, never inflate each observation or routine heartbeat.
            metadata["media_metadata"] = counters["iso_metadata"]
            return
        if "pdf_metadata" in counters:
            metadata["pdf_metadata"] = counters["pdf_metadata"]
            return
        if "help_metadata" in counters:
            metadata["help_metadata"] = counters["help_metadata"]
            return
        if "document_metadata" in counters:
            metadata["document_metadata"] = counters["document_metadata"]
            return
        if "csv_metadata" in counters:
            metadata["csv_metadata"] = counters["csv_metadata"]
            return
        if "package_metadata" in counters:
            metadata["package_metadata"] = counters["package_metadata"]
            return
        if "installshield_metadata" in counters:
            metadata["installshield_metadata"] = counters["installshield_metadata"]
            return
        if progress is None:
            return
        now = time.monotonic()
        if force or now - last_report >= 5:
            snapshot = dict(counters)
            if result_bytes is not None:
                snapshot["result_bytes"] = result_bytes
            progress(phase, snapshot)
            last_report = now

    return report, metadata


def _write_result(task, destination, task_sha, original, compressed, *, record_source,
                  verified_source, report, metadata, progress, verification, workspace_reserve,
                  encoded_records=False, prepared_profile=None, prepared_reference_content=None, finalize_output=None,
                  membership=None):
    from .source_equivalence import ReferenceSignature, parser_code, parser_view
    reference_content = ReferenceSignature()
    binding = {key: task[key] for key in ("source_document_id", "source_locator", "record_locator") if key in task}
    encode_result = _result_encoder(original, task["source_url"], binding)
    stats = {"records": 0, "observations": 0, "source_links": 0, "rejected": 0}
    # These are parser record counts, before policy can suppress a reference's
    # year or establish a date from a verified directory edition.  Count them
    # in the existing output pass; diagnosis must not need to reread a large
    # corpus, build a hostname set, or mistake repeated rows for production.
    observation_profile = dict(prepared_profile) if prepared_profile is not None else {
        "schema": "source-observation-profile-v1",
        "with_observed_year": 0, "without_observed_year": 0,
        "core_year_records": 0, "outside_core_year_records": 0,
        "explicit_reference_only_records": 0,
        "dated_reference_only_records": 0,
    }
    count_key = {"observation": "observations", "source_link": "source_links", "rejection": "rejected"}
    digest, size = hashlib.sha256(), 0
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix="." + destination.name + ".", suffix=".tmp", dir=destination.parent)
    staged = Path(name)
    space_reported = 0
    try:
        with os.fdopen(fd, "w+b" if finalize_output else "wb") as output, (workspace_reserve(None) if workspace_reserve else nullcontext()) as space:
            def member_space(expected):
                nonlocal space_reported
                # A new known-size member competes with this output's optional
                # growth quantum. Publish actual writes and relinquish that
                # unused quantum before reserving the member, so it cannot
                # create an impossible restart threshold on a small volume.
                if space is not None:
                    output.flush()
                    if size != space_reported:
                        space.consume(size)
                        space_reported = size
                    space.trim()
                return workspace_reserve(expected)

            for kind, record in record_source(
                    report, member_space if workspace_reserve else None):
                if kind == "observation" and not encoded_records:
                    record = {**record, "source_id": task["source_id"], "origin_family": task["origin_family"]}
                    reference_content.add(record)
                    year = record.get("observed_year")
                    observation_profile["without_observed_year" if year is None else "with_observed_year"] += 1
                    if year is not None:
                        observation_profile["core_year_records" if year in YEARS else "outside_core_year_records"] += 1
                    if record.get("year_evidence_for_target") is False:
                        observation_profile["explicit_reference_only_records"] += 1
                        observation_profile["dated_reference_only_records"] += int(year is not None)
                    if membership is not None:
                        membership.observe(record.get("hostname"), year)
                stats["records"] += 1
                stats[count_key[kind]] += 1
                raw = encode_result(kind, stats["records"], record, encoded=encoded_records)
                if space is not None:
                    # Before expanding, replace the promise for bytes already
                    # written with their actual disk usage. Waiting for the
                    # next periodic update would count those bytes twice near
                    # capacity. The usual per-row path remains memory-only.
                    if size > space_reported and size + len(raw) > space.reserved:
                        output.flush()
                        space.consume(size)
                        space_reported = size
                    space.ensure(size + len(raw))
                output.write(raw)
                if finalize_output is None:
                    digest.update(raw)
                size += len(raw)
                if space is not None and size - space_reported >= 8 * CHUNK_BYTES:
                    output.flush()
                    space.consume(size)
                    space_reported = size
                if progress is not None:
                    report("parsing", stats, result_bytes=size)
            output.flush()
            if space is not None and size != space_reported:
                space.consume(size)
            source, fingerprint = verified_source()
            if finalize_output is not None:
                # Only the private staged output may receive a late, verified
                # identity binding. The callback completes and hashes that
                # fixed-width update before any manifest or rename is visible.
                original, task_sha, result_sha = finalize_output(output, size, stats["records"])
            else:
                result_sha = digest.hexdigest()
            os.fsync(output.fileno())
        manifest = {"schema": RESULT_SCHEMA, "task_sha256": task_sha,
                    "format": task["format"], "source_id": task["source_id"],
                    "origin_family": task["origin_family"], "source_url": task["source_url"], **binding,
                    "input": original, "compression": "gzip" if compressed else None,
                    "result": {"sha256": result_sha, "bytes": size}, "stats": stats,
                    "observation_profile": observation_profile,
                    "reference_content": prepared_reference_content if encoded_records else reference_content.report(),
                    "parser_view": parser_view(),
                    "parser_code": parser_code(),
                    "qualified_new_host_years": None, "qualified_new_eed": None}
        for field in ("media_metadata", "hfs_metadata", "optical_metadata", "pdf_metadata", "help_metadata", "package_metadata", "document_metadata", "installshield_metadata", "csv_metadata", "decode_metadata", "extraction_metadata"):
            if field in metadata:
                manifest[field] = metadata[field]
        report("output_ready", {**stats, "result_bytes": size}, force=True)
        if fingerprint != _fingerprint(source.stat()):
            raise ValueError("source original changed during parsing")
        os.replace(staged, destination)
        if verification is not None:
            # A process-local certificate lets the immediately following review
            # reuse the full reads above. It is not an unverified task hint.
            verification.update(original={"schema": LOCAL_ORIGINAL_VERIFICATION_SCHEMA,
                                          "path": str(source.resolve()),
                                          "ref": original, "identity": list(fingerprint)},
                                parsed={"ref": manifest["result"], "identity": list(_fingerprint(destination.stat()))})
    finally:
        staged.unlink(missing_ok=True)
    return manifest


def parse_bytes(task: dict, raw: bytes) -> tuple[dict, bytes]:
    """Convenience adapter for small in-memory originals, using the same parser."""
    if not isinstance(raw, bytes):
        raise TypeError("source original must be bytes")
    with tempfile.TemporaryDirectory(prefix="creeperman-source-") as directory:
        source = Path(directory) / "original"
        output = Path(directory) / "observations.jsonl"
        source.write_bytes(raw)
        manifest = parse_to_file(task, source, output)
        return manifest, output.read_bytes()


def stream_capable(task):
    """Whether this source adapter can parse one forward-only download."""
    from .source_stream_parser import stream_capable as capable
    return capable(task)


def parse_stream_to_file(task, stream, output_path, *, finalize_input, progress=None,
                         verification=None, workspace_reserve=None, metrics=None, membership=None):
    """Parse during acquisition; final output waits for the verified original."""
    from .source_stream_parser import parse_stream_to_file as parse
    return parse(task, stream, output_path, finalize_input=finalize_input, progress=progress,
                 verification=verification, workspace_reserve=workspace_reserve, metrics=metrics,
                 membership=membership)
