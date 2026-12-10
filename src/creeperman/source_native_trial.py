"""Inspect real native records through the ordinary parser implementations.

The caller owns transport, cumulative byte/request budgets, temporary disk
reservations and continuation. A budget or scheduling stop is an I/O exception,
never fabricated EOF. The mutable diagnostics survive such a stop. A positive
scope witness permits further work; it assigns no website year or net EED.

Re-entry replays cached ranges. A reader position is not a restartable gzip
offset, a contiguous coverage claim, or evidence that unseen records are late.
"""
from __future__ import annotations

from contextlib import ExitStack, closing
import gzip
import html
import io
import re
import sqlite3

from .core import YEARS, timestamp_year, url_host
from .source_bulk_inventory import directory_role
from . import source_probe_leads
from .core import canonical
from .year_masks import MembershipScreen
from .source_formats import FORMATS


SCHEMA = "source-native-trial-v1"
_DIRECTORY = re.compile(r"\b(?:internet|web|www)\s+(?:directory|yellow\s+pages)|world\s+wide\s+web.*yellow\s+pages", re.I)
_EDITION = re.compile(r"\b(?:edition\s+(?:of\s+)?(?:19\d\d|20\d\d)|(?:19\d\d|20\d\d)\s+edition)\b", re.I)
_NATIVE_DATES = frozenset(("archive_capture_timestamp", "archive_derivative_crawl_date",
                           "WARC-Date", "ARC-archive-date", "original_http_date"))


class _ScopeObserved(OSError):
    """Leave all member/parser contexts as soon as a real witness is found."""


class _Borrowed(io.RawIOBase):
    """Let a normal document adapter close its wrappers, not the RangeReader."""
    mode = "rb"

    def __init__(self, source, diagnostics):
        super().__init__()
        self.source, self.diagnostics = source, diagnostics

    def readable(self):
        return True

    def seekable(self):
        return self.source.seekable()

    def tell(self):
        return self.source.tell()

    def seek(self, offset, whence=io.SEEK_SET):
        return self.source.seek(offset, whence)

    def read(self, size=-1):
        data = self.source.read(size)
        if data is None:
            raise BlockingIOError("native inspection requires a blocking source")
        self.diagnostics["stream_read_bytes"] += len(data)
        self.diagnostics["cursor"]["input_position"] = self.source.tell()
        return data

    def readinto(self, target):
        amount = len(target)
        limit = getattr(self.source, "max_bytes", None)
        if limit is not None:
            left = limit - self.source.tell()
            # A large fill must not swallow an already available prefix when
            # its next Range would exceed the budget. At the boundary the real
            # reader supplies an I/O exception or genuine EOF, never fake EOF.
            amount = min(amount, max(1, left))
        data = self.read(amount)
        target[:len(data)] = data
        return len(data)


def _edition(text, locator, *, carrier_year=None):
    for match in _EDITION.finditer(text):
        excerpt = text[max(0, match.start() - 160):match.end() + 160]
        year = int(re.search(r"(?:19|20)\d\d", match[0])[0])
        if not (_DIRECTORY.search(excerpt) or (year == carrier_year and directory_role(excerpt))):
            continue
        if year in YEARS:
            return {"year": year, "kind": "explicit_directory_edition", "locator": locator,
                    "excerpt": excerpt, "date_semantics": "directory_edition_text"}
    return None


def _binding(task):
    return {key: task[key] for key in ("media_member", "archive_member", "installshield_member")
            if isinstance(task.get(key), dict)}


class _Observer:
    def __init__(self, diagnostics, report, membership, carrier_year=None):
        self.diagnostics = diagnostics
        self.report = report
        self.membership = membership
        self.carrier_year = carrier_year
        self.urls = set()
        self.hosts = set()
        self.truncated = False
        self.leads = {}
        self.lead_bytes = 2
        self.leads_truncated = False

    def candidate(self, url, year=None, *, locator=None, member=None):
        try:
            hostname = url_host(url)
        except (ValueError, TypeError, AttributeError):
            return
        # The bounded URI set is a density feature; MembershipScreen separately
        # spills exact distinct annual/undated keys to its temporary index.
        for value, values in ((url, self.urls), (hostname, self.hosts)):
            if value in values:
                continue
            if len(values) < 8192:
                values.add(value)
            else:
                self.truncated = True
        self.membership.observe(hostname, year)
        lead = source_probe_leads.make(url, year=year, locator=locator, member=member)
        if lead is not None:
            previous = self.leads.get(hostname)
            # Retain one representative per host. Prefer a shorter path for
            # broad lookup; the original locator travels with the chosen URL.
            if previous is None or (len(url), url) < (len(previous["url"]), previous["url"]):
                size = len(canonical(lead)) + 1
                replaced = len(canonical(previous)) + 1 if previous else 0
                if (len(self.leads) < source_probe_leads.MAX_LEADS or previous is not None) and (
                        self.lead_bytes + size - replaced <= source_probe_leads.MAX_BYTES):
                    self.leads[hostname] = lead
                    self.lead_bytes += size - replaced
                else:
                    self.leads_truncated = True

    def profile(self):
        return {"schema": "source-content-probe-v1",
                "unique_url_lower_bound": len(self.urls), "unique_host_lower_bound": len(self.hosts),
                "url_or_host_count_truncated": self.truncated,
                "membership": self.membership.finalize(probe_undated=True),
                "lead_schema": source_probe_leads.SCHEMA, "leads": list(self.leads.values()),
                "leads_truncated": self.leads_truncated,
                "semantics": "observed native records and reference candidates; no publication-year award",
                "qualified_new_eed": None}

    def found(self, evidence, task):
        self.diagnostics.update(state="scope_observed", evidence={**evidence, **_binding(task),
            "source_url": task.get("container_source_url") or task.get("source_url") or task.get("url"),
            "scope": "original_content_not_website_qualification"})
        raise _ScopeObserved()

    def text_observer(self, task):
        tail = ""

        def observe(text, locator, binding):
            nonlocal tail
            if not isinstance(text, str):
                return
            # Chunked HTML/text keeps only enough preceding context to join an
            # imprint across chunks. Page/topic boundaries are not joined.
            chunked = "character_offset" in binding
            context = (tail + text) if chunked else text
            if binding.get("document_format") == "html":
                context = html.unescape(re.sub(r"<[^>]*>", " ", context))
            # URL candidates come from the same finalized parser records as
            # formal extraction. This observer only detects edition context.
            evidence = _edition(context, locator, carrier_year=self.carrier_year)
            self.diagnostics["text_units_seen"] += 1
            self.diagnostics["cursor"]["last_locator"] = locator
            if evidence:
                details = (dict(pdf_page=binding) if "page_number" in binding else
                           {key: value for key, value in binding.items() if key != "character_offset"})
                if chunked:
                    details["text_position_basis"] = "decoded_document_text_context"
                self.found({**evidence, **details}, task)
            tail = text[-512:] if chunked else ""

        return observe

    def progress(self, task, phase, counters):
        state = self.diagnostics
        for key, value in counters.items():
            if key.endswith("_metadata"):
                if key == "extraction_metadata":
                    state["extraction"] = value
                    if value.get("pending_continuation"):
                        state["coverage_gaps"]["pending_url_continuation"] = 1
                    else:
                        state["coverage_gaps"].pop("pending_url_continuation", None)
                elif key == "decode_metadata":
                    state["decoding"] = value
                    if value.get("errors"):
                        state["coverage_gaps"]["text_decode_errors"] = value["errors"]
                    if value.get("issue"):
                        state["coverage_gaps"][value["issue"]] = 1
                elif key == "csv_metadata":
                    state["csv_schema"] = {name: value[name] for name in
                        ("headers", "capture_schema_recognized", "complete", "schema_issue") if name in value}
                    if value.get("complete") is False and value.get("rows"):
                        state["coverage_gaps"]["csv_incomplete"] = 1
                elif key == "iso_metadata":
                    outcomes = value.get("directory_parse_outcomes") or {}
                    if outcomes.get("skipped_records"):
                        state["coverage_gaps"]["iso_directory_records_skipped"] = outcomes["skipped_records"]
                elif key == "hfs_metadata":
                    views = state.setdefault("hfs_views", [])
                    view = value.get("filesystem_view", {})
                    views[:] = [row for row in views if row.get("filesystem_view", {}) != view] + [value]
                    incomplete = sum(row.get("state") != "complete" or not row.get("coverage_complete", False)
                                     for row in views)
                    if incomplete:
                        state["coverage_gaps"]["hfs_views_incomplete"] = incomplete
                    else:
                        state["coverage_gaps"].pop("hfs_views_incomplete", None)
                elif key == "optical_metadata":
                    state["optical_views"] = value
                    if value.get("complete") is False:
                        state["coverage_gaps"]["optical_views_incomplete"] = 1
                    else:
                        state["coverage_gaps"].pop("optical_views_incomplete", None)
                continue
            if isinstance(value, (int, float, str, bool)) or value is None:
                state["parser_counters"][key] = value
        if self.report is not None:
            self.report(phase, counters)

    def record(self, kind, row, task):
        counters = self.diagnostics["records"]
        counters["total"] += 1
        counters[{"observation": "observations", "source_link": "source_links", "rejection": "rejections"}.get(kind, "other")] += 1
        locator = row.get("locator") or row.get("record_locator")
        if locator:
            self.diagnostics["cursor"]["last_locator"] = locator
        if kind == "rejection":
            reason = row.get("reason") or "parser_rejection"
            gaps = self.diagnostics["coverage_gaps"]
            gaps[reason] = gaps.get(reason, 0) + 1
            return
        year = row.get("observed_year")
        native = (row.get("year_evidence_for_target") is not False
                  and row.get("date_semantics") in _NATIVE_DATES
                  and type(year) is int)
        counters["native_dated" if native else "undated_or_reference"] += 1
        member = next((v.get("member_path") or v.get("path") for v in _binding({**task, **row}).values()
                       if v.get("member_path") or v.get("path")), "")
        if kind == "observation" and (not native or year in YEARS):
            from .source_text import query_url
            url = row.get("original_url") or query_url(row)
            position = locator
            if row.get("extraction") or (url and row.get("original_url") is None):
                position = {"locator": locator, "position": row.get("position"),
                            "channel": (row.get("extraction") or {}).get("channel")}
                if row.get("original_url") is None:
                    position["query_assumption"] = "http_scheme_for_literal_www"
            self.candidate(url, year if native else None, locator=position, member=member)
        elif kind == "source_link" and str(row.get("raw_url", "")).lower().startswith(("http://", "https://")):
            self.candidate(row.get("url"), locator=locator or row.get("position"), member=member)
        if not native:
            return
        counters["target_year" if year in YEARS else "outside_target_year"] += 1
        if year not in YEARS:
            return
        try:
            url_host(row.get("original_url"))
        except (ValueError, TypeError, AttributeError):
            return
        evidence = {"year": year, "kind": "native_capture_timestamp",
                    "locator": locator, "original_url": row["original_url"],
                    "date_semantics": row["date_semantics"]}
        for key in ("capture_timestamp", "capture_date", "crawl_date", "record_type", "offset_basis", "csv_record", "field_provenance",
                    "index_format", "index_columns", "media_member", "archive_member", "installshield_member"):
            if key in row:
                evidence[key] = row[key]
        self.found(evidence, task)


def _warc_records(stream, task, observer):
    from warcio.archiveiterator import ArchiveIterator
    from .temporal import _date, header_value

    # warcio reads concatenated gzip members itself and retains input-byte
    # record offsets. No fixed decoded-prefix cap or ARC-generated UUID exists.
    iterator = ArchiveIterator(stream)
    for ordinal, record in enumerate(iterator, 1):
        observer.diagnostics["parser_counters"]["native_archive_records_seen"] = ordinal
        if record.rec_type not in ("response", "resource", "revisit"):
            continue
        arc = record.format == "arc"
        target = header_value(record.rec_headers.headers, "uri" if arc else "WARC-Target-URI")
        stamp = header_value(record.rec_headers.headers, "archive-date" if arc else "WARC-Date")
        try:
            url_host(target)
            year = timestamp_year(stamp) if arc else _date(stamp, "warc")[2]
        except (ValueError, TypeError, AttributeError, OverflowError):
            yield "rejection", {"reason": "native_archive_capture_header_unresolved",
                                "locator": f"archive-record:{ordinal}"}
            continue
        offset = iterator.offset
        yield "observation", {"kind": "source_page_hint", "original_url": target,
            "observed_year": year, "capture_timestamp": stamp,
            "date_semantics": "ARC-archive-date" if arc else "WARC-Date",
            "locator": f"{record.format}-record-offset:{offset}", "record_type": record.rec_type,
            "offset_basis": "input_byte_stream"}


def inspect(stream, task, *, report=None, temp_dir=None, workspace_reserve=None,
            diagnostics=None, directory_prefetch=None, membership=None):
    """Return scope evidence or an exhausted parser, preserving partial state.

    All external I/O exceptions propagate unchanged. The supplied diagnostics
    contain counters and the last parsed locator even when no result returns.
    A complete traversal without a witness is still unknown temporal coverage;
    unsupported, unreadable and undated content is explicitly accounted for.
    """
    from .source_execution import _member_parsed
    from .source_stream_parser import SEEK_REQUIRED

    state = diagnostics if diagnostics is not None else {}
    fmt = task.get("format")
    state.update(schema=SCHEMA, state="inspecting", evidence=None, inspection_complete=False,
        qualified_new_eed=None, stream_read_bytes=0, text_units_seen=0, coverage_gaps={}, parser_counters={},
        parser={"format": fmt, "adapter": SCHEMA, "dispatch": "shared_native_parsers"},
        records=dict(total=0, observations=0, source_links=0, rejections=0, other=0,
                     native_dated=0, target_year=0, outside_target_year=0, undated_or_reference=0),
        cursor={"strategy": "replay_cached_prefix", "last_locator": None, "input_position": 0,
                "position_basis": "input_byte_stream",
                "position_semantics": "current_reader_position_not_contiguous_coverage"})
    if fmt not in FORMATS:
        raise ValueError("unsupported native trial format: " + str(fmt))
    owned_membership = membership is None
    screen = membership if membership is not None else MembershipScreen()
    carrier_year = (task.get("inspection_prior") or {}).get("carrier_publication_year")
    observer = _Observer(state, report, screen, carrier_year=carrier_year)
    bound_task = {**task, "source_url": task.get("source_url") or task.get("url") or ""}

    def member_parser(source, member_task, member_report):
        def progress(phase, counters):
            observer.progress(member_task, phase, counters)
            member_report(phase, counters)
        if member_task["format"] == "installshield-v3":
            from .source_installshield import installshield_records
            yield from installshield_records(source, member_task, progress, parse_member=member_parser,
                                             temp_dir=temp_dir, workspace_reserve=workspace_reserve)
        elif member_task["format"] not in SEEK_REQUIRED:
            from .source_stream_io import BorrowedReader
            # HTML/text adapters own their TextIOWrapper. Borrow another view
            # so they cannot close the outer decoder before its true EOF/CRC.
            with io.BufferedReader(BorrowedReader(source)) as member_view:
                yield from _member_parsed(member_view, member_task, progress,
                                          text_observer=observer.text_observer(member_task))
        else:
            yield from _member_parsed(source, member_task, progress,
                                      text_observer=observer.text_observer(member_task))

    def progress(phase, counters):
        observer.progress(bound_task, phase, counters)

    try:
        with ExitStack() as contexts:
            raw = contexts.enter_context(_Borrowed(stream, state))
            raw.seek(0)
            sequential = fmt not in SEEK_REQUIRED
            buffer_bytes = min(1024 * 1024, getattr(stream, "max_bytes", None) or 1024 * 1024)
            source = contexts.enter_context(io.BufferedReader(raw, buffer_size=buffer_bytes)) if sequential else raw
            state["parser"]["sequential_buffer_bytes"] = buffer_bytes if sequential else 0
            compressed = source.read(2) == b"\x1f\x8b"
            source.seek(0)
            if compressed and fmt in SEEK_REQUIRED:
                raise ValueError("seek-based native trial requires an uncompressed container")
            # WARC keeps its original compressed record offsets; all other
            # sequential parsers borrow one incremental gzip decoder.
            decoded = (contexts.enter_context(gzip.GzipFile(fileobj=source))
                       if compressed and fmt not in ("warc", "arc") else source)
            if fmt == "iso9660":
                from .source_media import iso_records
                iterator = iso_records(None, bound_task, progress, stream=raw, parse_member=member_parser,
                                       temp_dir=temp_dir, workspace_reserve=workspace_reserve,
                                       directory_prefetch=directory_prefetch)
            elif fmt in ("warc", "arc"):
                iterator = _warc_records(source, bound_task, observer)
            elif fmt in ("archive-tar", "archive-auk"):
                from .source_packages import stream_records
                iterator = stream_records(decoded, bound_task, progress=progress, parse_member=member_parser,
                                          temp_dir=temp_dir, workspace_reserve=workspace_reserve)
            elif fmt in ("archive-zip", "usenet-zip"):
                from .source_packages import _zip_records
                iterator = _zip_records(raw, bound_task, progress=progress, parse_member=member_parser,
                                        temp_dir=temp_dir, workspace_reserve=workspace_reserve)
            else:
                iterator = member_parser(decoded, bound_task, lambda *args: None)
            with closing(iterator) as records:
                for kind, row in records:
                    observer.record(kind, row, bound_task)
            # A sequential archive can stop at its logical terminator. Read
            # its real remaining bytes/trailer before reporting native EOF.
            if fmt not in SEEK_REQUIRED:
                while decoded.read(64 * 1024):
                    pass
            state.update(state="complete_without_scope", inspection_complete=True)
    except _ScopeObserved:
        pass
    finally:
        state["cursor"]["input_position"] = stream.tell()
        try:
            state["content_probe"] = observer.profile()
        except (OSError, ValueError, sqlite3.Error) as exc:
            # A membership/index failure must not discard the discovered URLs.
            state["content_probe"] = {"schema": "source-content-probe-v1", "membership_state": "unavailable",
                                      "reason": str(exc)[:200], "qualified_new_eed": None,
                                      "lead_schema": source_probe_leads.SCHEMA,
                                      "leads": list(observer.leads.values()),
                                      "leads_truncated": observer.leads_truncated}
        finally:
            if owned_membership:
                screen.close()
    return state
