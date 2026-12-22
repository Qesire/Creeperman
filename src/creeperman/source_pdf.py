"""Read exact PDF page references without turning an edition into a date rule.

The caller binds and verifies the original. pypdf reads one page's text and
explicit Link/URI annotations at a time; this adapter never renders, performs
OCR, opens an embedded attachment, executes an action or follows a URL.
https://pypdf.readthedocs.io/en/stable/user/extract-text.html
https://pypdf.readthedocs.io/en/stable/user/reading-pdf-annotations.html
"""
from __future__ import annotations

import re
from bisect import bisect_right
from urllib.parse import urlsplit

from .extract import clue
from .source_text import literal_rows, observation


_TEXT_CONTEXT_CHARACTERS = 768
_TEXT_DATE_HINTS = 16
_YEAR_TOKEN = re.compile(r"(?<!\d)(?:18|19|20)\d{2}(?!\d)")
_DATE_CUE = re.compile(
    r"\b(?:copyright|published|publication|edition|directory|updated|revised|as of|"
    r"january|february|march|april|may|june|july|august|september|october|november|december)\b|©",
    re.IGNORECASE)


def _text_context(lines, index, needle, *, radius=2, limit=_TEXT_CONTEXT_CHARACTERS, column=None):
    """Retain nearby extracted lines, not a second copy of the page text."""
    first, last = max(0, index - radius), min(len(lines), index + radius + 1)
    text = "\n".join(lines[first:last])
    offset = sum(len(line) + 1 for line in lines[first:index])
    offset += max(0, lines[index].find(needle) if column is None else column)
    center = offset + min(len(needle), limit) // 2
    start = max(0, center - limit // 2)
    end = min(len(text), start + limit)
    start = max(0, end - limit)
    return {"context": text[start:end],
            "context_line_range": [first + 1 + text[:start].count("\n"),
                                   first + 1 + text[:end].count("\n")],
            "context_truncated": start > 0 or end < len(text)}


def _text_reference_issues(row, following):
    """Flag a specific split-host spelling without inventing a repaired URL.

    ``http://falcon.cc. ukans.edu/...`` otherwise produces a plausible .cc
    hostname. An ordinary sentence after a punctuated URL is not a continuation.
    This is retained uncertainty for review, not a parser rejection or rewrite.
    """
    # Nearby lines are retained as context, not joined into a guessed URL.
    # A new line or a separately marked www reference can start another entry.
    following = following.partition("\n")[0].partition("\r")[0]
    raw = row.get("raw_reference") or ""
    if not raw.endswith(".") or not following or not following[0].isspace():
        return []
    parts = urlsplit(row.get("original_url") or "http://" + raw.rstrip("."))
    if parts.path or parts.query or parts.fragment:
        return []
    tokens = following.split()
    if not tokens:
        return []
    token = tokens[0]
    if token.lower().startswith("www."):
        return []
    if (re.fullmatch(r"[a-z0-9][a-z0-9.-]*(?::[0-9][^\s]*)?(?:/[^\s]*)?", token, re.I)
            and ("." in token.split("/", 1)[0] or re.match(r"[a-z0-9-]+:[0-9]", token, re.I))):
        return ["hostname_split_after_dot"]
    return []


def _page_binding(page, number, task):
    ref = getattr(page, "indirect_reference", None)
    member = task.get("media_member") or task.get("archive_member") or {}
    binding = {"container_input": member.get("container_input", task.get("input")),
               "container_source_url": task.get("container_source_url") or member.get("container_source_url")
                   or task.get("source_url", ""),
               "page_number": number, "page_index": number - 1,
               "page_object": [ref.idnum, ref.generation] if ref is not None else None}
    # The container adapter attaches its full extent/member binding once to the
    # observation. Refer to it here instead of duplicating that structure.
    locator = task.get("record_locator") or member.get("locator")
    if locator:
        binding["member_locator"] = locator
    return binding


def _reference_target(row):
    """Compare URL targets without changing any retained original spelling."""
    value = row.get("original_url")
    if value is None:
        value = (row.get("reference_value") or row["raw_reference"]).rstrip(".,;:!?")
        while value.endswith(")") and value.count(")") > value.count("("):
            value = value[:-1]
        parts = urlsplit("http://" + value)
        scheme = None
    else:
        parts = urlsplit(value)
        scheme = parts.scheme.lower()
    userinfo, separator, hostport = parts.netloc.rpartition("@")
    hostport = hostport.lower()
    if parts.hostname and parts.hostname.endswith("."):
        # Match the core hostname identity's single DNS root dot handling,
        # while retaining the untouched printed/annotation URL in witnesses.
        name, port_separator, port = hostport.rpartition(":")
        hostport = name[:-1] + port_separator + port if port_separator else hostport[:-1]
    authority = userinfo + separator + hostport if separator else hostport
    return scheme, authority, parts.path or "/", parts.query, parts.fragment


def _merge_page_references(rows):
    """Keep one observation per page target, retaining every actual witness."""
    groups = {}
    for row in rows:
        key = _reference_target(row)
        if key in groups:
            groups[key]["pdf_references"].extend(row["pdf_references"])
        else:
            groups[key] = row
    # A printed bare www target acquires an explicit URL only when a single
    # matching URI action actually provides it. HTTP and HTTPS stay distinct.
    annotation_targets = {}
    for key, row in groups.items():
        if key[0] is not None and any(ref["channel"] == "annotation" for ref in row["pdf_references"]):
            annotation_targets.setdefault(key[1:], []).append(key)
    for key in tuple(groups):
        if key[0] is None and len(annotation_targets.get(key[1:], ())) == 1:
            target = groups[annotation_targets[key[1:]][0]]
            target["pdf_references"] = groups.pop(key)["pdf_references"] + target["pdf_references"]
    for row in groups.values():
        row["reference_channels"] = list(dict.fromkeys(ref["channel"] for ref in row["pdf_references"]))
        yield row


def pdf_records(stream, task, report, *, first_page_only=False, text_observer=None):
    """Emit undated observations, page locators, and explicit missing-text rows.

    Text URLs and literal www hostnames retain their raw spelling and spans.
    Supported soft wraps use the shared extractor; ambiguous reconstruction is
    a coverage gap, never a guessed hostname. A PDF creation time, catalogue year,
    or edition hint cannot give an individual link an observed_year.

    The stream may be a seekable member view of an ISO or archive. Its caller
    supplies the container binding; no original or member copy/hash pass is
    performed here. A review-homepage profile can select only the first page.
    An optional observer sees actual page text and its binding as it is read;
    it does not set record dates or wait for all later pages to be readable.
    """
    from pypdf import PdfReader
    from pypdf.errors import PdfReadError
    from pypdf.generic import NullObject

    try:
        reader = PdfReader(stream)
    except PdfReadError as exc:
        raise ValueError("source is not a PDF document readable by pypdf") from exc
    if reader.is_encrypted:
        raise ValueError("encrypted PDF requires an explicitly accessible original")
    info = reader.metadata or {}
    pages = reader.pages
    metadata = {"schema": "source-pdf-metadata-v1", "pages": len(pages), "pages_examined": 0,
                "pages_with_text": 0, "pages_without_text": 0, "pages_with_references": 0,
                "references_before_merge": 0, "references_after_merge": 0,
                "extraction_scope": "first_page" if first_page_only else "all_pages",
                "document_fields": {name[1:]: str(info[name]) for name in (
                    "/Title", "/Author", "/Subject", "/Creator", "/Producer", "/CreationDate", "/ModDate")
                    if name in info and info[name] is not None},
                "date_scope": "document_metadata_not_target_website_years", "ocr_performed": False,
                "text_date_hints": [], "text_date_hint_lines": 0,
                "text_date_hints_truncated": 0,
                "text_date_scope": "unreviewed_document_text_not_target_website_years"}
    selected = (pages[0],) if first_page_only and metadata["pages"] else pages
    member_locator = task.get("record_locator") or (task.get("archive_member") or {}).get("locator")
    prefix = f"{member_locator}:" if member_locator else ""
    for number, page in enumerate(selected, 1):
        page_locator = f"{prefix}pdf:page:{number}"
        text = page.extract_text() or ""
        lines = text.splitlines()
        binding = _page_binding(page, number, task)
        metadata["pages_examined"] += 1
        metadata["pages_with_text" if text.strip() else "pages_without_text"] += 1
        if text_observer is not None:
            text_observer(text, page_locator, binding)
        references = []
        invalid_uri_references = 0
        for line_number, line in enumerate(lines, 1):
            year = _YEAR_TOKEN.search(line)
            if year and _DATE_CUE.search("\n".join(lines[max(0, line_number - 2):line_number + 1])):
                metadata["text_date_hint_lines"] += 1
                if len(metadata["text_date_hints"]) < _TEXT_DATE_HINTS:
                    metadata["text_date_hints"].append({
                        "locator": f"{page_locator}:text:{line_number}",
                        "page_number": number, "line_number": line_number,
                        **_text_context(lines, line_number - 1, year.group(), radius=1, limit=384)})
                else:
                    metadata["text_date_hints_truncated"] += 1
        offsets, offset = [], 0
        for line in text.splitlines(keepends=True):
            offsets.append(offset)
            offset += len(line)
        ordinals = {}
        for literal in literal_rows(text, channel="pdf_text"):
            start = literal["extraction"]["character_start"]
            end = literal["extraction"]["character_end"]
            line_number = bisect_right(offsets, start)
            line_number = max(1, line_number)
            ordinals[line_number] = ordinals.get(line_number, 0) + 1
            ordinal = ordinals[line_number]
            locator = f"{page_locator}:text:{line_number}:item:{ordinal}"
            position = ["pdf", number, "text", line_number, ordinal]
            if literal["extraction"]["status"] != "accepted":
                invalid_uri_references += 1
                yield "rejection", {**literal, "locator": locator, "position": position, "pdf_page": binding}
                continue
            row = observation(literal, None, locator)
            if row is None:
                continue
            raw = row["raw_reference"]
            column = start - offsets[line_number - 1]
            following = text[end:]
            context = _text_context(lines, line_number - 1, raw, column=column)
            issues = _text_reference_issues(row, following)
            reference = {"channel": "text", "locator": locator, "position": position,
                         "raw_reference": raw, **context,
                         "extraction": row["extraction"],
                         **({"text_issues": issues} if issues else {})}
            references.append({**row, **context, "locator": locator, "position": position, "pdf_page": binding,
                "pdf_references": [reference], "year_evidence_for_target": False,
                "date_semantics": "undated_pdf_text_reference"})
        annotations = page.get("/Annots", ())
        if isinstance(annotations, NullObject):
            annotations = ()
        for ordinal, annotation in enumerate(annotations, 1):
            annotation = annotation.get_object()
            if annotation.get("/Subtype") != "/Link":
                continue
            action = annotation.get("/A")
            if action is None:
                continue
            action = action.get_object()
            if action.get("/S") != "/URI":
                continue
            raw = action.get("/URI")
            if not isinstance(raw, str):
                continue
            locator = f"{page_locator}:annotation:{ordinal}"
            try:
                if urlsplit(raw).scheme.lower() not in ("http", "https"):
                    continue
                row = clue(raw, None, "pdf_link", locator)
            except ValueError:
                invalid_uri_references += 1
                yield "rejection", {"reason": "invalid_pdf_link_uri", "locator": locator,
                                    "pdf_page": binding, "raw_reference": raw}
                continue
            position = ["pdf", number, "annotation", ordinal]
            context = str(annotation.get("/Contents") or "")
            references.append({**row, "position": position,
                "pdf_page": binding, "raw_reference": raw,
                "context": context,
                "pdf_references": [{"channel": "annotation", "locator": locator, "position": position,
                                    "raw_reference": raw, "context": context}],
                "year_evidence_for_target": False, "date_semantics": "undated_pdf_annotation_reference"})
        if references:
            metadata["pages_with_references"] += 1
            metadata["references_before_merge"] += len(references)
            for row in _merge_page_references(references):
                metadata["references_after_merge"] += 1
                yield "observation", row
        elif not text.strip():
            yield "rejection", {"reason": "pdf_page_without_extractable_text_or_links",
                                "locator": page_locator, "pdf_page": binding,
                                "ocr_performed": False}
        elif first_page_only and not invalid_uri_references:
            # A selected review homepage must leave a diagnostic even when
            # text extraction succeeds but supplies no HTTP/www target.
            yield "rejection", {"reason": "pdf_page_without_web_references",
                                "locator": page_locator, "pdf_page": binding,
                                "text_excerpt": text[:_TEXT_CONTEXT_CHARACTERS],
                                "text_excerpt_truncated": len(text) > _TEXT_CONTEXT_CHARACTERS,
                                "ocr_performed": False}
        report("parsing", {"pdf_pages_seen": number, "pdf_pages_with_text": metadata["pages_with_text"],
                            "pdf_pages_with_references": metadata["pages_with_references"]})
    report("parsing", {"pdf_metadata": metadata})
