"""Read exact PDF page references without turning an edition into a date rule.

The caller binds and verifies the original. pypdf reads one page's text and
explicit Link/URI annotations at a time; this adapter never renders, performs
OCR, opens an embedded attachment, executes an action or follows a URL.
https://pypdf.readthedocs.io/en/stable/user/extract-text.html
https://pypdf.readthedocs.io/en/stable/user/reading-pdf-annotations.html
"""
from __future__ import annotations

from urllib.parse import urlsplit

from .extract import clue, text_clues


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
        value = row["raw_reference"].rstrip(".,;:!?")
        while value.endswith(")") and value.count(")") > value.count("("):
            value = value[:-1]
        parts = urlsplit("http://" + value)
        scheme = None
    else:
        parts = urlsplit(value)
        scheme = parts.scheme.lower()
    userinfo, separator, hostport = parts.netloc.rpartition("@")
    authority = userinfo + separator + hostport.lower() if separator else parts.netloc.lower()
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


def pdf_records(stream, task, report, *, first_page_only=False):
    """Emit undated observations, page locators, and explicit missing-text rows.

    Text URLs and literal www hostnames preserve their spelling. No broken OCR
    token is joined or corrected. A title, PDF creation time, catalogue year,
    or edition hint cannot give an individual link an observed_year.

    The stream may be a seekable member view of an ISO or archive. Its caller
    supplies the container binding; no original or member copy/hash pass is
    performed here. A review-homepage profile can select only the first page.
    """
    from pypdf import PdfReader
    from pypdf.errors import PdfReadError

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
                "date_scope": "document_metadata_not_target_website_years", "ocr_performed": False}
    selected = (pages[0],) if first_page_only and metadata["pages"] else pages
    member_locator = task.get("record_locator") or (task.get("archive_member") or {}).get("locator")
    prefix = f"{member_locator}:" if member_locator else ""
    for number, page in enumerate(selected, 1):
        page_locator = f"{prefix}pdf:page:{number}"
        text = page.extract_text() or ""
        binding = _page_binding(page, number, task)
        metadata["pages_examined"] += 1
        metadata["pages_with_text" if text.strip() else "pages_without_text"] += 1
        references = []
        for line_number, line in enumerate(text.splitlines(), 1):
            for ordinal, row in enumerate(text_clues(line, None, f"{page_locator}:text:{line_number}"), 1):
                locator = row["locator"] + f":item:{ordinal}"
                position = ["pdf", number, "text", line_number, ordinal]
                references.append({**row, "locator": locator, "position": position, "pdf_page": binding,
                    "pdf_references": [{"channel": "text", "locator": locator, "position": position,
                        "raw_reference": row.get("raw_reference"), "context": row.get("context", "")}],
                    "year_evidence_for_target": False, "date_semantics": "undated_pdf_text_reference"})
        for ordinal, annotation in enumerate(page.get("/Annots", ()), 1):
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
        report("parsing", {"pdf_pages_seen": number, "pdf_pages_with_text": metadata["pages_with_text"],
                            "pdf_pages_with_references": metadata["pages_with_references"]})
    report("parsing", {"pdf_metadata": metadata})
