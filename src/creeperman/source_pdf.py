"""Read exact PDF page references without turning an edition into a date rule.

The caller binds and verifies the original. pypdf reads one page's text and
explicit Link/URI annotations at a time; this adapter never renders, performs
OCR, opens an embedded attachment, executes an action or follows a URL.
https://pypdf.readthedocs.io/en/stable/user/extract-text.html
https://pypdf.readthedocs.io/en/stable/user/reading-pdf-annotations.html
"""
from __future__ import annotations

import hashlib
from urllib.parse import urlsplit

from .extract import clue, text_clues


def _page_binding(page, number, task, text):
    ref = getattr(page, "indirect_reference", None)
    return {"container_input": task["input"], "container_source_url": task["source_url"],
            "page_number": number, "page_index": number - 1,
            "page_object": [ref.idnum, ref.generation] if ref is not None else None,
            "text_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest()}


def pdf_records(stream, task, report):
    """Emit undated observations, page locators, and explicit missing-text rows.

    Text URLs and literal www hostnames preserve their spelling. No broken OCR
    token is joined or corrected. A title, PDF creation time, catalogue year,
    or edition hint cannot give an individual link an observed_year.
    """
    from pypdf import PdfReader

    if b"%PDF-" not in stream.read(1024):
        raise ValueError("source is not a PDF document")
    stream.seek(0)
    reader = PdfReader(stream)
    if reader.is_encrypted:
        raise ValueError("encrypted PDF requires an explicitly accessible original")
    info = reader.metadata or {}
    metadata = {"schema": "source-pdf-metadata-v1", "pages": len(reader.pages),
                "pages_with_text": 0, "pages_without_text": 0, "pages_with_references": 0,
                "document_fields": {name[1:]: str(info[name]) for name in (
                    "/Title", "/Author", "/Subject", "/Creator", "/Producer", "/CreationDate", "/ModDate")
                    if name in info and info[name] is not None},
                "date_scope": "document_metadata_not_target_website_years", "ocr_performed": False}
    for number, page in enumerate(reader.pages, 1):
        text = page.extract_text() or ""
        binding = _page_binding(page, number, task, text)
        metadata["pages_with_text" if text.strip() else "pages_without_text"] += 1
        references = 0
        for line_number, line in enumerate(text.splitlines(), 1):
            for ordinal, row in enumerate(text_clues(line, None, f"pdf:page:{number}:text:{line_number}"), 1):
                references += 1
                yield "observation", {**row, "locator": row["locator"] + f":item:{ordinal}",
                    "position": ["pdf", number, "text", line_number, ordinal], "pdf_page": binding,
                    "year_evidence_for_target": False, "date_semantics": "undated_pdf_text_reference"}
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
            locator = f"pdf:page:{number}:annotation:{ordinal}"
            try:
                if urlsplit(raw).scheme.lower() not in ("http", "https"):
                    continue
                row = clue(raw, None, "pdf_link", locator)
            except ValueError:
                yield "rejection", {"reason": "invalid_pdf_link_uri", "locator": locator,
                                    "pdf_page": binding, "raw_reference": raw}
                continue
            references += 1
            yield "observation", {**row, "position": ["pdf", number, "annotation", ordinal],
                "pdf_page": binding, "raw_reference": raw,
                "context": str(annotation.get("/Contents") or ""),
                "year_evidence_for_target": False, "date_semantics": "undated_pdf_annotation_reference"}
        if references:
            metadata["pages_with_references"] += 1
        elif not text.strip():
            yield "rejection", {"reason": "pdf_page_without_extractable_text_or_links",
                                "locator": f"pdf:page:{number}", "pdf_page": binding,
                                "ocr_performed": False}
        report("parsing", {"pdf_pages_seen": number, "pdf_pages_with_text": metadata["pages_with_text"],
                            "pdf_pages_with_references": metadata["pages_with_references"]})
    report("parsing", {"pdf_metadata": metadata})
