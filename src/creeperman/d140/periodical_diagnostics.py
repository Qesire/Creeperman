"""Classify edition failures without an extra GET or persisting untrusted metadata."""
from __future__ import annotations

import re

from . import native
from .common import MIB
from .edition_upgrade import PRIOR


_DIRECT = {
    "missing catalogue position": "catalogue_position_missing",
    "catalogue reference": "catalogue_reference_invalid",
    "excluded edition collection": "collection_excluded",
    "no single publication year": "publication_date_invalid",
    "known later volume": "later_volume",
    "OCR checksum": "ocr_checksum_mismatch",
    "declared OCR checksum mismatch": "ocr_checksum_mismatch",
    "wrong retained OCR": "retained_ocr_mismatch",
    "retained OCR changed": "retained_ocr_mismatch",
    "ambiguous or non-text IA material": "ambiguous_or_nontext_ocr",
    "OCR exceeds grant": "ocr_exceeds_grant",
    "oversize IA material": "material_oversize",
    "unexpected IA fetch order": "unexpected_fetch_order",
    "unexpected IA download route": "unexpected_download_route",
}


def _files(doc, minimum):
    # Follow fetch85's actual filters in order. A private or unsafe file is
    # never reported as a size problem, even if it also happens to be small.
    matches = [f for f in doc["files"] if f.get("name", "").endswith("_djvu.txt")]
    if not matches:
        return "ocr_missing"
    public = [f for f in matches if not f.get("private")]
    if not public:
        return "ocr_private"
    safe = [f for f in public if not re.search(r"[/\\\x00-\x1f]", f["name"])]
    if not safe:
        return "ocr_unsafe_path"
    sizes = [int(f.get("size", 0)) for f in safe]
    if max(sizes) <= 0:
        return "ocr_empty_or_unknown_size"
    if max(sizes) <= minimum:
        return "ocr_too_small"
    if min(sizes) >= 6 * MIB:
        return "ocr_too_large"
    if not any(minimum < size < 6 * MIB for size in sizes):
        return "ocr_outside_size_range"
    return "ocr_sha1_missing"


def _detail(task, failure, doc):
    if failure in _DIRECT:
        return _DIRECT[failure]
    if failure not in {"inconsistent edition metadata", "restricted or different identifier", "no public OCR"}:
        return "metadata_invalid"
    if not doc:
        return {"no public OCR": "ocr_unavailable",
                "inconsistent edition metadata": "metadata_inconsistent",
                "restricted or different identifier": "restricted_or_wrong_identifier"}[failure]
    edition = task["edition"]
    if failure == "no public OCR":
        return _files(doc, 0 if native.edition_v2(task) else 2000)
    fields = doc["metadata"]
    if fields.get("identifier") != edition["id"]:
        return "identifier_mismatch"
    if fields.get("is_dark") or doc.get("is_dark"):
        return "dark"
    if doc.get("is_unavailable"):
        return "unavailable"
    if failure == "restricted or different identifier":
        return "restricted"
    stamp = fields.get("date")
    if not stamp:
        return "publication_date_missing"
    from .ocr import core
    year = core().publication_year(stamp) if isinstance(stamp, str) else None
    if not year:
        return "publication_date_invalid"
    return "publication_year_mismatch" if year != edition["year"] else "publication_date_inconsistent"


def reason(task, cause, metadata=None):
    """Only stable codes leave the worker. Never forward exception or item text."""
    if task.get("parser_version") == PRIOR:
        # The original one-time edition migration binds this exact reason.
        return "invalid_or_restricted_edition"
    try:
        failure = cause.args[0] if type(cause) is ValueError and cause.args else None
        detail = _detail(task, failure, metadata)
    except (ValueError, KeyError, TypeError, IndexError, AttributeError, OverflowError, RecursionError):
        detail = "metadata_invalid"
    return "periodical_" + detail
