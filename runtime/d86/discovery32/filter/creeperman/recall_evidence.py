"""Separate historical observations from web-year evidence. No admissions or scoring here."""
from datetime import datetime
import re

from .core import HOST, YEARS, url_host

FILE_FLAG = "possible_file_or_code_token"
SCHEMA = "recall-evidence-audit-v1"


def diagnostic_scope(base):
    """No amount of collected text constitutes an organizer's decision."""
    return dict(scope="raw_discovery_diagnostic_only", qualified_eed=None,
                confirmed_increment=None, minimum=str(base / 100), remaining=None,
                growth_percent=None, submission_ready=False)


def integrity(name, tlds):
    """Report all reasons, even when the structural checks overlap."""
    if not tlds:
        raise ValueError("TLD list is required")
    if not isinstance(name, str) or len(name) > 253 or not HOST.fullmatch(name):
        return ["invalid_hostname"]
    names = name.split(".")
    failures = []
    if names[0] == "www" and len(names) == 2:
        failures.append("www_single_label")
    if names[-1] not in tlds:
        failures.append("terminal_tld_unlisted")
    # Repeated shapes may be literal. Keep them for manual review, not auto-repair.
    if any(names[-i:] == names[-2*i:-i] for i in range(1, len(names)//2+1)):
        failures.append("terminal_suffix_review")
    return failures


def matches_url(value, hostname):
    if not isinstance(value, str):
        return False
    try:
        return url_host(value) == hostname
    except (TypeError, ValueError, UnicodeError):
        return False


def exact_capture(record, name, year):
    """Check binding only. Web error status and other conditions remain visible."""
    stamp = record.get("capture_timestamp")
    if (not isinstance(stamp, str) or not re.fullmatch(r"\d{14}", stamp)
            or not matches_url(record.get("original_url"), name)
            or not record.get("source_url") or not record.get("source_file")
            or not record.get("locator") or not re.fullmatch(r"[0-9a-f]{64}", record.get("sha256") or "")):
        return False
    try:
        return datetime.strptime(stamp, "%Y%m%d%H%M%S").year == year
    except ValueError:
        return False


def assess(name, year, record, tlds, *, local_group=None, withheld=False):
    """Return the next action, never a permission to export or a final determination.

    local_group is an independent, checked linkage for this exact key. The first
    sighting is not allowed to erase better evidence collected at a later time.
    """
    shape = integrity(name, tlds)
    flags = set(record.get("flags") or [])
    role = record.get("role") or ""
    risks = list(shape)
    if (role == "ambiguous_filename" or FILE_FLAG in flags
            or "possible file name" in str(record.get("risk", "")).lower()):
        risks.append("file_or_code_review")
    if (record.get("member") or "").rsplit("/", 1)[-1].lower() == name:
        risks.append("matches_member_filename")
    if any(f in flags for field in ("identifier", "title", "volume")
           for f in ("publication_" + field + "_differs_from_metadata_date",
                     "publication_" + field + "_spans_later_years")):
        risks.append("publication_year_conflict")
    if flags & {"visible_suffix_continues", "explicit_illustrative_example", "check_suffix",
                "check_suffix_or_break", "ocr_shape_risk", "check_spelling", "check_literal_spelling"}:
        risks.append("transcription_or_example_review")
    if record.get("year_evidence_for_target") is False:
        risks.append("negative_target_year_marker")
    if withheld:
        risks.append("prior_exclusion")
    if shape:
        return "hostname_quarantine", risks
    if year not in YEARS:
        return "outside_core_or_undated", risks
    if withheld:
        return "prior_exclusion", risks
    if local_group:
        return "local_proposal", risks
    if any(f in risks for f in ("file_or_code_review", "matches_member_filename",
                               "publication_year_conflict", "transcription_or_example_review")):
        return "semantic_review", risks
    family = record.get("source_family", "")
    if family in ("retained_cdx_json", "loc_election_cdx"):
        if not exact_capture(record, name, year):
            return "archive_incomplete", risks
        if family == "loc_election_cdx":
            return "archive_condition_unconfirmed", risks
        code = str(record.get("capture_status", ""))
        if code == "200":
            return "archive_200_review", risks
        if code.startswith("3"):
            return "archive_redirect_review", risks
        if code.startswith(("4", "5")):
            return "archive_error_review", risks
        return "archive_condition_unconfirmed", risks
    if family.startswith(("public_mbox_", "public_ietf_", "usenet")) or role in (
            "address_domain", "sender_domain", "address_domain_only"):
        return "mail_or_post_mention", risks
    if "ocr" in family or "ocr_unverified" in flags:
        return "ocr_mention", risks
    if role in ("registration", "domain_in_registration_dispute"):
        return "registry_or_dispute", risks
    if role.lower() in ("homepage", "home-page", "www", "url_field", "institutional_directory",
                        "publisher_designated_home_page") or "consultants-howto" in str(record.get("locator")).lower():
        return "structured_source_review", risks
    return "no_independent_web_year_binding", risks

