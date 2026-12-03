"""Separate a file acquisition identity from a publisher's scheduling record.

A record groups related files for fair scheduling and reporting. It does not
assert equal contents, independent historical coverage or evidence eligibility.
"""
from __future__ import annotations

import hashlib
import re
from urllib.parse import unquote, urlsplit

from .core import canonical

_RECORD = re.compile(r"[1-9][0-9]{0,15}")
_FILE = re.compile(r"/(?:(?:api/)?records|record)/([1-9][0-9]{0,15})/files/([^/]+)(?:/content)?/?")
_BUCKET_FILE = re.compile(r"/api/files/[^/]+/([^/]+)")
_DOI = re.compile(r"(?:https?://(?:dx\.)?doi\.org/|doi:\s*)?10\.5281/zenodo\.([1-9][0-9]{0,15})", re.I)
_DIGEST_LENGTHS = {"md5": 32, "sha1": 40, "sha256": 64}


def acquisition_identity(url, size, checksums, qualifiers):
    """Keep content/version claims stable across descriptive access edits.

    Access and license hints remain in the retained descriptor and witness.
    With no declared digest they still distinguish uncertain snapshots, as in
    the original precheck. Versions and metadata modification times always stay
    in the key. No digest algorithm is converted into another algorithm.
    """
    if not isinstance(checksums, dict) or any(
        alg not in _DIGEST_LENGTHS or not isinstance(value, str)
        or not re.fullmatch(r"[0-9a-f]{%d}" % _DIGEST_LENGTHS[alg], value)
        for alg, value in checksums.items()
    ):
        raise ValueError("invalid acquisition checksums")
    identity_qualifiers = ({key: value for key, value in qualifiers.items()
                            if key not in ("access_hint", "license_hint")}
                           if checksums else qualifiers)
    return hashlib.sha256(canonical([url, size, checksums, identity_qualifiers])).hexdigest()


def _record_id(value):
    if type(value) is int:
        value = str(value)
    return value if isinstance(value, str) and _RECORD.fullmatch(value) else None


def _location(url):
    if not isinstance(url, str) or any(c.isspace() or ord(c) < 32 for c in url):
        return None
    try:
        parts = urlsplit(url)
        if (parts.scheme not in ("http", "https")
                or parts.hostname not in ("zenodo.org", "www.zenodo.org")
                or parts.username is not None or parts.password is not None
                or parts.port not in (None, 443 if parts.scheme == "https" else 80)):
            return None
    except ValueError:
        return None
    match = _FILE.fullmatch(parts.path)
    if match:
        return match[1], unquote(match[2])
    match = _BUCKET_FILE.fullmatch(parts.path)
    if match:
        return None, unquote(match[1])
    return None


def _flavor(name):
    if not isinstance(name, str):
        return None
    for flavor in ("auk", "parquet"):
        if name.casefold().endswith(tuple("-" + flavor + suffix for suffix in (".tar.gz", ".tgz", ".tar"))):
            return flavor
    return None


def record_identity_details(record, url):
    """Explain record grouping using an actual Zenodo file locator and claims.

    A version record ID is used literally. A concept DOI is not a version and
    is deliberately ignored. Legacy bucket file URLs need the retained record
    ID; an institution or collection number in a filename is never a substitute.
    Conflicting claims remain visible and are not assigned to either group.
    """
    unknown = {"identity": None, "status": "unknown", "record_keys": [], "reason": None}
    location = _location(url)
    if not isinstance(record, dict) or location is None:
        return unknown
    url_id, filename = location
    ids = {url_id} if url_id is not None else set()
    invalid_id = False
    if record.get("record_id") is not None:
        declared_id = _record_id(record["record_id"])
        if declared_id is None:
            invalid_id = True
        else:
            ids.add(declared_id)
    # Only the explicit record DOI is compared. Other DOI relations and
    # conceptdoi/conceptrecid fields must not collapse separately versioned files.
    doi = record.get("doi")
    if isinstance(doi, str) and (match := _DOI.fullmatch(doi.strip())):
        ids.add(match[1])
    keys = sorted("zenodo:record:" + value for value in ids)
    if invalid_id or len(ids) > 1:
        return {"identity": None, "status": "conflicting", "record_keys": keys,
                "reason": "invalid_declared_record_id" if invalid_id else "record_id_mismatch"}
    if not ids:
        return unknown
    record_id = next(iter(ids))
    name = record.get("file_name") or filename
    identity = {"key": "zenodo:record:" + record_id, "provider": "zenodo", "record_id": record_id,
                "flavor": _flavor(name)}
    return {"identity": identity, "status": "identified", "record_keys": keys, "reason": None}


def record_identity(record, url):
    return record_identity_details(record, url)["identity"]


def task_record(task):
    """Read new task metadata or an unambiguous legacy file URL, without I/O."""
    if task.get("source_record_conflict") is True:
        return None
    record = {"record_id": task.get("record_id"), "doi": task.get("doi"),
              "file_name": task.get("source_file_name")}
    retained = task.get("source_record")
    if "source_record" in task and retained is None:
        return None
    if retained is not None:
        if not isinstance(retained, dict) or retained.get("provider") != "zenodo":
            return None
        ident = _record_id(retained.get("record_id"))
        if ident is None or retained.get("key") != "zenodo:record:" + ident:
            return None
        if record["record_id"] is not None and _record_id(record["record_id"]) != ident:
            return None
        record["record_id"] = ident
    identity = record_identity(record, task.get("source_url") or task.get("url"))
    if retained is not None and (identity is None or retained["key"] != identity["key"]):
        return None
    return identity
