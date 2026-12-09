"""Compact, version-bound inspection leads. A lead authorizes lookup, not EED."""
from __future__ import annotations

import hashlib
import json
import re

from .core import ALL, YEARS, bit, canonical, url_host

SCHEMA = "source-probe-leads-v1"
ORIGIN_KIND = "native_inspection_lead"
# Leave ample room for the existing authenticated 1 MiB JSON control frame.
MAX_BYTES = 512 * 1024
MAX_LEADS = 8192
_ASSET = re.compile(r"\.(?:gif|jpe?g|png|css|js|zip|exe|iso|pdf|mid|mp3|wav)(?:[?#;]|$)", re.I)
_INSTALLER = re.compile(r"(?:^|/)(?:ads|software|system|setup|drivers)(?:/|$)", re.I)


def _locator(value):
    if isinstance(value, str):
        return value
    return canonical(value).decode() if value is not None else ""


def make(url, *, year=None, locator=None, member=None):
    if not isinstance(url, str) or len(url) > 2048 or any(c.isspace() or ord(c) < 32 for c in url):
        return None
    try:
        hostname = url_host(url)
    except (ValueError, TypeError, AttributeError):
        return None
    if _ASSET.search(url.split("?", 1)[0].split("#", 1)[0]):
        return None
    position = _locator(locator)
    member = _locator(member)
    if not position or len(position) > 512 or len(member) > 512 or _INSTALLER.search(member.replace("\\", "/")):
        return None
    return {"hostname": hostname, "url": url, "locator": position,
            "member": member, "year_mask": bit(year) if type(year) is int and year in YEARS else ALL}


def validate(profile):
    if not isinstance(profile, dict) or "lead_schema" not in profile:
        return []
    rows = profile.get("leads")
    if (profile.get("lead_schema") != SCHEMA or not isinstance(rows, list)
            or len(rows) > MAX_LEADS or len(canonical(rows)) > MAX_BYTES
            or profile.get("qualified_new_eed") is not None):
        raise ValueError("invalid bounded inspection lead profile")
    seen = set()
    for row in rows:
        if not isinstance(row, dict) or set(row) != {"hostname", "url", "locator", "member", "year_mask"}:
            raise ValueError("invalid inspection lead")
        mask = row["year_mask"]
        checked = make(row["url"], locator=row["locator"], member=row["member"])
        if (type(mask) is not int or not 0 < mask <= ALL or checked is None
                or checked["hostname"] != row["hostname"] or row["hostname"] in seen):
            raise ValueError("invalid or duplicate inspection lead hostname")
        seen.add(row["hostname"])
    return rows


def verify_receipt(raw, digest, reply, task):
    if hashlib.sha256(canonical(json.loads(raw))).hexdigest() != digest:
        raise ValueError("inspection lead receipt digest mismatch")
    receipt = json.loads(raw)
    if (json.loads(reply).get("status") != "committed"
            or receipt.get("acquisition_key") != task.get("acquisition_key")
            or not (receipt.get("version") or receipt.get("retained_input"))):
        raise ValueError("inspection lead receipt lacks an accepted original version")
    return receipt, validate(receipt.get("content_probe"))


def accepted_origin(queue_db, origin, hostname, year):
    """Recheck the actual immutable Hub receipt at archive settlement."""
    row = queue_db.execute("SELECT task FROM source_jobs WHERE id=?", (origin["job"],)).fetchone()
    if not row:
        raise ValueError("inspection lead has no source job")
    task = json.loads(row[0])
    saved = queue_db.execute("""SELECT body,reply FROM source_inspection_receipts
        WHERE job=? AND sha=? LIMIT 1""", (origin["job"], origin["inspection_sha256"])).fetchone()
    if not saved or task["source_url"] != origin["source_url"]:
        raise ValueError("inspection lead origin is not bound")
    receipt, leads = verify_receipt(saved[0], origin["inspection_sha256"], saved[1], task)
    lead = origin["lead"]
    if lead not in leads or lead["hostname"] != hostname or not lead["year_mask"] & bit(year):
        raise ValueError("inspection lead differs from the accepted query scope")
    return {"job": origin["job"], "task": task, "inspection": receipt,
            "inspection_sha256": origin["inspection_sha256"]}
