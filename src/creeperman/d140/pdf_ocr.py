"""Bind an ordinary text inspection to its PDF through IA's stored derivation graph."""
import hashlib
import json
import re
from urllib.parse import quote, unquote, urlsplit

from ..source_intake import candidate_admission
from .catalog import _source
from .common import MIB, digest, fingerprint, integer, require


def select(data, item, name):
    require(data["metadata"]["identifier"] == item and not data.get("is_dark")
            and str(data["metadata"].get("access-restricted-item")).lower() not in ("1", "true"),
            "unavailable item")
    unique = {}
    for record in data["files"]:
        unique.setdefault(record["name"], []).append(record)
    def linked(file):
        for _ in range(9):
            key = file["name"]
            if len(unique[key]) != 1 or str(file.get("private")).lower() in ("1", "true"):
                return False
            if key == name:
                return True
            parent = file.get("original")
            if not isinstance(parent, str) or len(unique.get(parent, [])) != 1:
                return False
            file = unique[parent][0]
        return False
    choices = [f for f in data["files"] if f["name"].endswith("_djvu.txt") and linked(f)]
    require(len(choices) == 1, "no unique OCR")
    selected = choices[0]
    path = selected["name"]
    require(str(selected.get("size", "")).isdecimal() and path.isprintable() and "\\" not in path
            and "%" not in path and all(p not in ("", ".", "..") for p in path.split("/")),
            "invalid derivative")
    length = integer(int(selected["size"]), 1, 8 * MIB)
    require(re.fullmatch(r"[a-f0-9]{40}", selected.get("sha1", "")), "missing OCR checksum")
    return quote(path, safe="/"), length, selected["sha1"]


def derive(db, parent, kind):
    decision = candidate_admission(db, digest(parent))
    origin = _source(decision, kind, db, set())
    require(origin["format"] == "pdf" and not decision["task"].get("operation_id"), "not a PDF candidate")
    loc = urlsplit(origin["source_url"])
    match = re.fullmatch(r"/download/([a-zA-Z0-9_.-]+)/(.+)", loc.path)
    require(loc.netloc == "archive.org" and loc.scheme == "https" and match and not loc.query,
            "unbound PDF")
    item, file = match.groups()
    sha = origin["metadata_witness"]["source_sha256"]
    row = db.execute("SELECT bytes FROM bodies WHERE sha=?", (sha,)).fetchone()
    require(row and hashlib.sha256(row[0]).hexdigest() == sha, "missing IA metadata")
    path, length, checksum = select(json.loads(row[0]), item, unquote(file))
    url = "https://archive.org/download/" + item + "/" + path
    source = dict(parent_pdf=parent, source_id="ocr:" + fingerprint([parent, path]),
                  source_locator="candidate:" + parent, source_url=url, origin_family=origin["origin_family"],
                  expected_bytes=length, format="text", checksums={"sha1": checksum})
    if decision["action"] == "inspect":
        prior = decision["historical_prior"]
        require(prior["source_url"] == origin["source_url"], "mismatched parent prior")
        linked = dict(prior, source_url=url, parent_pdf=parent, parent_url=origin["source_url"], metadata_sha256=sha)
        decision = dict(decision, historical_prior=linked, prior_sha256=fingerprint(linked))
    return source, decision
