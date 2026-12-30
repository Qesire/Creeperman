"""Pinned D139 public-edition selection and literal OCR evidence, without its scheduler."""
from __future__ import annotations

import builtins
import hashlib
import io
import re
from functools import lru_cache
from importlib.machinery import SourceFileLoader
from pathlib import Path
from types import ModuleType
from urllib.parse import quote, urlsplit

from ..source_input_validation import _html_signature
from . import native
from .acquire import Stop
from .assets import release_root
from .common import MIB, checked, decode, digest, integer, require

_ROOT = release_root()
_PIN = {
    "recall_crosscheck": "f9162a1f469abb9981e66c36ceb6f1499916521145519dd4f6067efa9c1baa39",
    "recall_editions": "f57df9a5c4544112f7a728f3b58b3f8410bf0eff425eb0d8c3c11a5e60b8cb86",
    "recall_offline": "f732b85807ee7d2905eaa95c0ed3832a1f3041e3bbacbb09c54f4074a4bc78d9",
}


class _Release(SourceFileLoader):
    def get_code(self, fullname):
        source = self.get_data(self.path)
        require(hashlib.sha256(source).hexdigest() == _PIN[fullname], "D139 OCR pin mismatch")
        return self.source_to_code(source, self.path)


@lru_cache(maxsize=1)
def core():
    """Load only hash-pinned release modules, without importing a deployment's main."""
    modules = {}

    def relative(name, globals=None, locals=None, fromlist=(), level=0):
        if level:
            return modules[name]
        return builtins.__import__(name, globals, locals, fromlist, level)

    for name in _PIN:
        path = _ROOT / "scripts/d139/fleet/release139/creeperman" / (name + ".py")
        module = ModuleType(name)
        module.__file__ = str(path)
        module.__builtins__ = dict(vars(builtins), __import__=relative)
        _Release(name, module.__file__).exec_module(module)
        modules[name] = module
    return modules["recall_offline"]


def load_labels(path=None):
    core()
    file = Path(path) if path else _ROOT / "config/iana_tlds_2026-12-02.txt"
    require(file.is_file() and not file.is_symlink() and file.stat().st_size <= MIB, "invalid OCR labels")
    raw = file.read_bytes()
    checksum = hashlib.sha256(raw).hexdigest()
    require(path or checksum == native.LABELS, "unexpected public OCR label list")
    labels = frozenset(word.lower() for line in raw.splitlines() if not line.startswith(b"#") for word in line.split())
    require(labels and all(re.fullmatch(b"[a-z0-9-]{1,63}", word) for word in labels), "invalid OCR labels")
    return checksum, labels


def _replica(name):
    return (isinstance(name, str) and len(name) <= 253
            and re.fullmatch(r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+archive\.org", name))


def _replicas(metadata):
    # Only exact IA storage names explicitly returned for this item. Never
    # grant an arbitrary subdomain, a mirror URL or a user-controlled path.
    candidates = [metadata.get(k) for k in ("d1", "d2", "server")]
    if isinstance(metadata.get("workable_servers"), list):
        candidates.extend(metadata["workable_servers"][:16])
    return sorted({name for name in candidates if _replica(name)})


def _alternate_paths(metadata, suffix):
    """A usable alternate must also appear in the item's advertised inventory."""
    item = metadata.get("metadata", {}).get("identifier")
    locations = metadata.get("alternate_locations")
    if (not isinstance(locations, dict) or not isinstance(item, str)
            or not re.fullmatch(r"[a-zA-Z0-9_.-]+", item) or item in (".", "..")
            or not suffix.startswith("/" + item + "/")):
        return set()

    def listed(key):
        rows = locations.get(key)
        for row in rows[:16] if isinstance(rows, list) else ():
            if not isinstance(row, dict):
                continue
            name, folder = row.get("server"), row.get("dir")
            if (_replica(name) and isinstance(folder, str) and
                    re.fullmatch(r"/[0-9]{1,5}/items/" + re.escape(item), folder)):
                yield name, folder + suffix[len(item)+1:]

    return set(listed("servers")).intersection(listed("workable"))


def edition_date(edition, stamp):
    """D112 uses search dates, D139 uses the original MDAPI stamp. Respect its precision."""
    if not isinstance(stamp, str) or not isinstance(edition.get("date"), str):
        return False
    year, catalog = edition["year"], edition["date"]
    if core().publication_year(stamp) != year or core().publication_year(catalog) != year:
        return False
    if stamp == catalog:
        return True
    # Search encodes calendar dates at UTC midnight. A year or month with
    # unknown components may be padded there. Never manufacture a day in the receipt.
    midnight = r"(?:T00:00:00(?:[.]0+)?Z)?"
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}" + midnight, catalog):
        return False
    if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}" + midnight, stamp) and stamp[:10] == catalog[:10]:
        return True
    if re.fullmatch(r"[0-9]{4}(-00-00)?", stamp):
        return catalog[4:10] == "-01-01"
    if re.fullmatch(r"[0-9]{4}-(0[1-9]|1[0-2])(-00)?", stamp):
        return catalog[:10] == stamp[:7] + "-01"
    return False


def fetch(task, inputs, transfer, labels):
    """The catalogue hit is only a lead. Bind a public IA file using actual metadata."""
    label_hash, words = labels
    if label_hash != task["labels_sha256"]:
        raise Stop("ocr_label_set_unavailable", "blocked")
    metadata, fetched = {}, []
    upgraded = native.edition_v2(task)

    def get(url, maximum):
        first = not fetched
        require(first == (url == task["source_url"]), "unexpected IA fetch order")
        if not first:
            require(maximum <= native.bound(task), "OCR exceeds grant")
            if transfer:
                require(url.startswith("https://archive.org/download/" + task["edition"]["id"] + "/"),
                        "unexpected IA download route")
                transfer.item_servers = _replicas(metadata)
                transfer.item_suffix = urlsplit(url).path.removeprefix("/download")
                transfer.item_alternates = _alternate_paths(metadata, transfer.item_suffix)
        if transfer is None:
            ref = task["metadata" if first else "input"]
            if not inputs or not (path := inputs / ref["sha256"]).is_file():
                raise Stop("retained_input_unavailable", "blocked")
            data = checked(path, ref["bytes"], ref["sha256"]).read_bytes()
            require(len(data) == ref["bytes"] and hashlib.sha256(data).hexdigest() == ref["sha256"],
                    "retained OCR changed")
            final = url
        else:
            stream = io.BytesIO()
            final, _ = transfer.read(url, stream, maximum, exact=not first, redirects=not first)
            data = stream.getvalue()
        require(len(data) <= maximum, "oversize IA material")
        if first:
            metadata.update(decode(data))
            fields = metadata["metadata"]
            collections = fields.get("collection", [])
            if isinstance(collections, str):
                collections = [collections]
            require(isinstance(collections, list) and not any(
                str(c).strip().lower() in ("inlibrary", "printdisabled", "sim_microfilm") for c in collections),
                "excluded edition collection")
            require(not fields.get("is_dark") and not metadata.get("is_unavailable")
                    and (upgraded or edition_date(task["edition"], fields.get("date"))),
                    "inconsistent edition metadata")
        fetched.append(final)
        return data

    try:
        if upgraded:
            from .periodical_v2 import fetch_public
            result = fetch_public(task["edition"], words, get, metadata)
        else:
            result = core().fetch85(task["edition"], words, get=get)
        body, meta, length, _ = result
        files = [f for f in metadata["files"] if f["name"] == meta["source_file"]]
        require(len(files) == 1 and meta["year"] == task["edition"]["year"]
                and not _html_signature(body[:8192]) and not body.startswith(b"\x1f\x8b"),
                "ambiguous or non-text IA material")
        checksums = {k: hashlib.new(k, body, usedforsecurity=False).hexdigest()
                     for k in ("sha256", "sha1", "md5") if k == "sha256" or k in files[0]}
        require(all(checksums.get(k) == files[0][k] for k in checksums if k in files[0]),
                "declared OCR checksum mismatch")
        require(task["input"]["sha256"] in (None, meta["sha256"]), "wrong retained OCR")
    except (ValueError, TypeError, KeyError, IndexError, OverflowError, AttributeError) as exc:
        from .periodical_diagnostics import reason
        raise Stop(reason(task, exc, metadata), "blocked") from exc
    if native.edition_v3(task):
        from .periodical_v3 import Packet, PrintedPacket
        result = (PrintedPacket if native.edition_v4(task) else Packet)(result)
    return result, checksums, {"metadata": {"sha256": meta["date_sha256"], "bytes": length},
                               "file": meta, "hosts": [urlsplit(u).hostname for u in fetched]}


_LABEL = rb"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
_DOT = rb"[ \t]{0,3}\.[ \t]{0,3}"
_DIRTY = re.compile(rb"(?<![a-z0-9_.@/-])(?:https?://(?=[a-z0-9])|(?=www"+_DOT+rb"))"
                    + _LABEL + rb"(?:" + _DOT + _LABEL + rb"){1,9}(?![a-z0-9_@-]|\.[a-z0-9])", re.I)


def _clean(token):
    from ..core import host
    require(token.isascii() and len(token) <= 330 and _DIRTY.fullmatch(token.encode("ascii"))
            and (" " in token or "\t" in token), "not a reversible OCR repair")
    name = re.sub(r"[ \t]", "", token).lower().split("://")[-1]
    require(not name.startswith("www.") or name.count(".") >= 2, "missing OCR host stem")
    return host(name, candidate=False)


def _legacy_repairs(body, meta, labels):
    """Preserve byte spans. Only whitespace touching literal dots can be removed."""
    for match in _DIRTY.finditer(body):
        token = match.group().decode("ascii")
        if not (" " in token or "\t" in token):
            continue
        try:
            name = _clean(token)
        except ValueError:
            continue
        if name.rsplit(".", 1)[-1].encode("ascii") not in labels:
            continue
        yield {**meta, "hostname": name, "raw_token": token, "byte_offset": match.start(),
               "locator": meta["source_file"] + ":byte:" + str(match.start()),
               "repair": "dot-space-v1"}


def repairs(body, meta, labels):
    """Current repair rules. Historical task packets choose the original implementation below."""
    from . import periodical_v3
    yield from periodical_v3.repairs(body, meta, labels)


def observations(fetched):
    from . import periodical_v3
    if isinstance(fetched, periodical_v3.Packet):
        for row in periodical_v3.rows(fetched):
            yield "observation", record(row)
        return
    _, lines, _, _, _ = core().extract85(*fetched)
    for line in io.BytesIO(lines):
        yield "observation", record(decode(line))
    for row in _legacy_repairs(fetched[0], fetched[1], fetched[3]):
        yield "observation", record(row)


def record(row):
    # D139's 'year' is a publication year. Even an exact, literal URL in
    # an issue is not a capture of the cited site.
    return {"hostname": row["hostname"], "original_url": row.get("literal_url"),
            "publication_year": row["year"], "publication_date": row["field_date"],
            "kind": "periodical_reference", "locator": row["locator"], "observed_year": None,
            "year_evidence_for_target": False, "date_semantics": "carrier_publication", "ocr": row}


def verify_proof(task, binding, proof):
    edition = task["edition"]
    meta = proof["file"]
    if native.edition_v2(task):
        from .periodical_v2 import verify_date
        date_valid = verify_date(edition, meta)
    else:
        date_valid = edition_date(edition, meta["field_date"])
    native.reference(proof["metadata"], 2 * MIB)
    require(isinstance(proof["hosts"], list) and len(proof["hosts"]) == 2
            and all(host == "archive.org" or _replica(host) for host in proof["hosts"]),
            "invalid IA transfer origin")
    require(proof["metadata"] == task.get("metadata", proof["metadata"]) and
            digest(meta["date_sha256"]) == proof["metadata"]["sha256"] and
            meta["date_url"] == task["source_url"] and meta["date_locator"] == "metadata.date"
            and date_valid and meta["year"] == edition["year"]
            and meta["edition"] == edition["id"] and meta["series"] == edition["series"]
            and meta["catalogue_sha256"] == edition["query_sha256"]
            and integer(meta["catalogue_row"]) == edition["doc_index"]
            and meta["sha256"] == binding["input"]["sha256"] and meta["source_url"] == binding["url"]
            and meta["source_url"].split("/")[-1] == quote(meta["source_file"], safe="")
            and not re.search(r"[/\\\x00-\x1f]", meta["source_file"])
            and meta["year_evidence_for_target"] is False, "inconsistent edition proof")


def verify_record(task, binding, proof, value):
    row = value["ocr"]
    require(all(row.get(k) == v for k, v in proof["file"].items()), "unbound OCR metadata")
    start = integer(row["byte_offset"])
    token, hostname = row["raw_token"], row["hostname"]
    literal = row.get("literal_url", "")
    if row.get("entry_relation") == "printed_website_address":
        from .periodical_v3 import labelled
        require(native.edition_v4(task) and labelled(row), "unbound website label")
    if "repair" in row:
        from . import periodical_v3
        rule, clean = ((periodical_v3.RULE, periodical_v3.clean) if native.edition_v3(task)
                       else ("dot-space-v1", _clean))
        require(row["repair"] == rule and "literal_url" not in row
                and clean(token) == hostname and start + len(token) <= binding["input"]["bytes"]
                and row["locator"] == row["source_file"] + ":byte:" + str(start)
                and value == {**record(row), "source_id": task["source_id"], "origin_family": task["origin_family"]},
                "invalid OCR repair")
        return
    require(isinstance(token, str) and token.isascii() and token.lower() in (
            hostname, "http://" + hostname, "https://" + hostname)
            and start + max(len(token), len(literal)) <= binding["input"]["bytes"]
            and row["locator"] == row["source_file"] + ":byte:" + str(start)
            and (not literal or (literal.startswith(token) and urlsplit(literal).hostname == hostname))
            and value == {**record(row), "source_id": task["source_id"], "origin_family": task["origin_family"]},
            "inconsistent OCR token or date role")
