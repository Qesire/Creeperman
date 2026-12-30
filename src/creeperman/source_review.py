"""Node-local source adjudication and exact, snapshot-bound host-year screening.

The original parser stream is always retained. This sidecar collapses only exact
host-year duplicates; a source-specific rule may qualify one retained witness.
Local newness is provisional until the coordinator subtracts its current A.
"""
from __future__ import annotations

import atexit
from collections import Counter
from contextlib import closing
from decimal import Decimal
from functools import lru_cache
import hashlib
from importlib.resources import files
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import threading
import time
from urllib.parse import urlsplit

from .archive_derivatives import roteiro_migration
from .baseline_index import BaselineIndex
from .core import YEARS, VERSION, audit_binding, canonical, host, sha, timestamp_year, url_host, weights
from .d140.assets import release_root
from .locking import collector_lock
from .temporal import transform as temporal_claims
from .evidence_profiles import capture_predicates

SCHEMA = "source-review-v1"
POLICY_SCHEMA = "source-review-policy-v1"
# A parser interpretation fix must not reuse a sidecar computed by old code.
# This is separate from the historical evidence rules and B/A authority.
INTERPRETATION_REVISION = "source-review-literal-repeated-suffix-20261211-v7"
DEFAULT_TLDS = release_root() / "config" / "iana_tlds_2026-12-02.txt"
DEFAULT_TLDS_SHA256 = "82b871f4045164f009b584ab365a8cd3cd753113eb07e4be935d2fd7609caa63"
# These are transaction/working-set sizes, never source or output limits.
CHECKPOINT_RECORDS = 4096
CHECKPOINT_SECONDS = 5
# Local cache format only. This does not change the review policy, evidence
# identities or the manifest accepted by an existing Hub.
_EXCLUSION_GROUPING = 2
_CONTEXTS = threading.local()
ADOPTED_EDITION_SPECS = ("luckman_v1_2_1996.json", "new_riders_summer_fall_1996.json",
                         "harley_hahn_1997_harlnet.json")


def adopted_review_rules(config):
    """Activate only repository-adjudicated editions, bound to exact bytes.

    The source-specific specification is a prior historical decision, not an
    inference from a title or publication timestamp. Synthetic ledgers and an
    explicit opt-out never inherit a production source's rules.
    """
    options = config.get("source_review") or {}
    if (not isinstance(options, dict) or options.get("adopted_editions", True) is False
            or options.get("data_kind", config.get("data_kind", "recorded")) != "recorded"):
        return []
    result = []
    for name in ADOPTED_EDITION_SPECS:
        spec = json.loads(files("creeperman").joinpath("source_review_specs", name).read_text(encoding="utf-8"))
        rule = {key: spec[key] for key in ("id", "profile", "reviewer", "reason", "edition_year", "date_locator",
            "year_semantics", "iso_namespace", "entry_format", "reviewed_all_selected_entries")}
        rule.update({key: spec[key] for key in ("member_prefix", "member_paths", "entry_selectors",
                                               "installshield_members") if key in spec})
        rule.update(date_semantics="reviewed_media_directory_edition",
            edition_binding={"source_url": spec["source_url"], "bytes": spec["source_bytes"], "checksums": spec["checksums"]},
            adopted_specification=name)
        result.append(rule)
    return result


def include_adopted_rules(config, configured):
    """Use the same effective rules in review and read-only status reports."""
    configured_ids = {rule.get("id") for rule in configured if isinstance(rule, dict)}
    return [*configured, *(rule for rule in adopted_review_rules(config) if rule["id"] not in configured_ids)]


class _ThreadContext:
    """Own one thread's reusable handles, including at thread termination."""

    def __init__(self):
        self.key = self.context = None

    def close(self):
        context, self.context = self.context, None
        self.key = None
        if context is not None:
            context.close()

    def __del__(self):
        # threading.local releases this owner when an executor thread exits.
        # No registry retains dead threads or their baseline mappings.
        try:
            self.close()
        except Exception:
            pass


def identity(path):
    stat = Path(path).stat()
    return [stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns]


def _digest(value):
    return hashlib.sha256(canonical(value)).hexdigest()


def _atomic(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix="." + path.name, dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as out:
            out.write(canonical(value))
            out.flush()
            os.fsync(out.fileno())
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def _verified(path, ref, receipt=None):
    before = identity(path)
    if not (receipt and receipt.get("ref") == ref and receipt.get("identity") == before):
        if before[2] != ref["bytes"] or sha(Path(path)) != ref["sha256"]:
            raise ValueError("source review file digest/size mismatch")
    if identity(path) != before:
        raise ValueError("source review file changed during verification")
    return {"ref": ref, "identity": before}


def _committed_original(task, manifest, parsed_path, original_path, worker, job, *, initial_review_path=None):
    """Reuse a completed verification chain after its raw input was released.

    The worker journal is the existing local commit authority. An input digest
    or a standalone hash/stat certificate is insufficient: the acknowledged
    completion must bind this task, the entire parser result and the initial
    review sidecar, whose bytes and source predicates are checked again here.
    This recovers historical verification, never asserts a new raw-file read.
    """
    error = "source review requires a matching committed source verification chain"
    if not isinstance(job, dict):
        raise ValueError(error)
    acknowledgement, outbox = job.get("acknowledgement", {}), job.get("outbox", {})
    if not isinstance(acknowledgement, dict) or not isinstance(outbox, dict):
        raise ValueError(error)
    body = outbox.get("body", {})
    if (not isinstance(body, dict) or not isinstance(job.get("task"), dict)
            or job.get("phase") != "finished" or not isinstance(job.get("id"), str) or not job["id"]
            or not isinstance(job.get("token"), str) or not job["token"]
            or acknowledgement.get("status") not in ("committed", "duplicate")
            or acknowledgement.get("id") != job["id"] or outbox.get("route") != "complete"
            or body.get("worker") != worker or body.get("token") != job["token"]
            or body.get("manifest") != manifest
            or {**job.get("task", {}), "schema": "source-execution-v1", "input": manifest["input"]} != task):
        raise ValueError(error)
    cache, prior = body.get("raw_cache"), body.get("review")
    # A transported result keeps its producer's location as evidence. Local
    # copies are bound by content, not by recreating another machine's paths.
    path = cache.get("path") if initial_review_path is not None and isinstance(cache, dict) else str(original_path.resolve())
    location = {"worker": worker, "path": path, **task["input"]}
    receipt = {"schema": "source-original-verification-v1", "worker": worker,
               **task["input"], "method": "sha256_full_read"}
    if (not isinstance(path, str) or not path or not isinstance(cache, dict)
            or any(cache.get(k) != v for k, v in location.items())
            or not isinstance(outbox.get("result_path"), str)
            or not isinstance(prior, dict) or prior.get("original_location") != location
            or prior.get("verification_receipt") != receipt
            or not isinstance(outbox.get("review_path"), str)):
        raise ValueError(error)
    parser_cache = body.get("parser_cache")
    if parser_cache is not None and (not isinstance(parser_cache, dict)
            or parser_cache.get("worker") != worker
            or parser_cache.get("path") != outbox["result_path"]
            or {k: parser_cache.get(k) for k in ("sha256", "bytes")} != manifest["result"]):
        raise ValueError(error)
    # A second compact review cannot substitute for the bound initial sidecar.
    # Its hash, policy, input/result linkage, counts and evidence are validated.
    validate_review_manifest(task, manifest, prior, Path(initial_review_path or outbox["review_path"]))
    return {"schema": "source-original-availability-v1", "state": "not_retained",
            "basis": "committed_source_receipt", "job": job["id"], "parser_result": manifest["result"]}


def _discard_review_checkpoint(path):
    """Remove reconstructible grouping data only after publishing its result."""
    for suffix in ("-wal", "-shm", ""):
        Path(str(path) + suffix).unlink(missing_ok=True)


def _config(value):
    if value is None:
        return {}, Path.cwd(), []
    if isinstance(value, dict):
        return dict(value), Path.cwd(), []
    path = Path(value).resolve()
    try:
        value = json.loads(path.read_bytes())
        if not isinstance(value, dict):
            raise ValueError("node review config must be an object")
        return value, path.parent, []
    except (OSError, ValueError) as exc:
        return {}, path.parent, ["review_config_unavailable: " + str(exc)]


def _path(root, value):
    path = Path(value)
    return path if path.is_absolute() else root / path


class ReviewContext:
    """Reuse verified baseline handles and an indexed A across source jobs."""

    def __init__(self, config, root, cache, diagnostics=()):
        self.config, self.root, self.cache = config, root, Path(cache)
        self.cache.mkdir(parents=True, exist_ok=True)
        self.diagnostics = list(diagnostics)
        self.index = None
        self.binding = None
        self.annual = None
        self.weights = {}
        self.assets = {}
        self.reviewed = None
        self.reviewed_path = None
        self.prior_summary = None
        options = config.get("source_review") or {}
        if not isinstance(options, dict):
            options = {}
            self.diagnostics.append("invalid source_review config")
        self.rule_version = options.get("rule_version") or config.get("rule_version")
        self.data_kind = options.get("data_kind", config.get("data_kind", "recorded"))
        if self.data_kind not in ("recorded", "synthetic_fixture"):
            raise ValueError("source review requires an explicit supported data kind")
        self.rules = options.get("rules", [])
        if not isinstance(self.rules, list):
            self.rules = []
            self.diagnostics.append("review rules must be a list")
        self.rules = list(self.rules)
        try:
            self.rules = include_adopted_rules(config, self.rules)
        except (OSError, ValueError, KeyError) as exc:
            self.diagnostics.append("adopted_edition_rules_unavailable: " + str(exc))
        self.tlds = set()
        self.historical_tlds = {}
        tld = options.get("tlds") or {"path": str(DEFAULT_TLDS), "sha256": DEFAULT_TLDS_SHA256,
                "source_url": "https://data.iana.org/TLD/tlds-alpha-by-domain.txt", "version": "2026120200"}
        public_tld = {k: tld.get(k) for k in ("sha256", "source_url", "version")}
        try:
            path = _path(root, tld["path"])
            before = identity(path)
            raw = path.read_bytes()
            if hashlib.sha256(raw).hexdigest() != tld["sha256"] or before != identity(path):
                raise ValueError("TLD snapshot digest mismatch")
            for line in raw.decode("ascii").splitlines():
                line = line.strip().lower()
                if line and not line.startswith("#"):
                    if not re.fullmatch(r"[a-z0-9-]+", line):
                        raise ValueError("invalid TLD snapshot label")
                    self.tlds.add(line)
            if not self.tlds or not tld.get("source_url"):
                raise ValueError("TLD snapshot lacks labels/source attribution")
            self.assets[str(path)] = before
        except (OSError, ValueError, KeyError, TypeError) as exc:
            self.tlds.clear()
            self.diagnostics.append("hostname_semantics_unavailable: " + str(exc))
        historical = options.get("historical_tlds", [])
        for row in historical if isinstance(historical, list) else []:
            if (isinstance(row, dict) and re.fullmatch(r"[a-z0-9-]+", str(row.get("tld", "")))
                    and row.get("source_url") and row.get("reason")
                    and type(row.get("from_year")) is int and type(row.get("through_year")) is int):
                self.historical_tlds[row["tld"]] = row
            else:
                self.diagnostics.append("historical_tld_without_dated_provenance")
        self.policy = {"schema": POLICY_SCHEMA, "rule_version": self.rule_version, "rules": self.rules,
                       "tlds": public_tld, "historical_tlds": list(self.historical_tlds.values())}
        self.policy_sha256 = _digest(self.policy)
        if config.get("audit") and config.get("model"):
            try:
                audit, model = _path(root, config["audit"]), _path(root, config["model"])
                self.binding, self.annual = audit_binding(audit, model)
                self.weights = weights(model)
                self.assets.update({str(audit): identity(audit), str(model): identity(model)})
            except (OSError, ValueError, KeyError, TypeError) as exc:
                self.binding = None
                self.diagnostics.append("authority_unavailable: " + str(exc))
        if self.binding and config.get("baseline"):
            try:
                baseline = _path(root, config["baseline"])
                if baseline.name != self.binding["baseline_id"]:
                    raise ValueError("baseline name mismatch")
                cache_path = (_path(root, config["baseline_index"]) if config.get("baseline_index") else
                              _path(root, config["state"]) / "baseline-index" if config.get("state")
                              else self.cache / "baseline")
                self.index = BaselineIndex(baseline, self.annual, cache_path).__enter__()
            except (OSError, ValueError, KeyError) as exc:
                self.index = None
                self.diagnostics.append("baseline_unavailable: " + str(exc))
        self.asset_diagnostics = list(self.diagnostics)

    def close(self):
        if self.index:
            self.index.stack.close()
            self.index = None

    def unchanged(self):
        try:
            if any(identity(p) != stamp for p, stamp in self.assets.items()):
                return False
            if self.index:
                self.index.verify_sources()
            return True
        except (OSError, ValueError):
            return False

    def snapshot(self):
        """Read the tiny pointer each job; scan/hash a ledger only per identity."""
        self.diagnostics = list(self.asset_diagnostics)
        self.reviewed = self.reviewed_path = self.prior_summary = None
        if not self.binding:
            return
        pointer = self.config.get("reviewed_pointer")
        ledger = self.config.get("reviewed")
        if not pointer and not ledger:
            return
        try:
            if pointer:
                pointer_path = _path(self.root, pointer)
                p = json.loads(pointer_path.read_bytes())
                if p["authority"] != self.binding["id"]:
                    raise ValueError("reviewed pointer authority mismatch")
                ledger = pointer_path.parent / p["ledger"]
                expected = p["sha256"]
            else:
                ledger = _path(self.root, ledger)
                expected = self.config.get("reviewed_sha256")
                if not expected:
                    raise ValueError("reviewed ledger requires a digest or reviewed_pointer")
            stamp = identity(ledger)
            snapshot = {"authority": self.binding["id"], "sha256": expected, "rule_version": self.rule_version}
            key = _digest({**snapshot, "baseline_checked": bool(self.index)})
            destination = self.cache / ("reviewed-" + key + ".sqlite")
            metadata = destination.with_suffix(".json")
            with collector_lock(destination, wait=True):
                try:
                    previous = json.loads(metadata.read_bytes())
                except (OSError, ValueError):
                    previous = None
                if (not destination.is_file() or not previous or previous.get("snapshot") != snapshot
                        or previous.get("identity") != stamp):
                    previous = self._build_reviewed(ledger, stamp, snapshot, destination)
                    _atomic(metadata, previous)
            self.reviewed, self.reviewed_path, self.prior_summary = snapshot, destination, previous["prior"]
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
            self.diagnostics.append("reviewed_snapshot_unavailable: " + str(exc))

    def _build_reviewed(self, ledger, stamp, snapshot, destination):
        fd, name = tempfile.mkstemp(prefix=".reviewed-", suffix=".sqlite", dir=self.cache)
        os.close(fd)
        stage = Path(name)
        try:
            digest = hashlib.sha256()
            counts, tlds = Counter(), Counter()
            with closing(sqlite3.connect(stage)) as db:
                db.execute("CREATE TABLE keys(h TEXT,y INTEGER,PRIMARY KEY(y,h)) WITHOUT ROWID")
                with Path(ledger).open("rb") as source:
                    for n, line in enumerate(source, 1):
                        digest.update(line)
                        if not line.strip():
                            continue
                        row = json.loads(line)
                        h, y = row.get("hostname"), row.get("year")
                        if (row.get("validation_status") != "verified_web_year" or row.get("authority") != self.binding["id"]
                                or type(y) is not int or y not in YEARS or not isinstance(h, str) or host(h) != h
                                or self.rule_version and row.get("rule_version", self.rule_version) != self.rule_version):
                            raise ValueError(f"invalid cumulative reviewed record {n}")
                        db.execute("INSERT OR IGNORE INTO keys VALUES(?,?)", (h, y))
                if digest.hexdigest() != snapshot["sha256"] or identity(ledger) != stamp:
                    raise ValueError("reviewed ledger digest/identity mismatch")
                if self.index:
                    for h, y in db.execute("SELECT h,y FROM keys ORDER BY y,h"):
                        if not self.index.contains(y, h):
                            counts[y] += 1
                            tlds[h.rsplit(".", 1)[-1]] += 1
                    self.index.verify_sources()
                db.commit()
            prior = {"by_year": {str(y): counts[y] for y in YEARS},
                     "eed": str(sum((Decimal(n) * self.weights.get(tld, Decimal(0)) for tld, n in tlds.items()), Decimal(0)))}
            os.replace(stage, destination)
            return {"snapshot": snapshot, "identity": stamp, "prior": prior}
        finally:
            stage.unlink(missing_ok=True)


def _context(config, cache):
    config, root, diagnostics = _config(config)
    key = _digest({"config": config, "root": str(root), "cache": str(Path(cache).resolve())})
    owner = getattr(_CONTEXTS, "owner", None)
    if owner is None:
        owner = _CONTEXTS.owner = _ThreadContext()
    previous = owner.context if owner.key == key else None
    if previous is None or not previous.unchanged():
        # Process parsers normally use one thread. Threaded callers must never
        # retire another thread's in-use baseline handles or snapshot state.
        owner.close()
        previous = ReviewContext(config, root, cache, diagnostics)
        owner.key, owner.context = key, previous
    previous.snapshot()
    return previous


@atexit.register
def close_contexts():
    owner = getattr(_CONTEXTS, "owner", None)
    if owner is not None:
        owner.close()


def review_policy_identity(config, *, cache):
    """Compile a review policy without opening B or scanning a reviewed ledger."""
    node, root, diagnostics = _config(config)
    if diagnostics:
        raise ValueError("; ".join(diagnostics))
    context = ReviewContext({**node, "baseline": None}, root, cache)
    try:
        baseline = _path(root, node["baseline"]) if node.get("baseline") else None
        available = (context.binding and baseline and baseline.name == context.binding["baseline_id"]
                     and all((baseline / f"{year}.txt").is_file() for year in YEARS))
        # This is a request for that capability, not an unverified B result.
        # ReviewContext/ BaselineIndex verifies the bytes before producing the
        # actual baseline_snapshot in the new sidecar.
        snapshot = ({"authority": context.binding["id"], "annual_sha256": context.binding["annual_sha256"],
                     "normalization": VERSION} if available else None)
        return {"policy_sha256": context.policy_sha256, "authority": context.binding,
                "baseline_snapshot": snapshot,
                "interpretation_revision": INTERPRETATION_REVISION,
                "data_kind": context.data_kind, "hostname_semantics_available": bool(context.tlds),
                "diagnostics": context.diagnostics}
    finally:
        context.close()


def review_capability_identity(review):
    """Relevant completed capabilities; advancing only A does not rerun review."""
    return {"policy_sha256": review.get("policy_sha256"), "authority": review.get("authority"),
            "baseline_snapshot": review.get("baseline_snapshot"), "data_kind": review.get("data_kind", "recorded"),
            "interpretation_revision": review.get("interpretation_revision"),
            "hostname_semantics_available": bool((review.get("review_policy") or {}).get("tlds", {}).get("sha256"))
                and not any(str(item).startswith("hostname_semantics_unavailable") for item in review.get("diagnostics", []))}


def _hostname_diagnostics(hostname):
    """Retain ambiguous shapes without treating them as construction errors.

    A repeated terminal suffix can occur in the original hostname. The source
    profile's exact subject and retained-literal checks decide whether a parser
    constructed a different hostname; shape alone cannot establish that error.
    """
    if isinstance(hostname, str):
        parts = hostname.split(".")
        for width in range(1, len(parts) // 2 + 1):
            if parts[-width:] == parts[-2 * width:-width]:
                return {"hostname_diagnostics": ["immediately_duplicated_terminal_suffix"]}
    return {}


def _integrity(hostname, year, context):
    try:
        if not isinstance(hostname, str) or host(hostname) != hostname:
            return "noncanonical_hostname"
    except ValueError as exc:
        return "hostname_syntax: " + str(exc)
    if not context.tlds:
        return None
    suffix = hostname.rsplit(".", 1)[-1]
    if suffix in context.tlds:
        from .d140.directory_pattern import predates_delegation
        if predates_delegation(hostname, year):
            return "predates_tld_delegation"
        return None
    old = context.historical_tlds.get(suffix)
    if old and type(year) is int and old["from_year"] <= year <= old["through_year"]:
        return None
    if old and year is None and any(old["from_year"] <= y <= old["through_year"] for y in YEARS):
        # A candidate can await an exact year; annual acceptance still calls
        # this gate with the year established by its approved witness.
        return None
    return "unrecognized_terminal_tld"


def _bound_rule(task, rule):
    if not isinstance(rule, dict) or not all(rule.get(k) for k in ("id", "profile", "reviewer", "reason", "date_semantics")):
        return False
    if rule.get("source_id") and rule["source_id"] != task["source_id"]:
        return False
    if rule.get("origin_family") and rule["origin_family"] != task["origin_family"]:
        return False
    if rule.get("source_url") and rule["source_url"] != task.get("source_url"):
        return False
    if rule.get("input_sha256"):
        return rule["input_sha256"] == task["input"]["sha256"]
    binding = rule.get("edition_binding")
    if isinstance(binding, dict):
        original, checksums = task.get("input") or {}, task.get("checksums") or {}
        declared = binding.get("checksums")
        return (task.get("format") == "iso9660" and task.get("source_url") == binding.get("source_url")
                and type(binding.get("bytes")) is int and binding["bytes"] > 0
                and original.get("bytes") == binding["bytes"]
                and re.fullmatch(r"[0-9a-f]{64}", str(original.get("sha256", ""))) is not None
                and isinstance(declared, dict) and bool(declared)
                and all(checksums.get(algorithm) == value for algorithm, value in declared.items()))
    scope = rule.get("trusted_scope")
    if not isinstance(scope, dict) or not rule.get("origin_family"):
        return False
    try:
        actual, origin = urlsplit(task["source_url"]), urlsplit(scope["origin"])
        prefix = scope["path_prefix"]
        if not isinstance(prefix, str) or not prefix.startswith("/") or prefix == "/":
            return False
        return (actual.scheme in ("http", "https") and actual.scheme == origin.scheme
                and actual.hostname == origin.hostname and actual.port == origin.port
                and not actual.username and not origin.username and origin.path in ("", "/")
                and (actual.path == prefix or actual.path.startswith(prefix.rstrip("/") + "/")))
    except (KeyError, ValueError, TypeError):
        return False


def _directory_edition(task, rule, source_format, date_semantics):
    original = task.get("input")
    year = rule.get("edition_year")
    if (task.get("format") != source_format or not isinstance(original, dict)
            or rule.get("input_sha256") != original.get("sha256")
            or rule.get("edition_sha256") != original.get("sha256")
            or type(year) is not int or year not in YEARS
            or rule.get("date_semantics") != date_semantics
            or not isinstance(rule.get("date_locator"), str) or not rule["date_locator"].strip()
            or not isinstance(rule.get("year_semantics"), str) or not rule["year_semantics"].strip()):
        return None
    return year


class _ReviewedMemberPrefix:
    def __init__(self, prefix):
        self.prefix = prefix.rstrip("/") + "/"

    def __contains__(self, path):
        return (isinstance(path, str) and path.startswith(self.prefix)
                and not any(part in ("", ".", "..") for part in path.split("/")[1:]))


def _media_scope(task, rule):
    """Validate a directory contract once, then use constant-time membership."""
    year = _directory_edition(task, rule, "iso9660", "reviewed_media_directory_edition")
    prefix = rule.get("member_prefix")
    if (year is not None and rule.get("edition_binding") and rule.get("reviewed_all_selected_entries") is True
            and isinstance(prefix, str) and prefix.startswith("/") and prefix.rstrip("/")
            and not any(part in ("", ".", "..") for part in prefix.rstrip("/").split("/")[1:])
            and rule.get("entry_format") == "pdf_review_first_page"):
        return year, _ReviewedMemberPrefix(prefix)
    paths = rule.get("member_paths")
    if (year is None or not isinstance(paths, list) or not paths
            or any(not isinstance(p, str) or not p.startswith("/") or p == "/"
                   or any(part in (".", "..", "") for part in p.split("/")[1:]) for p in paths)
            or rule.get("entry_format", "html_navigation") not in ("html_navigation", "pdf_review_first_page",
                                                                   "winhelp_url_control")):
        return None
    return year, frozenset(paths)


def _pdf_directory_scope(task, rule):
    year = _directory_edition(task, rule, "pdf", "reviewed_pdf_directory_edition")
    pages = rule.get("page_numbers")
    # A PDF directory can mix entries, imprint and advertisements on one page.
    # A standalone PDF contract therefore names both pages and exact entries.
    if (year is None or not isinstance(pages, list) or not pages
            or any(type(page) is not int or page < 1 for page in pages)
            or "entry_selectors" not in rule):
        return None
    return year, frozenset(pages)


def _entry_selector_key(selector):
    if not isinstance(selector, dict):
        return None
    locator, position = selector.get("locator"), selector.get("position")
    hostname, reference = selector.get("hostname"), selector.get("reference")
    if (any(not isinstance(value, str) or not value for value in (locator, hostname, reference))
            or not isinstance(position, list) or not position
            or any(type(value) not in (int, str) for value in position)):
        return None
    return locator, tuple(position), hostname, reference


def _directory_entry_key(record):
    reference = record.get("raw_reference")
    if not isinstance(reference, str):
        reference = record.get("original_url")
    position = record.get("position")
    if record.get("kind") == "periodical_reference":
        # The optical text is an immutable derivative. Bind an exact printed
        # address field by its original byte offset, not a decoded character.
        ocr = record.get("ocr")
        if isinstance(ocr, dict) and reference is None:
            from .d140.printed_sites import reference as printed_reference
            reference = printed_reference(record)
            if (reference and type(ocr.get("byte_offset")) is int and ocr["byte_offset"] >= 0
                    and ocr.get("locator") == record.get("locator") and record.get("record_locator") is None
                    and str(record.get("locator")).endswith(":byte:" + str(ocr["byte_offset"]))):
                return _entry_selector_key(dict(locator=ocr["locator"], position=["byte", ocr["byte_offset"]],
                                                hostname=record.get("hostname"), reference=reference))
            return None
        if (not isinstance(ocr, dict) or type(ocr.get("byte_offset")) is not int or ocr["byte_offset"] < 0
                or ocr.get("repair") or ocr.get("hostname") != record.get("hostname")
                or ocr.get("literal_url") != reference or record.get("original_url") != reference
                or not isinstance(reference, str) or not re.match(r"(?i)^https?://", reference)
                or ocr.get("locator") != record.get("locator") or record.get("record_locator") is not None
                or not str(record.get("locator")).endswith(":byte:" + str(ocr["byte_offset"]))):
            return None
        position = ["byte", ocr["byte_offset"]]
    if position is None and record.get("kind") == "text_rule_reference" and type(record.get("record_ordinal")) is int:
        position = ["text_rule", record["record_ordinal"]]
    return _entry_selector_key({"locator": record.get("record_locator") or record.get("locator"),
        "position": position, "hostname": record.get("hostname"), "reference": reference})


def directory_entry_selector(record):
    """Name one retained entry without rewriting its host, URL or text.

    ``reference`` is the exact ``raw_reference`` when retained, otherwise the
    original URL. The source-bound rule supplies the original identity; the
    locator, position and spelling select the entry within that original.
    """
    key = _directory_entry_key(record)
    if key is None:
        raise ValueError("directory entry requires an exact locator, position, hostname and retained reference")
    locator, position, hostname, reference = key
    return {"locator": locator, "position": list(position), "hostname": hostname, "reference": reference}


_INVALID_ENTRY_SCOPE = object()


def _directory_entry_scope(rule):
    if "entry_selectors" not in rule:
        return None  # Backward-compatible, explicitly reviewed whole members.
    selectors = rule["entry_selectors"]
    if not isinstance(selectors, list):
        return _INVALID_ENTRY_SCOPE
    keys = [_entry_selector_key(selector) for selector in selectors]
    return frozenset(keys) if all(key is not None for key in keys) else _INVALID_ENTRY_SCOPE


class _DirectoryRule(dict):
    def __init__(self, task, rule):
        super().__init__(rule)
        self.entry_scope = _directory_entry_scope(rule)
        self.media_scope = _media_scope(task, rule) if rule["profile"] == "dated_media_directory" else None
        self.pdf_scope = _pdf_directory_scope(task, rule) if rule["profile"] == "dated_pdf_directory" else None
        self.generic_scope = _reviewed_directory_scope(task, rule) if rule["profile"] == "reviewed_directory" else None
        self.control_members = {member["member_path"]: member for member in rule.get("installshield_members", [])
                                if isinstance(member, dict) and isinstance(member.get("member_path"), str)}


def _prepared_rule(task, rule):
    if rule.get("edition_binding") and _bound_rule(task, rule):
        # A verified acquisition supplies this run's SHA-256. The fixed policy
        # remains identical across worker and coordinator; no task is rewritten.
        rule = {**rule, "input_sha256": task["input"]["sha256"], "edition_sha256": task["input"]["sha256"]}
    return _DirectoryRule(task, rule) if rule.get("profile") in (
        "dated_media_directory", "dated_pdf_directory", "reviewed_directory") else rule


def _reviewed_directory_scope(task, rule):
    """A carrier-independent edition contract selects exact reviewed entries."""
    year = _directory_edition(task, rule, task.get("format"), "reviewed_directory_edition")
    scope = _directory_entry_scope(rule)
    years = rule.get("issue_years", [year])
    publication = rule.get("publication_year", years[0] if isinstance(years, list) and years else None)
    if (year is None or not isinstance(years, list) or year not in years
            or years not in ([publication], [publication, publication + 1] if type(publication) is int else [])
            or any(type(value) is not int or value not in YEARS for value in years)
            or len(years) > 1 and (task.get("format") != "text"
                                   or ((task.get("d140") or {}).get("task") or {}).get("format") != "periodical")
            or rule.get("source_format") != task.get("format")
            or rule.get("source_url") != task.get("source_url")
            or not isinstance(rule.get("source_authority"), str) or not rule["source_authority"].strip()
            or rule.get("entry_relation") not in ("listed_website_entry", "reviewed_website", "printed_website_address")
            or scope is _INVALID_ENTRY_SCOPE or not scope):
        return None
    return year, scope, publication


def _reviewed_directory_qualification(task, record, rule, locator):
    scope = rule.generic_scope if isinstance(rule, _DirectoryRule) else _reviewed_directory_scope(task, rule)
    if scope is None or _directory_entry_key(record) not in scope[1]:
        return None
    extraction = record.get("extraction") or {}
    if not isinstance(extraction, dict) or extraction.get("status", "accepted") != "accepted":
        return None
    if record.get("kind") not in ("html_reference", "text_url", "literal_www", "text_rule_reference",
                                   "pdf_link", "winhelp_reference", "csv_reference",
                                   "directory_url_undated", "directory_hostname", "periodical_reference"):
        return None
    if rule.get("entry_relation") in ("reviewed_website", "printed_website_address") and record.get("kind") != "periodical_reference":
        return None
    if record.get("kind") == "periodical_reference":
        ocr = record["ocr"]
        if rule.get("entry_relation") == "printed_website_address":
            from .d140.printed_sites import witness
            field = witness(task, record)
            if (not field or scope[0] != scope[2] or scope[0] != field["year"]
                    or rule.get("date_locator") != field["date_basis"] or "issue_years" in rule):
                return None
            return scope[0], "historical_directory", locator, rule["date_semantics"]
        if ocr.get("entry_relation") != rule.get("entry_relation"):
            return None
        # The publisher year alone is never sufficient. A separately reviewed
        # directory rule supplies this exact field's listing relation.
        context = task.get("d140") or {}
        source = context.get("task") or {}
        binding = ((context.get("manifest") or {}).get("binding") or {})
        # evidence.verify_record has already bound date_sha256 to the
        # authenticated edition proof. The manifest retains its digest.
        proof = binding.get("proof")
        entry_context = ocr.get("entry_context")
        context_locator = ocr.get("entry_context_locator")
        source_file = ocr.get("source_file")
        span = (re.fullmatch(re.escape(source_file) + r":byte:([0-9]+)-([0-9]+)", context_locator)
                if isinstance(source_file, str) and isinstance(context_locator, str) else None)
        if (not isinstance(entry_context, str) or ocr["literal_url"] not in entry_context
                or not re.fullmatch(r"[0-9a-f]{64}", str(ocr.get("field_sha256")))
                or span is None):
            return None
        start, end = (int(value) for value in span.groups())
        if not 0 <= start <= ocr["byte_offset"] < end <= task["input"]["bytes"]:
            return None
        if (source.get("format") != "periodical" or task.get("format") != "text"
                or (source.get("edition") or {}).get("id") != ocr.get("edition")
                or ocr.get("year") != scope[2] or record.get("publication_year") != scope[2]
                or ocr.get("field_date") != record.get("publication_date")
                or task["input"].get("sha256") != ocr.get("sha256") or binding.get("input") != task["input"]
                or task["source_url"] != ocr.get("source_url") or binding.get("url") != task["source_url"]
                or (source.get("edition") or {}).get("year") != scope[2]
                or not all(isinstance(x, str) and re.fullmatch(r"[0-9a-f]{64}", x)
                           for x in (proof, ocr.get("date_sha256")))):
            return None
    if record.get("kind") == "text_rule_reference":
        from .parser_factory.text_rules import retained_literal
        if not retained_literal(record):
            return None
    if record.get("kind") == "csv_reference":
        field, position = record.get("csv_record"), record.get("position")
        if (extraction.get("status") != "accepted" or extraction.get("channel") != "csv_field_text"
                or record.get("reference_role") != "csv_field_reference" or not isinstance(field, dict)
                or not isinstance(position, list) or len(position) != 4 or position[0] not in ("csv", "tsv")
                or any(type(value) is not int for value in position[1:])
                or position[1] < 1 or position[2] < 0 or position[3] < 1
                or field.get("row_number") != position[1] or field.get("column_index") != position[2]
                or not locator.endswith(f"{position[0]}-row:{position[1]}:column:{position[2]}:item:{position[3]}")):
            return None
    if record.get("kind") == "html_reference" and (
            record.get("reference_role") != "navigation" or record.get("tag") not in ("a", "area")
            or record.get("attribute") != "href"):
        return None
    if record.get("pdf_page") and _pdf_reference_problem(record):
        return None
    for name in ("media_member", "pdf_page", "installshield_member"):
        binding = record.get(name)
        if isinstance(binding, dict) and (binding.get("container_input") not in (None, task["input"])
                or binding.get("container_source_url") not in (None, task.get("source_url"))):
            return None
    original = record.get("original_url")
    try:
        if isinstance(original, str):
            if url_host(original) != record.get("hostname"):
                return None
        else:
            raw = record.get("raw_reference")
            if not isinstance(raw, str):
                return None
            if record.get("kind") == "literal_www" or (
                    extraction.get("status") == "accepted"
                    and extraction.get("channel") in ("csv_field_text", "winhelp_text", "text_rule_field")):
                if not raw.lower().startswith("www."):
                    return None
                from .source_text import query_url
                proposed = query_url(record)
                if not proposed or any(char.isspace() for char in proposed) or url_host(proposed) != record.get("hostname"):
                    return None
            elif (any(char.isspace() for char in raw) or record.get("kind") != "directory_hostname"
                    or host(raw) != record.get("hostname")):
                return None
    except (ValueError, TypeError, AttributeError):
        return None
    return scope[0], "historical_directory", locator, rule["date_semantics"]


def _selected_directory_entry(record, rule):
    scope = rule.entry_scope if isinstance(rule, _DirectoryRule) else _directory_entry_scope(rule)
    if scope is None:
        return True
    if scope is _INVALID_ENTRY_SCOPE:
        return False
    return _directory_entry_key(record) in scope


def _directory_reference(record, *, pdf):
    if pdf and _pdf_reference_problem(record):
        return False
    original = record.get("original_url")
    if original is not None:
        try:
            return urlsplit(original).scheme in ("http", "https") and url_host(original) == record["hostname"]
        except (ValueError, TypeError, KeyError):
            return False
    if not pdf or record.get("kind") != "literal_www" or "text" not in record.get("reference_channels", ()):
        return False
    raw = record.get("raw_reference")
    if not isinstance(raw, str):
        return False
    # Reuse the parser's exact printed-host semantics. No scheme, www prefix,
    # spelling correction or hostname inferred from surrounding prose is added.
    from .extract import text_clues
    references = list(text_clues(raw, None, "directory_entry"))
    return (len(references) == 1 and references[0].get("kind") == "literal_www"
            and references[0].get("raw_reference") == raw
            and references[0].get("hostname") == record.get("hostname"))


def _pdf_reference_problem(record):
    """Keep a split text hostname pending unless an independent witness fits.

    Old retained parsers already have raw_reference/context. Apply the same
    narrow interpretation there without rewriting them or reacquiring a PDF.
    """
    if not isinstance(record.get("pdf_page"), dict):
        return None
    from .source_pdf import _text_reference_issues
    witnesses = record.get("pdf_references") or [{**record, "channel": "text"}]
    split = False
    for witness in witnesses:
        if not isinstance(witness, dict):
            continue
        raw = witness.get("raw_reference")
        if not isinstance(raw, str):
            continue
        if witness.get("channel") == "annotation":
            try:
                if url_host(raw) == record.get("hostname"):
                    return None
            except ValueError:
                pass
        elif witness.get("channel") == "text":
            issues = witness.get("text_issues", [])
            context = witness.get("context") or ""
            start = context.find(raw)
            if start >= 0:
                original = raw if raw.lower().startswith(("http://", "https://")) else None
                # Reinterpret this known diagnostic from its retained text;
                # an older parser may have mistaken a neighboring entry for it.
                issues = [issue for issue in issues if issue != "hostname_split_after_dot"]
                issues += _text_reference_issues({"raw_reference": raw, "original_url": original},
                    context[start + len(raw):])
            if "hostname_split_after_dot" not in issues:
                return None
            split = True
    return "pdf_hostname_split_after_dot" if split else None


def _evidence_preference(record):
    if not isinstance(record.get("pdf_page"), dict):
        return 0
    channels = set(record.get("reference_channels", ()))
    return 3 if {"text", "annotation"} <= channels else 2 if "annotation" in channels else 1


def _media_directory_qualification(task, record, rule, locator):
    """Bind reviewed HTML entries or PDF review homepages to their ISO edition."""
    scope = rule.media_scope if isinstance(rule, _DirectoryRule) else _media_scope(task, rule)
    member = record.get("media_member")
    if scope is None or not isinstance(member, dict) or not _selected_directory_entry(record, rule):
        return None
    year, paths = scope
    original = task["input"]
    namespace, path = member.get("iso_namespace"), member.get("member_path")
    if (namespace not in ("iso_path", "rr_path", "joliet_path")
            or namespace != rule.get("iso_namespace") or path not in paths
            or member.get("container_input") != original
            or member.get("container_source_url") != task.get("source_url")):
        return None
    member_locator = f"iso:{namespace}:{path}"
    pdf = rule.get("entry_format") == "pdf_review_first_page"
    control = rule.get("entry_format") == "winhelp_url_control"
    if pdf:
        page = record.get("pdf_page") or {}
        if (page.get("page_number") != 1 or page.get("member_locator") != member_locator
                or page.get("container_input") != original
                or page.get("container_source_url") != task.get("source_url")
                or not locator.startswith(member_locator + ":pdf:page:1:")
                or not {"text", "annotation"}.intersection(record.get("reference_channels", ()))):
            return None
    elif control:
        if not _media_url_control(record, rule, member_locator, original, task.get("source_url")):
            return None
    elif (locator != member_locator or record.get("kind") != "html_reference"
            or record.get("reference_role") != "navigation" or record.get("tag") not in ("a", "area")
            or record.get("attribute") != "href"):
        return None
    ranges = member.get("byte_ranges")
    position = record.get("position")
    if (type(original.get("bytes")) is not int or original["bytes"] < 0
            or not isinstance(ranges, list) or not ranges
            or any(not isinstance(pair, list) or len(pair) != 2
                   or any(type(v) is not int for v in pair) or pair[0] < 0 or pair[1] <= 0
                   or sum(pair) > original["bytes"] for pair in ranges)
            or type(member.get("member_bytes")) is not int
            or sum(pair[1] for pair in ranges) != member["member_bytes"]
            or not isinstance(position, list)):
        return None
    if pdf:
        if len(position) < 4 or position[:2] != ["pdf", 1]:
            return None
    elif not control and (len(position) != 2 or any(type(v) is not int for v in position)
                         or position[0] < 1 or position[1] < 0):
        return None
    try:
        from .source_media import _member_format
        expected_format = "pdf" if pdf else "installshield-v3" if control else "html"
        if _member_format(path) != expected_format or not _directory_reference(record, pdf=pdf):
            return None
    except (ValueError, TypeError, KeyError):
        return None
    return year, "historical_directory", locator, rule["date_semantics"]


def _media_url_control(record, rule, parent_locator, original, source_url):
    """Bind only the reviewed named book's typed web-entry controls."""
    nested, topic, control = (record.get(key) for key in ("installshield_member", "winhelp_topic", "winhelp_control"))
    if (not all(isinstance(value, dict) for value in (nested, topic, control))
            or record.get("kind") != "winhelp_reference" or record.get("reference_role") != "directory_url_control"):
        return False
    members = (rule.control_members if isinstance(rule, _DirectoryRule) else
               {value["member_path"]: value for value in rule.get("installshield_members", [])
                if isinstance(value, dict) and isinstance(value.get("member_path"), str)})
    selected = members.get(nested.get("member_path"))
    if (not selected or nested.get("format") != "installshield-v3" or nested.get("decoded_format") != "winhelp"
            or nested.get("container_locator") != parent_locator or nested.get("container_input") != original
            or nested.get("container_source_url") != source_url
            or type(selected.get("member_bytes")) is not int or selected["member_bytes"] < 1
            or nested.get("member_bytes") != selected["member_bytes"]
            or nested.get("decoded_sha256") != selected.get("decoded_sha256")
            or not re.fullmatch(r"[0-9a-f]{64}", str(selected.get("decoded_sha256", "")))):
        return False
    ordinal, offset, length = (nested.get(key) for key in ("member_ordinal", "compressed_offset", "compressed_bytes"))
    outer_size = (record.get("media_member") or {}).get("member_bytes")
    if (any(type(value) is not int or value < 0 for value in (ordinal, offset, length)) or length == 0
            or type(outer_size) is not int or offset + length > outer_size):
        return False
    member_locator = f"{parent_locator}:installshield:{ordinal}:{nested['member_path']}"
    position, at, entry = record.get("position"), control.get("header_offset"), control.get("entry_control_id")
    record_position, topic_position = topic.get("record_position"), topic.get("topic_position")
    if (not isinstance(control.get("library"), str) or not isinstance(control.get("window_class"), str)
            or control["library"].casefold() != "vrx1" or control["window_class"].casefold() != "url"
            or not re.fullmatch(r"[0-9]+:[0-9]+", str(entry)) or type(at) is not int or at < 0
            or type(record_position) is not int or type(topic_position) is not int
            or position != ["winhelp", record_position, "embedded_url", at, entry]
            or topic.get("member_locator") != member_locator or topic.get("internal_stream") != "|TOPIC"
            or control.get("url") != record.get("original_url")
            or control.get("raw_reference") != record.get("raw_reference")):
        return False
    expected = f"{member_locator}:winhelp:topic:{topic_position}:record:{record_position}:embedded-url:{at}"
    ranges = topic.get("member_byte_ranges")
    return ((record.get("record_locator") or record.get("locator")) == expected and isinstance(ranges, list) and bool(ranges)
            and all(isinstance(pair, list) and len(pair) == 2 and all(type(n) is int for n in pair)
                    and pair[0] >= 0 and pair[1] > 0 and sum(pair) <= selected["member_bytes"] for pair in ranges))


def _pdf_directory_qualification(task, record, rule, locator):
    scope = rule.pdf_scope if isinstance(rule, _DirectoryRule) else _pdf_directory_scope(task, rule)
    page = record.get("pdf_page")
    if scope is None or not isinstance(page, dict) or not _selected_directory_entry(record, rule):
        return None
    year, pages = scope
    number, position = page.get("page_number"), record.get("position")
    prefix = task.get("record_locator")
    page_locator = (str(prefix) + ":" if prefix else "") + f"pdf:page:{number}:"
    if (type(number) is not int or number not in pages
            or page.get("container_input") != task["input"]
            or page.get("container_source_url") != task.get("source_url")
            or page.get("member_locator") != prefix
            or not locator.startswith(page_locator)
            or not isinstance(position, list) or len(position) < 4 or position[:2] != ["pdf", number]
            or not {"text", "annotation"}.intersection(record.get("reference_channels", ()))
            or not _directory_reference(record, pdf=True)):
        return None
    return year, "historical_directory", locator, rule["date_semantics"]


def _qualification(task, record, rule):
    """Return a concrete evidence-year/type, never inherit a carrier's year."""
    kind, year = record.get("kind"), record.get("observed_year")
    locator = record.get("record_locator") or record.get("locator")
    if not locator:
        return None
    profile = {"archive_index": "capture_index", "native_snapshot": "native_page",
               "dated_web_graph": "dated_graph", "custodian_host_year": "custodian_record"}.get(
                   rule["profile"], rule["profile"])
    if profile == "dated_media_directory":
        return _media_directory_qualification(task, record, rule, locator)
    if profile == "dated_pdf_directory":
        return _pdf_directory_qualification(task, record, rule, locator)
    if profile == "reviewed_directory":
        return _reviewed_directory_qualification(task, record, rule, locator)
    if record.get("year_evidence_for_target") is False:
        return None
    if profile == "capture_index":
        if kind != "capture_index_hint" or record.get("index_format") not in ("cdxj", "cdx"):
            return None
        if roteiro_migration(task.get("source_url"), archive_filenames=(record.get("archive_filename"),)):
            return None
        evaluated = capture_predicates(record, statuses=rule.get("statuses"), mimetypes=rule.get("mimetypes"))
        if evaluated["status"] != "satisfied":
            return None
        return year, "original_archive_record", locator, "archive_capture_timestamp"
    if profile == "archive_derivative":
        if (task["format"] not in ("archive-tar", "archive-zip", "archive-parquet", "archive-auk", "iso9660")
                or kind != "archive_derivative_capture_hint"
                or not isinstance(rule.get("schema_profiles"), list)
                or record.get("schema_profile") not in rule["schema_profiles"]
                or not rule.get("year_semantics") or not rule.get("date_locator")
                or rule["date_semantics"] != "archive_derivative_crawl_date"
                or record.get("date_semantics") != rule["date_semantics"]):
            return None
        from .source_packages import capture_date
        try:
            dated_year, precision = capture_date(record.get("crawl_date"))
            if (dated_year != year or precision != record.get("date_precision")
                    or url_host(record["original_url"]) != record["hostname"]):
                return None
            status = record.get("capture_status")
            if status is None:
                if rule.get("allow_missing_status") is not True:
                    return None
            else:
                # Parquet can supply numeric columns. Accept an exact integer
                # value, never truncate a fractional status or coerce a bool.
                if isinstance(status, str) and re.fullmatch(r"[0-9]{3}", status.strip()):
                    status = int(status)
                elif type(status) is float and status.is_integer():
                    status = int(status)
                elif type(status) is not int:
                    return None
                if status not in rule.get("statuses", [200]):
                    return None
            mime = record.get("capture_mimetype")
            if mime is None:
                if rule.get("allow_missing_mimetype") is not True:
                    return None
            elif str(mime).split(";", 1)[0].strip().lower() not in rule.get(
                    "mimetypes", ["text/html", "application/xhtml+xml"]):
                return None
        except (ValueError, TypeError, KeyError):
            return None
        return year, "original_archive_record", locator, rule["date_semantics"]
    if profile == "native_page":
        if kind != "source_page_hint" or task["format"] not in ("warc", "arc", "webkb-tar", "pages-jsonl", "observations",
                                                               "iso9660", "archive-tar", "archive-zip"):
            return None
        envelope = record.get("time_envelope")
        if not isinstance(envelope, dict) or envelope.get("source_kind") not in ("warc", "arc", "webkb"):
            return None
        try:
            if envelope["source_kind"] == "arc":
                if roteiro_migration(task.get("source_url"), archive_filenames=(
                        record.get("archive_filename"), record.get("member_name"),
                        (record.get("archive_member") or {}).get("member_name"),
                        (record.get("media_member") or {}).get("member_path"))):
                    return None
                if (envelope.get("record_type") != "response"
                        or timestamp_year(envelope["archive_date"]) != year
                        or url_host(envelope["original_url"]) != record["hostname"]
                        or url_host(record["original_url"]) != record["hostname"]
                        or int(record.get("capture_status")) not in rule.get("statuses", [200])):
                    return None
                return year, "reviewed_original_material", locator, "ARC-archive-date"
            claims = temporal_claims(envelope)
            if claims["issues"] or claims["observation_year"] != year or url_host(claims["subject_url"]) != record["hostname"]:
                return None
            if envelope["source_kind"] == "warc" and (envelope.get("record_type") != "response"
                    or int(record.get("capture_status")) not in rule.get("statuses", [200])):
                return None
        except (ValueError, TypeError, KeyError):
            return None
        return year, "reviewed_original_material", locator, record.get("date_semantics") or rule["date_semantics"]
    if profile == "dated_directory":
        if (kind != "directory_url_undated" or task["format"] != "dmoz-rdf"
                or rule.get("edition_sha256") != task["input"]["sha256"] or not rule.get("date_locator")
                or type(rule.get("edition_year")) is not int):
            return None
        return rule["edition_year"], "historical_directory", locator, rule["date_semantics"]
    if profile == "dated_graph":
        role = record.get("graph_role")
        if (task["format"] != "jisc" or kind != "jisc_" + str(role) + "_hint" or role not in rule.get("graph_roles", [])
                or not rule.get("year_semantics") or not rule.get("date_locator")
                or record.get("graph_crawl_year") != year or record.get(role + "_hostname") != record.get("hostname")):
            return None
        return year, "historical_graph", locator, rule["date_semantics"]
    if profile == "custodian_record":
        if (task["format"] != "observations" or kind != rule.get("record_kind") or not rule.get("year_semantics")
                or not rule.get("date_locator") or record.get("date_semantics") != rule["date_semantics"]
                or record.get("capture_status") not in rule.get("statuses", [200, "200"])):
            return None
        return year, "original_archive_record", locator, rule["date_semantics"]
    return None


def _failed_predicates(task, record, rule):
    """Explain a failed route while the route predicate remains the authority."""
    profile = rule["profile"]
    kind = record.get("kind")
    locator = record.get("record_locator") or record.get("locator")
    if not locator:
        return [{"predicate": "record_locator", "state": "missing", "reason": "record_locator_required"}]
    if profile in ("capture_index", "archive_index"):
        if kind != "capture_index_hint" or record.get("index_format") not in ("cdx", "cdxj"):
            return [{"predicate": "capture_record", "state": "not_applicable", "reason": "capture_index_record_required"}]
        if roteiro_migration(task.get("source_url"), archive_filenames=(record.get("archive_filename"),)):
            return [{"predicate": "capture_lineage", "state": "conflict", "reason": "historical_capture_lineage_required"}]
        failed = [item for item in capture_predicates(record, statuses=rule.get("statuses"),
            mimetypes=rule.get("mimetypes"))["predicates"] if item["state"] != "satisfied"]
        if failed:
            return failed
    if profile in ("reviewed_directory", "dated_media_directory", "dated_pdf_directory", "dated_directory"):
        if not rule.get("edition_sha256"):
            return [{"predicate": "edition_identity", "state": "missing", "reason": "edition_sha256_required"}]
        if rule.get("edition_sha256") != task["input"].get("sha256"):
            return [{"predicate": "edition_identity", "state": "conflict", "reason": "edition_input_mismatch"}]
        if type(rule.get("edition_year")) is not int or not rule.get("date_locator"):
            return [{"predicate": "edition_date", "state": "missing", "reason": "reviewed_edition_date_required"}]
        if rule["edition_year"] not in YEARS:
            return [{"predicate": "edition_date", "state": "not_applicable", "reason": "edition_year_outside_core_profile"}]
        if not rule.get("year_semantics"):
            return [{"predicate": "edition_date_semantics", "state": "missing", "reason": "reviewed_edition_year_semantics_required"}]
        if profile == "reviewed_directory":
            if (not rule.get("source_authority")
                    or rule.get("entry_relation") not in ("listed_website_entry", "reviewed_website", "printed_website_address")):
                return [{"predicate": "directory_authority", "state": "missing", "reason": "reviewed_directory_relation_required"}]
            if (rule.get("source_url") != task.get("source_url")
                    or rule.get("source_format") != task.get("format")):
                return [{"predicate": "directory_source_identity", "state": "conflict", "reason": "directory_source_binding_mismatch"}]
            scope = rule.entry_scope if isinstance(rule, _DirectoryRule) else _directory_entry_scope(rule)
            if scope is _INVALID_ENTRY_SCOPE or not scope:
                return [{"predicate": "entry_scope", "state": "missing", "reason": "exact_reviewed_entries_required"}]
        if not _selected_directory_entry(record, rule):
            return [{"predicate": "entry_scope", "state": "not_applicable", "reason": "entry_outside_reviewed_scope"}]
        if _directory_entry_key(record) is None:
            return [{"predicate": "entry_locator", "state": "missing", "reason": "entry_position_or_reference_required"}]
        return [{"predicate": "directory_entry_structure", "state": "missing", "reason": "approved_directory_structure_required"}]
    if record.get("year_evidence_for_target") is False or profile == "discovery_reference":
        return [{"predicate": "website_year_witness", "state": "missing", "reason": "website_year_witness_required"}]
    if profile in ("native_page", "native_snapshot"):
        return [{"predicate": "native_capture", "state": "missing", "reason": "verified_native_capture_subject_time_required"}]
    if profile in ("dated_graph", "dated_web_graph"):
        return [{"predicate": "graph_subject_year", "state": "missing", "reason": "reviewed_graph_role_year_required"}]
    if profile in ("custodian_record", "custodian_host_year"):
        return [{"predicate": "custodian_record", "state": "missing", "reason": "custodian_schema_web_year_required"}]
    if profile == "archive_derivative":
        return [{"predicate": "archive_derivative", "state": "missing", "reason": "bound_derivative_schema_capture_facts_required"}]
    return [{"predicate": "evidence_profile", "state": "not_applicable", "reason": "approved_website_evidence_profile_required"}]


def qualification_report(task, record, rules, context):
    """Assess source evidence independently of competition B/A availability.

    The private choice is consumed by _decision; the public part is persisted
    for unresolved rows. Every qualifying route is evaluated before an invalid
    or inapplicable alternative can determine the overall result.
    """
    rules = [rule for rule in rules if _bound_rule(task, rule)]
    hostname = record.get("hostname")
    observed = record.get("observed_year") if record.get("year_evidence_for_target") is not False else None
    base = {"schema": "source-qualification-v1", "year": observed,
            "policy_revision": context.policy_sha256, "profile_id": None, "rule_id": None,
            "missing_facts": [], "conflicts": [], "next_actions": [], **_hostname_diagnostics(hostname)}
    problem = _integrity(hostname, observed, context) or _pdf_reference_problem(record)
    if problem:
        return {**base, "status": "quarantined", "reason": problem,
                "predicates": [{"predicate": "hostname_or_reference_integrity", "state": "conflict", "reason": problem}]}
    if record.get("kind") == "text_rule_reference":
        from .parser_factory.text_rules import retained_literal
        if not retained_literal(record):
            return {**base, "status": "evidence_required", "reason": "complete_source_literal_required",
                    "missing_facts": ["complete_source_literal"], "next_actions": ["restore_bound_source_record"],
                    "predicates": [{"predicate": "literal_integrity", "state": "missing",
                                    "reason": "complete_source_literal"}]}
    if (record.get("source_sha256") not in (None, task["input"]["sha256"])
            or isinstance(record.get("source_ref"), dict) and record["source_ref"].get("sha256") != task["input"]["sha256"]):
        return {**base, "status": "conflict", "reason": "record_source_identity_mismatch",
                "conflicts": ["record_source_identity_mismatch"], "next_actions": ["restore_bound_source_record"],
                "predicates": [{"predicate": "source_identity", "state": "conflict", "reason": "record_source_identity_mismatch"}]}
    attempts = []
    for rule in rules:
        qualified = _qualification(task, record, rule)
        if qualified is not None and type(qualified[0]) is int:
            year = qualified[0]
            integrity = _integrity(hostname, year, context)
            if integrity:
                attempts.append({"profile_id": rule["profile"], "rule_id": rule["id"],
                    "predicates": [{"predicate": "hostname_integrity", "state": "conflict", "reason": integrity}]})
                continue
            if not context.tlds:
                return {**base, "year": year, "status": "evidence_required", "reason": "hostname_semantics_unavailable",
                        "profile_id": rule["profile"], "rule_id": rule["id"],
                        "missing_facts": ["versioned_hostname_semantics"], "next_actions": ["restore_hostname_semantics"],
                        "predicates": [{"predicate": "hostname_semantics", "state": "missing", "reason": "versioned_hostname_semantics"}]}
            return {**base, "status": "qualified", "reason": None, "year": year,
                    "scope": "core" if year in YEARS else "extended",
                    "profile_id": rule["profile"], "rule_id": rule["id"],
                    "predicates": [{"predicate": "source_profile", "state": "satisfied"}], "_choice": (rule, qualified)}
        attempts.append({"profile_id": rule["profile"], "rule_id": rule["id"],
                         "predicates": _failed_predicates(task, record, rule)})
    predicates = [item for attempt in attempts for item in attempt["predicates"]]
    missing = sorted({item["reason"] for item in predicates if item["state"] == "missing"})
    conflicts = sorted({item["reason"] for item in predicates if item["state"] == "conflict"})
    if not rules:
        return {**base, "status": "profile_required", "reason": "source_contract_required",
                "missing_facts": ["bound_source_profile", "website_year_witness"],
                "next_actions": ["review_source_contract", "lookup_exact_host_year"],
                "predicates": [{"predicate": "source_profile", "state": "missing", "reason": "bound_source_profile"}]}
    status = "conflict" if conflicts else "evidence_required"
    reason = (conflicts or missing or ["record_outside_approved_profile"])[0]
    actions = (["restore_bound_source_record"] if conflicts else
               ["review_directory_entry_scope"] if any("directory" in r["profile"] for r in rules)
               else ["lookup_exact_host_year"])
    return {**base, "status": status, "reason": reason, "missing_facts": missing or ([] if conflicts else ["website_year_witness"]),
            "conflicts": conflicts, "next_actions": actions, "profiles": attempts, "predicates": predicates}


def _public_qualification(assessment):
    return {key: value for key, value in assessment.items() if not key.startswith("_")}


def _decision(task, record, line, context, rules, location, receipt, task_sha, *, assessment=None):
    if not context.binding or not context.rule_version or not context.tlds:
        return None
    assessment = assessment or qualification_report(task, record, rules, context)
    choice = assessment.get("_choice")
    for rule, qualified in [choice] if choice else []:
        if qualified is None:
            continue
        year, evidence_type, locator, date_semantics = qualified
        if type(year) is not int or year not in YEARS or _integrity(record["hostname"], year, context):
            continue
        # An aggregate observation cannot replace the original document's hash.
        if (record.get("source_sha256") not in (None, task["input"]["sha256"])
                or isinstance(record.get("source_ref"), dict)
                and record["source_ref"].get("sha256") != task["input"]["sha256"]):
            continue
        proof = {"task_sha256": task_sha, "input": task["input"], "record_line": line,
                 "record_locator": locator, "rule_id": rule["id"], "policy_sha256": context.policy_sha256}
        return {"hostname": record["hostname"], "year": year, "validation_status": "verified_web_year",
                **_hostname_diagnostics(record["hostname"]),
                "authority": context.binding["id"], "rule_version": context.rule_version,
                "reviewer": rule["reviewer"], "reason": rule["reason"], "evidence_id": _digest(proof),
                "evidence_type": evidence_type, "original_url": record.get("original_url"),
                "record_locator": locator, "date_semantics": date_semantics,
                "source_sha256": task["input"]["sha256"], "source_ref": task["input"],
                "source_url": task["source_url"], "source_id": task["source_id"], "origin_family": task["origin_family"],
                "original_location": location, "verification_receipt": receipt,
                "review_rule_id": rule["id"], "review_policy_sha256": context.policy_sha256,
                "parser_record_line": line, "date_locator": rule.get("date_locator"),
                "evidence_preference": _evidence_preference(record),
                "evidence": {key: record[key] for key in ("hostname", "original_url", "observed_year", "kind",
                    "locator", "record_locator", "index_format", "capture_timestamp", "capture_status",
                    "capture_mimetype", "graph_role", "graph_crawl_year", "source_hostname", "target_hostname",
                    "date_semantics", "year_evidence_for_target", "time_envelope", "source_sha256",
                    "schema_profile", "crawl_date", "date_precision", "field_provenance", "detected_mimetype",
                    "member_name", "member_ordinal", "member_tar_offset", "member_bytes", "member_sha256",
                    "member_data_offset", "member_zip_header_offset", "member_compressed_bytes", "member_compression",
                    "row_group", "row_in_group", "input_record_line", "archive_filename", "media_member",
                    "position", "tag", "attribute", "reference_role", "raw_reference", "anchor_text",
                    "pdf_page", "pdf_references", "reference_channels", "archive_member",
                    "installshield_member", "winhelp_topic", "winhelp_control", "extraction", "record_ordinal", "reference_value",
                    "dates", "field_evidence", "csv_record", "literal_kind",
                    "rule_id", "rule_version", "rule_revision", "rule_channel") if key in record}}
    return None


def _checkpoint(db, state, begin):
    state["active_seconds"] += time.monotonic() - begin
    db.execute("INSERT OR REPLACE INTO meta VALUES('state',?)", (canonical(state).decode(),))
    db.commit()
    return time.monotonic()


def _flush_groups(db, keys, excluded):
    db.executemany("""INSERT INTO keys(h,y,n,first_line,decision,reason) VALUES(?,?,?,?,?,?) ON CONFLICT(y,h) DO UPDATE SET
        n=n+excluded.n,decision=CASE WHEN keys.decision IS NULL OR
          coalesce(json_extract(excluded.decision,'$.evidence_preference'),0)>
          coalesce(json_extract(keys.decision,'$.evidence_preference'),0)
          THEN excluded.decision ELSE keys.decision END,
        reason=CASE WHEN keys.decision IS NOT NULL OR excluded.decision IS NOT NULL THEN NULL ELSE keys.reason END""", keys.values())
    # Without a target alias, SQLite resolves excluded.n to the stored row
    # here. That doubles the old count on every flush and can overflow to REAL.
    db.executemany("""INSERT INTO excluded AS prior VALUES(?,?,?,?,?,?) ON CONFLICT(h,y,reason)
        DO UPDATE SET n=prior.n+excluded.n""", excluded.values())
    keys.clear()
    excluded.clear()


def review_to_file(task, parsed_manifest, parsed_path, original_path, output_path, *, worker,
                   config=None, cache=None, progress=None, original_verification=None, parsed_verification=None,
                   committed_source=None, initial_review_path=None, membership=None, transported=None,
                   short_packet=False, input_rows=None):
    """Review a parser result with bounded memory and transaction checkpoints.

    Verification receipts are process-local hash/stat certificates produced by
    the parser; the transportable receipt intentionally omits local stat fields.
    Missing optional review assets degrade to explicit pending results. A raw
    input released after completion can use the complete acknowledged journal,
    its initial review sidecar and the verified full parser output for rereview.
    """
    run_started, setup_begin = time.time(), time.monotonic()
    original_path, parsed_path, output_path = map(Path, (original_path, parsed_path, output_path))
    if len({p.resolve() for p in (original_path, parsed_path, output_path)}) != 3:
        raise ValueError("source original, parser output and review output must be different files")
    if not isinstance(worker, str) or not worker:
        raise ValueError("source review worker identity is required")
    output_path.parent.mkdir(parents=True, exist_ok=True)
    task_sha = _digest(task)
    if parsed_manifest.get("task_sha256") != task_sha or parsed_manifest.get("input") != task["input"]:
        raise ValueError("source review parser/task binding mismatch")
    availability = None
    if input_rows is not None and (not task.get("d140") or len(input_rows) != parsed_manifest["stats"]["records"]):
        raise ValueError("wrong D140 row count")
    if transported is not None:
        from .d140.transported import Packet
        if (not isinstance(transported, Packet) or committed_source is not None
                or initial_review_path is not None or original_verification is not None):
            raise ValueError("invalid D140 review proof")
        transported.confirm(task, parsed_manifest, original_path, worker)
        availability = transported.availability
        original_proof = {"ref": task["input"], "identity": None}
    elif initial_review_path is not None:
        availability = _committed_original(task, parsed_manifest, parsed_path, original_path, worker, committed_source,
                                          initial_review_path=initial_review_path)
        original_proof = {"ref": task["input"], "identity": None}
    else:
        try:
            original_proof = _verified(original_path, task["input"], original_verification)
        except FileNotFoundError:
            availability = _committed_original(task, parsed_manifest, parsed_path, original_path, worker, committed_source)
            original_proof = {"ref": task["input"], "identity": None}
    # Verify retained bytes during the review's required sequential read,
    # rather than reading a large parser JSONL twice. Immediate parser receipts
    # still avoid hashing unchanged output. Released originals retain the full
    # content check, but it is folded into that same review pass.
    parsed_identity = identity(parsed_path)
    if parsed_identity[2] != parsed_manifest["result"]["bytes"]:
        raise ValueError("source review file digest/size mismatch")
    parsed_proof = {"ref": parsed_manifest["result"], "identity": parsed_identity}
    hash_parser = (availability is not None or not (parsed_verification
        and parsed_verification.get("ref") == parsed_proof["ref"]
        and parsed_verification.get("identity") == parsed_identity))
    context = _context(config, Path(cache) if cache else output_path.parent / "review-cache")
    location = ({key: committed_source["outbox"]["body"]["raw_cache"][key]
                 for key in ("worker", "path", "bytes", "sha256")} if initial_review_path is not None else
                {"worker": worker, "path": str(original_path.resolve()), **task["input"]})
    if transported is not None:
        location = transported.location
    receipt = {"schema": "source-original-verification-v1", "worker": location["worker"],
               **task["input"], "method": "sha256_full_read"}
    baseline_snapshot = ({"authority": context.binding["id"], "annual_sha256": context.binding["annual_sha256"],
                          "normalization": VERSION} if context.index else None)
    signature = {"task_sha256": parsed_manifest["task_sha256"], "input": task["input"], "data_kind": context.data_kind,
                 "parser_result": parsed_manifest["result"], "policy_sha256": context.policy_sha256,
                 "interpretation_revision": INTERPRETATION_REVISION,
                 "authority": context.binding, "baseline_snapshot": baseline_snapshot,
                 "reviewed_snapshot": context.reviewed, "original_location": location}
    if availability is not None:
        signature["original_availability"] = availability
    signature_sha = _digest(signature)
    state_path = output_path.parent / ("review-" + signature_sha + ".sqlite")
    manifest_path = output_path.with_suffix(".manifest.json")
    try:
        previous = json.loads(manifest_path.read_bytes())
        if (previous.get("review_identity") == signature_sha and previous.get("output_identity") == identity(output_path)
                and previous.get("input_identity") == original_proof["identity"]
                and previous.get("parser_identity") == parsed_proof["identity"]
                and (previous.get("exclusion_grouping") == _EXCLUSION_GROUPING
                     or previous["manifest"]["stats"]["excluded_records"] == 0)):
            _discard_review_checkpoint(state_path)
            return previous["manifest"]
    except (OSError, ValueError, KeyError):
        pass
    bound_rules = [_prepared_rule(task, r) for r in context.rules if _bound_rule(task, r)]
    # Only the reconstructible grouping tables may be transient. The consumer
    # already owns the complete verified transport and durably records the
    # review before advancing the round. Respect any previous disk checkpoint.
    transient = (short_packet and transported is not None and parsed_manifest["result"]["bytes"] <= 256*1024
                 and not state_path.exists())
    with closing(sqlite3.connect(":memory:" if transient else state_path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=NORMAL")
        db.execute("PRAGMA temp_store=FILE")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY,v TEXT NOT NULL) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS keys(h TEXT,y INTEGER,n INTEGER,first_line INTEGER,
              decision TEXT,reason TEXT,b INTEGER,a INTEGER,screened INTEGER NOT NULL DEFAULT 0,
              PRIMARY KEY(y,h)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS excluded(h TEXT,y TEXT,reason TEXT,n INTEGER,first_line INTEGER,
              body TEXT,PRIMARY KEY(h,y,reason)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS evidence_gaps(ordinal INTEGER PRIMARY KEY,body TEXT NOT NULL);
        """)
        row = db.execute("SELECT v FROM meta WHERE k='state'").fetchone()
        state = json.loads(row[0]) if row else None
        if state and (state.get("parser_identity") != parsed_identity
                      or (state.get("exclusion_grouping") != _EXCLUSION_GROUPING
                          and state["counts"].get("excluded_records") != 0)):
            # Grouping checkpoints are reconstructible. A replaced parser file
            # cannot inherit any decisions from its predecessor's prefix.
            # Legacy checkpoints with exclusions may already have wrong sums.
            db.execute("DELETE FROM keys")
            db.execute("DELETE FROM excluded")
            db.execute("DELETE FROM evidence_gaps")
            db.execute("DELETE FROM meta")
            state = None
        state = state or {"offset": 0, "line": 0, "started_at": run_started,
                  "parser_identity": parsed_identity,
                  "active_seconds": 0., "counts": {"reviewed_records": 0, "undated_records": 0,
                  "outside_core_year_records": 0, "excluded_records": 0, "host_year_records": 0}}
        state["exclusion_grouping"] = _EXCLUSION_GROUPING
        state["active_seconds"] += time.monotonic() - setup_begin
        begin, last_checkpoint = time.monotonic(), state["line"]
        last_progress = 0.
        keys, excluded, decisions = {}, {}, {}
        with parsed_path.open("rb") as source:
            parser_digest = hashlib.sha256() if hash_parser else None
            if parser_digest is None:
                source.seek(state["offset"])
            else:
                remaining = state["offset"]
                while remaining:
                    chunk = source.read(min(remaining, 1024 * 1024))
                    if not chunk:
                        raise ValueError("source review file digest/size mismatch")
                    parser_digest.update(chunk)
                    remaining -= len(chunk)
            while line := source.readline():
                if parser_digest is not None:
                    parser_digest.update(line)
                state["line"] += 1
                if input_rows is None:
                    envelope = json.loads(line)
                else:
                    # Use the verified D140 frame's rows, including resumed split segments.
                    envelope = input_rows[state["line"] - 1]
                    if canonical(envelope) != line:
                        raise ValueError("different D140 row bytes")
                    input_rows[state["line"] - 1] = None
                if envelope.get("input") != task["input"] or envelope.get("source_url") != task["source_url"]:
                    raise ValueError("source review record provenance mismatch")
                record = envelope.get("record") or {}
                ordinal = envelope.get("record_line", state["line"])
                if envelope.get("record_type") == "observation":
                    state["counts"]["reviewed_records"] += 1
                    h, y = record.get("hostname"), record.get("observed_year")
                    if record.get("year_evidence_for_target") is False:
                        y = None
                    decision = decisions.get((y, h))
                    assessment = None if decision else qualification_report(task, record, bound_rules, context)
                    if decision is None:
                        decision = _decision(task, record, ordinal, context, bound_rules, location, receipt, task_sha,
                                             assessment=assessment)
                    if decision:
                        y = decision["year"]
                        previous = decisions.get((y, h))
                        if previous and previous.get("evidence_preference", 0) >= decision.get("evidence_preference", 0):
                            decision = previous
                        decisions[(y, h)] = decision
                    elif assessment.get("status") == "qualified":
                        y = assessment["year"]
                    problem = _integrity(h, y, context) or _pdf_reference_problem(record)
                    if problem:
                        state["counts"]["excluded_records"] += 1
                        body = {"record_type": "exclusion", "hostname": h, "year": y,
                                "candidate_scope": task["source_id"], "source_url": task["source_url"],
                                "source_sha256": task["input"]["sha256"], "record_locator": record.get("locator"),
                                "normalization": "quarantined_without_hostname_rewrite", "reason": problem}
                        key = str(h), str(y), problem
                        if key in excluded:
                            excluded[key][3] += 1
                        else:
                            excluded[key] = [*key, 1, ordinal, canonical(body).decode()]
                    elif y is None:
                        state["counts"]["undated_records"] += 1
                    elif type(y) is not int or y not in YEARS:
                        state["counts"]["outside_core_year_records"] += 1
                    else:
                        state["counts"]["host_year_records"] += 1
                        reason = None if decision else ("scoring_authority_or_rule_version_required"
                            if assessment["status"] == "qualified" else assessment["reason"])
                        key = y, h
                        if key in keys:
                            group = keys[key]
                            group[2] += 1
                            if decision and (not group[4] or json.loads(group[4]).get("evidence_preference", 0)
                                             < decision.get("evidence_preference", 0)):
                                group[4], group[5] = canonical(decision).decode(), None
                        else:
                            keys[key] = [h, y, 1, ordinal, canonical(decision).decode() if decision else None, reason]
                    if not problem and not decision:
                        qualified = assessment["status"] == "qualified"
                        scoring = qualified and type(y) is int and y in YEARS
                        detail = _public_qualification(assessment)
                        if scoring:
                            detail.update(settlement_status="score_pending",
                                          next_actions=["bind_scoring_authority_and_rule_version"])
                        elif qualified:
                            detail.update(settlement_status="extended_baseline_required",
                                          next_actions=["retain_extended_evidence"])
                        body = {"record_type": "evidence_gap", "hostname": h, "year": y,
                                "records": 1, "first_record_line": ordinal, "review_status": "pending",
                                "parser_record_line": ordinal, "source_sha256": task["input"]["sha256"],
                                "source_url": task["source_url"], "record_locator": record.get("record_locator") or record.get("locator"),
                                "qualification": detail, "pending_reason": ("scoring_authority_or_rule_version_required"
                                    if scoring else "extended_baseline_required" if qualified else assessment["reason"])}
                        db.execute("INSERT OR REPLACE INTO evidence_gaps VALUES(?,?)", (ordinal, canonical(body).decode()))
                state["offset"] = source.tell()
                if state["line"] - last_checkpoint >= CHECKPOINT_RECORDS or time.monotonic() - begin >= CHECKPOINT_SECONDS:
                    _flush_groups(db, keys, excluded)
                    decisions.clear()
                    begin = _checkpoint(db, state, begin)
                    last_checkpoint = state["line"]
                    if progress and time.monotonic() - last_progress >= CHECKPOINT_SECONDS:
                        progress("reviewing_source", {**state["counts"], "review_result_bytes": state["offset"]})
                        last_progress = time.monotonic()
            if parser_digest is not None and parser_digest.hexdigest() != parsed_manifest["result"]["sha256"]:
                db.execute("DELETE FROM keys")
                db.execute("DELETE FROM excluded")
                db.execute("DELETE FROM evidence_gaps")
                db.execute("DELETE FROM meta")
                db.commit()
                raise ValueError("source review file digest/size mismatch")
        _flush_groups(db, keys, excluded)
        begin = _checkpoint(db, state, begin)
        def verify_sources():
            original_identity = identity(original_path) if availability is None else None
            if (identity(parsed_path) != parsed_proof["identity"] or original_identity != original_proof["identity"]
                    or (transported is not None and not transported.unchanged(original_path))
                    or (transported is None and availability is not None
                        and initial_review_path is None and original_path.exists())):
                raise ValueError("source review input changed during screening")
        verify_sources()
        if context.index:
            context.index.verify_sources()
        if context.reviewed_path:
            db.execute("ATTACH DATABASE ? AS reviewed", (str(context.reviewed_path),))
            query = "SELECT k.h,k.y,k.n,k.first_line,k.decision,k.reason,a.h IS NOT NULL,k.b,k.screened FROM keys k LEFT JOIN reviewed.keys a ON k.h=a.h AND k.y=a.y ORDER BY k.y,k.h"
        else:
            query = "SELECT h,y,n,first_line,decision,reason,NULL,b,screened FROM keys ORDER BY y,h"
        manifest = _publish_review(db, query, output_path, task, parsed_manifest, signature, context,
                                   state, location, receipt, progress, verify_sources, membership)
        state["active_seconds"] = manifest["timings"]["active_seconds"]
        _checkpoint(db, state, time.monotonic())
    if transient:
        return manifest
    _atomic(manifest_path, {"review_identity": signature_sha, "output_identity": identity(output_path),
                           "exclusion_grouping": _EXCLUSION_GROUPING,
                           "input_identity": original_proof["identity"], "parser_identity": parsed_proof["identity"],
                           "manifest": manifest})
    _discard_review_checkpoint(state_path)
    return manifest


def _publish_review(db, query, destination, task, parsed_manifest, signature, context, state, location, receipt, progress, verify_sources, membership=None):
    start = time.monotonic()
    counts = Counter(state["counts"])
    year_counts, overlap, prior_overlap, tld_counts = Counter(), Counter(), Counter(), Counter()
    year_hashes = {y: hashlib.sha256() for y in YEARS}
    decision_hash, digest, size = hashlib.sha256(), hashlib.sha256(), 0
    memberships = []
    baseline_work = dict.fromkeys(("from_parser", "from_review_checkpoint", "index_probes"), 0)
    source_years = tuple(sorted({year for year in (task.get("source_semantics") or {}).get("core_years", [])
                                if type(year) is int and year in YEARS}))
    coverage_basis = "explicit_source_query_scope"
    if not source_years:
        source_years = tuple(sorted({rule["edition_year"] for rule in context.rules
            if _bound_rule(task, rule) and "directory" in rule["profile"]
            and type(rule.get("edition_year")) is int and rule["edition_year"] in YEARS
            and rule.get("edition_sha256") == task["input"]["sha256"] and rule.get("date_locator")}))
        coverage_basis = "reviewed_directory_edition_query_scope"

    @lru_cache(maxsize=2048)
    def gap_coverage(hostname, year):
        # Use the grouping checkpoint's exact (year,host) index. Neither the
        # parser stream nor all observed hosts are loaded a second time.
        expected = (year,) if type(year) is int else source_years
        years = expected or YEARS
        witnesses = [{"year": y, "evidence_id": decision["evidence_id"],
                      "parser_record_line": decision["parser_record_line"]}
                     for y, raw in db.execute("SELECT y,decision FROM keys WHERE y IN (" +
                         ",".join("?" for _ in years) + ") AND h=? AND decision IS NOT NULL", (*years, hostname))
                     for decision in (json.loads(raw),)]
        if not witnesses:
            return None
        covered = sorted({row["year"] for row in witnesses})
        return {"basis": "observed_target_year" if type(year) is int else coverage_basis if expected else "unknown_year_scope",
                "query_years": list(expected) if expected else None,
                "covered_years": covered,
                "remaining_years": sorted(set(expected) - set(covered)) if expected else None,
                "witnesses": witnesses}
    last_progress = 0.
    fd, name = tempfile.mkstemp(prefix=".review-result-", dir=destination.parent)
    try:
        with os.fdopen(fd, "wb") as out:
            def emit(row):
                nonlocal size
                raw = canonical(row)
                out.write(raw)
                digest.update(raw)
                size += len(raw)
                counts["records"] += 1
            for h, y, n, ordinal, decision, reason, in_a, saved_b, screened in db.execute(query):
                counts["unique_host_years"] += 1
                decision = json.loads(decision) if decision else None
                in_b = None
                if screened and saved_b is not None:
                    in_b = bool(saved_b)
                    baseline_work["from_review_checkpoint"] += 1
                elif not screened and context.index:
                    in_b = membership.cached_baseline(context.index, h, y) if membership else None
                    if in_b is None:
                        in_b = context.index.contains(y, h)
                        baseline_work["index_probes"] += 1
                    else:
                        baseline_work["from_parser"] += 1
                in_a = bool(in_a) if context.reviewed_path else None
                if not screened:
                    memberships.append((in_b, in_a, y, h))
                disposition = "baseline" if in_b else "already_reviewed" if in_a else (
                    "local_new" if decision and in_b is False and in_a is False else "pending")
                if disposition != "pending":
                    counts[{"baseline": "baseline_keys", "already_reviewed": "already_reviewed_keys",
                            "local_new": "local_new_keys"}[disposition]] += 1
                if not decision or disposition == "pending":
                    counts["pending_keys"] += 1
                if decision:
                    counts["source_reviewable_keys"] += 1
                    if in_b:
                        overlap[y] += 1
                    elif in_a:
                        prior_overlap[y] += 1
                    elif disposition == "local_new":
                        year_counts[y] += 1
                        tld_counts[h.rsplit(".", 1)[-1]] += 1
                        year_hashes[y].update(h.encode("ascii") + b"\n")
                        decision_hash.update(canonical(decision))
                emit({"record_type": "host_year", "hostname": h, "year": y, "first_record_line": ordinal,
                      **_hostname_diagnostics(h),
                      "records": n, "review_status": "verified_web_year" if decision else "pending",
                      "disposition": disposition, "membership": {"baseline": in_b, "reviewed": in_a},
                      "decision": decision, "pending_reason": reason})
                if (progress and counts["unique_host_years"] % CHECKPOINT_RECORDS == 0
                        and time.monotonic() - last_progress >= CHECKPOINT_SECONDS):
                    progress("screening_source", {"unique_host_years": counts["unique_host_years"], "review_result_bytes": size})
                    last_progress = time.monotonic()
                if len(memberships) >= CHECKPOINT_RECORDS:
                    db.executemany("UPDATE keys SET b=?,a=?,screened=1 WHERE y=? AND h=?", memberships)
                    db.commit()
                    memberships.clear()
            if memberships:
                db.executemany("UPDATE keys SET b=?,a=?,screened=1 WHERE y=? AND h=?", memberships)
                db.commit()
            grouped_exclusions = 0
            for n, ordinal, body in db.execute("SELECT n,first_line,body FROM excluded ORDER BY h,y,reason"):
                if type(n) is not int or n < 1:
                    raise ValueError("invalid grouped source exclusion count")
                grouped_exclusions += n
                emit({**json.loads(body), "records": n, "first_record_line": ordinal})
            if grouped_exclusions != counts["excluded_records"]:
                raise ValueError("grouped source exclusion count differs from input")
            for body, in db.execute("SELECT body FROM evidence_gaps ORDER BY ordinal"):
                row = json.loads(body)
                coverage = gap_coverage(row["hostname"], row["year"])
                if coverage is not None:
                    row["qualification"]["coverage"] = coverage
                    if coverage["remaining_years"] == []:
                        row["qualification"]["resolution"] = "covered_by_independent_witness"
                        row["qualification"]["next_actions"] = ["retain_reference_occurrence"]
                        counts["covered_evidence_gap_records"] += 1
                emit(row)
                counts["evidence_gap_records"] += 1
            out.flush()
            os.fsync(out.fileno())
        if not context.unchanged():
            raise ValueError("review authority/baseline/TLD assets changed")
        verify_sources()
        local = None
        if context.index and context.reviewed and context.rule_version:
            eed = sum((Decimal(n) * context.weights.get(tld, Decimal(0)) for tld, n in tld_counts.items()), Decimal(0))
            prior_eed = Decimal(context.prior_summary["eed"])
            minimum = Decimal(context.binding["baseline_eed"]) * Decimal(".01")
            local = {"schema": "reviewed-delta-v1", "authority": context.binding, "rule_version": context.rule_version,
                     "scope": "node-adjudicated subset; global current-A confirmation required",
                     "deduplication_scope": "frozen_baseline_and_cumulative_reviewed",
                     "new_by_year": {str(y): year_counts[y] for y in YEARS},
                     "baseline_overlap_by_year": {str(y): overlap[y] for y in YEARS},
                     "already_reviewed_outside_by_year": {str(y): prior_overlap[y] for y in YEARS},
                     "prior_outside_baseline_by_year": context.prior_summary["by_year"],
                     "local_reviewed_new_eed": str(eed), "prior_outside_baseline_eed": str(prior_eed),
                     "cumulative_reviewed_eed": str(prior_eed + eed),
                     "cumulative_reviewed_by_year": {str(y): context.prior_summary["by_year"][str(y)] + year_counts[y] for y in YEARS},
                     "minimum_increment": str(minimum), "threshold_scope": "cumulative_reviewed_outside_baseline",
                     "meets_reference_minimum": prior_eed + eed >= minimum,
                     "decisions_sha256": decision_hash.hexdigest(), "reviewed_sha256": context.reviewed["sha256"],
                     "files": {str(y): year_hashes[y].hexdigest() for y in YEARS}}
        stats = {key: counts[key] for key in ("records", "reviewed_records", "source_reviewable_keys", "unique_host_years",
                 "pending_keys", "excluded_records", "undated_records", "outside_core_year_records", "baseline_keys",
                 "already_reviewed_keys", "local_new_keys", "evidence_gap_records", "covered_evidence_gap_records")}
        stats["unresolved_evidence_gap_records"] = counts["evidence_gap_records"] - counts["covered_evidence_gap_records"]
        stats.update(duplicate_host_year_records=counts["host_year_records"] - counts["unique_host_years"],
                     reviewable_sources=int(bool(counts["source_reviewable_keys"])),
                     evidence_bearing_sources=int(bool(counts["source_reviewable_keys"])))
        manifest = {"schema": SCHEMA, **signature, "result": {"sha256": digest.hexdigest(), "bytes": size},
                    "review_policy": context.policy, "original_location": location, "verification_receipt": receipt,
                    "stats": stats, "timings": {"started_at": state["started_at"], "finished_at": time.time(),
                        "active_seconds": state["active_seconds"] + time.monotonic() - start},
                    "local_settlement": local, "baseline_lookup_work": baseline_work,
                    "diagnostics": sorted(set(context.diagnostics)),
                    "qualified_new_host_years": None, "qualified_new_eed": None}
        os.replace(name, destination)
        return manifest
    finally:
        Path(name).unlink(missing_ok=True)


def validate_review_manifest(task, parser_manifest, review, path, *, row_observer=None):
    """Stream-validate a received sidecar without reading the remote original.

    This checks content hashes, unique ordering, decision predicates and claimed
    counts. The coordinator still approves the named policy/TLD snapshot and
    independently subtracts its current A; local newness is not an award.
    """
    bound = {**task, "schema": "source-execution-v1", "input": parser_manifest["input"]}
    if (not isinstance(review, dict) or review.get("schema") != SCHEMA
            or review.get("task_sha256") != parser_manifest.get("task_sha256")
            or review.get("task_sha256") != _digest(bound)
            or review.get("input") != parser_manifest["input"]
            or review.get("parser_result") != parser_manifest["result"]
            or review.get("qualified_new_host_years") is not None or review.get("qualified_new_eed") is not None
            or review.get("data_kind") not in ("recorded", "synthetic_fixture")):
        raise ValueError("source review task/parser/schema binding mismatch")
    policy = review.get("review_policy")
    if (not isinstance(policy, dict) or policy.get("schema") != POLICY_SCHEMA
            or review.get("policy_sha256") != _digest(policy) or not isinstance(policy.get("rules"), list)):
        raise ValueError("source review policy binding mismatch")
    authority = review.get("authority")
    if authority is not None and (not isinstance(authority, dict)
            or authority.get("id") != _digest({k: v for k, v in authority.items() if k != "id"})):
        raise ValueError("source review authority binding mismatch")
    baseline, reviewed = review.get("baseline_snapshot"), review.get("reviewed_snapshot")
    if baseline is not None and (not authority or baseline != {"authority": authority["id"],
            "annual_sha256": authority["annual_sha256"], "normalization": VERSION}):
        raise ValueError("source review baseline snapshot mismatch")
    if reviewed is not None and (not authority or not isinstance(reviewed, dict)
            or reviewed.get("authority") != authority["id"] or reviewed.get("rule_version") != policy.get("rule_version")
            or not re.fullmatch(r"[0-9a-f]{64}", str(reviewed.get("sha256", "")))):
        raise ValueError("source review cumulative snapshot mismatch")
    location, receipt = review.get("original_location"), review.get("verification_receipt")
    if (not isinstance(location, dict) or not isinstance(location.get("worker"), str) or not location["worker"]
            or not isinstance(location.get("path"), str) or not location["path"]
            or {k: location.get(k) for k in ("sha256", "bytes")} != bound["input"]
            or receipt != {"schema": "source-original-verification-v1", "worker": location["worker"],
                           **bound["input"], "method": "sha256_full_read"}):
        raise ValueError("source review original verification receipt mismatch")
    availability = review.get("original_availability")
    first_line = 1
    if bound.get("evidence_schema") == "d140.evidence.v2":
        from .d140.transported import validate
        if not isinstance(availability, dict) or review["data_kind"] != bound.get("data_kind"):
            raise ValueError("missing D140 custody proof")
        first_line = validate(bound, parser_manifest, availability, location)
    elif availability is not None and (not isinstance(availability, dict)
            or availability.get("schema") != "source-original-availability-v1"
            or availability.get("state") != "not_retained"
            or availability.get("basis") != "committed_source_receipt"
            or not isinstance(availability.get("job"), str) or not availability["job"]
            or availability.get("parser_result") != parser_manifest["result"]):
        raise ValueError("source review original availability binding mismatch")
    timings = review.get("timings")
    if (not isinstance(timings, dict) or any(type(timings.get(k)) not in (int, float)
            or not math.isfinite(timings[k]) or timings[k] < 0 for k in ("started_at", "finished_at", "active_seconds"))
            or timings["finished_at"] < timings["started_at"]):
        raise ValueError("source review timings are invalid")
    counters = Counter()
    annual = Counter()
    year_hashes = {y: hashlib.sha256() for y in YEARS}
    decisions, digest, size = hashlib.sha256(), hashlib.sha256(), 0
    rules = {r["id"]: _prepared_rule(bound, r) for r in policy["rules"] if isinstance(r, dict) and _bound_rule(bound, r)}
    previous, in_exclusions, in_gaps, previous_gap = None, False, False, 0
    path = Path(path)
    before = identity(path)
    with path.open("rb") as source:
        for line in source:
            digest.update(line)
            size += len(line)
            row = json.loads(line)
            if row_observer is not None:
                # Callers may stage a derived index during this single hash/
                # validation pass; they must discard it if validation fails.
                row_observer(row)
            counters["records"] += 1
            n, ordinal = row.get("records"), row.get("first_record_line")
            if (type(n) is not int or n < 1 or type(ordinal) is not int or ordinal < first_line
                    or ordinal >= first_line + parser_manifest["stats"]["records"]):
                raise ValueError("source review record count/locator mismatch")
            if row.get("record_type") == "exclusion":
                if in_gaps:
                    raise ValueError("source review exclusions must precede evidence gaps")
                in_exclusions = True
                if (not row.get("reason") or not row.get("normalization")
                        or row.get("source_sha256") != bound["input"]["sha256"]
                        or row.get("source_url") != bound["source_url"]):
                    raise ValueError("source review exclusion provenance mismatch")
                counters["excluded_records"] += n
                continue
            if row.get("record_type") == "evidence_gap":
                in_gaps = True
                detail = row.get("qualification")
                if (n != 1 or row.get("parser_record_line") != ordinal or ordinal <= previous_gap
                        or row.get("source_sha256") != bound["input"]["sha256"]
                        or row.get("source_url") != bound["source_url"]
                        or row.get("review_status") != "pending" or row.get("decision") is not None
                        or not isinstance(row.get("hostname"), str) or host(row["hostname"]) != row["hostname"]
                        or row.get("year") is not None and type(row.get("year")) is not int
                        or not isinstance(detail, dict) or detail.get("schema") != "source-qualification-v1"
                        or detail.get("policy_revision") != review["policy_sha256"]
                        or detail.get("status") not in ("profile_required", "evidence_required", "conflict", "qualified")
                        or any(not isinstance(detail.get(key), list)
                               or any(not isinstance(item, str) or not item for item in detail[key])
                               for key in ("missing_facts", "conflicts", "next_actions"))
                        or not detail["next_actions"] or not isinstance(row.get("pending_reason"), str)):
                    raise ValueError("source review evidence gap binding or explanation mismatch")
                if detail["status"] == "qualified" and detail.get("settlement_status") not in (
                        "score_pending", "extended_baseline_required"):
                    raise ValueError("qualified evidence gap must retain its separate settlement requirement")
                coverage = detail.get("coverage")
                if coverage is not None:
                    if (not isinstance(coverage, dict) or not isinstance(coverage.get("covered_years"), list)
                            or not coverage["covered_years"]
                            or any(type(y) is not int or y not in YEARS for y in coverage["covered_years"])
                            or coverage["covered_years"] != sorted(set(coverage["covered_years"]))
                            or not isinstance(coverage.get("witnesses"), list)
                            or any(not isinstance(w, dict) or w.get("year") not in coverage["covered_years"]
                                   or not re.fullmatch(r"[0-9a-f]{64}", str(w.get("evidence_id", "")))
                                   or type(w.get("parser_record_line")) is not int
                                   or not first_line <= w["parser_record_line"] < first_line + parser_manifest["stats"]["records"]
                                   for w in coverage["witnesses"])):
                        raise ValueError("source review gap witness coverage is invalid")
                    query_years, remaining = coverage.get("query_years"), coverage.get("remaining_years")
                    if (query_years is None and (remaining is not None or coverage.get("basis") != "unknown_year_scope")
                            or query_years is not None and (not isinstance(query_years, list) or not query_years
                                or any(type(y) is not int for y in query_years)
                                or not set(coverage["covered_years"]) <= set(query_years)
                                or remaining != sorted(set(query_years) - set(coverage["covered_years"])))):
                        raise ValueError("source review gap remaining-year coverage is invalid")
                if detail.get("resolution") == "covered_by_independent_witness":
                    if (coverage is None or coverage.get("remaining_years") != []
                            or detail["next_actions"] != ["retain_reference_occurrence"]):
                        raise ValueError("source review gap cannot resolve an unknown or remaining year")
                    counters["covered_evidence_gap_records"] += 1
                previous_gap = ordinal
                counters["evidence_gap_records"] += 1
                continue
            h, y = row.get("hostname"), row.get("year")
            if (in_exclusions or in_gaps or row.get("record_type") != "host_year" or type(y) is not int or y not in YEARS
                    or not isinstance(h, str) or host(h) != h or previous is not None and (y, h) <= previous):
                raise ValueError("source review keys must be sorted, exact and unique")
            previous = y, h
            counters["unique_host_years"] += 1
            counters["host_year_records"] += n
            decision = row.get("decision")
            membership = row.get("membership")
            if not isinstance(membership, dict) or set(membership) != {"baseline", "reviewed"}:
                raise ValueError("source review membership is invalid")
            b, a = membership["baseline"], membership["reviewed"]
            if (any(v is not None and type(v) is not bool for v in (a, b))
                    or (b is None) != (baseline is None) or (a is None) != (reviewed is None)):
                raise ValueError("source review membership lacks its snapshot")
            disposition = "baseline" if b else "already_reviewed" if a else (
                "local_new" if decision and b is False and a is False else "pending")
            if row.get("disposition") != disposition or row.get("review_status") != ("verified_web_year" if decision else "pending"):
                raise ValueError("source review disposition/status mismatch")
            if not decision or disposition == "pending":
                counters["pending_keys"] += 1
            if disposition != "pending":
                counters[{"baseline": "baseline_keys", "already_reviewed": "already_reviewed_keys", "local_new": "local_new_keys"}[disposition]] += 1
            if decision:
                rule = rules.get(decision.get("review_rule_id"))
                evidence = decision.get("evidence")
                if not rule or not isinstance(evidence, dict) or not authority or not policy.get("rule_version"):
                    raise ValueError("source review decision lacks a bound source rule")
                qualified = _qualification(bound, evidence, rule)
                if qualified != (y, decision.get("evidence_type"), decision.get("record_locator"), decision.get("date_semantics")):
                    raise ValueError("source review evidence does not satisfy its declared rule")
                proof = {"task_sha256": review["task_sha256"], "input": bound["input"],
                         "record_line": decision.get("parser_record_line"), "record_locator": decision.get("record_locator"),
                         "rule_id": rule["id"], "policy_sha256": review["policy_sha256"]}
                if (decision.get("hostname") != h or decision.get("year") != y or evidence.get("hostname") != h
                        or decision.get("validation_status") != "verified_web_year" or decision.get("authority") != authority["id"]
                        or decision.get("rule_version") != policy["rule_version"] or decision.get("reviewer") != rule["reviewer"]
                        or decision.get("reason") != rule["reason"] or decision.get("source_ref") != bound["input"]
                        or decision.get("source_sha256") != bound["input"]["sha256"]
                        or decision.get("original_location") != location or decision.get("verification_receipt") != receipt
                        or decision.get("review_policy_sha256") != review["policy_sha256"]
                        or decision.get("evidence_id") != _digest(proof)
                        or decision.get("original_url") and url_host(decision["original_url"]) != h):
                    raise ValueError("source review decision binding mismatch")
                counters["source_reviewable_keys"] += 1
                if disposition == "local_new":
                    annual[y] += 1
                    year_hashes[y].update(h.encode("ascii") + b"\n")
                    decisions.update(canonical(decision))
    if before != identity(path) or review.get("result") != {"sha256": digest.hexdigest(), "bytes": size}:
        raise ValueError("source review output digest/identity mismatch")
    stats = review.get("stats")
    if not isinstance(stats, dict) or any(type(v) is not int or v < 0 for v in stats.values()):
        raise ValueError("source review stats must be nonnegative integers")
    counters["duplicate_host_year_records"] = counters["host_year_records"] - counters["unique_host_years"]
    counters["reviewable_sources"] = counters["evidence_bearing_sources"] = int(bool(counters["source_reviewable_keys"]))
    derived = ("records", "source_reviewable_keys", "unique_host_years", "pending_keys", "excluded_records",
               "baseline_keys", "already_reviewed_keys", "local_new_keys", "duplicate_host_year_records",
               "reviewable_sources", "evidence_bearing_sources")
    if (any(stats.get(k) != counters[k] for k in derived)
            or stats.get("evidence_gap_records", 0) != counters["evidence_gap_records"]
            or stats.get("covered_evidence_gap_records", 0) != counters["covered_evidence_gap_records"]
            or stats.get("unresolved_evidence_gap_records", counters["evidence_gap_records"])
               != counters["evidence_gap_records"] - counters["covered_evidence_gap_records"]
            or stats.get("reviewed_records") != parser_manifest["stats"]["observations"]
            or any(k not in stats for k in ("undated_records", "outside_core_year_records"))
            or counters["host_year_records"] + counters["excluded_records"] + stats["undated_records"]
               + stats["outside_core_year_records"] != stats["reviewed_records"]):
        raise ValueError("source review counts do not match the sidecar/parser")
    local = review.get("local_settlement")
    if local is not None:
        if (not baseline or not reviewed or local.get("schema") != "reviewed-delta-v1"
                or local.get("authority") != authority or local.get("rule_version") != policy["rule_version"]
                or local.get("reviewed_sha256") != reviewed["sha256"]
                or local.get("decisions_sha256") != decisions.hexdigest()
                or local.get("files") != {str(y): year_hashes[y].hexdigest() for y in YEARS}
                or local.get("new_by_year") != {str(y): annual[y] for y in YEARS}):
            raise ValueError("source review local settlement projection mismatch")
    elif counters["local_new_keys"]:
        raise ValueError("source review local-new keys require a settlement projection")
    return {"stats": stats, "new_by_year": {str(y): annual[y] for y in YEARS},
            "decisions_sha256": decisions.hexdigest(), "result": review["result"]}


def compact_delivery_safe(task, parser_manifest, review):
    """Whether the sidecar fully covers this source's annual-key review needs.

    An adjudicated capture index or archive derivative covers every exact host-year
    has its representative capture evidence and all record incidences remain
    accounted for. Other formats and any unrepresented clue, undated item,
    malformed record or semantic exclusion continue to deliver the full parser
    stream. The full parser stream remains on the worker in both modes; raw
    inputs can be released after acknowledged consumption.
    Call validate_review_manifest before trusting a received sidecar.
    """
    formats = ("cdxj", "cdx", "archive-tar", "archive-parquet", "archive-auk")
    if (task.get("format") not in formats or parser_manifest.get("format") != task.get("format")
            or not isinstance(review, dict)):
        return False
    parsed, checked = parser_manifest.get("stats") or {}, review.get("stats") or {}
    observations = parsed.get("observations")
    keys = checked.get("unique_host_years")
    return (type(observations) is int and observations > 0 and observations == parsed.get("records")
            and parsed.get("source_links") == 0 and parsed.get("rejected") == 0
            and checked.get("reviewed_records") == observations
            and type(keys) is int and keys > 0 and checked.get("records") == keys
            and checked.get("source_reviewable_keys") == keys
            and checked.get("duplicate_host_year_records", -1) + keys == observations
            and all(checked.get(key) == 0 for key in ("undated_records", "outside_core_year_records", "excluded_records")))
