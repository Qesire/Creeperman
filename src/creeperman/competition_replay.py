"""Read-only replay checks against the original catalog and immutable store."""
from contextlib import closing
import hashlib
import io
import json
from math import isfinite
from pathlib import Path
import re
import sqlite3

from . import catalog
from .archive_derivatives import roteiro_migration
from .core import canonical, timestamp_year, url_host
from .online import MAX_RESPONSE, replay_result, request_spec
from .source_candidates import COMMON_CRAWL
from .store import Store


def valid_locator(row):
    key, ordinal = row.get("manifest_hash"), row.get("ordinal")
    return (isinstance(key, str) and re.fullmatch("[0-9a-f]{64}", key)
            and type(ordinal) is int and 1 <= ordinal < 2**63)


def _receipt(db, key, ordinal):
    rows = db.execute("""SELECT m.authority, m.operation, m.job_id, m.manifest, r.record
        FROM manifests m JOIN results r ON r.manifest_hash=m.hash
        WHERE m.hash=? AND r.ordinal=? AND typeof(r.ordinal)='integer'""",
        (key, ordinal)).fetchmany(2)
    if len(rows) != 1:
        raise ValueError("missing or ambiguous replay ordinal")
    return rows[0]


class ReplayAudit:
    """Re-import referenced batches into disposable local tables, never the source catalog."""

    def __init__(self, scratch, db_path, store):
        self.scratch = scratch
        self.store = store
        self.source = None
        self.loaded = set()
        if db_path is None or store is None or not Path(db_path).is_file():
            return
        if isinstance(store, (str, Path)):
            # Store.__init__ normally creates objects/ on a fresh root. A
            # verifier must not initialize a missing production store.
            if not (Path(store) / "objects").is_dir():
                return
            self.store = Store(str(store))
        self.source = sqlite3.connect(Path(db_path).resolve().as_uri()+"?mode=ro", uri=True)

    def close(self):
        if self.source is not None:
            self.source.close()

    def _original(self, row):
        key, ordinal = row["manifest_hash"], row["ordinal"]
        receipt = _receipt(self.source, key, ordinal)
        authority, operation, _, manifest, record = receipt
        raw = manifest.encode("utf-8")
        if (authority != row["authority"] or operation != "online"
                or hashlib.sha256(raw).hexdigest() != key):
            raise ValueError("replay manifest mismatch")
        if key not in self.loaded:
            # ingest verifies manifest, job, bounded input, request-to-target
            # correspondence, result bytes, and complete record-line coverage.
            catalog.ingest(self.store, self.scratch, [{"sha256":key, "bytes":len(raw)}])
            self.loaded.add(key)
        with closing(sqlite3.connect(self.scratch)) as checked:
            if _receipt(checked, key, ordinal) != receipt:
                raise ValueError("catalog record differs from immutable batch")
        return json.loads(record), json.loads(manifest)

    def reason(self, row):
        if self.source is None:
            return "archive_replay_assets_required"
        evidence = row.get("evidence_id")
        if (not all(isinstance(row.get(k), str) and row[k].strip()
                    for k in ("reviewer", "rule_version", "reason"))
                or type(evidence) not in (str, int, float)
                or isinstance(evidence, str) and not evidence.strip()
                or isinstance(evidence, float) and not isfinite(evidence)):
            return "archive_replay_decision_mismatch"
        failure = "archive_replay_catalog_mismatch"
        try:
            record, manifest = self._original(row)
            target = record["request_input"]
            if (record["action"] != "replay" or record["state"] != "replay_review"
                    or type(record["record_line"]) is not int or record["record_line"] < 1
                    or type(record["year"]) is not int or record["http_status"] != 200 or record["requests"] != 1
                    or record.get("truncated") or record.get("cached_payload_ref")):
                return "archive_replay_not_direct"
            if roteiro_migration(row.get("source_url"),archive_filenames=(
                    target.get("filename"), record.get("archive_filename"), row.get("archive_filename"),
                    (record.get("source_pointer") or {}).get("file"))):
                return "archive_replay_migration_timestamp"
            failure = "archive_replay_response_unverified"
            ref = record["response_ref"]
            self.store.check_ref(ref)
            if ref["bytes"] > MAX_RESPONSE or ref["sha256"] != record["body_sha256"]:
                return failure
            with io.BytesIO() as data:
                self.store.copy_verified(ref, data)
                meta = {k:record[k] for k in ("http_status", "truncated", "headers", "retrieved_at") if k in record}
                actual = replay_result(record["provider"], target, data.getvalue(), {**meta,"state":"received"})
            if (actual["state"] != "replay_review" or actual.get("archive_digest_matches_received_body") is False
                    or any(actual.get(k) != record.get(k) for k in (
                        "hostname","year","original","requested_timestamp","actual_original","actual_timestamp",
                        "body_sha256","archive_digest","source_pointer"))
                    or "requested_url" in record and record["requested_url"] != request_spec(
                        record["provider"], "replay", target)[0]):
                return failure
            if COMMON_CRAWL.search(str((actual.get("source_pointer") or {}).get("item", ""))):
                return "common_crawl_corpus_excluded"
            failure = "archive_replay_decision_mismatch"
            # Old adjudications need not duplicate every field of the
            # catalog. Any supplied identity must agree with the original.
            identities = dict(timestamp=actual["actual_timestamp"], provider=record["provider"],
                              response_ref=ref, review_evidence_type="archive_replay",
                              job_id=manifest["job_id"], job_ref=manifest["job_ref"], result_ref=manifest["result"],
                              requested_timestamp=actual["requested_timestamp"], source_pointer=actual.get("source_pointer"),
                              requested_url=request_spec(record["provider"], "replay", target)[0],
                              request_input=target, record_line=record["record_line"],
                              body_sha256=actual["body_sha256"], archive_digest=actual["archive_digest"],
                              actual_original=actual["actual_original"], actual_timestamp=actual["actual_timestamp"])
            if (row.get("original_url") != actual["actual_original"]
                    or row["hostname"] != url_host(actual["actual_original"])
                    or row["year"] != timestamp_year(actual["actual_timestamp"])
                    or any(canonical(row[k]) != canonical(v) for k,v in identities.items() if k in row)):
                return failure
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, IndexError, AttributeError, OverflowError):
            return failure
        return None
