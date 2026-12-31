from __future__ import annotations

import json
import sqlite3
from dataclasses import asdict
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable, Mapping

from .model import CommitResult, Verdict, canonical_json, stable_id
from .scoring import model_digest, normalize_host, valid_host, weight_for_host

_SCHEMA = """
CREATE TABLE IF NOT EXISTS metadata (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS requests (
    request_id TEXT PRIMARY KEY,
    input_digest TEXT NOT NULL,
    verdict_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    result_json TEXT NOT NULL,
    feedback_persisted INTEGER NOT NULL DEFAULT 0,
    CHECK (feedback_persisted IN (0, 1))
);
CREATE TABLE IF NOT EXISTS evidence (
    evidence_ref TEXT PRIMARY KEY,
    verdict_id TEXT NOT NULL,
    first_request_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    raw TEXT NOT NULL,
    host TEXT,
    years_json TEXT NOT NULL,
    scope TEXT,
    missing_json TEXT NOT NULL,
    reason TEXT,
    normalization_json TEXT NOT NULL,
    source_json TEXT NOT NULL,
    location_json TEXT NOT NULL,
    evidence_json TEXT NOT NULL,
    evidence_version TEXT NOT NULL,
    source_file TEXT NOT NULL,
    channel TEXT NOT NULL,
    extraction_method TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('current', 'isolated')),
    revision INTEGER NOT NULL,
    observed_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS annual (
    host TEXT NOT NULL,
    year INTEGER NOT NULL,
    ledger TEXT NOT NULL CHECK (ledger IN ('A', 'B')),
    first_published_at TEXT NOT NULL,
    first_revision INTEGER NOT NULL,
    original_weight TEXT NOT NULL,
    original_eed TEXT NOT NULL,
    attribution TEXT NOT NULL,
    original_evidence_ref TEXT NOT NULL,
    current_evidence_ref TEXT NOT NULL,
    evidence_version TEXT NOT NULL,
    model_digest TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('current', 'isolated')),
    first_request_id TEXT NOT NULL,
    PRIMARY KEY (host, year)
);
CREATE TABLE IF NOT EXISTS annual_evidence (
    host TEXT NOT NULL,
    year INTEGER NOT NULL,
    evidence_ref TEXT NOT NULL,
    relation TEXT NOT NULL CHECK (relation IN ('first', 'supporting', 'replacement', 'baseline')),
    PRIMARY KEY (host, year, evidence_ref),
    FOREIGN KEY (host, year) REFERENCES annual(host, year),
    FOREIGN KEY (evidence_ref) REFERENCES evidence(evidence_ref)
);
CREATE INDEX IF NOT EXISTS evidence_host_kind ON evidence(host, kind);
CREATE INDEX IF NOT EXISTS annual_evidence_ref ON annual_evidence(evidence_ref);
"""


class FaultInjected(RuntimeError):
    pass


def request_digest(verdict: Verdict, published_at: str, revision: int) -> str:
    payload = {
        "verdict": asdict(verdict),
        "revision": revision,
    }
    return stable_id(payload)


def _decimal(value: Any, name: str) -> Decimal:
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except Exception as error:
        raise ValueError(f"{name} must be decimal") from error
    if not result.is_finite() or result < 0:
        raise ValueError(f"{name} must be a finite nonnegative decimal")
    return result


def _result_json(result: CommitResult) -> str:
    return canonical_json(result.to_dict())


def _restore_result(row: sqlite3.Row) -> CommitResult:
    data = json.loads(row["result_json"])
    return CommitResult(
        request_id=data["request_id"],
        verdict_id=data["verdict_id"],
        status=data["status"],
        revision=data["revision"],
        added=tuple((item["host"], item["year"]) for item in data["added"]),
        covered=tuple((item["host"], item["year"]) for item in data["covered"]),
        eed=Decimal(data["eed"]),
        detail=data["detail"],
        replayed=True,
    )


def _source_file(verdict: Verdict) -> str:
    evidence_file = verdict.evidence.get("source_file")
    if isinstance(evidence_file, str) and evidence_file:
        return evidence_file
    for key in ("source_file", "file", "path"):
        value = verdict.location.get(key)
        if isinstance(value, str) and value:
            return value
    if verdict.source.origin_url:
        return verdict.source.origin_url
    return verdict.source.id


def _validate_binding(verdict: Verdict) -> None:
    if not isinstance(verdict, Verdict):
        raise TypeError("verdict must be a Verdict")
    if not verdict.id or not isinstance(verdict.id, str):
        raise ValueError("verdict.id must be nonempty")
    if verdict.kind not in {"annual", "candidate", "exclusion", "exclude"}:
        raise ValueError("verdict.kind must be annual, candidate, or exclusion")
    if not isinstance(verdict.raw, str) or not verdict.raw:
        raise ValueError("verdict.raw must be nonempty")
    source = verdict.source
    if not source.id or not source.version or not source.extraction_method:
        raise ValueError("source id, version, and extraction_method are required")
    if source.channel not in {"ordinary", "isc", "common_crawl"}:
        raise ValueError("unknown source channel")
    if not isinstance(verdict.location, Mapping) or not verdict.location:
        raise ValueError("a verifiable in-place location is required")
    if not isinstance(verdict.evidence, Mapping):
        raise ValueError("evidence must be a mapping")
    if not isinstance(verdict.normalization, Mapping):
        raise ValueError("normalization must be a mapping")

    evidence = verdict.evidence
    checks = {
        "verdict_id": verdict.id,
        "raw": verdict.raw,
        "source_id": source.id,
        "source_version": source.version,
    }
    for key, expected in checks.items():
        if key in evidence and evidence[key] != expected:
            raise ValueError(f"evidence {key} is not bound to the verdict")
    if "source_sha256" in evidence and evidence["source_sha256"] != source.sha256:
        raise ValueError("evidence source digest is not bound to the source")
    if "location" in evidence and evidence["location"] != verdict.location:
        raise ValueError("evidence location is not bound to the verdict location")
    nested_source = evidence.get("source")
    if isinstance(nested_source, Mapping):
        for key, expected in (("id", source.id), ("version", source.version), ("sha256", source.sha256)):
            if key in nested_source and nested_source[key] != expected:
                raise ValueError(f"nested evidence source {key} mismatch")

    if verdict.kind in {"annual", "candidate"}:
        if not verdict.host or not valid_host(verdict.host):
            raise ValueError("a syntactically valid complete host is required")
        normalized = normalize_host(verdict.host)
        for key in ("host", "hostname"):
            if key in evidence and normalize_host(str(evidence[key])) != normalized:
                raise ValueError("evidence host is not bound to the verdict host")
    if verdict.kind == "annual":
        if not verdict.years:
            raise ValueError("annual verdict requires at least one year")
        if "years" in evidence:
            try:
                evidence_years = set(evidence["years"])
            except TypeError as error:
                raise ValueError("evidence years must be iterable") from error
            if evidence_years != set(verdict.years):
                raise ValueError("evidence years are not bound to the verdict years")
        if "year" in evidence and evidence["year"] not in verdict.years:
            raise ValueError("evidence year is not bound to the verdict year")
    if any(type(year) is not int or year < 1 or year > 9999 for year in verdict.years):
        raise ValueError("years must contain calendar years")
    if len(set(verdict.years)) != len(verdict.years):
        raise ValueError("years must be unique")


def _evidence_ref(verdict: Verdict, host: str | None) -> str:
    return stable_id(
        {
            "verdict": asdict(verdict),
            "normalized_host": host,
            "kind": "exclusion" if verdict.kind == "exclude" else verdict.kind,
        }
    )


class Ledger:
    """The sole business writer. No connection is shared between operations."""

    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(str(self.db_path), timeout=30.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=30000")
        connection.execute("PRAGMA foreign_keys=ON")
        connection.executescript(_SCHEMA)
        connection.execute(
            "INSERT OR IGNORE INTO metadata(key, value) VALUES ('model_digest', ?)",
            (model_digest(),),
        )
        connection.commit()
        return connection

    def apply(
        self,
        verdict: Verdict,
        request_id: str,
        published_at: str,
        revision: int = 1,
        fail_at: str | None = None,
    ) -> CommitResult:
        if not isinstance(request_id, str) or not request_id:
            raise ValueError("request_id must be nonempty")
        if not isinstance(published_at, str) or not published_at:
            raise ValueError("published_at must be nonempty")
        if type(revision) is not int or revision < 1:
            raise ValueError("revision must be a positive integer")
        if fail_at not in {None, "before_commit", "after_commit", "before_feedback"}:
            raise ValueError("unknown fail_at injection point")
        digest = request_digest(verdict, published_at, revision)
        connection = self._connect()
        try:
            connection.execute("BEGIN IMMEDIATE")
            previous = connection.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            if previous is not None:
                if previous["input_digest"] != digest:
                    raise ValueError("request_id was already used for a different input")
                if not previous["feedback_persisted"]:
                    connection.execute(
                        "UPDATE requests SET feedback_persisted = 1 WHERE request_id = ?",
                        (request_id,),
                    )
                    connection.commit()
                return _restore_result(previous)

            _validate_binding(verdict)
            kind = "exclusion" if verdict.kind == "exclude" else verdict.kind
            host = normalize_host(verdict.host) if verdict.host else None
            if kind == "exclusion" and host is not None:
                host = host.strip()
            evidence_ref = _evidence_ref(verdict, host)
            state = verdict.evidence.get("state", "current")
            if verdict.evidence.get("isolated") is True:
                state = "isolated"
            if state not in {"current", "isolated"}:
                raise ValueError("evidence state must be current or isolated")
            cursor = connection.execute(
                """
                INSERT OR IGNORE INTO evidence(
                    evidence_ref, verdict_id, first_request_id, kind, raw, host,
                    years_json, scope, missing_json, reason, normalization_json,
                    source_json, location_json, evidence_json, evidence_version,
                    source_file, channel, extraction_method, state, revision, observed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    evidence_ref,
                    verdict.id,
                    request_id,
                    kind,
                    verdict.raw,
                    host,
                    canonical_json(list(verdict.years)),
                    verdict.scope,
                    canonical_json(list(verdict.missing)),
                    verdict.reason,
                    canonical_json(verdict.normalization),
                    canonical_json(asdict(verdict.source)),
                    canonical_json(verdict.location),
                    canonical_json(verdict.evidence),
                    verdict.source.version,
                    _source_file(verdict),
                    verdict.source.channel,
                    verdict.source.extraction_method,
                    state,
                    revision,
                    published_at,
                ),
            )
            evidence_added = cursor.rowcount == 1
            added: list[tuple[str, int]] = []
            covered: list[tuple[str, int]] = []
            earned = Decimal("0")

            if kind == "annual":
                assert host is not None
                for year in sorted(verdict.years):
                    existing = connection.execute(
                        "SELECT * FROM annual WHERE host = ? AND year = ?", (host, year)
                    ).fetchone()
                    if existing is None:
                        weight = weight_for_host(host)
                        connection.execute(
                            """
                            INSERT INTO annual(
                                host, year, ledger, first_published_at, first_revision,
                                original_weight, original_eed, attribution,
                                original_evidence_ref, current_evidence_ref,
                                evidence_version, model_digest, state, first_request_id
                            ) VALUES (?, ?, 'A', ?, ?, ?, ?, ?, ?, ?, ?, ?, 'current', ?)
                            """,
                            (
                                host,
                                year,
                                published_at,
                                revision,
                                format(weight, "f"),
                                format(weight, "f"),
                                verdict.source.id,
                                evidence_ref,
                                evidence_ref,
                                verdict.source.version,
                                model_digest(),
                                request_id,
                            ),
                        )
                        relation = "first"
                        added.append((host, year))
                        earned += weight
                    else:
                        relation = "supporting"
                        if existing["current_evidence_ref"] != evidence_ref:
                            relation = "replacement"
                        connection.execute(
                            """
                            UPDATE annual
                            SET current_evidence_ref = ?, evidence_version = ?
                            WHERE host = ? AND year = ?
                            """,
                            (evidence_ref, verdict.source.version, host, year),
                        )
                        covered.append((host, year))
                    connection.execute(
                        """
                        INSERT OR IGNORE INTO annual_evidence(host, year, evidence_ref, relation)
                        VALUES (?, ?, ?, ?)
                        """,
                        (host, year, evidence_ref, relation),
                    )
                status = "accepted" if added else "covered"
            else:
                status = "candidate" if kind == "candidate" else "excluded"

            result = CommitResult(
                request_id=request_id,
                verdict_id=verdict.id,
                status=status,
                revision=revision,
                added=tuple(added),
                covered=tuple(covered),
                eed=earned,
                detail={
                    "evidence_ref": evidence_ref,
                    "evidence_added": evidence_added,
                    "evidence_version": verdict.source.version,
                    "model_digest": model_digest(),
                },
            )
            feedback = 0 if fail_at in {"after_commit", "before_feedback"} else 1
            connection.execute(
                """
                INSERT INTO requests(
                    request_id, input_digest, verdict_id, revision,
                    result_json, feedback_persisted
                ) VALUES (?, ?, ?, ?, ?, ?)
                """,
                (request_id, digest, verdict.id, revision, _result_json(result), feedback),
            )
            if fail_at == "before_commit":
                raise FaultInjected("injected failure before commit")
            connection.commit()
            if fail_at == "after_commit":
                raise FaultInjected("injected failure after durable commit")
            if fail_at == "before_feedback":
                raise FaultInjected("injected failure before feedback")
            return result
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def load_baseline(self, host_years: Iterable[Any], version: str) -> dict[str, Any]:
        """Idempotently import frozen B, or explicitly attributed historical A rows."""
        if not isinstance(version, str) or not version:
            raise ValueError("baseline version must be nonempty")
        records = list(host_years)
        connection = self._connect()
        loaded = 0
        covered = 0
        try:
            connection.execute("BEGIN IMMEDIATE")
            for item in records:
                record = self._baseline_record(item, version)
                host = record["host"]
                year = record["year"]
                evidence_ref = stable_id(
                    "baseline",
                    version,
                    {
                        **record,
                        "weight": format(record["weight"], "f"),
                        "eed": format(record["eed"], "f"),
                    },
                )
                source = {
                    "id": record["source_id"],
                    "sha256": record.get("source_sha256", ""),
                    "version": version,
                    "kind": "baseline",
                    "channel": "ordinary",
                    "origin_url": None,
                    "custodian": record.get("attribution"),
                    "license": None,
                    "extraction_method": "frozen_baseline",
                    "metadata": {"baseline_version": version},
                }
                connection.execute(
                    """
                    INSERT OR IGNORE INTO evidence(
                        evidence_ref, verdict_id, first_request_id, kind, raw, host,
                        years_json, scope, missing_json, reason, normalization_json,
                        source_json, location_json, evidence_json, evidence_version,
                        source_file, channel, extraction_method, state, revision, observed_at
                    ) VALUES (?, ?, ?, 'annual', ?, ?, ?, NULL, '[]', NULL, '{}', ?, ?, '{}', ?, ?, 'ordinary', 'frozen_baseline', ?, ?, ?)
                    """,
                    (
                        evidence_ref,
                        f"baseline:{version}:{host}:{year}",
                        f"baseline:{version}",
                        host,
                        host,
                        canonical_json([year]),
                        canonical_json(source),
                        canonical_json(record["location"]),
                        version,
                        record["source_file"],
                        record["state"],
                        record["revision"],
                        record["published_at"],
                    ),
                )
                existing = connection.execute(
                    "SELECT ledger FROM annual WHERE host = ? AND year = ?", (host, year)
                ).fetchone()
                if existing is not None:
                    covered += 1
                    connection.execute(
                        "INSERT OR IGNORE INTO annual_evidence VALUES (?, ?, ?, 'baseline')",
                        (host, year, evidence_ref),
                    )
                    continue
                connection.execute(
                    """
                    INSERT INTO annual(
                        host, year, ledger, first_published_at, first_revision,
                        original_weight, original_eed, attribution,
                        original_evidence_ref, current_evidence_ref,
                        evidence_version, model_digest, state, first_request_id
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        host,
                        year,
                        record["ledger"],
                        record["published_at"],
                        record["revision"],
                        format(record["weight"], "f"),
                        format(record["eed"], "f"),
                        record["attribution"],
                        evidence_ref,
                        evidence_ref,
                        version,
                        record.get("model_digest", model_digest()),
                        record["state"],
                        f"baseline:{version}",
                    ),
                )
                connection.execute(
                    "INSERT INTO annual_evidence VALUES (?, ?, ?, 'baseline')",
                    (host, year, evidence_ref),
                )
                loaded += 1
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()
        return {"version": version, "loaded": loaded, "covered": covered}

    @staticmethod
    def _baseline_record(item: Any, version: str) -> dict[str, Any]:
        if isinstance(item, Mapping):
            raw = dict(item)
        else:
            try:
                values = tuple(item)
            except TypeError as error:
                raise ValueError("baseline entries must be mappings or (host, year)") from error
            if len(values) == 2:
                raw = {"host": values[0], "year": values[1]}
            elif len(values) == 3:
                raw = {"host": values[0], "year": values[1], "state": values[2]}
            else:
                raise ValueError("baseline tuples must contain host, year, and optional state")
        host = normalize_host(raw.get("host", ""))
        year = raw.get("year")
        if not valid_host(host) or type(year) is not int or not 1 <= year <= 9999:
            raise ValueError("invalid baseline host-year")
        state = raw.get("state", "isolated" if raw.get("isolated") else "current")
        if state not in {"current", "isolated"}:
            raise ValueError("baseline state must be current or isolated")
        ledger = raw.get("ledger", "B")
        if ledger not in {"A", "B"}:
            raise ValueError("baseline ledger must be A or B")
        weight = _decimal(raw.get("weight", "0"), "baseline weight")
        eed = _decimal(raw.get("eed", weight if ledger == "A" else "0"), "baseline EED")
        revision = raw.get("revision", 0)
        if type(revision) is not int or revision < 0:
            raise ValueError("baseline revision must be a nonnegative integer")
        source_id = raw.get("source_id", f"baseline:{version}")
        return {
            **raw,
            "host": host,
            "year": year,
            "state": state,
            "ledger": ledger,
            "weight": weight,
            "eed": eed,
            "revision": revision,
            "published_at": raw.get("published_at", "baseline"),
            "attribution": raw.get("attribution", source_id),
            "source_id": source_id,
            "source_file": raw.get("source_file", source_id),
            "location": raw.get("location", {"baseline_version": version}),
        }
