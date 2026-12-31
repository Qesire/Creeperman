from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3
import tempfile
from contextlib import closing
from dataclasses import dataclass, field
from datetime import date, datetime
from enum import Enum
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable, Iterable, Mapping

from .model import canonical_json, stable_id

BACKUP_SCHEMA = "creeperman.operations.backup.v1"


class OperationsError(ValueError):
    pass


class SafetyStopError(RuntimeError):
    pass


@dataclass(frozen=True)
class RoleSpec:
    entrypoint: str
    dependencies: tuple[str, ...]
    permissions: tuple[str, ...]
    protocol: str
    capabilities: tuple[str, ...]

    def __post_init__(self):
        for name in ("dependencies", "permissions", "capabilities"):
            value = getattr(self, name)
            if isinstance(value, list):
                object.__setattr__(self, name, tuple(value))


@dataclass(frozen=True)
class BuildManifest:
    version: str
    build_hash: str
    built_at: str
    tested_at: str
    roles: Mapping[str, RoleSpec]

    def __post_init__(self):
        if isinstance(self.roles, Mapping):
            object.__setattr__(self, "roles", MappingProxyType(dict(self.roles)))

    @property
    def identity(self) -> str:
        return f"{self.version}@{self.build_hash}"

    @property
    def entrypoints(self) -> Mapping[str, str]:
        return {name: role.entrypoint for name, role in self.roles.items()}

    @property
    def dependencies(self) -> Mapping[str, tuple[str, ...]]:
        return {name: role.dependencies for name, role in self.roles.items()}

    @property
    def permissions(self) -> Mapping[str, tuple[str, ...]]:
        return {name: role.permissions for name, role in self.roles.items()}

    @property
    def protocols(self) -> Mapping[str, str]:
        return {name: role.protocol for name, role in self.roles.items()}

    @property
    def capabilities(self) -> Mapping[str, tuple[str, ...]]:
        return {name: role.capabilities for name, role in self.roles.items()}

    def validate(
        self,
        *,
        available_capabilities: Iterable[str] = (),
        entrypoint_checker: Callable[[str, str], None] | None = None,
    ) -> None:
        _text(self.version, "version")
        if re.fullmatch(r"[0-9a-f]{64}", self.build_hash) is None:
            raise OperationsError("build_hash must be 64 lowercase hexadecimal characters")
        built_at = _timestamp(self.built_at, "built_at")
        tested_at = _timestamp(self.tested_at, "tested_at")
        if tested_at < built_at:
            raise OperationsError("tested_at cannot precede built_at")
        if not isinstance(self.roles, Mapping) or not self.roles:
            raise OperationsError("roles must be a nonempty mapping")
        available = _string_set(available_capabilities, "available_capabilities")
        required: set[str] = set()
        for name, role in self.roles.items():
            _text(name, "role name")
            if re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]*", name) is None:
                raise OperationsError(f"invalid role name: {name}")
            if not isinstance(role, RoleSpec):
                raise OperationsError(f"role {name} must be a RoleSpec")
            if re.fullmatch(
                r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*:[A-Za-z_][A-Za-z0-9_]*",
                role.entrypoint,
            ) is None:
                raise OperationsError(f"invalid entrypoint for role {name}")
            _strings(role.dependencies, f"{name}.dependencies")
            _strings(role.permissions, f"{name}.permissions")
            if any(permission == "*" for permission in role.permissions):
                raise OperationsError(f"role {name} cannot declare wildcard permission")
            _text(role.protocol, f"{name}.protocol")
            if any(character.isspace() for character in role.protocol):
                raise OperationsError(f"invalid protocol for role {name}")
            _strings(role.capabilities, f"{name}.capabilities")
            required.update(role.capabilities)
            if entrypoint_checker is not None:
                entrypoint_checker(name, role.entrypoint)
        missing = sorted(required - available)
        if missing:
            raise OperationsError(f"missing machine capabilities: {', '.join(missing)}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "build_hash": self.build_hash,
            "built_at": self.built_at,
            "tested_at": self.tested_at,
            "roles": {
                name: {
                    "entrypoint": role.entrypoint,
                    "dependencies": list(role.dependencies),
                    "permissions": list(role.permissions),
                    "protocol": role.protocol,
                    "capabilities": list(role.capabilities),
                }
                for name, role in sorted(self.roles.items())
            },
        }


@dataclass(frozen=True)
class Migration:
    previous: BuildManifest
    current: BuildManifest
    migration_id: str
    scope: str = "isolated_drill"


@dataclass(frozen=True)
class ActivationResult:
    status: str
    version: str
    build_hash: str
    activated_at: str
    changed: bool
    migrated: bool
    migration_id: str | None = None
    scope: str = "isolated_drill"
    real_execution: bool = False

    @property
    def activated(self) -> bool:
        return self.status == "activated"


class BuildDeployment:
    def __init__(self, migrator: Callable[[Migration], None] | None = None):
        if migrator is not None and not callable(migrator):
            raise OperationsError("migrator must be callable")
        self._migrator = migrator
        self._active: BuildManifest | None = None
        self._activated_at: str | None = None
        self._history: list[ActivationResult] = []
        self._migrations: set[str] = set()

    @property
    def active_manifest(self) -> BuildManifest | None:
        return self._active

    @property
    def activation_history(self) -> tuple[ActivationResult, ...]:
        return tuple(self._history)

    def activate(
        self,
        manifest: BuildManifest,
        *,
        available_capabilities: Iterable[str],
        activation_at: str,
        entrypoint_checker: Callable[[str, str], None] | None = None,
    ) -> ActivationResult:
        if not isinstance(manifest, BuildManifest):
            raise OperationsError("manifest must be a BuildManifest")
        activated_at = _timestamp(activation_at, "activation_at")
        manifest.validate(
            available_capabilities=available_capabilities,
            entrypoint_checker=entrypoint_checker,
        )
        if activated_at < _timestamp(manifest.tested_at, "tested_at"):
            raise OperationsError("activation cannot precede build validation")
        if self._active is not None and self._active.identity == manifest.identity:
            return ActivationResult(
                status="already_active",
                version=manifest.version,
                build_hash=manifest.build_hash,
                activated_at=self._activated_at or activation_at,
                changed=False,
                migrated=False,
            )
        previous = self._active
        migration_id: str | None = None
        migrated = False
        if previous is not None:
            migration_id = stable_id("operations-migration", previous.identity, manifest.identity)
            if migration_id not in self._migrations:
                if self._migrator is not None:
                    self._migrator(Migration(previous, manifest, migration_id))
                    migrated = True
                self._migrations.add(migration_id)
        result = ActivationResult(
            status="activated",
            version=manifest.version,
            build_hash=manifest.build_hash,
            activated_at=activation_at,
            changed=previous is not None,
            migrated=migrated,
            migration_id=migration_id,
        )
        self._active = manifest
        self._activated_at = activation_at
        self._history.append(result)
        return result

    def can_dispatch(
        self,
        role: str,
        capability: str,
        *,
        peer_protocol: str,
        available_capabilities: Iterable[str],
    ) -> bool:
        if self._active is None or role not in self._active.roles:
            return False
        spec = self._active.roles[role]
        available = _string_set(available_capabilities, "available_capabilities")
        return (
            capability in spec.capabilities
            and capability in available
            and peer_protocol == spec.protocol
        )


@dataclass(frozen=True)
class OperationsRunbook:
    current_document: str
    authoritative_ledger: str
    authority: str
    manifest: BuildManifest
    recovery_condition: str
    legacy_documents: tuple[str, ...] = ()

    @property
    def run_state(self) -> str:
        return RunState.FULL_STOP.value

    @property
    def real_recovery_authorized(self) -> bool:
        return False

    def validate(self) -> None:
        _text(self.current_document, "current_document")
        _text(self.authoritative_ledger, "authoritative_ledger")
        _text(self.authority, "authority")
        _text(self.recovery_condition, "recovery_condition")
        if not isinstance(self.manifest, BuildManifest):
            raise OperationsError("manifest must be a BuildManifest")
        self.manifest.validate(
            available_capabilities={
                capability
                for role in self.manifest.roles.values()
                for capability in role.capabilities
            }
        )
        _strings(self.legacy_documents, "legacy_documents")

    def locations(self) -> dict[str, Any]:
        self.validate()
        return {
            "current_document": self.current_document,
            "authoritative_ledger": self.authoritative_ledger,
            "authority": self.authority,
            "roles": sorted(self.manifest.roles),
            "permissions": {
                role: list(spec.permissions) for role, spec in self.manifest.roles.items()
            },
            "build": self.manifest.identity,
            "run_state": self.run_state,
            "recovery_condition": self.recovery_condition,
            "real_recovery_authorized": False,
        }


class RunState(str, Enum):
    FULL_STOP = "FULL_STOP"
    PAUSE_NEW_ACCESS = "PAUSE_NEW_ACCESS"
    RECEIVE_EXISTING = "RECEIVE_EXISTING"


_ACTIONS = frozenset(
    {
        "new_access",
        "business_write",
        "authorization",
        "timer_trigger",
        "auto_restart",
        "receive_existing",
    }
)


class RunController:
    def __init__(self):
        self._state = RunState.FULL_STOP
        self._existing_deliveries: frozenset[str] = frozenset()
        self._completed = {action: 0 for action in _ACTIONS}
        self._stop_reason: str | None = None
        self._latched = False
        self._fragments: list[dict[str, str]] = []

    @property
    def state(self) -> RunState:
        return self._state

    @property
    def completed(self) -> Mapping[str, int]:
        return MappingProxyType(dict(self._completed))

    @property
    def stop_reason(self) -> str | None:
        return self._stop_reason

    @property
    def latched(self) -> bool:
        return self._latched

    @property
    def isolated_fragments(self) -> tuple[Mapping[str, str], ...]:
        return tuple(MappingProxyType(dict(item)) for item in self._fragments)

    def enter_drill(
        self,
        state: RunState | str,
        *,
        existing_deliveries: Iterable[str] = (),
        confirmed_isolated: bool = False,
    ) -> None:
        if self._latched:
            raise SafetyStopError(f"FULL_STOP is latched: {self._stop_reason}")
        if confirmed_isolated is not True:
            raise SafetyStopError("non-stop states require a confirmed isolated drill")
        try:
            target = RunState(state)
        except (TypeError, ValueError) as error:
            raise OperationsError(f"unknown run state: {state}") from error
        if target is RunState.FULL_STOP:
            raise OperationsError("use stop() to enter FULL_STOP")
        self._state = target
        self._existing_deliveries = frozenset(
            _string_set(existing_deliveries, "existing_deliveries")
        )
        self._completed = {action: 0 for action in _ACTIONS}
        self._stop_reason = None

    def simulate(self, action: str, *, delivery_id: str | None = None) -> bool:
        if action not in _ACTIONS:
            raise OperationsError(f"unknown simulated action: {action}")
        allowed = False
        if action == "receive_existing":
            allowed = (
                self._state in {RunState.PAUSE_NEW_ACCESS, RunState.RECEIVE_EXISTING}
                and delivery_id is not None
                and delivery_id in self._existing_deliveries
            )
        elif self._state is RunState.PAUSE_NEW_ACCESS:
            allowed = action in {"business_write", "timer_trigger"}
        if allowed:
            self._completed[action] += 1
        return allowed

    def stop(self, reason: str = "explicit_stop") -> None:
        _text(reason, "reason")
        self._enter_full_stop(reason, latched=False)

    def observe_second_writer(self) -> None:
        self._enter_full_stop("second_writer", latched=True)

    def observe_authoritative_ledger_mismatch(self) -> None:
        self._enter_full_stop("authoritative_ledger_mismatch", latched=True)

    def observe_legacy_dispatch(self) -> None:
        self._enter_full_stop("legacy_dispatch_revived", latched=True)

    def isolate_fragment(self, fragment_id: str, reason: str) -> Mapping[str, str]:
        _text(fragment_id, "fragment_id")
        _text(reason, "reason")
        record = {"fragment_id": fragment_id, "reason": reason, "scope": "fragment_only"}
        self._fragments.append(record)
        return MappingProxyType(dict(record))

    def _enter_full_stop(self, reason: str, *, latched: bool) -> None:
        self._state = RunState.FULL_STOP
        self._existing_deliveries = frozenset()
        self._completed = {action: 0 for action in _ACTIONS}
        self._stop_reason = reason
        self._latched = self._latched or latched


@dataclass(frozen=True)
class Liability:
    original_identity: str
    kind: str
    reference: str
    detail: Mapping[str, Any] = field(default_factory=dict)
    executable: bool = False


@dataclass(frozen=True)
class InheritedState:
    handoff_id: str
    discovery_state: Mapping[str, Any]
    annual_records: tuple[Mapping[str, Any], ...]
    historical_eed: tuple[Mapping[str, Any], ...]
    undated_hosts: tuple[Mapping[str, Any], ...]
    credentials: Mapping[str, Any] = field(repr=False)
    liabilities: tuple[Liability, ...]
    dispatch_count: int = 0
    real_execution: bool = False

    def work_origins(self) -> tuple[str, ...]:
        origins = ["discovery_policy"] if self.discovery_state else []
        origins.extend(
            f"evidence_gap:{record['host']}" for record in self.undated_hosts
        )
        return tuple(origins)


_INHERITANCE_KEYS = frozenset(
    {
        "discovery_state",
        "annual_records",
        "historical_eed",
        "undated_hosts",
        "credentials",
        "unresolved_liabilities",
    }
)
_LEGACY_EXECUTION_KEYS = frozenset(
    {
        "tasks",
        "leases",
        "retries",
        "approvals",
        "queues",
        "dispatch",
        "dispatch_order",
        "reservations",
        "old_packages",
        "inbox",
        "annual_queries",
    }
)


def inherit(snapshot: Mapping[str, Any]) -> InheritedState:
    if not isinstance(snapshot, Mapping):
        raise OperationsError("inheritance snapshot must be a mapping")
    forbidden = sorted(_LEGACY_EXECUTION_KEYS.intersection(snapshot))
    if forbidden:
        raise OperationsError(f"legacy execution state has no execution rights: {', '.join(forbidden)}")
    unknown = sorted(set(snapshot) - _INHERITANCE_KEYS)
    if unknown:
        raise OperationsError(f"unknown inheritance fields: {', '.join(unknown)}")
    discovery = snapshot.get("discovery_state", {})
    credentials = snapshot.get("credentials", {})
    if not isinstance(discovery, Mapping):
        raise OperationsError("discovery_state must be a mapping")
    if not isinstance(credentials, Mapping):
        raise OperationsError("credentials must be a mapping")
    annual = _record_tuple(snapshot.get("annual_records", ()), "annual_records")
    eed = _record_tuple(snapshot.get("historical_eed", ()), "historical_eed")
    undated = _record_tuple(snapshot.get("undated_hosts", ()), "undated_hosts")
    for record in annual:
        _text(record.get("host"), "annual_records.host")
        if type(record.get("year")) is not int:
            raise OperationsError("annual_records.year must be an integer")
    for record in undated:
        _text(record.get("host"), "undated_hosts.host")
    raw_liabilities = _record_tuple(
        snapshot.get("unresolved_liabilities", ()), "unresolved_liabilities"
    )
    liabilities = tuple(
        Liability(
            original_identity=_text(record.get("original_identity"), "original_identity"),
            kind=_text(record.get("kind"), "liability.kind"),
            reference=_text(record.get("reference"), "liability.reference"),
            detail=_freeze(record.get("detail", {})),
        )
        for record in raw_liabilities
    )
    canonical = {
        key: snapshot.get(key, {} if key in {"discovery_state", "credentials"} else [])
        for key in sorted(_INHERITANCE_KEYS)
    }
    try:
        encoded = canonical_json(canonical)
        decoded = json.loads(encoded)
        json.dumps(decoded, allow_nan=False)
    except (TypeError, ValueError) as error:
        raise OperationsError("inheritance snapshot must contain finite JSON values") from error
    return InheritedState(
        handoff_id=hashlib.sha256(encoded.encode("utf-8")).hexdigest(),
        discovery_state=_freeze(discovery),
        annual_records=tuple(_freeze(record) for record in annual),
        historical_eed=tuple(_freeze(record) for record in eed),
        undated_hosts=tuple(_freeze(record) for record in undated),
        credentials=_freeze(credentials),
        liabilities=liabilities,
    )


@dataclass(frozen=True)
class CoreSnapshot:
    revision: int | None
    member_count: int
    members_hash: str
    first_ledger_count: int
    first_ledger_hash: str
    database_hash: str

    @property
    def core_hash(self) -> str:
        return stable_id(
            "ledger-core",
            self.revision,
            self.members_hash,
            self.first_ledger_hash,
            self.database_hash,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "revision": self.revision,
            "member_count": self.member_count,
            "members_hash": self.members_hash,
            "first_ledger_count": self.first_ledger_count,
            "first_ledger_hash": self.first_ledger_hash,
            "database_hash": self.database_hash,
            "core_hash": self.core_hash,
        }


@dataclass(frozen=True)
class BackupRecord:
    day: str
    path: Path
    metadata_path: Path
    sha256: str
    size: int
    core: CoreSnapshot


@dataclass(frozen=True)
class BackupIssue:
    day: str
    kind: str
    detail: str


@dataclass(frozen=True)
class BackupAudit:
    expected_days: tuple[str, ...]
    successful_days: tuple[str, ...]
    last_success: str | None
    missing_days: tuple[str, ...]
    anomalies: tuple[BackupIssue, ...]
    evidence_gaps: tuple[BackupIssue, ...]

    @property
    def ok(self) -> bool:
        return not (self.missing_days or self.anomalies or self.evidence_gaps)

    def to_dict(self) -> dict[str, Any]:
        return {
            "expected_days": list(self.expected_days),
            "successful_days": list(self.successful_days),
            "last_success": self.last_success,
            "missing_days": list(self.missing_days),
            "anomalies": [issue.__dict__ for issue in self.anomalies],
            "evidence_gaps": [issue.__dict__ for issue in self.evidence_gaps],
            "ok": self.ok,
        }


def _revision_number(value: Any, table: str) -> int:
    try:
        if type(value) is bool:
            raise ValueError
        revision = int(value)
    except (TypeError, ValueError) as error:
        raise OperationsError(f"invalid ledger revision in {table}") from error
    if str(revision) != str(value) or revision < 0:
        raise OperationsError(f"invalid ledger revision in {table}")
    return revision


def read_core(path: str | Path, *, require_revision: bool = False) -> CoreSnapshot:
    tables = _read_sqlite(Path(path))
    revisions: set[int] = set()
    observed_revisions: list[int] = []
    members: list[str] = []
    first_ledger: list[str] = []
    annual_first_ledger: list[str] = []
    first_columns = (
        "host",
        "year",
        "first_published_at",
        "first_revision",
        "original_weight",
        "original_eed",
        "first_request_id",
    )
    for table in tables:
        name = table["name"]
        lowered = name.lower()
        columns = table["columns"]
        for row in table["rows"]:
            values = dict(zip(columns, row))
            document = canonical_json({"table": name, "columns": columns, "row": row})
            if lowered in {"annual", "annual_records", "members", "host_years", "accepted"}:
                members.append(document)
            if lowered == "annual" and all(column in values for column in first_columns):
                annual_first_ledger.append(
                    canonical_json(
                        {
                            "table": name,
                            "columns": first_columns,
                            "row": {column: values[column] for column in first_columns},
                        }
                    )
                )
            if lowered in {
                "first_ledger",
                "first_publication",
                "first_publications",
                "publications",
                "eed",
                "ledger_entries",
            }:
                first_ledger.append(document)
            if lowered == "requests" and values.get("revision") is not None:
                observed_revisions.append(_revision_number(values["revision"], name))
            if lowered == "annual" and values.get("first_revision") is not None:
                observed_revisions.append(_revision_number(values["first_revision"], name))
            if lowered not in {"meta", "metadata", "ledger_meta", "ledger_metadata", "state"}:
                continue
            revision_value: Any = None
            for key in ("revision", "ledger_revision"):
                if key in values:
                    revision_value = values[key]
                    break
            key_name = values.get("key", values.get("name"))
            if key_name in {"revision", "ledger_revision"}:
                revision_value = values.get("value")
            if revision_value is not None:
                revisions.add(_revision_number(revision_value, name))
    if len(revisions) > 1:
        raise OperationsError("conflicting authoritative ledger revisions")
    revision = next(iter(revisions)) if revisions else None
    if observed_revisions:
        observed = max(observed_revisions)
        if revision is not None and observed > revision:
            raise OperationsError("ledger rows exceed the authoritative revision")
        if revision is None:
            revision = observed
    if require_revision and revision is None:
        raise OperationsError("ledger revision evidence is missing")
    if not first_ledger:
        first_ledger = annual_first_ledger
    members.sort()
    first_ledger.sort()
    return CoreSnapshot(
        revision=revision,
        member_count=len(members),
        members_hash=stable_id(members),
        first_ledger_count=len(first_ledger),
        first_ledger_hash=stable_id(first_ledger),
        database_hash=stable_id(tables),
    )


def backup_sqlite(
    source: str | Path,
    backup_dir: str | Path,
    *,
    day: str | date,
) -> BackupRecord:
    source_path = Path(source)
    directory = Path(backup_dir)
    backup_day = _day(day)
    if not directory.is_dir():
        raise OperationsError("backup_dir must be an existing directory")
    core = read_core(source_path, require_revision=True)
    destination = directory / f"{backup_day}.sqlite3"
    metadata_path = directory / f"{backup_day}.json"
    if destination.exists() or metadata_path.exists():
        raise OperationsError(f"backup already exists for {backup_day}")
    temporary = _temporary_path(directory, f".{backup_day}.", ".sqlite3.tmp")
    destination_created = False
    try:
        with closing(_read_only(source_path)) as origin, closing(sqlite3.connect(temporary)) as target:
            origin.backup(target)
        restored_core = read_core(temporary, require_revision=True)
        if restored_core != core:
            raise OperationsError("backup core differs from the authoritative ledger")
        os.replace(temporary, destination)
        destination_created = True
        record = BackupRecord(
            day=backup_day,
            path=destination,
            metadata_path=metadata_path,
            sha256=_file_hash(destination),
            size=destination.stat().st_size,
            core=core,
        )
        _write_backup_metadata(record)
        return record
    except Exception:
        temporary.unlink(missing_ok=True)
        if destination_created:
            destination.unlink(missing_ok=True)
        raise


def restore_sqlite(
    backup: str | Path,
    destination: str | Path,
    *,
    metadata: str | Path | None = None,
) -> CoreSnapshot:
    backup_path = Path(backup)
    metadata_path = Path(metadata) if metadata is not None else backup_path.with_suffix(".json")
    record = _verify_backup(backup_path, metadata_path)
    destination_path = Path(destination)
    if destination_path.exists():
        raise OperationsError("restore destination already exists")
    if not destination_path.parent.is_dir():
        raise OperationsError("restore destination parent must exist")
    temporary = _temporary_path(destination_path.parent, f".{destination_path.name}.", ".tmp")
    try:
        with closing(_read_only(backup_path)) as origin, closing(sqlite3.connect(temporary)) as target:
            origin.backup(target)
        restored = read_core(temporary, require_revision=True)
        if restored != record.core:
            raise OperationsError("restored ledger core mismatch")
        os.replace(temporary, destination_path)
        return restored
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def audit_backups(
    backup_dir: str | Path,
    *,
    expected_days: Iterable[str | date],
) -> BackupAudit:
    directory = Path(backup_dir)
    if not directory.is_dir():
        raise OperationsError("backup_dir must be an existing directory")
    days = tuple(sorted({_day(value) for value in expected_days}))
    successful: list[str] = []
    missing: list[str] = []
    anomalies: list[BackupIssue] = []
    gaps: list[BackupIssue] = []
    for backup_day in days:
        path = directory / f"{backup_day}.sqlite3"
        metadata = directory / f"{backup_day}.json"
        if not path.exists() and not metadata.exists():
            missing.append(backup_day)
            continue
        if not path.exists() or not metadata.exists():
            absent = "metadata" if path.exists() else "database"
            gaps.append(BackupIssue(backup_day, "missing_evidence", f"{absent} is absent"))
            continue
        try:
            _verify_backup(path, metadata, expected_day=backup_day)
            successful.append(backup_day)
        except (OSError, OperationsError, sqlite3.Error, json.JSONDecodeError, UnicodeError) as error:
            anomalies.append(BackupIssue(backup_day, "invalid_backup", str(error)))
    return BackupAudit(
        expected_days=days,
        successful_days=tuple(successful),
        last_success=max(successful) if successful else None,
        missing_days=tuple(missing),
        anomalies=tuple(anomalies),
        evidence_gaps=tuple(gaps),
    )


@dataclass(frozen=True)
class RetentionObject:
    object_id: str
    kind: str
    references: tuple[str, ...] = ()
    unresolved_liabilities: tuple[str, ...] = ()
    rebuildable: bool = False
    recovery_required: bool = False


@dataclass(frozen=True)
class RetentionDecision:
    object_id: str
    releasable_candidate: bool
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class RetentionAudit:
    non_releasable: tuple[RetentionDecision, ...]
    releasable_candidates: tuple[RetentionDecision, ...]
    report_only: bool = True
    deleted: int = 0


def retention_audit(objects: Iterable[RetentionObject]) -> RetentionAudit:
    decisions: list[RetentionDecision] = []
    seen: set[str] = set()
    for item in objects:
        if not isinstance(item, RetentionObject):
            raise OperationsError("retention objects must be RetentionObject instances")
        _text(item.object_id, "object_id")
        _text(item.kind, "kind")
        if item.object_id in seen:
            raise OperationsError(f"duplicate retention object: {item.object_id}")
        seen.add(item.object_id)
        _strings(item.references, "references")
        _strings(item.unresolved_liabilities, "unresolved_liabilities")
        if type(item.rebuildable) is not bool or type(item.recovery_required) is not bool:
            raise OperationsError("rebuildable and recovery_required must be booleans")
        reasons: list[str] = []
        if item.references:
            reasons.append("necessary_references")
        if item.unresolved_liabilities:
            reasons.append("unresolved_liabilities")
        if item.recovery_required:
            reasons.append("recovery_required")
        if not item.rebuildable:
            reasons.append("not_rebuildable")
        decisions.append(
            RetentionDecision(item.object_id, not reasons, tuple(reasons))
        )
    decisions.sort(key=lambda decision: decision.object_id)
    return RetentionAudit(
        non_releasable=tuple(item for item in decisions if not item.releasable_candidate),
        releasable_candidates=tuple(item for item in decisions if item.releasable_candidate),
    )


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value or value.strip() != value:
        raise OperationsError(f"{name} must be a nonempty trimmed string")
    return value


def _timestamp(value: Any, name: str) -> datetime:
    _text(value, name)
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise OperationsError(f"{name} must be an ISO-8601 timestamp") from error
    if parsed.utcoffset() is None:
        raise OperationsError(f"{name} must include a timezone")
    return parsed


def _strings(value: Any, name: str) -> tuple[str, ...]:
    if not isinstance(value, (tuple, list)):
        raise OperationsError(f"{name} must be a tuple or list")
    result = tuple(_text(item, f"{name} item") for item in value)
    if len(set(result)) != len(result):
        raise OperationsError(f"{name} must not contain duplicates")
    return result


def _string_set(value: Iterable[str], name: str) -> frozenset[str]:
    if isinstance(value, (str, bytes)):
        raise OperationsError(f"{name} must be an iterable of strings")
    try:
        return frozenset(_text(item, f"{name} item") for item in value)
    except TypeError as error:
        raise OperationsError(f"{name} must be an iterable of strings") from error


def _record_tuple(value: Any, name: str) -> tuple[Mapping[str, Any], ...]:
    if not isinstance(value, (tuple, list)) or any(not isinstance(item, Mapping) for item in value):
        raise OperationsError(f"{name} must be an array of objects")
    return tuple(value)


def _freeze(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType({key: _freeze(item) for key, item in value.items()})
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    return value


def _day(value: str | date) -> str:
    if isinstance(value, date):
        return value.isoformat()
    _text(value, "day")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as error:
        raise OperationsError("day must be an ISO calendar date") from error
    if parsed.isoformat() != value:
        raise OperationsError("day must be an ISO calendar date")
    return value


def _read_only(path: Path) -> sqlite3.Connection:
    if not path.is_file():
        raise OperationsError(f"SQLite database does not exist: {path}")
    connection = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)
    connection.execute("PRAGMA query_only = ON")
    return connection


def _quote_table(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _sqlite_value(value: Any) -> Any:
    if isinstance(value, bytes):
        return {"blob_sha256": hashlib.sha256(value).hexdigest(), "length": len(value)}
    if isinstance(value, float) and (value != value or value in {float("inf"), float("-inf")}):
        raise OperationsError("SQLite contains a non-finite floating-point value")
    return value


def _read_sqlite(path: Path) -> list[dict[str, Any]]:
    with closing(_read_only(path)) as connection:
        integrity = connection.execute("PRAGMA integrity_check").fetchall()
        if integrity != [("ok",)]:
            raise OperationsError("SQLite integrity_check failed")
        names = [
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master "
                "WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
            )
        ]
        tables: list[dict[str, Any]] = []
        for name in names:
            quoted = _quote_table(name)
            columns = [row[1] for row in connection.execute(f"PRAGMA table_info({quoted})")]
            rows = [
                [_sqlite_value(value) for value in row]
                for row in connection.execute(f"SELECT * FROM {quoted}")
            ]
            rows.sort(key=canonical_json)
            tables.append({"name": name, "columns": columns, "rows": rows})
        return tables


def _temporary_path(directory: Path, prefix: str, suffix: str) -> Path:
    descriptor, name = tempfile.mkstemp(prefix=prefix, suffix=suffix, dir=directory)
    os.close(descriptor)
    return Path(name)


def _file_hash(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _write_backup_metadata(record: BackupRecord) -> None:
    document = {
        "schema": BACKUP_SCHEMA,
        "day": record.day,
        "file": record.path.name,
        "sha256": record.sha256,
        "size": record.size,
        "core": record.core.to_dict(),
    }
    temporary = _temporary_path(record.metadata_path.parent, f".{record.day}.", ".json.tmp")
    try:
        with temporary.open("w", encoding="utf-8", newline="\n") as destination:
            json.dump(document, destination, ensure_ascii=False, sort_keys=True, indent=2)
            destination.write("\n")
        os.replace(temporary, record.metadata_path)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def _core_from_metadata(value: Any) -> CoreSnapshot:
    if not isinstance(value, Mapping):
        raise OperationsError("backup core metadata must be an object")
    try:
        core = CoreSnapshot(
            revision=value["revision"],
            member_count=value["member_count"],
            members_hash=value["members_hash"],
            first_ledger_count=value["first_ledger_count"],
            first_ledger_hash=value["first_ledger_hash"],
            database_hash=value["database_hash"],
        )
    except KeyError as error:
        raise OperationsError(f"backup core metadata missing {error.args[0]}") from error
    if core.to_dict()["core_hash"] != value.get("core_hash"):
        raise OperationsError("backup core_hash does not match its fields")
    return core


def _verify_backup(
    path: Path,
    metadata_path: Path,
    *,
    expected_day: str | None = None,
) -> BackupRecord:
    with metadata_path.open("r", encoding="utf-8") as source:
        document = json.load(source)
    if not isinstance(document, Mapping) or document.get("schema") != BACKUP_SCHEMA:
        raise OperationsError("unsupported backup metadata schema")
    backup_day = _day(document.get("day"))
    if expected_day is not None and backup_day != expected_day:
        raise OperationsError("backup day does not match its filename")
    if document.get("file") != path.name or path.name != f"{backup_day}.sqlite3":
        raise OperationsError("backup filename does not match its metadata")
    if type(document.get("size")) is not int or document["size"] != path.stat().st_size:
        raise OperationsError("backup size mismatch")
    if document.get("sha256") != _file_hash(path):
        raise OperationsError("backup SHA-256 mismatch")
    core = _core_from_metadata(document.get("core"))
    if read_core(path, require_revision=True) != core:
        raise OperationsError("backup ledger core mismatch")
    return BackupRecord(
        day=backup_day,
        path=path,
        metadata_path=metadata_path,
        sha256=document["sha256"],
        size=document["size"],
        core=core,
    )


__all__ = [
    "ActivationResult",
    "BackupAudit",
    "BackupIssue",
    "BackupRecord",
    "BuildDeployment",
    "BuildManifest",
    "CoreSnapshot",
    "InheritedState",
    "Liability",
    "Migration",
    "OperationsError",
    "OperationsRunbook",
    "RetentionAudit",
    "RetentionDecision",
    "RetentionObject",
    "RoleSpec",
    "RunController",
    "RunState",
    "SafetyStopError",
    "audit_backups",
    "backup_sqlite",
    "inherit",
    "read_core",
    "restore_sqlite",
    "retention_audit",
]
