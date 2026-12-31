from __future__ import annotations

import builtins
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from creeperman.acceptance import MEASURED, classify
from creeperman.operations import (
    BuildDeployment,
    BuildManifest,
    OperationsError,
    OperationsRunbook,
    RetentionObject,
    RoleSpec,
    RunController,
    RunState,
    SafetyStopError,
    audit_backups,
    backup_sqlite,
    inherit,
    read_core,
    restore_sqlite,
    retention_audit,
)
from tests.support import acceptance

TIME_1 = "2026-12-31T00:00:00+00:00"
TIME_2 = "2026-12-31T01:00:00+00:00"


def make_manifest(version="1.0.0", *, writer_capabilities=("ledger.write",)):
    import hashlib

    return BuildManifest(
        version=version,
        build_hash=hashlib.sha256(version.encode("utf-8")).hexdigest(),
        built_at=TIME_1,
        tested_at=TIME_1,
        roles={
            "controller": RoleSpec(
                entrypoint="creeperman.__main__:main",
                dependencies=("python-stdlib",),
                permissions=("discovery.read", "access.authorize"),
                protocol="creeperman.control.v1",
                capabilities=("select", "read"),
            ),
            "writer": RoleSpec(
                entrypoint="creeperman.__main__:main",
                dependencies=("python-stdlib", "sqlite3"),
                permissions=("ledger.write",),
                protocol="creeperman.delivery.v1",
                capabilities=writer_capabilities,
            ),
        },
    )


def capabilities(manifest):
    return {
        capability
        for role in manifest.roles.values()
        for capability in role.capabilities
    }


def create_ledger(path: Path):
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        connection.execute(
            "CREATE TABLE annual (host TEXT NOT NULL, year INTEGER NOT NULL, evidence TEXT NOT NULL)"
        )
        connection.execute(
            "CREATE TABLE first_ledger (host TEXT NOT NULL, year INTEGER NOT NULL, eed TEXT NOT NULL)"
        )
        connection.execute("INSERT INTO metadata VALUES ('revision', '7')")
        connection.execute("INSERT INTO annual VALUES ('alpha.org', 1999, 'part:p9')")
        connection.execute("INSERT INTO first_ledger VALUES ('alpha.org', 1999, '1.25')")
        connection.commit()


class BuildManifestTests(unittest.TestCase):
    @acceptance("F07")
    def test_validates_before_activation_and_records_build_times(self):
        checked = []
        deployment = BuildDeployment()
        manifest = make_manifest()
        result = deployment.activate(
            manifest,
            available_capabilities=capabilities(manifest),
            activation_at=TIME_1,
            entrypoint_checker=lambda role, entrypoint: checked.append((role, entrypoint)),
        )
        self.assertTrue(result.activated)
        self.assertFalse(result.changed)
        self.assertFalse(result.real_execution)
        self.assertEqual("isolated_drill", result.scope)
        self.assertEqual(TIME_1, result.activated_at)
        self.assertEqual(TIME_1, manifest.built_at)
        self.assertEqual(TIME_1, manifest.tested_at)
        self.assertEqual(set(manifest.roles), {role for role, _ in checked})
        self.assertEqual(1, len(deployment.activation_history))

    @acceptance("F07")
    def test_activation_cannot_precede_build_validation(self):
        deployment = BuildDeployment()
        with self.assertRaisesRegex(OperationsError, "cannot precede"):
            deployment.activate(
                make_manifest(),
                available_capabilities={"select", "read", "ledger.write"},
                activation_at="2026-12-30T23:59:59+00:00",
            )
        self.assertIsNone(deployment.active_manifest)
        self.assertEqual((), deployment.activation_history)

    @acceptance("F07", "F11")
    def test_invalid_change_cannot_replace_the_active_build(self):
        deployment = BuildDeployment()
        original = make_manifest()
        deployment.activate(
            original,
            available_capabilities=capabilities(original),
            activation_at=TIME_1,
        )
        invalid = make_manifest("2.0.0", writer_capabilities=("missing.capability",))
        with self.assertRaisesRegex(OperationsError, "missing machine capabilities"):
            deployment.activate(
                invalid,
                available_capabilities=capabilities(original),
                activation_at=TIME_2,
            )
        self.assertIs(original, deployment.active_manifest)
        self.assertEqual(1, len(deployment.activation_history))

    @acceptance("F07")
    def test_wildcard_permission_is_rejected_before_activation(self):
        manifest = make_manifest()
        invalid = BuildManifest(
            version=manifest.version,
            build_hash=manifest.build_hash,
            built_at=manifest.built_at,
            tested_at=manifest.tested_at,
            roles={
                "writer": RoleSpec(
                    entrypoint="creeperman.__main__:main",
                    dependencies=(),
                    permissions=("*",),
                    protocol="creeperman.delivery.v1",
                    capabilities=(),
                )
            },
        )
        deployment = BuildDeployment()
        with self.assertRaisesRegex(OperationsError, "wildcard"):
            deployment.activate(
                invalid,
                available_capabilities=(),
                activation_at=TIME_1,
            )
        self.assertIsNone(deployment.active_manifest)

    @acceptance("V02")
    def test_same_build_revalidation_does_not_reactivate(self):
        deployment = BuildDeployment()
        manifest = make_manifest()
        first = deployment.activate(
            manifest,
            available_capabilities=capabilities(manifest),
            activation_at=TIME_1,
        )
        second = deployment.activate(
            manifest,
            available_capabilities=capabilities(manifest),
            activation_at=TIME_2,
        )
        self.assertEqual("activated", first.status)
        self.assertEqual("already_active", second.status)
        self.assertEqual(TIME_1, second.activated_at)
        self.assertFalse(second.changed)
        self.assertFalse(second.migrated)
        self.assertEqual(1, len(deployment.activation_history))

    @acceptance("V02")
    def test_only_actual_changes_migrate_and_repeat_is_idempotent(self):
        migrations = []
        deployment = BuildDeployment(migrator=migrations.append)
        first_manifest = make_manifest("1.0.0")
        second_manifest = make_manifest("2.0.0")
        deployment.activate(
            first_manifest,
            available_capabilities=capabilities(first_manifest),
            activation_at=TIME_1,
        )
        changed = deployment.activate(
            second_manifest,
            available_capabilities=capabilities(second_manifest),
            activation_at=TIME_2,
        )
        repeated = deployment.activate(
            second_manifest,
            available_capabilities=capabilities(second_manifest),
            activation_at="2026-12-31T02:00:00+00:00",
        )
        self.assertTrue(changed.changed)
        self.assertTrue(changed.migrated)
        self.assertEqual(1, len(migrations))
        self.assertEqual(first_manifest, migrations[0].previous)
        self.assertEqual(second_manifest, migrations[0].current)
        self.assertEqual("isolated_drill", migrations[0].scope)
        self.assertEqual(2, len(deployment.activation_history))
        self.assertEqual("already_active", repeated.status)

    @acceptance("F11")
    def test_role_protocol_and_current_capabilities_gate_dispatch(self):
        deployment = BuildDeployment()
        manifest = make_manifest()
        deployment.activate(
            manifest,
            available_capabilities=capabilities(manifest),
            activation_at=TIME_1,
        )
        self.assertTrue(
            deployment.can_dispatch(
                "writer",
                "ledger.write",
                peer_protocol="creeperman.delivery.v1",
                available_capabilities={"ledger.write"},
            )
        )
        self.assertFalse(
            deployment.can_dispatch(
                "writer",
                "ledger.write",
                peer_protocol="creeperman.delivery.v0",
                available_capabilities={"ledger.write"},
            )
        )
        self.assertFalse(
            deployment.can_dispatch(
                "writer",
                "ledger.write",
                peer_protocol="creeperman.delivery.v1",
                available_capabilities=(),
            )
        )
        self.assertFalse(
            deployment.can_dispatch(
                "controller",
                "ledger.write",
                peer_protocol="creeperman.control.v1",
                available_capabilities={"ledger.write"},
            )
        )

    @acceptance("V01", "G03")
    def test_clean_install_drill_ignores_missing_legacy_paths_and_packages(self):
        deployment = BuildDeployment()
        manifest = make_manifest()
        original_import = builtins.__import__

        def guarded_import(name, *args, **kwargs):
            if name.startswith("legacy_creeperman"):
                raise AssertionError("legacy package was imported")
            return original_import(name, *args, **kwargs)

        with tempfile.TemporaryDirectory() as temporary:
            missing_old_directory = Path(temporary) / "old-install"
            self.assertFalse(missing_old_directory.exists())
            with patch("builtins.__import__", side_effect=guarded_import):
                result = deployment.activate(
                    manifest,
                    available_capabilities=capabilities(manifest),
                    activation_at=TIME_1,
                )
        self.assertTrue(result.activated)
        self.assertFalse(result.real_execution)
        self.assertEqual("待授权", classify(MEASURED, ["passed"])[0])

    @acceptance("G01")
    def test_current_runbook_locates_boundaries_without_legacy_documents(self):
        runbook = OperationsRunbook(
            current_document="docs/implementation-plan.md#验收",
            authoritative_ledger="trial://revision/7",
            authority="explicit-recovery-authorization",
            manifest=make_manifest(),
            recovery_condition="separate explicit authorization after isolation checks",
            legacy_documents=("missing-old-runbook.md",),
        )
        locations = runbook.locations()
        self.assertEqual("FULL_STOP", locations["run_state"])
        self.assertFalse(locations["real_recovery_authorized"])
        self.assertEqual("trial://revision/7", locations["authoritative_ledger"])
        self.assertEqual(["controller", "writer"], locations["roles"])
        self.assertIn("build", locations)


class RunStateTests(unittest.TestCase):
    @acceptance("A07")
    def test_full_stop_and_limited_receive_are_isolated_drills_only(self):
        controller = RunController()
        self.assertIs(RunState.FULL_STOP, controller.state)
        for action in ("business_write", "authorization", "timer_trigger", "auto_restart"):
            self.assertFalse(controller.simulate(action))
        self.assertEqual(0, sum(controller.completed.values()))
        with self.assertRaises(SafetyStopError):
            controller.enter_drill(RunState.PAUSE_NEW_ACCESS)

        controller.enter_drill(
            RunState.PAUSE_NEW_ACCESS,
            existing_deliveries={"delivery-1"},
            confirmed_isolated=True,
        )
        self.assertFalse(controller.simulate("new_access"))
        self.assertTrue(controller.simulate("business_write"))
        self.assertTrue(controller.simulate("receive_existing", delivery_id="delivery-1"))

        controller.enter_drill(
            RunState.RECEIVE_EXISTING,
            existing_deliveries={"delivery-1"},
            confirmed_isolated=True,
        )
        self.assertFalse(controller.simulate("new_access"))
        self.assertFalse(controller.simulate("business_write"))
        self.assertFalse(controller.simulate("authorization"))
        self.assertFalse(controller.simulate("auto_restart"))
        self.assertFalse(controller.simulate("receive_existing", delivery_id="new-delivery"))
        self.assertTrue(controller.simulate("receive_existing", delivery_id="delivery-1"))

        controller.stop()
        stopped = dict(controller.completed)
        for action in ("business_write", "authorization", "timer_trigger", "auto_restart"):
            self.assertFalse(controller.simulate(action))
        self.assertEqual(stopped, controller.completed)
        self.assertEqual(0, sum(controller.completed.values()))

    @acceptance("A07")
    def test_global_integrity_faults_immediately_latch_full_stop(self):
        observations = (
            ("observe_second_writer", "second_writer"),
            ("observe_authoritative_ledger_mismatch", "authoritative_ledger_mismatch"),
            ("observe_legacy_dispatch", "legacy_dispatch_revived"),
        )
        for method_name, reason in observations:
            with self.subTest(reason=reason):
                controller = RunController()
                controller.enter_drill(
                    RunState.PAUSE_NEW_ACCESS, confirmed_isolated=True
                )
                controller.simulate("business_write")
                getattr(controller, method_name)()
                self.assertIs(RunState.FULL_STOP, controller.state)
                self.assertEqual(reason, controller.stop_reason)
                self.assertTrue(controller.latched)
                self.assertEqual(0, sum(controller.completed.values()))
                self.assertFalse(controller.simulate("business_write"))
                controller.stop()
                self.assertTrue(controller.latched)
                with self.assertRaises(SafetyStopError):
                    controller.enter_drill(
                        RunState.RECEIVE_EXISTING, confirmed_isolated=True
                    )

    @acceptance("A07")
    def test_bad_fragment_is_isolated_without_global_stop(self):
        controller = RunController()
        controller.enter_drill(RunState.PAUSE_NEW_ACCESS, confirmed_isolated=True)
        record = controller.isolate_fragment("part-9", "invalid evidence binding")
        self.assertEqual("fragment_only", record["scope"])
        self.assertIs(RunState.PAUSE_NEW_ACCESS, controller.state)
        self.assertEqual(1, len(controller.isolated_fragments))


class InheritanceTests(unittest.TestCase):
    @acceptance("V04", "G03")
    def test_only_facts_and_credentials_create_idempotent_work_origins(self):
        snapshot = {
            "discovery_state": {"seen_sources": ["catalog-1"], "next_reason": "uncovered issue"},
            "annual_records": [
                {"host": "alpha.org", "year": 1999, "first_batch": "batch-1"}
            ],
            "historical_eed": [
                {"host": "alpha.org", "year": 1999, "value": "1.25", "batch": "batch-1"}
            ],
            "undated_hosts": [
                {"host": "undated.org", "locations": ["part:p2"], "missing": ["year"]}
            ],
            "credentials": {"catalog-1": "credential-ref-1"},
        }
        first = inherit(snapshot)
        second = inherit(snapshot)
        self.assertEqual(first.handoff_id, second.handoff_id)
        self.assertEqual(0, first.dispatch_count)
        self.assertFalse(first.real_execution)
        self.assertEqual(
            ("discovery_policy", "evidence_gap:undated.org"), first.work_origins()
        )
        self.assertEqual(1999, first.annual_records[0]["year"])
        self.assertEqual("1.25", first.historical_eed[0]["value"])
        self.assertEqual("credential-ref-1", first.credentials["catalog-1"])

    @acceptance("V04")
    def test_legacy_execution_records_are_rejected_not_replayed(self):
        for key in ("tasks", "leases", "retries", "approvals", "queues", "dispatch"):
            with self.subTest(key=key):
                with self.assertRaisesRegex(OperationsError, "no execution rights"):
                    inherit({key: []})
        state = inherit({"discovery_state": {"next_reason": "new source"}})
        self.assertEqual(("discovery_policy",), state.work_origins())
        self.assertEqual(0, state.dispatch_count)

    @acceptance("V04")
    def test_unresolved_liabilities_keep_original_identity_without_execution(self):
        state = inherit(
            {
                "unresolved_liabilities": [
                    {
                        "original_identity": "worker-old-7",
                        "kind": "delivered_not_posted",
                        "reference": "receipt-9",
                        "detail": {"amount": "3.50"},
                    }
                ]
            }
        )
        liability = state.liabilities[0]
        self.assertEqual("worker-old-7", liability.original_identity)
        self.assertFalse(liability.executable)
        self.assertEqual((), state.work_origins())
        self.assertEqual(0, state.dispatch_count)


class SQLiteBackupTests(unittest.TestCase):
    @acceptance("F08")
    def test_daily_backup_restores_revision_members_and_first_ledger(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            backups = root / "backups"
            backups.mkdir()
            source = root / "source.sqlite3"
            create_ledger(source)
            original_core = read_core(source, require_revision=True)
            record = backup_sqlite(source, backups, day="2026-12-30")
            self.assertEqual(7, record.core.revision)
            self.assertEqual(1, record.core.member_count)
            self.assertEqual(1, record.core.first_ledger_count)
            with closing(sqlite3.connect(source)) as connection:
                connection.execute(
                    "INSERT INTO annual VALUES ('later.org', 2000, 'part:p10')"
                )
                connection.commit()
            restored_path = root / "restored.sqlite3"
            restored_core = restore_sqlite(record.path, restored_path)
            self.assertEqual(original_core, restored_core)
            with closing(sqlite3.connect(restored_path)) as connection:
                members = connection.execute(
                    "SELECT host, year FROM annual ORDER BY host, year"
                ).fetchall()
                first = connection.execute(
                    "SELECT host, year, eed FROM first_ledger"
                ).fetchall()
                revision = connection.execute(
                    "SELECT value FROM metadata WHERE key = 'revision'"
                ).fetchone()[0]
            self.assertEqual([("alpha.org", 1999)], members)
            self.assertEqual([("alpha.org", 1999, "1.25")], first)
            self.assertEqual("7", revision)
            with self.assertRaisesRegex(OperationsError, "already exists"):
                restore_sqlite(record.path, restored_path)

    @acceptance("F08")
    def test_embedded_annual_first_ledger_and_request_revision_are_audited(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            backups = root / "backups"
            backups.mkdir()
            source = root / "current.sqlite3"
            with closing(sqlite3.connect(source)) as connection:
                connection.executescript(
                    """
                    CREATE TABLE requests (request_id TEXT PRIMARY KEY, revision INTEGER NOT NULL);
                    CREATE TABLE annual (
                        host TEXT NOT NULL,
                        year INTEGER NOT NULL,
                        first_published_at TEXT NOT NULL,
                        first_revision INTEGER NOT NULL,
                        original_weight TEXT NOT NULL,
                        original_eed TEXT NOT NULL,
                        first_request_id TEXT NOT NULL
                    );
                    INSERT INTO requests VALUES ('request-1', 6), ('request-2', 7);
                    INSERT INTO annual VALUES (
                        'alpha.org', 1999, '2026-12-30T00:00:00Z', 7,
                        '1.25', '1.25', 'request-2'
                    );
                    """
                )
            core = read_core(source, require_revision=True)
            self.assertEqual(7, core.revision)
            self.assertEqual(1, core.member_count)
            self.assertEqual(1, core.first_ledger_count)
            record = backup_sqlite(source, backups, day="2026-12-30")
            self.assertEqual(core, record.core)

    @acceptance("F08")
    def test_audit_reports_last_success_missing_days_anomalies_and_evidence_gaps(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            backups = root / "backups"
            backups.mkdir()
            source = root / "source.sqlite3"
            create_ledger(source)
            good = backup_sqlite(source, backups, day="2026-12-28")
            corrupt = backup_sqlite(source, backups, day="2026-12-30")
            corrupt.path.write_bytes(b"corrupted")
            shutil.copyfile(good.path, backups / "2026-12-31.sqlite3")
            report = audit_backups(
                backups,
                expected_days=("2026-12-28", "2026-12-29", "2026-12-30", "2026-12-31"),
            )
            self.assertEqual(("2026-12-28",), report.successful_days)
            self.assertEqual("2026-12-28", report.last_success)
            self.assertEqual(("2026-12-29",), report.missing_days)
            self.assertEqual(["2026-12-30"], [item.day for item in report.anomalies])
            self.assertEqual(["2026-12-31"], [item.day for item in report.evidence_gaps])
            self.assertFalse(report.ok)
            self.assertFalse(report.to_dict()["ok"])


class RetentionTests(unittest.TestCase):
    @acceptance("F09")
    def test_retention_audit_never_deletes_and_separates_candidates(self):
        with tempfile.TemporaryDirectory() as temporary:
            sample = Path(temporary) / "original.txt"
            sample.write_text("evidence", encoding="utf-8")
            report = retention_audit(
                [
                    RetentionObject(str(sample), "original"),
                    RetentionObject(
                        "delivery-1",
                        "delivery",
                        references=("receipt-1",),
                        rebuildable=True,
                    ),
                    RetentionObject(
                        "delivery-2",
                        "delivery",
                        unresolved_liabilities=("original-worker-2",),
                        rebuildable=True,
                    ),
                    RetentionObject("cache-1", "cache", rebuildable=True),
                    RetentionObject(
                        "cache-2", "cache", rebuildable=True, recovery_required=True
                    ),
                ]
            )
            self.assertTrue(report.report_only)
            self.assertEqual(0, report.deleted)
            self.assertEqual(
                ["cache-1"], [item.object_id for item in report.releasable_candidates]
            )
            self.assertEqual(4, len(report.non_releasable))
            self.assertTrue(sample.exists())
            self.assertEqual("evidence", sample.read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
