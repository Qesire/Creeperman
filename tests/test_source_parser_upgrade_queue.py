"""A synthetic zero-output source gets one capability-specific recovery job.

The selector's real-source binding is separately covered by descriptor tests.
Here constants and the old/new adapter outputs are isolated fixtures: no public
ISO content or production receipt is synthesized or downloaded.
"""
from contextlib import closing
import hashlib
import json

from creeperman import source_equivalence, source_execution, source_parser_upgrades
from creeperman.source_queue import SourceQueue
from relevance_fixtures import target_task
from test_source_queue import delivery


def test_exact_upgrade_survives_old_completion_identity_and_runs_only_once(tmp_path, monkeypatch):
    raw = b"http://fixture.example.org/directory\n"
    url = "https://fixture.example.org/zero-output.iso"
    monkeypatch.setattr(source_parser_upgrades, "HARLEY_URL", url)
    monkeypatch.setattr(source_parser_upgrades, "HARLEY_BYTES", len(raw))
    monkeypatch.setattr(source_parser_upgrades, "HARLEY_SHA1", hashlib.sha1(raw).hexdigest())

    def old_adapter(task, path, compressed, report, **kwargs):
        report("parsing", {"iso_metadata": {"parsed_member_formats": {}, "member_parse_outcomes": {"attempted": 1, "failed": 1}}})
        yield "rejection", {"reason": "unsupported_iso_member_format", "media_member": {"member_path": "/DATA.Z;1"}}

    monkeypatch.setattr(source_execution, "_parsed", old_adapter)
    task = target_task({"source_id": "synthetic-zero-source", "source_url": url, "format": "iso9660",
        "origin_family": "synthetic-upgrade", "expected_bytes": len(raw), "checksums": {"sha1": hashlib.sha1(raw).hexdigest()},
        "acquisition_qualifiers": {}, "version": "fixture-edition"})
    with closing(SourceQueue(tmp_path)) as queue:
        old_id, _ = queue.enqueue(task)
        item, = queue.claim("node", 2, ["iso9660"], "old")["items"]
        old_manifest, cache, _ = delivery(queue, item, "node", raw)
        assert old_manifest["stats"]["observations"] == 0
        queue.complete("node", item["token"], old_manifest, cache)
        before = dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (old_id,)).fetchone())
        assert queue.intake()["parser_upgrades"]["enqueued"] == 1
        assert queue.intake()["parser_upgrades"]["enqueued"] == 0
        upgrade = queue.db.execute("SELECT * FROM source_jobs WHERE id<>?", (old_id,)).fetchone()
        upgraded_task = json.loads(upgrade["task"])
        assert upgraded_task["previous_job_id"] == old_id
        assert upgraded_task["operation_id"] == source_parser_upgrades.OPERATION_ID
        assert upgraded_task["input"] == old_manifest["input"]
        old_reply = queue.claim("old-node", 1, ["iso9660", "winhelp"], "old-capability")
        assert old_reply["items"] == [] and old_reply["claim_state"] == "parser_capability_wait"

        def new_adapter(task, path, compressed, report, **kwargs):
            with open(path, "rb") as stream:
                yield from source_execution._member_parsed(stream, {**task, "format": "urls"}, report)
        monkeypatch.setattr(source_execution, "_parsed", new_adapter)
        new_item, = queue.claim("node", 2, ["iso9660", "winhelp", "installshield-v3"], "new-capability",
                                parser_view=source_equivalence.parser_view(), parser_code=source_equivalence.parser_code())["items"]
        assert new_item["id"] == upgrade["id"]
        new_manifest, new_cache, _ = delivery(queue, new_item, "node", raw)
        assert new_manifest["stats"]["observations"] == 1
        assert queue.complete("node", new_item["token"], new_manifest, new_cache)["status"] == "committed"
        assert queue.intake()["parser_upgrades"]["enqueued"] == 0
        assert queue.claim("node", 2, ["iso9660", "winhelp", "installshield-v3"], "after-completion")["items"] == []
        assert dict(queue.db.execute("SELECT * FROM source_jobs WHERE id=?", (old_id,)).fetchone()) == before
        assert queue.db.execute("SELECT count(*) FROM source_jobs").fetchone()[0] == 2
        assert queue.db.execute("SELECT count(*) FROM source_leases WHERE job=?", (upgrade["id"],)).fetchone()[0] == 1
        assert queue.enqueue({**upgraded_task, "version": "new-catalog-description"}) == (upgrade["id"], False)
