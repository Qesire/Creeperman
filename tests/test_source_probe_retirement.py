"""Retiring discovery probes releases only their own abandoned byte caches."""
from contextlib import closing
import json

from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman import source_scope_probe as probe


def test_retirement_keeps_qualified_evidence_and_does_not_touch_other_caches(tmp_path):
    root = tmp_path / "old-probe-cache"
    with closing(Frontier(tmp_path / "sources.sqlite")) as frontier:
        probe.initialize(frontier.db)
        receipts = {}
        with frontier.db:
            for identity, state in (("a" * 64, "waiting"), ("b" * 64, "qualified")):
                receipt = canonical({"state_at_read": state, "evidence": {"locator": "record:1"},
                                     "bytes_read": 15, "qualified_new_eed": None}).decode()
                receipts[identity] = receipt
                frontier.db.execute("INSERT INTO source_scope_probes VALUES(?,?,?,?,?,?,?,?,?)",
                    (identity, "candidate-" + identity, "version-1", "{}", state, 0, receipt, 0, 0))
                directory = root / identity
                directory.mkdir(parents=True)
                (directory / "range.sqlite").write_bytes(b"synthetic cache")
        unknown = root / ("c" * 64)
        unknown.mkdir()
        (unknown / "unowned").write_bytes(b"do not delete")
        consumer = tmp_path / "consumer-cache" / ("a" * 64)
        consumer.mkdir(parents=True)
        (consumer / "range.sqlite").write_bytes(b"active consumer")

        result = probe.retire_automatic(frontier, root, now=100)
        assert result["superseded"] == 1
        assert result["released_bytes"] == 2 * len(b"synthetic cache")
        assert result["release_failures"] == []
        rows = {row["id"]: dict(row) for row in frontier.db.execute("SELECT * FROM source_scope_probes")}
        assert rows["a" * 64]["state"] == "superseded"
        assert rows["b" * 64]["state"] == "qualified"
        assert {key: row["receipt"] for key, row in rows.items()} == receipts
        assert not (root / ("a" * 64)).exists() and not (root / ("b" * 64)).exists()
        assert (unknown / "unowned").read_bytes() == b"do not delete"
        assert (consumer / "range.sqlite").read_bytes() == b"active consumer"
        again = probe.retire_automatic(frontier, root, now=200)
        assert again["superseded"] == again["released_bytes"] == 0
        saved = json.loads(frontier.db.execute("SELECT value FROM settings WHERE key=?",
            ("source-scope-probe-retirement",)).fetchone()[0])
        assert saved["replacement"] == "source_consumer_content_inspection"
