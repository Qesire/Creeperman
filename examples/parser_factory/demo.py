"""Offline rule-factory rehearsal using explicitly synthetic public fixtures.

Temporary snapshots and databases are released after the run. Only the small
engineering report requested by --out remains. No production state is opened.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import shutil
import socket
import tempfile
import time
from unittest.mock import patch
import urllib.request

from creeperman.core import canonical
from creeperman.parser_factory import runtime, store, workbench
from creeperman.source_frontier import Frontier

FIXTURE = Path(__file__).resolve().parent / "catalog.example.org"


def rehearse():
    started = time.perf_counter()
    network_attempts = []

    def forbidden(*args, **kwargs):
        network_attempts.append(True)
        raise RuntimeError("offline rehearsal attempted a network connection")

    with tempfile.TemporaryDirectory(prefix="creeperman-parser-factory-") as scratch:
        root = Path(scratch)
        corpus_dir = root / "labeled-fixtures"
        shutil.copytree(FIXTURE, corpus_dir)
        corpus_path = corpus_dir / "corpus.json"
        rule = json.loads((corpus_dir / "download-list.json").read_bytes())
        corpus = json.loads(corpus_path.read_bytes())
        training = next(case for case in corpus["cases"] if case["id"] == "train_dom")
        original = (corpus_dir / training["input"]).read_bytes()
        # The sole mutation renames the item attribute. The independently
        # written values and DOM positions in the existing label stay valid.
        changed = original.replace(b"data-record=", b"data-entry=")
        with patch.object(socket.socket, "connect", forbidden), patch.object(urllib.request, "urlopen", forbidden):
            packet = workbench.prepare(corpus_path, root / "training-packet.json")
            first = workbench.compile_rule(rule, corpus_path, root / "builds")
            assert first["compiled"]
            with closing(Frontier(root / "sources.sqlite")) as frontier:
                adopted = store.install(frontier, rule, first["receipt"])
                with frontier.db:
                    old_doc = frontier.import_document_bytes(original, "html", training["source_url"], "synthetic-parser-factory")
                    new_doc = frontier.import_document_bytes(changed, "html", training["source_url"], "synthetic-parser-factory")
                    frontier.import_document_bytes(changed, "html", training["source_url"], "synthetic-parser-factory")
                failure = store.summary(frontier)
                issues = store.repairs(frontier)
                assert failure["status_counts"] == {"ok": 1, "failed_contract": 1}
                assert len(issues) == 1 and issues[0]["occurrences"] == 1
                repair_packet = workbench.prepare_repair(frontier, rule["id"], root / "repair-packet.json")
                assert repair_packet["retained"] == 2 and repair_packet["evaluation_ready"] is False
                (corpus_dir / "fixtures/repair-layout.html").write_bytes(changed)
                corpus["cases"].append({**training, "id": "repair-layout", "group": "reviewed-repair-layout",
                    "input": "fixtures/repair-layout.html"})
                corpus_path.write_bytes(canonical(corpus))
                revised = deepcopy(rule)
                revised["version"] = "2"
                revised["channels"][-1]["items"] = "//article[@data-record or @data-entry]"
                second = workbench.compile_rule(revised, corpus_path, root / "builds")
                assert second["compiled"]
                update = store.install(frontier, revised, second["receipt"])
                replay = store.project_changes(frontier)
                rows = frontier.db.execute("SELECT status FROM parser_factory_document_runs WHERE revision=?",
                                           (second["receipt"]["revision"],)).fetchall()
                assert len(rows) == 2 and all(row[0] == "ok" for row in rows)
                assert not replay["more"] and update["queued_documents"] == 2
                reverted = store.rollback(frontier, rule["id"], first["receipt"]["revision"])
                assert reverted["activated"]
                store.install(frontier, revised, second["receipt"])
                final = store.summary(frontier)
                assert final["active_rules"][0]["version"] == "2" and final["open_repairs"] == 0
                assert old_doc != new_doc and not network_attempts
                # Keep content identities and measured outcomes, not temporary
                # filesystem paths, original HTML or private production data.
                result = {"schema": "parser-factory-rehearsal-v1", "corpus_kind": "synthetic_fixture",
                    "engine_version": runtime.ENGINE_VERSION,
                    "initial_qa": first["receipt"], "repaired_qa": second["receipt"],
                    "training_packet": {k: v for k, v in packet.items() if k != "packet"},
                    "repair_packet": {k: v for k, v in repair_packet.items() if k != "packet"},
                    "initial_adoption": adopted, "drift": {"unique_repairs": len(issues),
                        "duplicate_page_occurrences": issues[0]["occurrences"], "status_counts": failure["status_counts"]},
                    "updated_adoption": update, "replay": replay, "rollback_executed": reverted["activated"],
                    "final_active_version": final["active_rules"][0]["version"],
                    "final_open_repairs": final["open_repairs"], "network_attempts": len(network_attempts),
                    "production_state_opened": False, "net_new_eed": None,
                    "elapsed_seconds": time.perf_counter() - started}
    result["temporary_originals_and_databases_released"] = True
    repo = Path(__file__).resolve().parents[2]
    paths = [Path("src/creeperman/parser_factory") / name for name in ("runtime.py", "store.py", "workbench.py")]
    paths += [Path("src/creeperman/source_frontier.py"), Path("src/creeperman/source_pages.py")]
    result["implementation_sha256"] = {str(path): hashlib.sha256((repo / path).read_bytes()).hexdigest() for path in paths}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    result = rehearse()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_bytes(canonical(result))
    print(json.dumps({"report": str(args.out), "initial_qa": result["initial_qa"]["counts"],
        "repair_qa": result["repaired_qa"]["counts"], "replayed": result["replay"]["projected"],
        "network_attempts": result["network_attempts"], "rollback_executed": result["rollback_executed"]}))


if __name__ == "__main__":
    main()
