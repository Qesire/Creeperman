"""Offline discovery -> Agent task -> QA -> existing source intake rehearsal.

The candidate and labels are explicit public synthetic fixtures. This script
does not invoke a model or treat a scripted handoff as autonomous discovery.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import json
from pathlib import Path
import socket
import tempfile
from unittest.mock import patch
import urllib.request

from creeperman.core import canonical
from creeperman.parser_factory import tasks, workbench
from creeperman.source_frontier import Frontier
from creeperman.source_pages import PageFrontier, SCHEMA as PAGE_SCHEMA
from creeperman.source_queue import SourceQueue

FIXTURE = Path(__file__).resolve().parent / "catalog.example.org"


def rehearse():
    network_attempts = []

    def forbidden(*args, **kwargs):
        network_attempts.append(True)
        raise AssertionError("Agent task rehearsal attempted a network request")

    spec = json.loads((FIXTURE / "download-list.json").read_bytes())
    manifest = FIXTURE / "corpus.json"
    corpus = json.loads(manifest.read_bytes())
    training = [case for case in corpus["cases"] if case["split"] == "train"]
    with tempfile.TemporaryDirectory(prefix="creeperman-agent-handoff-") as temporary:
        root = Path(temporary)
        database = root / "sources.sqlite"
        with patch.object(socket.socket, "connect", forbidden), patch.object(urllib.request, "urlopen", forbidden):
            with closing(Frontier(database)) as frontier:
                first = training[0]
                with frontier.db:
                    document = frontier.import_document_bytes((FIXTURE / first["input"]).read_bytes(),
                        "html", first["source_url"], "synthetic-parser-agent-handoff")
                assert tasks.list_tasks(frontier) == []
                task = tasks.request(frontier, {"schema": tasks.REQUEST_SCHEMA,
                    "scope": {key: spec[key] for key in ("host", "page_type", "path_prefix")},
                    "goal": {"purpose": "Assess extraction of this explicit historical archive file inventory",
                             "requested_fields": ["url", "title", "temporalCoverage"]},
                    "documents": [document],
                    "evidence": {"reason": "Synthetic source-object task; existing extraction is context, not labels"}})
                with frontier.db:
                    for case in training[1:]:
                        frontier.import_document_bytes((FIXTURE / case["input"]).read_bytes(),
                            "html", case["source_url"], "synthetic-parser-agent-handoff")
                task = tasks.get_task(frontier, task["id"])
                assert len(task["documents"]) == len(training)
                packet = workbench.prepare_task(frontier, task, root / "agent-task.json")
                # The independently authored public labels already exist for
                # this rehearsal. A real task must obtain its own valid labels.
                checked = workbench.training_check(spec, manifest)
                built = workbench.compile_rule(spec, manifest, root / "builds")
                assert checked["passed"] and built["compiled"]
                adopted = tasks.adopt(frontier, task["id"], spec, built["receipt"], limit=1)
                pages = PageFrontier(frontier)
                pages.init({"schema": PAGE_SCHEMA, "scopes": [], "discover_sources": False})
                cycles = 0
                while adopted["state"] == "adopting":
                    page_report = pages.reuse_local(max_local_pages=1)
                    assert page_report["attempted_this_run"] == 0
                    adopted = tasks.adopt(frontier, task["id"], spec, built["receipt"], limit=1)
                    cycles += 1
                    assert cycles < 10
                with closing(SourceQueue(root / "consumer", database)) as queue:
                    intake = queue.intake()
                    jobs = [json.loads(row[0]) for row in queue.db.execute("SELECT task FROM source_jobs")]
                    formats = sorted({job["format"] for job in jobs})
                    claimed = queue.claim("synthetic-agent-handoff-worker", 8, formats,
                        "agent-task-rehearsal")["items"] if formats else []
                    assert intake["enqueued"] > 0 and claimed
                    assert all(item["task"]["source_semantics"]["historical_year_verified"] is False for item in claimed)
                    assert tasks.adopt(frontier, task["id"], spec, built["receipt"], limit=1) == adopted
                    repeated = queue.intake()
                    assert repeated["enqueued"] == 0
                result = {"schema": "parser-agent-discovery-rehearsal-v1", "corpus_kind": "synthetic_fixture",
                    "task_id": task["id"], "task_kind": task["kind"], "task_samples": len(task["documents"]),
                    "packet": {key: value for key, value in packet.items() if key not in ("packet", "out")},
                    "training_check": {key: checked[key] for key in ("schema", "passed", "exact_cases", "total_cases")},
                    "release_qa": {"passed": built["receipt"]["passed"], "counts": built["receipt"]["counts"]},
                    "adoption": adopted, "pages_replay_cycles": cycles,
                    "source_intake": {"enqueued": intake["enqueued"], "repeat_enqueued": repeated["enqueued"]},
                    "claimed": len(claimed), "claim_urls": [item["task"]["source_url"] for item in claimed],
                    "source_consumption_executed": False, "network_attempts": len(network_attempts),
                    "model_calls": 0, "production_state_opened": False, "net_new_eed": None,
                    "temporary_originals_and_databases_released": True}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    result = rehearse()
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_bytes(canonical(result))
    print(json.dumps({"report": str(args.out), "samples": result["task_samples"],
        "state": result["adoption"]["state"], "enqueued": result["source_intake"]["enqueued"],
        "claimed": result["claimed"], "network_attempts": result["network_attempts"]}))


if __name__ == "__main__":
    main()
