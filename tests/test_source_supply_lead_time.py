"""Lead times come from existing selection, network, and Hub receipts."""
from contextlib import closing
import hashlib
import time

from creeperman.core import canonical
from creeperman.source_frontier import Frontier
from creeperman.source_performance import report
from creeperman.source_queue import SourceQueue
from creeperman.source_supply_planner import refill

from test_source_supply_planner import finish, initialized


def test_lead_time_measures_linked_job_and_exposes_censoring(tmp_path):
    frontier_path, queue_state = tmp_path / "source.sqlite", tmp_path / "hub"
    original = b"retained fixture bytes"

    def catalog(url):
        if "/advancedsearch.php?" in url:
            data = {"response": {"numFound": 1, "docs": [{"identifier": "fixture-lead-time-directory",
                "title": "Northlake Internet Directory (1996 Edition)", "date": "1996"}]}}
        else:
            assert url == "https://archive.org/metadata/fixture-lead-time-directory"
            data = {"metadata": {"identifier": "fixture-lead-time-directory",
                "title": "Northlake Internet Directory (1996 Edition)", "date": "1996"},
                "files": [{"name": "directory.iso", "format": "ISO Image", "source": "original",
                           "size": str(len(original)), "sha1": hashlib.sha1(original).hexdigest()}]}
        return 200, {}, canonical(data)

    def measure(now=None):
        return report(frontier_path, queue_state, inspect_supply=False, inspect_lead_time=True,
                      now=now)["supply_lead_time"]

    with closing(Frontier(frontier_path)) as frontier, closing(SourceQueue(queue_state, frontier_path)) as queue:
        initialized(frontier)
        chosen = refill(frontier, ["ia"])
        assert measure()["operations"][0]["state"] == "downstream_attribution_unobserved"
        finish(frontier, catalog)
        finish(frontier, catalog)
        assert queue.intake()["enqueued"] == 1
        before_claim = time.time()
        assert measure(before_claim)["operations"][0]["jobs"][0]["state"] == "claim_right_censored"
        item, = queue.claim("worker", 1, ["iso9660"], "lead-time")["items"]
        before_acquisition = time.time()
        assert measure(before_acquisition)["operations"][0]["jobs"][0]["state"] == "acquisition_right_censored"
        ref = {"sha256": hashlib.sha256(original).hexdigest(), "bytes": len(original)}
        cache = tmp_path / "directory.iso"
        cache.write_bytes(original)
        queue.acquired("worker", item["token"], ref, {**ref, "path": str(cache), "worker": "worker"})

        completed = measure()
        assert completed["partial"]
        operation, = completed["operations"]
        observed, = operation["jobs"]
        assert operation["operation_id"] == chosen["operation_id"]
        assert operation["ready_at_choice"] < operation["ready_floor"]
        assert observed["job_id"] == item["id"]
        assert observed["state"] == "observed"
        assert 0 <= observed["chosen_to_admission_seconds"] <= observed["chosen_to_first_claim_seconds"]
        assert observed["chosen_to_first_claim_seconds"] <= observed["chosen_to_acquisition_receipt_seconds"]
        assert measure(before_claim)["operations"][0]["jobs"][0]["state"] == "claim_right_censored"
