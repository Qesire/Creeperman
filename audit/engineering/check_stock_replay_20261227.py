"""Paired offline trials. Stop only the feed for 35 s, keep worker and inbox running.

D140_STOCK_REVIEW points at the pinned events. D140_STOCK_RAW points at the
temporary field root holding separately verified bodies, required before disposal.
No upstream requests. Both runs use only the captured successes and their delays.
"""
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
import gzip
import json
import os
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from threading import Lock

from check_directory_field_20261227 import spans
from check_directory_refill_20261227 import Recorded, debits, execute
from check_rule_pool_20261227 import checked_body
from creeperman.d140 import directory_feed as feed
from creeperman.d140.common import database, fingerprint, require

TRACE = "f3e270f02040c59ba3557561d7a851515ba25af97bcc523a29a33c5661c0326b"
PAUSE = (46, 81)
KEYS = ("birzeit", "impress", "stanford", "gazette")


class Pool(Recorded):
    held = None
    routes = {k: k for k in KEYS}
    requests = 20
    expected_tasks = expected_batches = 9 * len(KEYS)

    def __init__(self, source, raw):
        archive = json.loads(gzip.decompress((source/"events.json.gz").read_bytes()))
        require(fingerprint(archive) == TRACE, "wrong trace")
        rows = [r for r in archive["wire"] if r["service"] in KEYS and r["status"] == 200]
        self.data, self.exclude, self.calls = {}, [], []
        self.lock, self.refused = Lock(), False
        for row in rows:
            url = row["url"]
            if url in self.data:
                require(self.data[url][0]["sha"] == row["sha"], "ambiguous response")
                continue
            body = checked_body(raw/"depth"/"raw"/row["service"]/(row["sha"]+".body"), row)
            delay = median(r["duration"] for r in rows if r["url"] == url)
            self.data[url] = row, body, delay
        self.selected = set()
        for k in KEYS:
            links = [r["url"] for r in feed.candidates(k, self.data[feed.INDEXES[k]][1])]
            keep = [u for u in links if u in self.data][:9]
            require(len(set(keep)) == 9, "incomplete sample")
            self.selected.update(keep)
            self.exclude.extend(u for u in links if u not in keep)


def window(rows, start, end):
    pairs = [(max(a["issued"], start), min(a["reported"], end)) for a in rows
             if a["reported"] > start and a["issued"] < end]
    gaps, last = [], start
    for left, right in sorted(pairs + [(end, end)]):
        if left > last:
            gaps.append(left-last)
        last = max(last, right)
    return dict(no_lease_s=round(sum(gaps), 4), max_gap_s=round(max(gaps, default=0), 4),
                lease_spans=spans(pairs) if pairs else None,
                new_claims=sum(start <= a["issued"] < end for a in rows),
                completions=sum(start < a["reported"] <= end for a in rows))


def measure(hub, capture, began):
    with database(hub.path) as db:
        rows = [dict(r) for r in db.execute("""SELECT t.provider, a.issued, a.reported, a.outcome, a.late,
            t.enqueued, json_extract(CAST(t.description AS TEXT),'$.source_url') AS url
            FROM attempts a JOIN tasks t USING(task_id) ORDER BY a.issued""")]
        cost = debits(db, capture.requests)
        cleaned = db.execute("SELECT count(*) FROM batches WHERE received IS NOT NULL AND state='CLEANED'").fetchone()[0]
    require(cost == Counter(c[0] for c in capture.calls) and not capture.refused, "wire mismatch")
    require(len(rows) == capture.expected_tasks and {a["url"] for a in rows} == capture.selected
            and all(a["outcome"] == "complete" and not a["late"] for a in rows)
            and cleaned == capture.expected_batches, "incomplete run")
    lo, hi = (began+t for t in PAUSE)
    first, last = rows[0]["issued"], max(a["reported"] for a in rows)
    require(first < lo < hi < last and not any(lo <= a["enqueued"] < hi for a in rows), "invalid pause")
    return dict(cleaned=cleaned, debits=cost, selected_sha256=fingerprint(sorted(capture.selected)),
                issued_by_provider=Counter(a["provider"] for a in rows),
                ready_at_pause=Counter(a["provider"] for a in rows if a["enqueued"] < lo <= a["issued"]),
                first_claim_s=round(first-began, 4), last_report_s=round(last-began, 4),
                active_run=window(rows, first, last), feed_pause=window(rows, lo, hi))


def run(limit):
    capture = Pool(Path(os.environ["D140_STOCK_REVIEW"]), Path(os.environ["D140_STOCK_RAW"]))
    with TemporaryDirectory() as tmp:
        return execute(Path(tmp), capture, limit=limit, feed_pause=PAUSE, summarize=measure)


if __name__ == "__main__":
    with ProcessPoolExecutor(2) as pool:
        trials = dict(zip(("2", "10"), pool.map(run, (2, 10))))
    print(json.dumps(dict(offline=True, trace=TRACE, feed_pause_s=PAUSE,
                          delay="median_time_total_per_url", by_max_pending=trials), indent=2, sort_keys=True))
