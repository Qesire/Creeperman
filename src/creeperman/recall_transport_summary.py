"""Compare setup, HTTP response and archive transfer times for signed OCR workers."""
from collections import Counter


def _validate(test):
    if not test:
        raise ValueError("inconsistent network timing")


def summarize(node, records):
    """Each completed round is counted once, ignoring pre-instrumentation versions."""
    _validate(node in ("aws", "azure"))
    rows = {}
    for r in records:
        t = r if node == "aws" else r.get("transport", {})
        if "setup" not in t:
            continue
        stamp = r["at"]
        _validate(type(stamp) is int and stamp > 0 and rows.setdefault(stamp, r) == r)
    if not rows:
        return {"rounds": 0, "node": node}
    seen = Counter()
    result = Counter()
    total = 0.0
    statuses = Counter()
    end = 0
    for at, r in sorted(rows.items()):
        _validate(at >= end)
        if node == "aws":
            _validate(r["side"] == "send" and r["scheduler"] == "aws-fallback-39")
            end = r["finished"]
            t = r
            # Discarded speculative metadata still consumed real HTTP time.
            discarded = r.get("ahead43", {}).get("discard_http", [])
            _validate(all(point[0] == "m" for point in discarded))
            calls = r["http"] + discarded
            requests = len(calls)
            attempts = len(r["items"])
            ok = sum(i["ok"] for i in r["items"])
            for phase, status, _, _, ms, _, _ in calls:
                _validate(ms >= 0 and phase in ("m", "b"))
                total += ms / 1000
                statuses[str(status)] += 1
            s = r["stream41"]
            _validate(0 <= s.get("overlap_us", 0) <= s.get("scan_us", 0))
            result.update(reads=s.get("reads", 0), overlaps=s.get("overlaps", 0),
                          overlap_us=s.get("overlap_us", 0))
        else:
            t = r["transport"]
            _validate(t["ranking"]["version"] == "az-ranked-v1")
            end = r["end"]
            requests = t["requests"]
            attempts, ok = r["attempted"], r["success"]
            total += t["network_s"]
            for phase in ("metadata", "ocr"):
                statuses.update(t[phase]["statuses"])
        _validate(end >= at and 0 <= ok <= attempts and requests >= 0)
        setup = t["setup"]
        _validate(all(type(v) is int and v >= 0 for v in setup.values()))
        _validate(0 <= setup.get("headers", 0) <= setup.get("calls", 0) <= requests)
        seen.update(setup)
        result.update(requests=requests, attempts=attempts, ok=ok)
    seconds = {k: round(seen[k + "_us"] / 1e6, 6)
               for k in ("dns", "tcp", "tls", "headers")}
    # no_begin and until_headers have overlapping intervals with the four components.
    # Request counts include redirects. A first response read may include a timeout.
    _validate(total >= 0 and sum(seconds.values()) <= total + 0.003 * result["requests"])
    return dict(node=node, rounds=len(rows), first=min(rows), end=end, **result,
                measured=seen["calls"], connections=seen["tcp"], tls_handshakes=seen["tls"],
                header_reads=seen["headers"], status=dict(statuses), http_s=round(total, 4),
                phase_s=seconds, header_pct=round(seconds["headers"] * 100 / total, 2)
                if total and seen["calls"] == result["requests"] else None)


def compare_prefetch(node, records):
    """Contrast consecutive rollouts with equal round counts, including idle rounds.

    This is an operational observation. Different editions and host responses
    can affect throughput between periods. Overlap isn't a saving estimate.
    """
    from statistics import median
    _validate(node in ("aws", "azure"))
    is_aws = node == "aws"
    seen = {}
    aborts = set()
    for row in records:
        if row.get("event") == "ahead43_abort":
            aborts.add(row["at"])
            continue
        t = row if is_aws else row.get("transport", {})
        if "setup" not in t:
            continue
        _validate(row["at"] > 0 and seen.setdefault(row["at"], row) == row)
    old, new = [], []
    cutoff = 0
    for start, row in sorted(seen.items()):
        _validate(cutoff <= start)
        cutoff = row["finished" if is_aws else "end"]
        _validate(cutoff >= start)
        if is_aws:
            ahead = row.get("ahead43")
            n = len(row["items"])
            ok = sum(x["ok"] for x in row["items"])
        else:
            ahead = row["transport"].get("ahead")
            n, ok = row["attempted"], row["success"]
        _validate(0 <= ok <= n <= (6 if is_aws else 24))
        point = (start, cutoff, n, ok)
        if ahead is None:
            _validate(not new)
            old.append(point)
            continue
        starts = ahead["started" if is_aws else "sent"]
        lost = ahead["discarded" if is_aws else "wasted"]
        _validate(starts == ahead["used"] + lost == len(ahead["events"]))
        _validate(0 <= ahead["used"] <= n and lost >= 0)
        new.append(point)

    def window(points):
        if not points:
            return None
        elapsed = points[-1][1] - points[0][0]
        gaps = [b[0]-a[1] for a, b in zip(points, points[1:])]
        attempts = sum(x[2] for x in points)
        success = sum(x[3] for x in points)
        return dict(first=points[0][0], end=points[-1][1], rounds=len(points),
                    elapsed_s=elapsed, attempts=attempts, ok=success,
                    empty_rounds=sum(x[2] == 0 for x in points),
                    median_gap_s=median(gaps) if gaps else None,
                    successful_per_h=round(success*3600/elapsed, 2) if elapsed else None)
    count = min(len(old), len(new))
    return dict(node=node, interrupted_reports=len(aborts), current=window(new),
                before_equal=window(old[-count:]) if count else None,
                after_equal=window(new[:count]) if count else None)
