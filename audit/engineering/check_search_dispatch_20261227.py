"""Offline replay of four matched and two prospective six-way Next waves, real responses and durations.

D140_SEARCH_INPUTS contains private retained bodies and HTTP receipts. Only
the previously consumed prefix is visible to the scheduler. The evaluator
alone sees held-out outcomes. Uses local, unawarded distinct host-years.
"""
from itertools import combinations, product
from contextlib import contextmanager
import shutil
import io
import json
import ast
from math import ceil
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from audit_publisher_directories import catalog_crosscheck, crosscheck
from check_live_pastinter_20261227 import run
from creeperman.d140 import publisher_directories as pd, publisher_discovery as d, publisher_window as window
from creeperman.d140.common import fingerprint, require

PREFIX = {"163": 5, "中学": 1, "开发区": 2, "校友": 2, "免费空间": 1, "同学录": 1}
PLAN = d.partitions({"zh": list(PREFIX)}, ())


def read(root):
    load = d.retained(root)
    raw = load("print", pd.PRINT + "/books")
    books = pd.books(pd.PRINT + "/books", raw)
    catalog_crosscheck(raw, books)
    state = d.discover(PLAN, load)
    require(not state["problems"], "changed search")
    sample = {}
    for p in state["pages"].values():
        if p["kind"] != "search":
            continue
        url = p["url"]
        ref = json.loads((root / "print" / (fingerprint(url)+".json")).read_bytes())
        body = load("print", url)
        entries = pd.entries(url, body, catalog=books)
        crosscheck(body, url, entries, {})
        require(ref["code"] == 200 and ref["seconds"] > 0 and ref["bytes"] == len(body)
                and ref["sha256"] == p["sha256"] and ref["url"] == url, "invalid capture")
        sample[url] = dict(ref=ref, term=p["term"], number=p["number"], body=body, rows=entries,
                           keys={(e["selector"]["hostname"], e["year"]) for e in entries},
                           us=round(ref["seconds"]*1_000_000), wave=p["number"]-PREFIX[p["term"]])
    order = sorted(sample, key=lambda u: sample[u]["ref"]["at"])
    require(len(order) == 48 and all(sample[u]["wave"] <= 0 for u in order[:12]), "different prefix")
    for j in range(4):
        group = order[12+j*6:18+j*6]
        require([sample[u]["term"] for u in group] == list(PREFIX)[j:]+list(PREFIX)[:j]
                and all(sample[u]["wave"] == j+1 for u in group), "changed wave")
    require(fingerprint([sample[u]["ref"] for u in order[:36]]) ==
            "7245fc3ad032670fc600da67940e490015f4dcfe6de674ed60e9373c437e22f8", "changed matched inputs")
    return load("print", d.HOME), sample, order


class Policy:
    def __init__(self, form, timed):
        self.opened = {d.HOME: form}
        self.state = None
        self.seen = set()
        self.feedback = {}
        self.rotation = dict(starts=0, cursor="") if timed else None

    def observe(self, url, item):
        require(url not in self.opened, "double read")
        self.opened[url] = item["body"]
        self.feedback[url] = dict(sha256=item["ref"]["sha256"], units=len(item["keys"] - self.seen))
        if self.rotation is not None:
            self.feedback[url]["elapsed_ms"] = ceil(item["ref"]["seconds"]*1000)
        self.seen.update(item["keys"])

    def rank(self, depth=4):
        self.state = d.discover(PLAN, lambda site, url: self.opened.get(url), previous=self.state)
        require(not self.state["problems"], "invalid prefix")
        return [q for q in d.ranked(self.state, site="print", credits=self.feedback)
                if q["number"] <= PREFIX[q["term"]]+depth]


def measure(sample, urls, known):
    keys = set().union(*(sample[u]["keys"] for u in urls)) - known
    seconds = sum(sample[u]["us"] for u in urls)/1e6
    return dict(terms=[sample[u]["term"] for u in urls], keys=len(keys), seconds=seconds,
                keys_per_s=round(len(keys)/seconds, 6) if seconds else None)


def compare(form, sample, order):
    prefix, new = order[:12], order[12:]
    def start(timed):
        policy = Policy(form, timed)
        for u in prefix:
            policy.observe(u, sample[u])
        return policy
    base = start(False).seen
    waves = []
    methods = dict(per_page=False, per_second=True)
    policies = {label: start(on) for label, on in methods.items()}
    for j in range(4):
        choices = new[j*6:j*6+6]
        known = policies["per_page"].seen.copy()
        ranked = {k: [q["url"] for q in p.rank()] for k, p in policies.items()}
        require(all(set(v) == set(choices) for v in ranked.values()), "different alternatives")
        scores = {}
        for k in (1, 2):
            best = max((measure(sample, us, known) for us in combinations(choices, k)),
                       key=lambda x: x["keys_per_s"])
            scores[str(k)] = dict(hindsight=best, **{label: measure(sample, us[:k], known)
                                                    for label, us in ranked.items()})
        waves.append(scores)
        for policy in policies.values():
            for u in choices:
                policy.observe(u, sample[u])
    summary = {}
    for k in ("1", "2"):
        summary[k] = {}
        for label in [*methods, "hindsight"]:
            results = [w[k][label] for w in waves]
            keys = sum(r["keys"] for r in results)
            seconds = round(sum(r["seconds"] for r in results), 6)
            summary[k][label] = dict(keys=keys, seconds=seconds, keys_per_s=round(keys/seconds, 6),
                                     best=sum(w[k]["hindsight"]["keys_per_s"] == w[k][label]["keys_per_s"]
                                              for w in waves))
    rolling = serial(form, sample, prefix, new, 4)
    by_term = {term: measure(sample, [u for u in new if sample[u]["term"] == term], base) for term in PREFIX}
    for value in by_term.values():
        value.pop("terms")
    return dict(historical_keys=len(base), new_vs_prefix=measure(sample, new, base),
                by_term_vs_prefix=by_term, rounds=waves, matched=summary, sequential=rolling)


def serial(form, sample, prefix, new, depth):
    """One new observation per decision. Reset rotation at each panel boundary."""
    rolling = {}
    for label, timed in (("per_page", False), ("per_second", True)):
        policy = Policy(form, timed)
        for url in prefix:
            policy.observe(url, sample[url])
        base = policy.seen.copy()
        trail = []
        elapsed = probes = 0
        for n in range(len(new)):
            queue = window.Dispatch(policy.rank(depth), set(), PLAN["searches"], {}, rotation=policy.rotation)
            u = queue.take(1)["url"]
            require(u in new, "outside panel")
            probes += queue.probes
            policy.observe(u, sample[u])
            elapsed += sample[u]["us"]
            trail.append(dict(term=sample[u]["term"], page=sample[u]["number"], step=n+1,
                              keys=len(policy.seen-base), elapsed_us=elapsed, probe=bool(queue.probes)))
        require(len(policy.opened) == len(prefix)+len(new)+1 and not policy.rank(depth), "missing tasks")
        def budget(seconds, delay):
            r = next((r for r in reversed(trail)
                      if r["elapsed_us"] + (r["step"]-1)*delay*1_000_000 <= seconds*1_000_000), None)
            return dict(pages=r["step"], keys=r["keys"]) if r else dict(pages=0, keys=0)
        rolling[label] = dict(probes=probes, steps=trail,
                              service_s={s: budget(s, 0) for s in (60, 120, 180)},
                              service_plus_3s_gaps={s: budget(s, 3) for s in (60, 120, 180)})
    return rolling


def dominance(panel):
    """Integrate the two observed step functions over every possible stop time.

    Duration weights intervals, not tasks. Exclude the common terminal
    plateau after both queues have drained. Equal timestamps are atomic.
    """
    old, new = (panel[k]["steps"] for k in ("per_page", "per_second"))
    require(len(old) == len(new) and old[-1]["keys"] == new[-1]["keys"]
            and old[-1]["elapsed_us"] == new[-1]["elapsed_us"], "different workloads")

    def sign(a, b):
        return "win" if b > a else "loss" if b < a else "tie"

    quotas = dict(win=0, tie=0, loss=0)
    for a, b in zip(old, new):
        quotas[sign(a["keys"], b["keys"])] += 1
    result = dict(request_caps=quotas)
    for gap in (0, 3):
        events = {}
        for index, steps in enumerate((old, new)):
            for r in steps:
                at = r["elapsed_us"] + (r["step"]-1)*gap*1_000_000
                events.setdefault(at, {})[index] = r["keys"]
        previous = 0
        values = [0, 0]
        durations = dict(win=0, tie=0, loss=0)
        integral = 0
        for at, changes in sorted(events.items()):
            durations[sign(*values)] += at - previous
            integral += (values[1] - values[0]) * (at - previous)
            for i, count in changes.items():
                values[i] = count
            previous = at
        require(values[0] == values[1] and sum(durations.values()) == previous, "broken trace")
        result[f"gap_{gap}s"] = dict(duration_us=previous, split_us=durations,
                                    average_extra_keys=round(integral/previous, 4))
    return result


def prospective(form, sample, order, log):
    # Both orders were printed before each six-page wave. Require the
    # pre-recorded choices and actual request order to agree with replay.
    saved = [r for r in log.splitlines() if r.startswith("pre ")]
    require(len(saved) == 2 and log.rstrip().endswith("done"), "missing precommitments")
    old, timed = Policy(form, False), Policy(form, True)
    for u in order[:36]:
        old.observe(u, sample[u])
        timed.observe(u, sample[u])
    known = timed.seen.copy()
    result = []
    for i, row in enumerate(saved):
        items = order[36+6*i:42+6*i]
        expected = row.split(" new ")[1].split(" old ")
        earlier, probes = expected[1].split(" probe ")
        queue = window.Dispatch(timed.rank(6), set(), PLAN["searches"], {}, rotation=timed.rotation)
        ranked = [queue.take(1) for _ in PREFIX]
        original = old.rank(6)
        def labels(tasks):
            return [(t["term"], t["number"]) for t in tasks]
        require(row.startswith(f"pre {i+5} ") and labels(ranked) == ast.literal_eval(expected[0])
                and labels(original) == ast.literal_eval(earlier) and queue.probes == int(probes)
                and [t["url"] for t in ranked] == items and set(t["url"] for t in original) == set(items)
                and all(sample[u]["wave"] == i+5 for u in items), "prospective order mismatch")
        def score(us):
            return measure(sample, us, timed.seen)
        trial = {}
        for k in (1, 2):
            trial[k] = dict(per_page=score([t["url"] for t in original[:k]]),
                            per_second=score(items[:k]),
                            hindsight=max((score(us) for us in combinations(items, k)),
                                          key=lambda x: x["keys_per_s"]))
        result.append(dict(probes=queue.probes, estimates=trial, realized=score(items)))
        for u in items:
            old.observe(u, sample[u])
            timed.observe(u, sample[u])
    return dict(rounds=result, new_vs_matched=measure(sample, order[36:], known))


def reachable(sample, order):
    """Exact upper bound for the fixed four-page panel, never used by Policy.

    Build the incremental union of keys for each admissible chain prefix.
    There are five lengths per term including zero. Serial costs are
    additive and depend only on a prefix vector, not its interleaving.
    """
    known = set().union(*(sample[u]["keys"] for u in order[:12]))
    index = {}
    alternatives = []
    for term in PREFIX:
        elapsed = mask = 0
        chain = [(0, 0, 0)]
        for u in order[12:36]:
            if sample[u]["term"] != term:
                continue
            elapsed += sample[u]["us"]
            for key in sample[u]["keys"] - known:
                mask |= 1 << index.setdefault(key, len(index))
            chain.append((elapsed, mask, len(chain)))
        require(len(chain) == 5, "missing prefix")
        alternatives.append(chain)
    best = {}
    for state in product(*alternatives):
        cost = sum(t for t, _, _ in state)
        length = sum(n for _, _, n in state)
        mask = 0
        for _, bits, _ in state:
            mask |= bits
        units = mask.bit_count()
        for gap in (0, 3):
            elapsed = cost + max(0, length-1)*gap*1_000_000
            for budget in (60, 120, 180):
                if elapsed <= budget*1_000_000:
                    option = units, -elapsed, [n for _, _, n in state]
                    best[gap, budget] = max(best.get((gap, budget), (-1, 0, [])), option)
    return dict(combinations=5**len(PREFIX), bounds=[
        dict(gap_seconds=g, seconds=b, keys=units, service_with_gap_us=-elapsed, depths=dict(zip(PREFIX, choices)))
        for (g, b), (units, elapsed, choices) in sorted(best.items())])


def replay_window(root, sample, order):
    """The actual acquisition state machine with a strictly offline transport.

    Validate both prospective page orders through the full retained-input,
    local projection, per-origin window, receipt and restart path, including
    the eighth-turn probe. No external lookup or policy exception.
    """
    from creeperman.d140 import publisher_stream
    class LocalSample:
        def contains(self, year, name):
            # Measure within-sample distinct keys, never production B.
            return False

    marker = [max(sample[u]["ref"]["at"] for u in order[:36])+1]
    observed = []
    @contextmanager
    def playback(url, agent, timeout):
        if url == d.HOME + "robots.txt":
            status, raw = 404, b""
        else:
            require(url == order[36+len(observed)], "different actual dispatch")
            observed.append(url)
            status, raw = 200, sample[url]["body"]
            marker[0] += sample[url]["us"]/1e6
        with io.BytesIO(raw) as response:
            response.status = status
            response.getheaders = lambda: [("Content-Length", str(len(raw)))]
            yield response

    with TemporaryDirectory() as tmp:
        work = Path(tmp)
        base = work / "print"
        base.mkdir()
        for url in [d.HOME, pd.PRINT+"/books", *order[:36]]:
            name = fingerprint(url)+".json"
            ref = json.loads((root / "print" / name).read_bytes())
            shutil.copyfile(root/"print"/name, base/name)
            blob = ref["sha256"]+".body"
            shutil.copyfile(root/"print"/blob, base/blob)
        totals, waves, cached = [], [], []
        for j in range(3):
            state = d.discover(PLAN, d.retained(work))
            require(not state["problems"] and len(state["pages"]) == 37+6*j, "page loss")
            stats = publisher_stream.project_retained(work/"sample.sqlite", LocalSample(),
                    root=work, state=state, years={}, prior=set())
            totals.append(stats["counts"]["unique"])
            cached.append(stats["performance"])
            require(totals[-1] == len(set().union(*(sample[u]["keys"] for u in order[:36+6*j]))),
                    "marginal feedback mismatch")
            if j < 2:
                report = window.advance(work, state, stats["credits"], agent="Creeperman-D140/1.0",
                    capacity=1, max_starts=6, opener=playback, clock=lambda: marker[0])
                require(report["state"] == "received" and report["received_pages"] == 6, "incomplete wave")
                waves.append({k: report[k] for k in ("received_pages", "failed_pages", "probes")})
        require(observed == order[36:], "not all responses consumed")
    return dict(network_calls=0, receipts_replayed=len(observed), local_keys=totals,
                waves=waves, cache=cached)


def main():
    root = Path(os.environ["D140_SEARCH_INPUTS"])
    form, sample, order = read(root)
    require(fingerprint([sample[u]["ref"] for u in order]) ==
            "7b1d499d4896bffaaa2ace2bb6fba3e147ca9ac97bdb73c03b967db23b4651a8", "changed inputs")
    result = compare(form, sample, order[:36])
    result["dominance"] = dominance(result["sequential"])
    later = serial(form, sample, order[:36], order[36:], 6)
    result["later_rolling_replay"] = dict(sequential=later, dominance=dominance(later))
    result["reachable"] = reachable(sample, order)
    result["offline_window"] = replay_window(root, sample, order)
    result["prospective"] = prospective(form, sample, order, (root / "log").read_text(encoding="utf-8"))
    result["all_new_vs_prefix"] = measure(sample, order[12:], set().union(*(sample[u]["keys"] for u in order[:12])))
    pages = [(sample[u]["ref"], sample[u]["body"], sample[u]["rows"]) for u in order[12:]]
    with TemporaryDirectory() as work:
        verified = list(run(Path(work), pages))
    result.update(inputs=fingerprint([sample[u]["ref"] for u in order]), requests=36,
                  body_bytes=sum(r["bytes"] for r, _, _ in pages), prefix=PREFIX,
                  recorded=dict(acked=len(verified), rows=sum(x["rows"] for x in verified),
                                selectors=sum(x["hits"] for x in verified)),
                  net_eed=None, production=False)
    print(json.dumps(result, indent=2, sort_keys=True, ensure_ascii=False))


if __name__ == "__main__":
    main()
