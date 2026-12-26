"""Offline diagnostic only: which unknown future quantity changes the winning page?

Lock all predictions before scoring a wave. Then reveal just duration, just
novelty or both, with the other forecasts held constant. Reuse the original
sample and ranking definitions. Report equal-weight per-wave rate regret.
No counterfactual objective may be sent to the live dispatch queue.
"""
from fractions import Fraction
from itertools import combinations
import json
import os
from pathlib import Path

from check_search_dispatch_20261227 import Policy, PREFIX, fingerprint, read, require


def forecast(policy, sample):
    ranked = policy.rank(6)
    rows = {term: [] for term in PREFIX}
    for url, credit in policy.feedback.items():
        rows[sample[url]["term"]].append((sample[url]["number"], credit))
    groups = {t: [v for _, v in sorted(group)[-4:]] for t, group in rows.items()}
    pool = [v for group in groups.values() for v in group]

    def predict(term, field):
        prior = Fraction(sum(v[field] for v in pool), len(pool))
        return (sum(v[field] for v in groups[term]) + prior) / (len(groups[term])+1)

    values = {r["url"]: (predict(r["term"], "units"), 1000*predict(r["term"], "elapsed_ms"))
              for r in ranked}
    require(sorted(values, key=lambda u: -values[u][0]/values[u][1]) == list(values),
            "disagrees with ranking function")
    return values


def compare(policy, sample, urls):
    prior = forecast(policy, sample)
    require(set(prior) == set(urls), "different alternatives")
    novel = {u: sample[u]["keys"] - policy.seen for u in urls}
    union = set().union(*novel.values())
    actual = {u: (len(novel[u]), sample[u]["us"]) for u in urls}

    def rate(u, units, cost):
        return Fraction(units[u][0]*1_000_000, cost[u][1])

    def choose(units, cost):
        u = max(prior, key=lambda k: rate(k, units, cost))
        return dict(term=sample[u]["term"], realized=float(rate(u, actual, actual)))

    head = dict(estimated=choose(prior, prior), known_time=choose(prior, actual),
                known_yield=choose(actual, prior), known_both=choose(actual, actual))

    def pair_rate(pair, dedup):
        count = (len(novel[pair[0]] | novel[pair[1]]) if dedup else sum(len(novel[u]) for u in pair))
        return Fraction(1_000_000*count, sum(actual[u][1] for u in pair))

    def best_pair(dedup):
        pair = max(combinations(prior, 2), key=lambda p: pair_rate(p, dedup))
        return dict(terms=[sample[u]["term"] for u in pair], realized=float(pair_rate(pair, True)))

    for url in urls:
        policy.observe(url, sample[url])
    return dict(head=head, unique=len(union), overlap=sum(map(len, novel.values()))-len(union),
                independent_pair=best_pair(False), union_pair=best_pair(True))


def main():
    form, sample, order = read(Path(os.environ["D140_SEARCH_INPUTS"]))
    with Path(__file__).with_name("search_dispatch_20261227.json").open(encoding="utf-8") as f:
        original = json.load(f)
    require(fingerprint([sample[u]["ref"] for u in order]) == original["inputs"], "changed receipts")
    policy = Policy(form, True)
    for u in order[:12]:
        policy.observe(u, sample[u])
    rows = []
    for i in range(6):
        row = compare(policy, sample, order[12+i*6:18+i*6])
        recorded = (original["rounds"][i] if i < 4 else original["prospective"]["rounds"][i-4]["estimates"])
        require(row["head"]["estimated"]["term"] == recorded["1"]["per_second"]["terms"][0]
                and round(row["head"]["known_both"]["realized"], 6) == recorded["1"]["hindsight"]["keys_per_s"]
                and round(row["union_pair"]["realized"], 6) == recorded["2"]["hindsight"]["keys_per_s"],
                "changed outcome")
        rows.append(row)

    summary = {}
    for mode in rows[0]["head"]:
        regret = [row["head"]["known_both"]["realized"] - row["head"][mode]["realized"] for row in rows]
        summary[mode] = dict(best=sum(x == 0 for x in regret), mean_regret_keys_per_s=round(sum(regret)/6, 6))
    print(json.dumps(dict(rows=rows, summary=summary, inputs=original["inputs"],
                          overlap=sum(row["overlap"] for row in rows),
                          unique=sum(row["unique"] for row in rows),
                          pair_loss_from_ignoring_overlap=sum(row["independent_pair"]["realized"] <
                              row["union_pair"]["realized"] for row in rows),
                          production=False, net_eed=None), ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
