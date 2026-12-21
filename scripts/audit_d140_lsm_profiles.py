"""Replay local LSM volumes, then bind B-external named sites to retained rows.

Run from the repository with src on PYTHONPATH:
    python scripts/audit_d140_lsm_profiles.py --work ../ --snapshot /path/to/d140-74c0934
    python scripts/audit_d140_lsm_profiles.py --work ../ --reparse-unbound

Pass --reference ../lsm-sites-v2-reference.json for title-disjoint replay.
Inputs and labels stay private. Applying the requested label file produces
the arguments for directory_bot.freeze("lsm-site-v2", **checks).

Only private audit files are written. This does not approve a rule or write A.
Use the emitted packets and decisions with directory_bot.compile_plans after
independent review and freeze. The single writer always rechecks current A.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import re
import tempfile
from collections import Counter, defaultdict
from contextlib import closing
from pathlib import Path

from creeperman.baseline_index import BaselineIndex
from creeperman.d140 import directory_bot, lsm_directory as ls
from creeperman.d140.common import digest, fingerprint, require, sha
from creeperman.source_review import ReviewContext, _integrity

CATALOG_SHA = "d3ffd64d58fff089d2f39df5e343e3da9086af8a785fa6f9edb39682179560c1"


def read(path):
    return json.loads(path.read_bytes())


def save(path, data):
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, sort_keys=True, indent=1) + "\n", encoding="utf8")
    tmp.replace(path)
    return sha(path)


def old_packets(live):
    diffs = {b["bid"]: b for v in read(live / "ldiffs.json") for b in v["batches"]}
    for v in read(live / "lmeta.json"):
        for b in v["batches"]:
            meta, diff = b["extra"], diffs[b["bid"]]
            require(b["ref"] == diff["ref"] and meta["task"]["input"] == v["task"]["input"]
                    and meta["task"]["source_url"] == v["task"]["source_url"], "different retained review")
            rows = []
            for line, host, pos, raw, url, _, status in diff["record"]:
                require(pos[0] == "character", "unknown retained offset")
                selector = dict(locator="document", position=pos, hostname=host, reference=raw or url)
                rows.append([line, digest(b["record"]["sha"][str(pos[1])]), selector, status])
            yield dict(batch=b["bid"], version=b["ref"], source=meta["task"], parser=meta["parser"],
                       authority=meta["authority"], policy=meta["policy"], freeze=meta["frozen"],
                       rule_version=meta["rule"], rows=rows)


def past_awards(live, authority):
    """An old audit snapshot can predate a later successful profile receipt."""
    awards, inputs = {}, {}
    for path in sorted(live.glob("edition-lsm-*.json")):
        report = read(path)
        receipts = {r["settlement"]: r for r in report.get("receipts", [])
                    if r.get("trial") == "T6" and r.get("authority") == authority
                    and r.get("settlement") and r.get("new_count", 0) > 0}
        if receipts:
            inputs[path.name] = sha(path)
        for record in report.get("records", []):
            win = record.get("award")
            if not win or win[1] not in receipts:
                continue
            key = record["year"], record["h"]
            require(not record["hit_b"] and record["identity"] in receipts[win[1]]["evidence_ids"],
                    "different accepted record")
            awards[key] = digest(win[1])
    return awards, inputs


def bind(packets, context):
    snapshots, observed = {}, defaultdict(list)
    for p in packets:
        source = p["source"]
        require(p["authority"] == context.binding["id"] and p["policy"] == context.policy_sha256
                and p["rule_version"] == context.rule_version and source["charset"] == "iso-8859-1"
                and source["data_kind"] == context.data_kind and source["format"] == "text",
                "retained LSM scope differs")
        k = source["source_url"]
        require(snapshots.setdefault(k, source["input"]) == source["input"], "different archive digests")
        for line, row_hash, selector, status in p["rows"]:
            if status == "accepted":
                require(type(line) is int and line > 0 and digest(row_hash), "invalid retained line")
                observed[k, source["input"]["sha256"], fingerprint(selector)].append(
                    (p["batch"], line, row_hash))
    return snapshots, observed


def replay(work, snapshots):
    sources = work / "ftp-lsm"
    catalog = sources / "index.html"
    grouped, reports = defaultdict(list), []
    for path in sorted(sources.glob("LSM.*.gz")):
        receipt = sources / ("receipt." + path.name[4:-3] + ".json")
        r = read(receipt)
        require(r["cost"]["last_status"] == 200 and r["cost"]["unknown"] is False
                and snapshots.get(r["url"]) == dict(bytes=r["bytes"], sha256=r["sha256"]),
                "original and retained input differ")
        counts = Counter()
        for item in ls.read_site_decisions(path, catalog, url=r["url"], original=r,
                                          catalog_sha256=CATALOG_SHA, expanded=r["expanded"], counts=counts):
            grouped[item["year"], item["selector"]["hostname"]].append(item)
        reports.append(dict(source=r["url"], sha256=r["sha256"], bytes=r["bytes"], expanded=r["expanded"],
                            receipt=sha(receipt), counts=dict(counts)))
    require(snapshots and {r["source"] for r in reports} == set(snapshots), "incomplete source inventory")
    return grouped, reports


def choose(rows, observed):
    options = []
    for d in rows:
        w = d["witness"]
        key = w["source_url"], w["input_sha256"], fingerprint(d["selector"])
        if len(observed[key]) == 1:
            batch, line, row_hash = observed[key][0]
            # Prefer the most precise date. Later copies never add new years.
            rating = (-len(w["edition"]), w["source_url"], w["url_offset"])
            options.append((rating, d, (batch, line, row_hash)))
    return min(options, key=lambda x: x[0])[1:] if options else (None, None)


def check_reference(work, path, grouped, reports, scope):
    """Evaluate pre-transcribed fields by software-title groups, not snapshots."""
    labels = read(path)
    sources = work / "ftp-lsm"
    names = [r["source"].split("/")[-1] for r in reports]
    require(names[-1] == labels["volume"] and reports[-1]["sha256"] == labels["sha256"],
            "different holdout volume")
    development = set(labels["excluded_titles"])
    titles = re.compile(rb"(?im)^title[ \t]*:[ \t]*([^\r\n]*)")
    for name in names[:-1]:
        with gzip.open(sources / name, "rb") as stream:
            for line in stream:
                m = titles.match(line)
                if m:
                    development.add(" ".join(m[1].decode("latin1").casefold().split()))
    body = gzip.decompress((sources / names[-1]).read_bytes())
    reference = sha(path)
    require(sha(sources / names[-1]) == labels["sha256"], "holdout original changed")
    tested, checks, actual = set(), [], defaultdict(list)
    for rows in grouped.values():
        for d in rows:
            w = d["witness"]
            if w["input_sha256"] == labels["sha256"]:
                actual[w["start"]].append(w)
    for start, end, title, edition, fields in labels["cases"]:
        raw = body[start:end]
        require(raw.startswith(b"Begin") and raw.rstrip(b" \r\t").endswith(b"End") and title not in development
                and [" ".join(t.decode("latin1").casefold().split()) for t in titles.findall(raw)] == [title],
                "different or leaking holdout entry")
        observed = sorted(actual.get(start, []), key=lambda w: w["url_offset"])
        require(all(w["end"] == end and w["entry_sha256"] == hashlib.sha256(raw).hexdigest()
                    and body[w["url_offset"]:].startswith(w["original_url"].encode("ascii")) for w in observed),
                "invalid holdout coordinates")
        facts = [[w["edition"], w["field"], w["original_url"]] for w in observed]
        expected = [[edition, field, value] for field, value in fields]
        tested.add(title)
        checks.append(dict(group=fingerprint(title), input=hashlib.sha256(raw).hexdigest(),
                           expected=fingerprint(expected) if expected else None,
                           actual=fingerprint(facts) if facts else None))
    require(len({c["input"] for c in checks}) == len(checks) and all(
        c["actual"] == c["expected"] for c in checks), "LSM retrospective regression mismatch")
    result = dict(authority=scope["authority"], review=scope["review"], reference=reference,
                  development=sorted(map(fingerprint, development)), holdout=sorted(map(fingerprint, tested)),
                  checks=checks)
    save(work / "lsm-sites-v2-checks.json", result)
    return dict(development=len(development), holdout=len(tested), checks=len(checks), reference=reference,
                positive=sum(bool(c["expected"]) for c in checks), negative=sum(not c["expected"] for c in checks))


def run(work, snapshot, context, index, pointer, reference=None):
    live = work / "pilot-live"
    ledger = snapshot / "prior-r6" / pointer["ledger"]
    require(sha(ledger) == pointer["sha256"], "different prior A")
    with ledger.open("rb") as raw:
        prior = {(row["year"], row["hostname"]) for row in map(json.loads, raw)}
    awarded, receipts = past_awards(live, context.binding["id"])
    held = {tuple(k) for k in read(live / "lsm-ver-entry-v1.json")["held"]}
    quarantined = read(work / "ftp-lsm" / "validation.json")["quarantine"]
    slices = read(live / "slices-lsm-extend.json")
    require(not slices["missing"], "missing requested slices")
    packets = [*slices["packets"], *old_packets(live)]
    snapshots, observed = bind(packets, context)
    grouped, reports = replay(work, snapshots)
    summary, outside, decisions, wanted = Counter(), [], [], set()
    unmatched = []
    index.verify_sources()
    for (year, host), rows in sorted(grouped.items()):
        issue = _integrity(host, year, context)
        if index.contains(year, host):
            summary["in_b"] += 1
            continue
        key = year, host
        matched, binding = choose(rows, observed)
        tag = ("prior_a" if key in prior else "awarded" if key in awarded else
               "manual_hold" if key in held else "quarantine" if host in quarantined else
               "integrity" if issue else "missing_binding" if not matched else "candidate")
        if tag == "candidate":
            decisions.append(matched)
            wanted.add(binding)
        if tag == "missing_binding":
            unmatched.extend(rows)
        summary[tag] += 1
        outside.append(dict(hostname=host, year=year, appearances=len(rows), state=tag,
                            integrity=issue, prior_award=awarded.get(key), note=quarantined.get(host),
                            binding=binding))
    index.verify_sources()
    compact = []
    for p in packets:
        rows = [r for r in p["rows"] if (p["batch"], r[0], r[1]) in wanted]
        if rows:
            compact.append(dict(p, rows=rows))
    require(len(wanted) == len(decisions) == sum(len(p["rows"]) for p in compact), "binding collision")
    scope = dict(recipe=ls.SITE_RECIPE, implementation=directory_bot.implementation(ls.SITE_RECIPE),
                 authority=context.binding["id"], review=context.policy_sha256)
    review = check_reference(work, reference, grouped, reports, scope) if reference else None
    candidate_sha = save(work / "lsm-sites-v2-candidates.json", dict(**scope, decisions=decisions,
                                                                    unbound=unmatched))
    packet_sha = save(work / "lsm-sites-v2-binding.json", dict(**scope, packets=compact))
    report = dict(**scope, schema="d140.lsm-sites-audit.v2", registered_sources=reports,
                  catalog_sha256=CATALOG_SHA, unique_host_years=len(grouped), outside_b=len(outside),
                  unique_hosts=len({host for _, host in grouped}), prior_rows=len(prior),
                  prior_ledger_sha256=pointer["sha256"], known_receipts=receipts, counts=dict(summary),
                  extraction=dict(sum((Counter(r["counts"]) for r in reports), Counter())),
                  by_year=dict(Counter(d["year"] for d in decisions)), outside_rows=outside, regression=review,
                  candidates_sha256=candidate_sha, binding_sha256=packet_sha,
                  caveat="Old A plus locally receipted awards only. Current A is checked by the single writer.")
    save(work / "lsm-sites-v2-audit.json", report)
    return report


def reparse_unbound(work):
    """Reproduce the ambiguity without forging a retained parser line or batch."""
    from creeperman.source_review import directory_entry_selector
    from creeperman.source_text import literal_rows

    audit = read(work / "lsm-sites-v2-audit.json")
    candidates = work / "lsm-sites-v2-candidates.json"
    require(sha(candidates) == audit["candidates_sha256"]
            and audit["implementation"] == directory_bot.implementation(ls.SITE_RECIPE),
            "different candidate set or parser")
    wanted = defaultdict(dict)
    seen = set()
    for d in read(candidates)["unbound"]:
        key = d["year"], d["selector"]["hostname"]
        if key not in seen:
            seen.add(key)
            wanted[d["witness"]["source_url"]][fingerprint(d["selector"])] = d
    findings = []
    for url, targets in sorted(wanted.items()):
        require(re.fullmatch(re.escape(ls.ARCHIVE) + r"LSM\.\d{4}-\d{2}-\d{2}\.gz", url),
                "unexpected archive name")
        path = work / "ftp-lsm" / url.split("/")[-1]
        receipt = read(path.with_name("receipt." + path.name[4:-3] + ".json"))
        replayed = {fingerprint(d["selector"]): d for d in ls.read_site_decisions(
            path, path.with_name("index.html"), url=url, original=receipt, catalog_sha256=CATALOG_SHA,
            expanded=receipt["expanded"]) if fingerprint(d["selector"]) in targets}
        require(targets == replayed, "unbound entry changed")
        with gzip.open(path, "rb") as stream:
            body = stream.read(receipt["expanded"] + 1)
        require(len(body) == receipt["expanded"] and sha(path) == receipt["sha256"], "different replay input")
        fresh = defaultdict(list)
        for record in ls.site_observations(body, source_url=url):
            ref = fingerprint(directory_entry_selector(record))
            if ref in targets:
                fresh[ref].append(record)
        for ref, d in sorted(targets.items()):
            w = d["witness"]
            fragment = body[w["start"]:w["end"]].decode("latin1")
            prior = [r["extraction"]["status"] for r in literal_rows(fragment)
                     if r["position"][1] == w["url_offset"] - w["start"]]
            rows = fresh.get(ref, [])
            require(all(not r["year_evidence_for_target"] and r["observed_year"] is None for r in rows),
                    "parser made a date claim")
            findings.append(dict(hostname=w["hostname"], year=d["year"], source_url=url,
                                 entry_sha256=w["entry_sha256"], selector=d["selector"],
                                 legacy_block_replay=prior, dated_claim_by_parser=False,
                                 exact_undated_matches=len(rows)))
    report = dict(schema="d140.lsm-reparse-audit.v1", input=audit["candidates_sha256"],
                  implementation=audit["implementation"], checks=findings, status="diagnostic_only")
    save(work / "lsm-sites-v2-recovery.json", report)
    return dict(scanned=len(findings), exact=sum(r["exact_undated_matches"] == 1 for r in findings),
                legacy_ambiguous=sum(r["legacy_block_replay"] == ["ambiguous"] for r in findings))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--work", type=Path, required=True)
    mode = cli.add_mutually_exclusive_group(required=True)
    mode.add_argument("--snapshot", type=Path)
    mode.add_argument("--reparse-unbound", action="store_true", help="Check missing observations locally.")
    cli.add_argument("--reference", type=Path, help="Independent field/date labels for backwards replay.")
    args = cli.parse_args()
    if args.reparse_unbound:
        print(json.dumps(reparse_unbound(args.work)))
        return
    snapshot = args.snapshot.resolve()
    prior = snapshot / "prior-r6"
    settings = read(prior / "review.json")
    pointer = read(prior / settings["reviewed_pointer"])
    with tempfile.TemporaryDirectory() as scratch, closing(
            ReviewContext({**settings, "baseline": None}, prior, Path(scratch))) as context:
        require(context.tlds and context.binding and not context.diagnostics, "missing frozen review assets")
        with BaselineIndex(Path(settings["baseline"]), context.annual, snapshot / "verify-r6/cache/baseline",
                           build_if_missing=False) as index:
            report = run(args.work, snapshot, context, index, pointer, args.reference)
    print(json.dumps({k: report[k] for k in ("implementation", "unique_host_years", "outside_b", "counts",
                                              "by_year", "extraction", "regression", "candidates_sha256",
                                              "binding_sha256")}))


if __name__ == "__main__":
    main()
