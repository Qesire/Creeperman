"""Reproduce the local T1/DRUM/WebKB checks without fetching or settling anything."""
from __future__ import annotations

import argparse
import hashlib
import json
import tempfile
from collections import Counter
from pathlib import Path

from creeperman import source_review
from creeperman.core import YEARS
from creeperman.d140 import custodian_rules as rules, drum_graph
from creeperman.d140.common import require
from creeperman.sources import parse_cdxj_line


def read(path):
    return json.loads(path.read_bytes())


def digest(data):
    return hashlib.sha256(data).hexdigest()


def objects(path):
    return [json.loads(line) for line in path.read_bytes().splitlines() if line.strip()]


def task(url, data, family, fmt):
    return {"source_url": url, "source_id": family + "/" + digest(data)[:16],
            "origin_family": family, "format": fmt,
            "input": {"sha256": digest(data), "bytes": len(data)}}


def catalogue(work, context):
    top = work / "pandora-events-20261130"
    first, second = top / "archived-instances", top / "legacy-and-issue-records"
    cached = read(top / "public-witnesses/requests.json")
    receipts = [(first / a["tep"] / "catalogue.html", a["tep"], a["source_url"], a["source_sha256"],
                 next(r for r in a["requests"] + cached if r.get("url") == a["source_url"]
                      and r.get("sha256") == a["source_sha256"]))
                for a in read(first / "acquisition.json") if a["state"] == "retrieved"]
    later = read(second / "difference.json")["recovery_requests"]
    receipts += [(second / (a["tep"] + ".html"), a["tep"], a["url"], a["sha256"], a) for a in later]
    holdout = {item["sha256"] for item in later}
    labels = objects(second / "instances.jsonl")
    expected = Counter((r["source_sha256"], r["hostname"], r["date"], r["locator_line"], r["instance_url"])
                       for r in labels)
    parsed, replayed, formats, keys = Counter(), Counter(), Counter(), set()
    for path, tep, url, sha, receipt in receipts:
        data = path.read_bytes()
        require(str(receipt["http"]) == "200" and receipt["url"] == url and receipt["sha256"] == sha
                and len(data) == receipt["bytes"], "catalogue receipt mismatch")
        for r in rules.pandora(data, source_url=url, input_sha256=sha, tep=tep):
            parsed[sha, r["hostname"], r["date"], r["locator_line"], r["instance_url"]] += 1
            formats[r["witness"]["locator_format"]] += 1
        for r in rules.pandora_decisions(data, task=task(url, data, "nla-pandora", "html"), context=context,
                                         receipt=receipt, location=str(path), reviewer="offline-replay", tep=tep):
            w = r["evidence"]["witness"]
            replayed[sha, r["hostname"], w["date"], r["parser_record_line"], w["instance_url"]] += 1
            keys.add((r["hostname"], r["year"]))
    require(expected == parsed == replayed, "PANDORA historical reference differs")
    return {"pages": len(receipts), "labelled_rows": len(labels), "formats": formats,
            "reference_sha256": digest((second / "instances.jsonl").read_bytes()),
            "later_recovery_pages": len(holdout),
            "later_recovery_exact_rows": sum(n for k, n in replayed.items() if k[0] in holdout),
            "historical_exact_rows": sum(replayed.values())}, keys


def webkb(root, context):
    receipt = next(r for r in read(root / "retrieval_manifest.json") if r["filename"] == "webkb-data.gtar.gz")
    path = root / receipt["filename"]
    data = path.read_bytes()
    require(receipt["status"] == 200 and receipt["sha256"] == digest(data)
            and receipt["bytes"] == len(data), "CMU WebKB receipt mismatch")
    keys, years = set(), Counter()
    for r in rules.webkb_decisions(data, task=task(receipt["url"], data, "cmu-webkb", "webkb-tar"),
                                   context=context, receipt=receipt, location=str(path), reviewer="offline-replay"):
        keys.add((r["hostname"], r["year"]))
        years[r["year"]] += 1
    old = objects(root / "reviewed-decisions-webkb.jsonl")
    review = {(r["hostname"], r["year"]) for r in old}
    return {"input_sha256": digest(data), "http_date_page_rows": years, "prior_keys": len(review),
            "prior_reproduced": len(keys & review)}, keys


def retained_captures(work, context):
    """Recheck normalized slices, without promoting an aggregate to a raw source."""
    top = work / "public-indexes-20261201"
    indexes = (("capture-input.cdxj", "cdx-difference"), ("supplement.cdxj", "supplement-difference"),
               ("witnesses.cdxj", "witness-difference"), ("holdout/captures.cdxj", "holdout/cdx-difference"))
    summary, keys = {}, set()
    for filename, folder in indexes:
        ref = read(top / folder / "report.json")
        require(ref["authority"] == context.binding["id"], "unknown CDX audit authority")
        counts, group = Counter(), set()
        sha = hashlib.sha256()
        with (top / filename).open("rb") as f:
            for line, raw in enumerate(f, 1):
                sha.update(raw)
                counts["raw_lines"] += 1
                try:
                    item = parse_cdxj_line(raw.decode("utf8"), line)
                except (ValueError, KeyError, TypeError):
                    counts["unparsed"] += 1
                    continue
                if item["observed_year"] not in YEARS:
                    counts["noncore"] += 1
                    continue
                if (source_review._integrity(item["hostname"], item["observed_year"], context)
                        or not source_review._qualification({"format": "cdxj"}, item, {"profile": "capture_index"})):
                    counts["not_qualified"] += 1
                    continue
                counts["capture_index_qualified_rows"] += 1
                group.add((item["hostname"], item["observed_year"]))
        require(sha.hexdigest() == ref["input_sha256"], "CDX audit digest mismatch")
        summary[filename] = {**counts, "input_sha256": sha.hexdigest(), "qualified_keys": len(group)}
        keys.update(group)
    return summary, keys


def drum(work, inventory):
    path = work / "drum/EARLYWEB_1996_2000_part01.tar"
    original = "http://conservancy.umn.edu/bitstream/11299/200445/1/" + path.name
    require(original.encode() in (work / "drum-landing.html").read_bytes(), "missing DRUM landing witness")
    source = "https://web.archive.org/web/20200109191049id_/" + original
    sha = "aafc78218c370448ccb2d59fb1d46315587ef00bd76881a7174ee94493cc7605"
    inv = drum_graph.inspect_members(path, source_url=source, input_sha256=sha, input_bytes=244580352)
    known = read(inventory)["members"]
    members, whole, tail = [], set(), set()
    for m in inv.members:
        if not m.partial:
            item = known[Path(m.name).name]
            require((item["original"], item["offset"], item["sha256"]) == (m.name, m.data_offset, m.csv_sha256),
                    "DRUM inventory mismatch")
        counts = Counter()
        target = tail if m.partial else whole
        for edge in drum_graph.iter_edges(inv, m, stats=counts):
            if edge.source:
                target.add((edge.source, edge.stamp.year))
            if edge.target:
                target.add((edge.target, edge.stamp.year))
        members.append({**m.__dict__, "partial": m.partial, "qc": counts})
    tail.difference_update(whole)
    return {"doi": drum_graph.DOI, "input_prefix_sha256": sha, "input_bytes": inv.input_bytes,
            "recovery_url": source, "members": members}, whole, tail


def compare(context, baseline, prior, families):
    by_year, result = {}, {}
    for y in YEARS:
        test = {h.encode("ascii") for keys in families.values() for h, year in keys if year == y}
        sha = hashlib.sha256()
        with (baseline / f"{y}.txt").open("rb") as f:
            while data := f.read(4 * 1024 * 1024):
                if not data.endswith(b"\n"):
                    data += f.readline()
                sha.update(data)
                test.difference_update(data.splitlines())
        require(sha.hexdigest() == context.binding["annual_sha256"][str(y)], "baseline digest mismatch")
        by_year[y] = {x.decode("ascii") for x in test}
    for name, keys in families.items():
        outside = {(h, y) for h, y in keys if h in by_year[y]}
        valid = {(h, y) for h, y in outside if not source_review._integrity(h, y, context)}
        rejected = Counter(h.rsplit(".", 1)[-1] for h, _ in outside - valid)
        result[name] = {"distinct_syntax_keys": len(keys), "outside_b": len(outside),
                        "outside_b_by_year": Counter(y for _, y in outside),
                        "outside_b_policy_valid": len(valid), "already_in_prior": len(valid & prior),
                        "outside_b_and_prior": len(valid - prior),
                        "outside_b_and_prior_sha256": digest(json.dumps(sorted(valid - prior)).encode()),
                        "outside_b_top_excluded_tlds": dict(sorted(
                            rejected.items(), key=lambda item: (-item[1], item[0]))[:8])}
    return result


def replay(work, cmu, inventory, cache):
    base = work / "d140-74c0934/prior-r6"
    config = read(base / "review.json")
    frozen = read(work / "d140-74c0934/live-d140-20261220/state/consumer/authority/frozen.json")
    context = source_review.ReviewContext({**config, "baseline": None}, base, cache)
    try:
        pointer = read(base / "current-reviewed.json")
        ledger = base / pointer["ledger"]
        require(context.policy_sha256 == frozen["policy_sha256"] and context.binding["id"] == pointer["authority"]
                and digest(ledger.read_bytes()) == pointer["sha256"], "prior or policy mismatch")
        prior = {(r["hostname"], r["year"]) for r in objects(ledger)}
        captures, a = catalogue(work, context)
        pages, b = webkb(cmu, context)
        cdx, f = retained_captures(work, context)
        data = (work / "arquivo-pwa9609.csv").read_bytes()
        versions = list(rules.arquivo_rows(data, input_sha256=digest(data)))
        c = {(r["hostname"], r["year"]) for r in versions}
        graph, d, e = drum(work, inventory)
        comparison = compare(context, Path(config["baseline"]), prior,
                             {"pandora": a, "webkb": b, "pwa_mapping_screen_only": c, "cdx_slice_screen": f,
                              "drum_complete": d, "drum_prefix_additional": e})
        return {"schema": "d140.custodian.replay.v1", "authority": context.binding["id"],
                "policy_sha256": context.policy_sha256, "historical_tlds": list(context.historical_tlds),
                "prior_sha256": pointer["sha256"], "prior_keys": len(prior),
                "annual_sha256": context.binding["annual_sha256"], "pandora": captures, "webkb": pages,
                "pwa_mapping_screen_only": {"input_sha256": digest(data), "target_rows": len(versions)},
                "drum": graph, "cdx_slice_screen": cdx, "comparison": comparison,
                "ledger_writes": 0, "net_eed_claim": None}
    finally:
        context.close()


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    for arg in ("work", "cmu", "inventory", "out"):
        cli.add_argument("--" + arg, type=Path, required=True)
    args = cli.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        report = replay(args.work, args.cmu, args.inventory, Path(tmp))
    args.out.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf8")
    print(json.dumps(report["comparison"], ensure_ascii=True))
