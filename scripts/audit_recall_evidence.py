"""Read-only audit of a collection snapshot. Outputs are diagnostic and never annual lists."""
from __future__ import annotations
from pathlib import Path
from collections import Counter
from decimal import Decimal
import argparse, csv, gzip, json, os, re, sys, tempfile
from datetime import datetime
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from creeperman.core import sha, weights, bit
from creeperman.recall_evidence import SCHEMA, assess, diagnostic_scope, matches_url


def load(path):
    return json.loads(path.read_bytes())


def lines(file):
    return [json.loads(s) for s in file.read_bytes().splitlines() if s]


def key(row):
    return row["year"], row["hostname"]


def require(ok, why):
    if not ok:
        raise ValueError(why)


def proposals(batch, binding):
    """Relink the existing local proposals to their independent supporting receipts."""
    raw = batch / "inputs"
    legacy = lines(raw / "reviewed.jsonl")
    loc = {key(x): x for x in lines(raw / "locators.jsonl")}
    allowed = {key(x) for x in lines(raw / "legacy_export_membership.jsonl")}
    nla = {key(x): x for x in lines(raw / "pandora.jsonl")}
    source = {"inputs/reviewed.jsonl": legacy}
    for name in ("inputs/directory_evidence.jsonl", "inputs/consultants.jsonl"):
        source[name] = lines(batch / name)
    trusted = {}
    for r in lines(batch / "evidence/annual.jsonl"):
        k = key(r)
        year, name = k
        group = r["group"]
        require(k not in trusted and all(r.get(m) for m in
                ("id", "locator", "source", "source_file", "date_basis", "method", "reference"))
                and re.fullmatch("[0-9a-f]{64}", r["source_sha256"]), "invalid local record")
        f, num = r["reference"].rsplit("#", 1)
        require(int(num) > 0, "bad reference")
        if group == "new_cdx":
            require(re.fullmatch(r"inputs/archive/[a-zA-Z0-9_-]+\.body", f)
                    and sha(batch/f) == r["source_sha256"], "capture SHA mismatch")
            a = load(batch/f)
            c = dict(zip(a[0], a[int(num)], strict=True))
            require(datetime.strptime(c["timestamp"], "%Y%m%d%H%M%S").year == year
                    and c["original"] == r["original_url"] and matches_url(c["original"], name),
                    "bad direct capture")
        else:
            q = source[f][int(num) - 1]
            require(key(q) == k, "wrong linked year or hostname")
            if f == "inputs/reviewed.jsonl":
                require(k in allowed and q["authority"] == binding
                        and q["validation_status"] == "verified_web_year"
                        and q["source_sha256"] == r["source_sha256"] == loc[k]["source_sha256"]
                        and loc[k].get("year_evidence_for_target") is not False
                        and q.get("evidence", {}).get("year_evidence_for_target") is not False
                        and q["record_locator"] == r["locator"] and q.get("original_url") == r["original_url"]
                        and group == "reviewed_" + q["evidence_type"], "unbound legacy row")
                if r["original_url"]:
                    require(matches_url(r["original_url"], name), "wrong legacy target")
                else:
                    z = nla[k]
                    target = z["target_as_archived"]
                    require(matches_url(target if "://" in target else "http://" + target, name)
                            and z["year"] == int(z["date"][:4])
                            and z["source_sha256"] == r["source_sha256"]
                            and z["source_url"] == r["source"], "catalogue binding")
            else:
                require(q["sha256"] == r["source_sha256"] and q["source_url"] == r["source"]
                        and q["original_url"] == r["original_url"] and matches_url(r["original_url"], name),
                        "wrong entry URL")
                if group == "new_consultants_directory":
                    require(q["directory_field"].strip().rstrip(":") in ("URL", "Company URL")
                            and q["title"] and int(q["publication_date"][:4]) == year == int(q["member_date"][:4])
                            and q["locator"] == r["locator"], "missing consultant entry")
                else:
                    require(group in ("new_iana_web_directory", "new_debian_bookmarks")
                            and int(q["date_evidence"]["date"][:4]) == year and q["href_host"] == name
                            and q["entry_structure_test"] == "exact_selector_reproduced_wrong_position_rejected",
                            "directory evidence required")
        trusted[k] = r
    return legacy, loc, trusted


def audit(work, snapshot, since, out):
    batch = work / "submit/batch"
    audit = load(batch / "inputs/baseline_summary.json")
    base = Decimal(str(audit["core_total"]["equivalent_english_domains"]))
    model = batch / "inputs/q2_tld_top_langs.json"
    w = weights(model)
    tld_file = ROOT / "config/iana_tlds_2026-12-02.txt"
    require(sha(tld_file) == load(tld_file.with_suffix(".json"))["sha256"], "changed TLD snapshot")
    tlds = {x.lower() for x in tld_file.read_text(encoding="ascii").splitlines()
            if x and not x.startswith("#")}
    file = work / "cloud" / (snapshot + ".json.gz")
    with gzip.open(file) as stream:
        doc = json.load(stream)
    snap = doc["snapshot"]
    require(snap["baseline"] == audit["baseline"], "baseline mismatch")
    old, loc, local = proposals(batch, snap["baseline_binding"])
    require(len(old) == doc["reviewed"], "reconcile the historical receipts first")
    old_keys = {key(row) for row in old}
    old_names = {k[1] for k in old_keys}
    local_names = {k[1] for k in local}
    batch_keys = {}
    for label in since:
        for r in lines(work / "discovery6" / label / "records.jsonl"):
            require(key(r) not in batch_keys, "repeated batch key")
            batch_keys[key(r)] = label
    baseline_seen = {r["hostname"] for r in doc["rows"] if r["baseline_mask"]}
    prior_names = baseline_seen | old_names | local_names
    totals = Counter()
    amounts = Counter()
    unique = set()
    referenced = set()
    unresolved_names = set()
    audit_name = "decisions.jsonl.gz"
    def add(metric, value):
        totals[metric] += 1
        amounts[metric] += value
    with gzip.open(out/audit_name, "wt", encoding="utf8", compresslevel=3) as ledger:
        def examine(y, h, r, ref, srcfile, locator, url, digest):
            k = y, h
            require(k not in unique and srcfile and locator is not None and url and digest and ref, "incomplete receipt")
            unique.add(k)
            entry = local.get(k)
            code, risks = assess(h, y, r, tlds, local_group=entry and entry["group"],
                                 withheld=k in old_keys and not entry)
            amount = w.get(h.rsplit(".", 1)[-1], Decimal(0)) if y else Decimal(0)
            if entry:
                require(Decimal(str(entry["weight"])) == amount, "weight mismatch on linked local record")
                require(code == "local_proposal", "proposal integrity recheck required")
                referenced.add(k)
                add("local/" + entry["review"], amount)
                add("group/" + entry["group"], amount)
                if k in loc and not loc[k].get("local_sha256_verified"):
                    add("local/needs_source_copy", amount)
            if y:
                add("gross", amount)
                add("decision/" + code, amount)
                for reason in risks:
                    add("flag/" + reason, amount)
                if any(s in risks for s in ("file_or_code_review", "matches_member_filename")):
                    add("flag/any_file_review", amount)
                if k in batch_keys:
                    add("turn", amount)
                    add("turn/" + code, amount)
                    for reason in risks:
                        add("turn-flag/" + reason, amount)
                if h in baseline_seen:
                    add("already_in_another_baseline_year", amount)
            else:
                add("undated", amount)
            if code not in {"local_proposal", "hostname_quarantine", "semantic_review",
                            "prior_exclusion"} and h not in prior_names:
                unresolved_names.add(h)
            row = dict(hostname=h, year=y, scope="raw_observation" if y else "undated",
                       source_file=srcfile, locator=locator, source_url=url, sha256=digest,
                       reference=ref, reason=code, flags=risks,
                       normalization="exact lowercase; no invented variants or years",
                       already_in_baseline_any_year=h in baseline_seen,
                       hold_from_active_pool=h in prior_names or code in ("hostname_quarantine", "semantic_review", "prior_exclusion"),
                       annual_export=False, verification_route="exact_host_target_year_web_evidence" if y else "establish_year",
                       local_reference=entry["reference"] if entry else None)
            ledger.write(json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
        for row in doc["rows"]:
            r = row["first"]
            y, h = key(row)
            if y:
                require(key(r) == (y,h) and not (row["baseline_mask"] | row["reviewed_mask"]) & bit(y),
                        "unresolved membership")
                require(Decimal(row["weight_if_approved"]) == w.get(h.rsplit(".", 1)[-1], Decimal(0)),
                        "raw weight mismatch")
            ref = f"{row['batch_digest']}/{row['line']}"
            examine(y,h,r,ref,r.get("source_file") or r.get("source_row") or r["source_url"],
                    r["locator"],r["source_url"],r["sha256"])
        for row in old:
            item = loc[key(row)]
            examine(row["year"],row["hostname"],item,row["evidence_id"],item.get("source_file") or "locators.jsonl",
                    row["record_locator"],item["source_url"],row["source_sha256"])
    require(referenced == local.keys() and set(batch_keys) <= unique, "unmatched evidence or source batch")
    require(totals["gross"] == len(old) + snap["counts"]["unreviewed_year"], "count does not reconcile")
    summary = dict(schema=SCHEMA, snapshot=snap["snapshot"], baseline=snap["baseline"],
                   snapshot_file=file.name, raw_rows=len(unique), local_origin="previous_local_proposals_only",
                   layers={k: [n, f"{amounts[k]:.4f}"] for k,n in sorted(totals.items())},
                   unverified_distinct_prior_absent=len(unresolved_names),
                   active_pool_exported=False, decisions_file=audit_name, decisions_sha256=sha(out/audit_name),
                   input_sha256=sha(file), tld_sha256=sha(tld_file), weights_sha256=sha(model),
                   proposal_sha256=sha(batch/"evidence/annual.jsonl"), **diagnostic_scope(base))
    (out/"audit.json").write_text(json.dumps(summary,ensure_ascii=False,indent=2)+"\n","utf8")
    return summary


def run(work, version, labels):
    if not re.fullmatch(r"export[0-9]+", version) or not all(re.fullmatch("[a-z][0-9a-z]*",s) for s in labels):
        raise ValueError("invalid version or batch")
    out = work / "guardrail" / version
    out.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out) as temp:
        tmp = Path(temp)
        data = audit(work,version,labels,tmp)
        for name in ("decisions.jsonl.gz", "audit.json"):
            os.replace(tmp/name, out/name)
    print(data["snapshot_file"],data["layers"]["gross"],data["layers"].get("decision/local_proposal"),
          data["decisions_sha256"])


if __name__ == "__main__":
    ap=argparse.ArgumentParser()
    ap.add_argument("work",type=Path)
    ap.add_argument("version")
    ap.add_argument("labels",nargs="*")
    args=ap.parse_args()
    run(args.work.resolve(),args.version,args.labels)

