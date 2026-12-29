"""Print only allowlisted numeric measurements from a local, private checkpoint."""
import argparse
import json
from pathlib import Path
import re


def numbers(data, fields):
    result = {}
    for key in fields.split():
        value = data.get(key)
        if type(value) in (int, float, bool):
            result[key] = value
        elif isinstance(value, str) and re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", value):
            result[key] = value
    return result


def aggregate(snapshot):
    out = numbers(snapshot, "at baseline revision searches outstanding_plans deferred_plans automatic_streak superseded_at_completion")
    out["export"] = numbers(snapshot["export"], "main held verified")
    out["net"] = numbers(snapshot["net"], "host_years net_eed publishers")
    out["hours"] = []
    for h in snapshot["hours"]:
        row = numbers(h, "start end closed resident_search_receipts_per_same_hour_eed transferred_out_eed approved_rules")
        row["channels"] = {ch: numbers(h["channels"].get(ch, {}),
                           "receipts results duplicate_urls new_domains duplicate_rate")
                           for ch in ("wiby","mwmbl","connected")}
        for kind in ("all_new","unattended_in_hour","delayed","assisted_in_hour","peers_in_hour"):
            row[kind] = numbers(h.get(kind,{}), "host_years net_eed publishers")
        row["tasks"] = numbers(h["tasks"], "registered claimed delivered physical_requests physical_bytes retries")
        row["other"] = numbers(h["other_first_publications"],
                              "held_keys held_eed exact_cdx_keys exact_cdx_eed printed_keys printed_eed other_keys other_eed")
        row["cohort"] = numbers(h["discovery_cohort"],
                               "admitted paid blocked covered no_rule previous retry shared filtered new review_error expired")
        row["adopted_by_type"] = numbers(h["adopted_by_type"], "bookmark list daily")
        row["probes"] = numbers(h["claimed_reports"], "probe_reports probe_requests unknown")
        out["hours"].append(row)
    return out


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("checkpoint", type=Path)
    print(json.dumps(aggregate(json.loads(cli.parse_args().checkpoint.read_bytes())), allow_nan=False))
