"""Refresh locally approved search conversions for the single search-journal writer.

No network or provider changes. A search result must match a committed
card by digest, query, strategy, position and URL before receiving credit.
"""
import argparse
from contextlib import closing
from hashlib import sha256
from pathlib import Path
import sqlite3
import time

from .common import decode, digest, integer, require, save
from .directory_attribution import admissions, attribute


def verified(rows, actions, cards):
    seen = {}
    for event in actions:
        for item in event.get("approved", ()):
            if "search" not in item:
                continue
            i = integer(item["search"], 0, len(rows)-1)
            if i not in seen:
                row = rows[i]
                raw = (cards/f"{i:04d}.json").read_bytes()
                require(sha256(raw).hexdigest() == digest(row["sha256"]), "search card digest mismatch")
                receipt = decode(raw)
                plan = receipt["plan"]
                require(plan["query"] == row["query"] and plan["strategy"] == row["strategy"]
                        and plan["completed"] == i and plan["started_at"] == row["start"]
                        and len(receipt["results"]) == row["count"], "search card scope mismatch")
                seen[i] = receipt["results"]
            results = seen[i]
            idx = integer(item["card"], 0, len(results)-1)
            url = results[idx]["url"]
            if item.get("https_probe") is True:
                from .directory_growth import public
                require(url.startswith("http://") and public(url)=="https://"+url[7:] and
                        item.get("card_url")==url, "unbound HTTPS candidate")
                url = public(url)
            require(url == item["url"], "search approval URL mismatch")
    return actions


def refresh(frontier, history, actions, cards, *, initial, now=None):
    """Call between searches, in the process that owns the history file."""
    before = history.read_bytes()
    data = decode(before)
    rows = data["searches"]
    with actions.open("rb") as src:
        approved = verified(rows, [decode(line) for line in src], cards)
    with closing(sqlite3.connect(frontier.resolve().as_uri()+"?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        result = attribute(db, rows, approved, initial=initial, children=admissions(db),
                           now=time.time() if now is None else now)
    if rows != result["searches"]:
        require(history.read_bytes() == before, "search journal changed during attribution")
        save(history, dict(data, searches=result["searches"]), replace=True)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("frontier", "history", "actions", "cards"):
        parser.add_argument("--"+name, required=True, type=Path)
    parser.add_argument("--initial", nargs="*", required=True,
                        help="services already registered before this approval journal")
    args = parser.parse_args()
    print(refresh(**vars(args))["strategy"])


if __name__ == "__main__":
    main()
