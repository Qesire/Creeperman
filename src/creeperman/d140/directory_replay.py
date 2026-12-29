"""Offline preview from a paid Frontier page receipt and an existing processed batch.

Run in the private controller working directory. This command has no network
or approval path. Its output contains original URLs and must remain private.
"""
from __future__ import annotations

import argparse
import base64
from contextlib import closing
import hashlib
from pathlib import Path
from types import SimpleNamespace

from .. import source_review
from . import cloud, directory_editions, directory_watch, edition_awards, local, portal
from .common import decode, digest, fingerprint, require, save, sha, wire


def verified_page(hub, item):
    raw = base64.b64decode(item["content"], validate=True)
    row = hub.execute("""SELECT a.provider,a.url_sha256,b.bytes,b.sha256 FROM discovery_attempts a
        JOIN discovery_responses b USING(attempt_id) WHERE a.attempt_id=? AND a.lane='pages'
        AND a.node_id='seeder' AND a.reason='directory_index_received' AND a.reported<a.expires""",
        (item["attempt_id"],)).fetchone()
    require(row and row[1] == fingerprint(item["url"]) and row[2] == len(raw)
            and row[3] == hashlib.sha256(raw).hexdigest(), "unverified original")
    return raw, dict(url=item["url"], sha256=row[3], bytes=row[2], provider=row[0],
                     attempt_id=item["attempt_id"])


def packets_for(inbox, parts):
    packets = []
    for part in parts:
        batch = part["batch_id"]
        with portal.readonly(inbox.path) as db:
            row = db.execute("SELECT result FROM incoming WHERE batch_id=? AND state='PROCESSED'",
                             (batch,)).fetchone()
        require(row and row[0], "pending directory evidence")
        item = edition_awards.packet(inbox, batch, decode(row[0])["review_version"])
        require(item["task"]["d140"]["manifest"] == part["manifest"], "different Frontier segment")
        item["_directory_rows"] = {}
        packets.append(item)
    return packets


def preview(controller, frontier, batch, snapshot, reviewer, cache):
    cfg = decode(controller.read_bytes())
    root, baseline = Path(cfg["state"]), Path(cfg["controller"]["baseline"])
    inbox = SimpleNamespace(root=root, path=root/"inbox.sqlite", kind="recorded")
    with portal.readonly(frontier) as hub:
        raw, receipt = verified_page(hub, decode(snapshot.read_bytes()))
        row = hub.execute("SELECT attempt_id FROM batches WHERE batch_id=?", (digest(batch),)).fetchone()
        require(row, "missing Frontier batch")
        parts = directory_watch._parts(hub, row[0])
        require(parts and batch in {p["batch_id"] for p in parts}, "unconfirmed receipt group")
    packets = packets_for(inbox, parts)
    authority = root/"authority"
    pin = sha(authority/"frozen.json")
    frozen = decode((authority/"frozen.json").read_bytes())
    config = local._configuration(inbox, cloud.settings(root, baseline, inbox.kind))
    with portal.readonly(authority/"ledger.sqlite") as ledger:
        prior = set(map(tuple, ledger.execute("SELECT year,hostname FROM discovery_seen")))
    with closing(source_review.ReviewContext(config, Path.cwd(), cache)) as context:
        require(not context.diagnostics and context.policy_sha256 == frozen["policy_sha256"]
                and context.binding == frozen["authority"] and context.rule_version == frozen["rule_version"],
                "different directory policy")
        plans, counts = directory_editions.compile_plans(packets, raw, context, pin, prior,
                                                        reviewer=reviewer, receipt=receipt)
        context.index.verify_sources()
        require(sha(authority/"frozen.json") == pin, "authority changed")
    return dict(plans=plans, counts=counts, original_attempt=row[0], freeze=pin)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--controller", type=Path, required=True)
    parser.add_argument("--frontier", type=Path, required=True)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--batch", required=True)
    parser.add_argument("--reviewer", required=True)
    parser.add_argument("--private", type=Path, required=True)
    args = parser.parse_args()
    result = preview(args.controller, args.frontier, args.batch, args.snapshot, args.reviewer,
                     args.private/"cache")
    save(args.private/"drafts"/(fingerprint(result)+".json"), result)
    print(wire(dict(draft=fingerprint(result), counts=result["counts"])).decode())


if __name__ == "__main__":
    main()
