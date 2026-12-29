"""Lossless, receipt-only processing of already verified empty native packets.

The receiver has checked the bound task, frame length and digest. A genuinely empty parser segment cannot yield a decision under any
per-row rule. There is no parser/review file pair and no open scoring scope.
A verifier still has the entire original transport envelope, receipt and hash.
"""
from __future__ import annotations

import os
from pathlib import Path

from .task_header import EMPTY, empty as eligible
from .common import checked, database, decode, digest, fingerprint, mkdir, publish, require, sync_dir

VERSION = "d140.transport.empty.v1"


def build(entry, receipt, *, policy, authority, reviewed, version):
    task, m = entry["task"], entry["manifest"]
    bid = digest(m["batch_id"])
    require(eligible(entry) and receipt["batch_id"] == bid and receipt["sha256"] == digest(m["payload_sha256"])
            and receipt["node_id"] == m["node_id"] and receipt["durability"] == task["durability"],
            "empty segment is not bound to its delivery")
    result = dict(transport=VERSION, batch_id=bid, review_version=digest(version), authority=authority,
                  policy_sha256=digest(policy), reviewed_sha256=digest(reviewed), review_sha256=EMPTY["sha256"],
                  observations=0, source_links=0, rejected=0, unique_hosts=0, dated_keys=0, gaps=0,
                  qualified_keys=0, pending_keys=0, baseline_keys=0, review_snapshot_keys=0, undated=0,
                  review_s=0.0, net_eed="0", new_count=0, state="review_pending" if
                  m["binding"]["inspection"] == "complete_without_scope" else "no_observations")
    return dict(result, transport_sha256=fingerprint([VERSION, entry, receipt, result]))


def validate(entry, receipt, result):
    require(result == build(entry, receipt, policy=result["policy_sha256"], authority=result["authority"],
                            reviewed=result["reviewed_sha256"], version=result["review_version"]),
            "modified empty packet receipt")


def delivery(root, entry, receipt, result, *, kind, authority):
    bid = digest(result["batch_id"])
    rel = Path("receipts") / "received" / (bid + ".json")
    body = decode((root / rel).read_bytes())
    require(body["entry"] == entry and body["receipt"] == receipt and result["authority"] == authority
            and kind == entry["task"]["data_kind"], "different empty packet identity")
    validate(entry, receipt, result)
    m = entry["manifest"]
    yield checked(root / "evidence" / (bid + ".ndjson.zst"), m["compressed_bytes"], m["payload_sha256"])
    yield root / rel


def prepare(inbox, entries, coordinator, version):
    """Verify custody once, moving files only after all input hashes match.

    The single-writer settlement lock fences recovery. File moves complete
    before the ordinary finish_round transaction publishes any result.
    """
    candidates = {m["batch_id"]: e for e in entries if eligible(e) for m in [e["manifest"]]}
    if not candidates:
        return {}
    plans, result = [], {}
    with database(inbox.path) as db:
        for bid, entry in candidates.items():
            m = entry["manifest"]
            path = inbox.receipt_path(digest(bid))
            body = decode(path.read_bytes())
            row = db.execute("SELECT receipt,entry FROM incoming WHERE batch_id=? AND state='ACKED'",
                             (bid,)).fetchone()
            require(row and body["consumer_id"] == inbox.consumer and body["entry"] == decode(row["entry"]) == entry
                    and body["receipt"] == decode(row["receipt"]) and entry["task"]["data_kind"] == inbox.kind
                    and body["file"] == inbox.file(bid).relative_to(inbox.root).as_posix(),
                    "wrong empty packet custody")
            receipt = body["receipt"]
            prior = db.execute("SELECT result FROM reviews WHERE batch_id=? AND version=?", (bid, version)).fetchone()
            if prior:
                saved = decode(prior[0])
                if "transport" not in saved:
                    continue
                validate(entry, receipt, saved)
                require(saved["authority"] == coordinator.binding["id"] and saved["policy_sha256"] ==
                        coordinator.review.policy_sha256, "empty review identity changed")
                result[bid] = saved
            else:
                from .review_store import access
                if access(inbox.root/"reviews"/bid/version/"prepared.json").exists():
                    continue
                result[bid] = build(entry, receipt, policy=coordinator.review.policy_sha256,
                                    authority=coordinator.binding["id"], reviewed=coordinator._meta("published_sha256"),
                                    version=version)
            incoming = inbox.file(bid)
            archived = inbox.root / "evidence" / incoming.name
            for target in ([archived, incoming] if archived.exists() and incoming.exists() else
                           [archived] if archived.exists() else [incoming]):
                checked(target, m["compressed_bytes"], m["payload_sha256"])
            plans.append((incoming, archived))
    if plans:
        mkdir(inbox.root / "evidence")
        for src, dst in plans:
            if not dst.exists():
                if os.name == "nt":
                    publish(src, dst)
                else:
                    os.link(src, dst)
        # A crash may leave both names. Do not remove a single source
        # until the entire set of new names is durable.
        sync_dir(inbox.root / "evidence")
        for src, _ in plans:
            src.unlink(missing_ok=True)
        sync_dir(inbox.incoming)
    return result
