"""Generate private loopback-only configs and optionally run the D140 rehearsal.

This is synthetic_fixture throughout. A local directory simulates the cold
mount, and the stopped receiver simulates unavailability, not a power failure.
"""
from __future__ import annotations

import argparse
import json
import secrets
import socket
import subprocess
import sys
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path

from make_fixture import make

from creeperman.core import audit_binding, canonical, sha
from creeperman.d140.common import MIB, require, save
from creeperman.source_execution import SCHEMA
from creeperman.source_semantics import describe

KIND = "synthetic_fixture"
HOST = "127.0.0.1"


def fixture(root):
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    baseline, audit, model, _ = make(root / "reference")
    authority, _ = audit_binding(audit, model)
    prior = root / "prior.jsonl"
    prior.write_bytes(canonical({"authority": authority["id"], "rule_version": "fixture-v1",
        "hostname": "prior.com", "year": 1999, "validation_status": "verified_web_year",
        "evidence_id": "synthetic-prior", "reviewer": "fixture", "reason": "synthetic prior"}))
    save(root / "pointer.json", {"authority": authority["id"], "data_kind": KIND, "ledger": prior.name,
                                 "host_years": 1, "sha256": sha(prior)})
    rule = {"id": "fixture", "profile": "capture_index", "origin_family": KIND,
            "trusted_scope": {"origin": "https://archive.example.org", "path_prefix": "/indexes/"},
            "reviewer": "fixture", "reason": "synthetic example only", "date_semantics": "archive_capture_timestamp",
            "statuses": [200], "mimetypes": ["text/html"]}
    save(root / "review.json", {"baseline": baseline.relative_to(root).as_posix(), "audit": "reference/audit.json",
          "model": "reference/model.json", "reviewed_pointer": "pointer.json", "data_kind": KIND,
          "source_review": {"rule_version": "fixture-v1", "data_kind": KIND, "rules": [rule]}})
    inputs = root / "inputs"
    inputs.mkdir()
    raw = b"".join(b"com,fixture)/ " + stamp + b" " + canonical({
        "url": f"http://{host}/", "mime": "text/html", "status": str(status), "digest": f"synthetic-{line}"})
        for line, (host, stamp, status) in enumerate([
            ("same.org", b"19990101000000", 200), ("prior.com", b"19990101000000", 200),
            ("new.com", b"19990101000000", 200), ("www.new.com", b"19990101000000", 200),
            ("new.com", b"19990201000000", 200), ("pending.org", b"19990101000000", 403),
            ("undated.org", b"copyright-1999", 200)], 1))
    original = inputs / "sample"
    original.write_bytes(raw)
    checksum = sha(original)
    original.rename(inputs / checksum)
    url = "https://archive.example.org/indexes/sample.cdxj"
    source = {"source_id": "fixture:index", "origin_family": KIND, "source_url": url, "format": "cdxj",
              "source_role": "original", "input": {"sha256": checksum, "bytes": len(raw)},
              "source_semantics": describe({"kind": "file_descriptor", "identity": url, "url": url,
                  "metadata_locator": "synthetic-fixture:sample", "temporalCoverage": "1996/2001"})}
    save(root / "admissions.jsonl", {"source": source, "provider": "fixture", "contract": SCHEMA,
                                    "output_max_bytes": MIB, "transport": "retained", "node_id": "one"})
    (root / "cold").mkdir()
    for key in ("worker", "consumer", "reader"):
        (root / (key + ".token")).write_text(secrets.token_hex(32), encoding="ascii")
    with socket.socket() as first, socket.socket() as second:
        first.bind((HOST, 0))
        second.bind((HOST, 0))
        center, port = first.getsockname()[1], second.getsockname()[1]
    common = {"data_kind": KIND, "limits": {"records": 2}, "isolation": "retained_only"}
    origin = f"http://{HOST}:{center}"
    save(root / "frontier.json", {**common, "role": "frontier", "state": "frontier",
          "frontier": {"workers": {"one": ["cdxj"]}, "consumer_id": "pc"},
          "supply": {"directory": "approved", "low": 1, "high": 3, "page": 8},
          "listen": {"host": HOST, "port": center, "token_files": {"one": "worker.token", "pc": "consumer.token"}}})
    save(root / "worker.json", {**common, "role": "worker", "state": "worker", "node_id": "one",
          "inputs": "inputs", "control": {"origin": origin, "token_file": "worker.token"},
          "outbox": {"soft": 1, "hard": MIB, "reserve": 0},
          "listen": {"host": HOST, "port": port, "token_files": {"pc": "reader.token"}}})
    save(root / "consumer.json", {**common, "role": "consumer", "state": "consumer", "consumer_id": "pc",
          "control": {"origin": origin, "token_file": "consumer.token"}, "review_config": "review.json",
          "consume": {"processes": 2}, "inbox": {"disk_reserve": 0, "backlog_bytes": 4*MIB},
          "vault": {"root": "cold", "vault_id": "fixture", "reserve": 0, "quota": 64*MIB},
          "readers": {"one": {"origin": f"http://{HOST}:{port}", "token_file": "reader.token"}}})
    return inputs / checksum


def _command(root, role, *args):
    return [sys.executable, "-m", "creeperman.d140", "--config", root / (role + ".json"), *args]


def step(root, role, *args):
    result = subprocess.run(_command(root, role, *args), stdout=subprocess.PIPE, check=True, timeout=180)
    return json.loads(result.stdout.splitlines()[-1])


@contextmanager
def service(root, role):
    with subprocess.Popen(_command(root, role, "serve"), stdout=subprocess.PIPE) as process:
        try:
            require(json.loads(process.stdout.readline())["state"] == "serving", "listener failed")
            yield
        finally:
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=30)


def run(root, original):
    jobs = root / "admissions.jsonl"
    replay = step(root, "consumer", "replay", root / "replay", "--admission", jobs, "--original", original)
    step(root, "consumer", "init-vault")
    step(root, "consumer", "freeze")
    queue = root / "approved"
    queue.mkdir()
    source = json.loads(jobs.read_bytes())
    feed = queue / "first.jsonl"
    feed.write_bytes(canonical(source) + canonical({**source, "start": 2, "end": 6}) + canonical(source))
    step(root, "frontier", "seal-sources", feed)
    supply = step(root, "frontier", "supply")
    require(supply["created"] == 1 and supply["rows"]["EXISTING"] == 2, "duplicate feed admission")
    require(step(root, "frontier", "supply")["state"] == "sources_exhausted", "stale feed cursor")
    with service(root, "frontier"), service(root, "worker"):
        produced = step(root, "worker", "work")
        require(produced["state"] == "complete", "expected a complete verified object")
        pressure = step(root, "worker", "work")
        require(pressure["reason"] == "outbox_pressure", "soft limit did not stop new claims")
        receipt = step(root, "consumer", "pull")
        require(receipt["acked"] == len(produced["accepted"]), "partial delivery")
        step(root, "worker", "work")
        cleaned = step(root, "worker", "work")
        require(cleaned["cleaned"] == receipt["acked"], "pending cleanup")
    result = step(root, "consumer", "consume")
    step(root, "consumer", "funnel", root / "funnel.jsonl")
    step(root, "frontier", "attempts", root / "attempts.jsonl")
    audit = step(root, "consumer", "trial-report", root / "audit-trial.json", "--attempts", root / "attempts.jsonl")
    require(audit["funnel"]["unique_hosts"] == 6 and audit["funnel"]["dated_keys"] == 5
            and audit["authority"]["net_keys"] == 2 and not audit["rates_withheld"], "trial audit failed")
    facts = root / "feedback.jsonl"
    header = step(root, "consumer", "feedback", facts)
    learned = step(root, "frontier", "learn", facts, "--receipt-sha256", header["receipt_sha256"])
    require(header["net_keys"] == 2 and learned["training_keys"] == 0, "unresolved object used for training")
    plan = step(root, "frontier", "agent-plan", root / "agent-plan.json")
    require(any(t["kind"] == "interpretation" for t in plan["tickets"]), "missing review follow-up")
    restored = step(root, "consumer", "restore", root / "verified-restore")
    count = sum(row["new_count"] for row in result["batches"])
    total = sum(Decimal(row["net_eed"]) for row in result["batches"])
    require(count == replay["compared_delta_keys"] == 2 and total == Decimal(replay["compared_delta_eed"]),
            "comparison failed")
    require(restored["version"] == result["backup"]["version"], "restore mismatch")
    summary = {"data_kind": KIND, "compared_delta_keys": count, "compared_delta_eed": str(total),
               "deduplicated_submissions": supply["rows"]["EXISTING"], "training_keys": learned["training_keys"],
               "agent_tickets": len(plan["tickets"]), "simulated_offline_bytes": pressure["used"], "acked": receipt["acked"],
               "cleaned": cleaned["cleaned"], "restored": restored["version"], "production_contribution": "0"}
    save(root / "trial.json", summary)
    print(json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    parser.add_argument("--run", action="store_true")
    args = parser.parse_args()
    sample = fixture(args.output)
    if args.run:
        run(args.output, sample)
