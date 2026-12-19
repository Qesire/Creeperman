"""Synthetic D140 originals and isolated nodes. No remote services."""
import hashlib
import io
import json
from contextlib import contextmanager
from pathlib import Path

from relevance_fixtures import target_task

from creeperman.d140.common import DEFAULT_LIMITS, MIB, uid
from creeperman.d140.frontier import Frontier
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker

KIND = "synthetic_fixture"


def cdx(host="new.com", stamp="19990919111213", **fields):
    obj = {"url": f"http://{host}/", "status": "200", "mime": "text/html", "digest": "sample", **fields}
    return ("com,new)/ " + stamp + " " + json.dumps(obj) + "\n").encode()


SAMPLE = cdx()


class Fleet:
    def __init__(self, root, *, limits=DEFAULT_LIMITS, soft=MIB, hard=2*MIB, requests=12, size=4*MIB,
                 nodes=("w", "peer")):
        self.root = Path(root)
        self.now = 10000.
        self.clock = lambda: self.now
        self.inputs = self.root / "inputs"
        self.inputs.mkdir(parents=True, exist_ok=True)
        self.limits = limits
        self.central = Frontier(self.root / "control", workers={name: ["cdxj"] for name in nodes},
                                providers={"provider": {"hosts": ["archive.example.org"], "interval_s": 0,
                                           "window_seconds": 3600, "requests": requests, "bytes": size}},
                                consumer_id="pc", data_kind=KIND, limits=limits, clock=self.clock, lease_seconds=60)
        self.box = Outbox(self.root / "w", "w", KIND, soft=soft, hard=hard, reserve=0)
        self.worker = self.restart()

    def restart(self, **kwargs):
        return Worker(self.box, self.central, inputs=self.inputs, limits=self.limits, clock=self.clock, **kwargs)

    def source(self, raw=SAMPLE, name="index"):
        digest = hashlib.sha256(raw).hexdigest()
        (self.inputs / digest).write_bytes(raw)
        return target_task({"source_id": "fixture:" + name, "origin_family": KIND,
                            "source_url": f"https://archive.example.org/indexes/{name}.cdxj",
                            "format": "cdxj", "input": {"sha256": digest, "bytes": len(raw)}})

    def enqueue(self, raw=SAMPLE, name="index", *, output=MIB, online=False, **kwargs):
        return self.central.enqueue(self.source(raw, name), provider="provider", contract="fixture",
            transport="https" if online else "retained", requests_max=2 if online else 0,
            bytes_max=MIB if online else 0, output_max_bytes=output, **kwargs)["task_id"]

    def claim(self, node="w", limit=1, **kwargs):
        return {"request_id": uid(), "node_id": node, "limit": limit, "capabilities": ["cdxj"],
                "available_outbox_bytes": 2*MIB, "available_scratch_bytes": 4*MIB, **kwargs}

    def pending(self):
        return self.central.list_pending("pc")["batches"]

    def ack(self, entries=None):
        receipts = [{"batch_id": m["batch_id"], "receipt_id": uid(), "node_id": m["node_id"],
                     "sha256": m["payload_sha256"], "persisted_at": self.now, "durability": "local-durable"}
                    for m in (e["manifest"] for e in entries or self.pending())]
        return {"request_id": uid(), "consumer_id": "pc", "receipts": receipts}


def config(root, *, prior=()):
    import importlib.util

    from creeperman.core import audit_binding, canonical, sha

    spec = importlib.util.spec_from_file_location(
        "d140_fixture", Path(__file__).parents[1] / "examples" / "make_fixture.py")
    sample = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sample)
    base, audit, model, _ = sample.make(root / "fixture")
    binding = audit_binding(audit, model)[0]
    original = root / "original.jsonl"
    original.write_bytes(b"".join(canonical({"hostname": h, "year": y, "authority": binding["id"],
        "validation_status": "verified_web_year", "rule_version": "fixture-v1", "reviewer": "fixture",
        "evidence_id": f"fixture-{h}-{y}", "reason": "synthetic prior"}) for h, y in prior))
    pointer = root / "original-pointer.json"
    pointer.write_bytes(canonical({"ledger": original.name, "sha256": sha(original),
                                   "authority": binding["id"], "host_years": len(prior), "data_kind": KIND}))
    rule = {"id": "fixture", "profile": "capture_index", "origin_family": KIND,
            "trusted_scope": {"origin": "https://archive.example.org", "path_prefix": "/indexes/"},
            "reviewer": "synthetic-test", "reason": "fixture", "date_semantics": "archive_capture_timestamp",
            "statuses": [200], "mimetypes": ["text/html"]}
    return {"audit": str(audit), "baseline": str(base), "model": str(model),
            "reviewed_pointer": str(pointer), "data_kind": KIND,
            "source_review": {"data_kind": KIND, "rule_version": "fixture-v1", "rules": [rule]}}


def lose_once(monkeypatch, instance, name):
    original = getattr(instance, name)
    seen = []

    def call(*args, **kwargs):
        result = original(*args, **kwargs)
        seen.append((args, result))
        if len(seen) == 1:
            raise ConnectionError("lost after commit")
        return result
    monkeypatch.setattr(instance, name, call)
    return seen


def responses(*values):
    iterator = iter(values)

    @contextmanager
    def opener(url, agent, timeout):
        status, headers, raw = next(iterator)
        stream = io.BytesIO(raw)
        stream.status, stream.getheaders = status, lambda: headers.items()
        yield stream

    return opener
