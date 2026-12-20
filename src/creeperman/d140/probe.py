"""Optional exact B membership. Dated keys only; no review, deletion or acquisition authority."""

from __future__ import annotations

import argparse
import threading
import time
from contextlib import contextmanager
from pathlib import Path

from ..baseline_index import BaselineIndex
from ..core import YEARS, audit_binding, host
from .common import DEFAULT_LIMITS, KINDS, SCHEMA, Limits, decode, digest, fingerprint, integer, require, wire
from .protocol import batch_id

VERSION = "d140.exact-probe.v1"


def keys(rows):
    result = []
    for row in rows:
        year, name = row.get("observed_year"), row.get("hostname")
        if (
            row.get("type") == "observation"
            and row.get("kind") == "capture_index_hint"
            and name
            and type(year) is int
            and year in YEARS
            and host(name, candidate=False) == name
        ):
            result.append((year, name))
        else:
            result.append(None)
    return result


def request(manifest, candidates, binding, kind):
    require(
        kind in KINDS
        and manifest["schema_version"] == SCHEMA
        and batch_id(manifest) == manifest["batch_id"]
        and len(candidates) == manifest["record_count"],
        "probe requires a bound physical range",
    )
    return {
        "schema": VERSION,
        "authority": digest(binding),
        "data_kind": kind,
        "batch_id": manifest["batch_id"],
        "payload_sha256": manifest["payload_sha256"],
        "coverage": manifest["coverage"],
        "physical": len(candidates),
        "keys": [list(k) for k in sorted(set(candidates) - {None})],
    }


def validate(query, pin, kind, limits):
    require(
        set(query)
        == {"schema", "authority", "data_kind", "batch_id", "payload_sha256", "coverage", "physical", "keys"}
        and query["schema"] == VERSION
        and query["data_kind"] == kind
        and query["authority"] == pin
        and len(wire(query)) <= limits.rpc,
        "wrong baseline or probe scope",
    )
    digest(query["batch_id"])
    digest(query["payload_sha256"])
    physical = integer(query["physical"], 1, limits.records)
    bounds = query["coverage"]
    require(
        set(bounds) == {"start", "end"} and integer(bounds["end"], 2) - integer(bounds["start"], 1) == physical,
        "inconsistent probe range",
    )
    names = query["keys"]
    require(isinstance(names, list) and 0 < len(names) <= physical, "no dated probe keys")
    previous = None
    for pair in names:
        require(
            isinstance(pair, list)
            and len(pair) == 2
            and integer(pair[0]) in YEARS
            and isinstance(pair[1], str)
            and host(pair[1], candidate=False) == pair[1]
            and (previous is None or previous < pair),
            "noncanonical probe keys",
        )
        previous = pair


class Frozen:
    def __init__(self, index, authority, kind, limits=DEFAULT_LIMITS):
        require(kind in KINDS, "missing baseline data kind")
        self.index, self.authority, self.kind, self.limits = index, digest(authority), kind, limits
        self.lock = threading.Lock()

    def probe(self, query):
        validate(query, self.authority, self.kind, self.limits)
        names = query["keys"]
        start = time.perf_counter_ns()
        with self.lock:
            self.index.verify_sources()
            mask = bytearray((len(names) + 7) // 8)
            for n, (year, name) in enumerate(names):
                if self.index.contains(year, name):
                    mask[n // 8] |= 1 << (n % 8)
            self.index.verify_sources()
        return {
            "authority": self.authority,
            "query": fingerprint(query),
            "hits": mask.hex(),
            "elapsed_ns": time.perf_counter_ns() - start,
        }


def receipt(query, reply, candidates):
    """Bind exact key positions, byte identities and the physical range, including all non-keys."""
    names = query["keys"]
    require(
        set(reply) == {"authority", "query", "hits", "elapsed_ns"}
        and reply["authority"] == query["authority"]
        and reply["query"] == fingerprint(query)
        and isinstance(reply["hits"], str)
        and len(reply["hits"]) == 2 * ((len(names) + 7) // 8)
        and query["physical"] == len(candidates)
        and names == [list(k) for k in sorted(set(candidates) - {None})],
        "unbound probe result",
    )
    mask = bytes.fromhex(reply["hits"])
    require(
        mask and mask.hex() == reply["hits"] and int.from_bytes(mask, "little") >> len(names) == 0,
        "invalid probe bitmap",
    )
    matched = {tuple(key) for n, key in enumerate(names) if mask[n // 8] & (1 << (n % 8))}
    return {
        **{k: v for k, v in query.items() if k != "keys"},
        "query": reply["query"],
        "reply_sha256": fingerprint(reply),
        "lookup_ns": integer(reply["elapsed_ns"]),
        "unique": len(names),
        "unique_hits": len(matched),
        "mask": reply["hits"],
        "dated": len(candidates) - candidates.count(None),
        "matched_rows": sum(key in matched for key in candidates),
        "request_bytes": len(wire(query)),
        "response_bytes": len(wire(reply)),
    }


@contextmanager
def open_baseline(config, *, prepare=False):
    config = Path(config).resolve()
    cfg = decode(config.read_bytes())
    limits = Limits(**cfg.get("limits", {}))

    def path(key):
        return config.parent / cfg[key]

    authority, annual = audit_binding(path("audit"), path("model"))
    require(authority["id"] == digest(cfg["authority"]), "unexpected B authority")
    with BaselineIndex(path("baseline"), annual, path("index"), build_if_missing=prepare) as index:
        yield Frozen(index, authority["id"], cfg["data_kind"], limits)


def main(argv=None):
    from .registry import address
    from .transport import Server

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("action", choices=("prepare", "check", "serve"))
    args = parser.parse_args(argv)
    with open_baseline(args.config, prepare=args.action == "prepare") as frozen:
        if args.action != "serve":
            print(wire(dict(authority=frozen.authority, metrics=frozen.index.metrics)).decode())
            return
        opts = decode(args.config.read_bytes())["listen"]
        root = args.config.resolve().parent
        tokens = {name: (root / path).read_text("ascii").strip() for name, path in opts["token_files"].items()}
        bind = address(opts["host"]), integer(opts["port"], 1, 65535)
        with Server(
            bind,
            tokens,
            probe=frozen,
            limits=frozen.limits,
            cert_file=root / opts["cert_file"],
            key_file=root / opts["key_file"],
        ) as service:
            service.serve_forever()


if __name__ == "__main__":
    main()
