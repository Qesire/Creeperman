"""Small IA search responses. They never authorize a request to the real provider."""
from __future__ import annotations

import gzip
import hashlib

from creeperman.d140 import periodical
from creeperman.d140.common import mkdir, wire


def inputs(tmp_path, *, blocked=(), history=None):
    mkdir(tmp_path)
    data = gzip.compress(b"".join(blocked), mtime=0)
    seed = {"history": history or {}, "query": [], "hash": hashlib.sha256(data).hexdigest()}
    reserved, config = tmp_path / "reserved.gz", tmp_path / "seed.json"
    reserved.write_bytes(data)
    config.write_bytes(wire(seed))
    return {"seed": config, "reserved": reserved}


def document(item="issue-1999", **changes):
    return {"identifier": item, "collection": ["fixture-news"], "date": "1999-06-01",
            "year": 1999, "format": ["DjVuTXT"], "title": "Weekly news", **changes}


def page(*docs, start=0, found=None):
    return wire({"response": {"docs": docs, "start": start,
                              "numFound": start + len(docs) if found is None else found}})


def witness(tmp_path, item="issue-1999", kind="synthetic_fixture", **changes):
    raw = page(document(item, **changes))
    program = periodical.generator()
    url = program.url(program.CONSTRAINT + "collection:fixture-news", 1)
    proof = periodical.record_page(tmp_path / "pages", raw, kind=kind, topic="fixture", url=url, fetched_at=10000)
    row, = program.candidates(raw, url, set(), {})[0]
    return periodical.descriptor(row, proof)
