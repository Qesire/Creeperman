"""Compare one retained whole original against D139 with an immutable B/A pair."""
from __future__ import annotations

import hashlib
import io
import sqlite3
import time
from contextlib import closing
from decimal import Decimal
from itertools import zip_longest
from pathlib import Path

from .. import source_execution as execution
from ..core import YEARS, canonical, jsonl, sha, timestamp_year, url_host
from ..local_transfer import current_snapshot
from ..settle import settle
from ..source_execution import SCHEMA, parse_to_file
from ..source_review import close_contexts, review_to_file, validate_review_manifest
from . import cdxj, links, native, ocr
from . import evidence as frames
from .common import DEFAULT_LIMITS, database, decode, digest, integer, require, save
from .frontier import Frontier
from .history import freeze
from .inbox import Inbox
from .local import consume
from .outbox import Outbox
from .vault import _copy
from .worker import Worker


def _reference_ocr(source, original, metadata, labels, parsed):
    """Reference fetch/verify and issue rows from the independent published D139 release."""
    release = ocr.core()
    sequence = iter([metadata, original])
    try:
        fetched = release.fetch85(source["edition"], labels, get=lambda *_: next(sequence).read_bytes())
    except ValueError as exc:
        if not native.edition_v3(source) or str(exc) not in ("no public OCR", "no single publication year"):
            raise
        # Short originals and expanded publication dates are outside D139's
        # selection domain. Recheck the exact retained pair, then compare its
        # literal rows using the independent D139 extractor.
        fetched, _, _ = ocr.fetch(source, original.parent, None, (source["labels_sha256"], labels))
        save(parsed.parent / "selection.json", {"adapter": "periodical-v2", "legacy_rejection": str(exc)})
    else:
        if native.edition_v3(source) and not ocr.edition_date(source["edition"], fetched[1]["field_date"]):
            # D139 can parse some raw publication stamps without comparing
            # their calendar precision against the D112 search witness.
            current, _, _ = ocr.fetch(source, original.parent, None, (source["labels_sha256"], labels))
            require(current[0] == fetched[0] and all(current[1][k] == fetched[1][k] for k in
                    ("source_file", "sha256", "date_sha256", "field_date", "year", "edition")),
                    "reference edition selection changed")
            fetched = current
            save(parsed.parent / "selection.json", {"adapter": "periodical-v2", "reason": "publication_equivalence"})
    meta, lines, _, _, _ = release.extract85(*fetched)
    task = native.execution_task(source, source["input"], meta["source_url"])
    report, extra = execution._reporter(None)
    stamp = execution._fingerprint(original.stat())

    def read(report, space):
        for line in io.BytesIO(lines):
            yield "observation", ocr.record(decode(line))

    result = execution._write_result(task, parsed, hashlib.sha256(canonical(task)).hexdigest(),
        source["input"], False, record_source=read, verified_source=lambda: (original, stamp),
        report=report, metadata=extra, progress=None, verification=None, workspace_reserve=None)
    return task, result


def _compare_ocr_v3(old, new, body, labels):
    """Only dirty spans can displace a D139 literal. Validate replacements against the original."""
    from bisect import bisect_right
    from . import periodical_v3 as rules
    spans = rules.spans(body, labels)
    stable, displaced = {}, set()
    repaired, restored = 0, 0
    repairs = iter(rules.repairs(body, {"source_file": "raw"}, labels, ranges=spans))

    def inside(start, stop):
        cursor = bisect_right(spans, start)
        return cursor % 2 or cursor < len(spans) and spans[cursor] < stop

    for path, reference in ((old, True), (new, False)):
        with path.open("rb") as stream:
            for ordinal, line in enumerate(stream, 1):
                obj = decode(line)
                require(obj.pop("record_line") == ordinal, "wrong OCR sequence")
                rec = obj["record"]
                row = rec["ocr"]
                token, start = row["raw_token"].encode("ascii"), row["byte_offset"]
                name = row["hostname"]
                require(body.startswith(token, start) and rec["observed_year"] is None
                        and not rec["year_evidence_for_target"], "unbound OCR row")
                if "repair" in row:
                    expected = next(repairs, None)
                    require(not reference and expected and row["repair"] == rules.RULE and not rec["original_url"]
                            and all(expected[k] == row[k] for k in ("hostname", "byte_offset", "raw_token")),
                            "unbound OCR supplement")
                    repaired += 1
                elif inside(start, start + len(token)):
                    require(reference, "partial literal inside OCR repair")
                    displaced.add(name)
                elif reference:
                    stable[name] = hashlib.sha256(canonical(obj)).digest()
                elif name in displaced:
                    # The best old mention was a fragment. A separate literal
                    # for the same name can now win D139's normal ranking.
                    displaced.remove(name)
                    restored += 1
                else:
                    require(stable.pop(name, None) == hashlib.sha256(canonical(obj)).digest(),
                            "unrelated literal OCR reference changed")
    require(not stable and next(repairs, None) is None, "missing literal or OCR repair")
    return dict(repaired_references=repaired, excluded_fragments=len(displaced) + restored,
                independent_literals=restored)


def _compare_ocr_v4(old, new, source, inputs, labels):
    """Rebuild the old sequence first, then independently rank the V4 mentions."""
    import re
    from heapq import merge
    from tempfile import TemporaryDirectory
    from types import SimpleNamespace
    from . import periodical_v3 as rules, printed_sites

    require(native.edition_v4(source) and source["transport"] == "retained", "expected retained V4 packet")
    packet, _, _ = ocr.fetch(dict(source, parser_version=native.EDITION_V3), inputs,
                             None, (source["labels_sha256"], labels))
    require(type(packet) is rules.Packet, "wrong historical edition adapter")
    body, meta, _, _ = packet
    task = native.execution_task(source, source["input"], meta["source_url"])
    binding = {k: task[k] for k in ("source_document_id", "source_locator", "record_locator") if k in task}
    encode = execution._result_encoder(task["input"], task["source_url"], binding)

    def line(i, row):
        return encode("observation", i, dict(ocr.record(row), source_id=task["source_id"],
                                              origin_family=task["origin_family"]))

    # Mark interiors from the retained bytes, independently of V4's streaming
    # match selector. A second occurrence of the same host has its own offset.
    interior = bytearray(len(body))
    for uri in printed_sites._URI.finditer(body):
        interior[uri.start()+1:uri.end()] = b"\1" * (uri.end() - uri.start() - 1)
    fields = {}
    path = re.compile(rb"""[/#?:][^\s<>"'\x80-\xff]*""")
    for field in rules._FIELD.finditer(body):
        if re.match(rb"www[0-9]*\.", field[1], re.I):
            continue
        fields[field.start(1)] = field
        if tail := path.match(body, field.end()):
            interior[tail.start():tail.end()] = b"\1" * len(tail[0])
    release = ocr.core()
    ranges = rules.spans(body, labels)
    reviewed = {}
    for row in rules._reviewed(body, meta, release):
        reviewed.setdefault(row["hostname"], []).append(row)

    def web_matches(raw):
        tokens = (m for m in release.WEB.finditer(raw) if not interior[m.start()])
        bare = (rules._BARE.match(raw, pos, f.end(1)) for pos, f in fields.items())
        return merge(tokens, bare, key=lambda m: m.start())

    def expected(*, v4=False, columns=True):
        web = SimpleNamespace(finditer=web_matches) if v4 else release.WEB
        raw_rows = release.issue_rows(body, meta, set(), lambda *_: False, rules._Outside(web, ranges),
                                      rules._Outside(release.BROAD, ranges), labels, release.HOST)
        for row in raw_rows:
            if columns and row["hostname"] in reviewed:
                yield from reviewed[row["hostname"]]
                continue
            if v4 and row["role"] == "literal_web_address" and (field := fields.get(row["byte_offset"])):
                row.update(entry_relation="printed_website_address", entry_context=field[0].decode(),
                           entry_context_locator=f"{meta['source_file']}:byte:{field.start()}-{field.end()}")
            yield row
        yield from rules.repairs(body, meta, labels, ranges=ranges)

    # Retain D139's exact checks on the pre-editorial sequence. The V3
    # substitutions and repairs are then checked in their actual wire order.
    with TemporaryDirectory(dir=old.parent) as temp:
        base = Path(temp) / "base.jsonl"
        with base.open("xb") as stream:
            for i, row in enumerate(expected(columns=False), 1):
                stream.write(line(i, row))
        report = _compare_ocr_v3(old, base, body, labels)
    previous, nested = hashlib.sha256(), set()
    for i, (actual, row) in enumerate(zip_longest(rules.rows(packet), expected()), 1):
        require(row is not None and actual == row, "historical V3 sequence changed")
        previous.update(line(i, actual))
        if row.get("role") == "literal_web_address" and interior[row["byte_offset"]]:
            nested.add(row["hostname"])
    labelled = restored = 0
    with new.open("rb") as stream:
        for i, (raw, row) in enumerate(zip_longest(stream, expected(v4=True)), 1):
            require(row is not None and raw == line(i, row), "V4 differs from original byte ranges or ordering")
            labelled += int(row.get("entry_relation") == "printed_website_address")
            restored += int(row.get("role") == "literal_web_address" and row["hostname"] in nested)
    return dict(report, v3_result_sha256=previous.hexdigest(), labelled_addresses=labelled,
                nested_web_hosts=len(nested), independently_printed=restored)


def _legacy(root, config, source, original, prior, *, metadata=None, labels=None):
    """Use the actual D139 parser, reviewer and settle --reviewed."""
    parsed, sidecar = root / "parser.jsonl", root / "review.jsonl"
    if source["format"] == "periodical":
        task, manifest = _reference_ocr(source, original, metadata, labels, parsed)
    else:
        task = {**source, "schema": SCHEMA}
        manifest = parse_to_file(task, original, parsed)
    try:
        review = review_to_file(task, manifest, parsed, original, sidecar, worker="reference",
                                config=config, cache=root / "cache")
        validate_review_manifest(task, manifest, review, sidecar)
    finally:
        close_contexts()
    save(root / "reference.json", {"parser": manifest, "review": review})
    decisions = root / "decisions.jsonl"
    with decisions.open("xb") as out:
        for _, row in jsonl(sidecar):
            if row.get("decision"):
                out.write(canonical({**row["decision"], "source_path": original.relative_to(root).as_posix()}))
    return settle(*(Path(config[k]) for k in ("baseline", "audit", "model")), decisions, root / "delta",
                  reviewed=prior, rule_version=config["source_review"]["rule_version"])


def _retained_undated(rejection, record, raw, ordinal, source):
    """The legacy parser rejected this timestamp. Accept only a lossless, undated lead."""
    _, stamp, payload = raw.strip().split(maxsplit=2)
    try:
        timestamp_year(stamp)
    except ValueError as exc:
        require(rejection == {"input_record_line": ordinal, "reason": str(exc)},
                "different CDXJ rejection or location")
    else:
        raise ValueError("unexpected CDXJ rejection of a dated record")
    fields = decode(payload)
    expected = {"hostname": url_host(fields["url"]), "original_url": fields["url"], "observed_year": None,
                "kind": "unresolved_reference", "locator": f"line:{ordinal}", "capture_timestamp": stamp,
                "index_format": "cdxj", "index_payload": fields, "year_evidence_for_target": False,
                "date_semantics": "invalid_or_conflicting_capture", "source_id": source["source_id"],
                "origin_family": source["origin_family"]}
    require(canonical(record) == canonical(expected), "changed undated CDXJ reference")


def _compare_cdxj(inbox, original, reference, source):
    """Verify every physical input line, including CRLF, blanks and malformed records."""
    def packets():
        with database(inbox.path) as db:
            for row in db.execute("SELECT entry FROM incoming ORDER BY json_extract(entry,'$.manifest.coverage.start'),"
                                  "json_extract(entry,'$.manifest.subbatch_index')"):
                entry = decode(row[0])
                task, manifest = entry["task"], entry["manifest"]
                path = inbox.root / "evidence" / (manifest["batch_id"] + ".ndjson.zst")
                for value in frames.records(path, task, manifest, inbox.limits):
                    if native.is_native(task):
                        yield value["record_type"], value["record"]
                    else:
                        kind = value.pop("type")
                        if kind == "observation":
                            value.update(source_id=source["source_id"], origin_family=source["origin_family"])
                        yield kind, value

    counts = {"physical_lines": 0, "blank_lines": 0, "rejections": 0, "retained_undated_references": 0}
    with closing(jsonl(reference)) as old, closing(packets()) as new, closing(
            cdxj.physical_lines(original, inbox.limits.line)) as lines:
        for n, (raw, packet) in enumerate(zip_longest(lines, new), 1):
            require(raw is not None and packet is not None, "incomplete CDXJ coverage")
            kind, record = packet
            require(record.pop("raw") == raw, "CDXJ original bytes differ")
            counts["physical_lines"] += 1
            if not raw.strip():
                require(kind == "rejection", "blank CDXJ yielded an observation")
                counts["blank_lines"] += 1
                continue
            _, legacy = next(old, (None, None))
            require(legacy and legacy["input"] == source["input"] and legacy["source_url"] == source["source_url"],
                    "CDXJ origin differs")
            if legacy["record_type"] == "rejection" and kind == "observation":
                _retained_undated(legacy["record"], record, raw, n, source)
                counts["retained_undated_references"] += 1
                continue
            require(legacy["record_type"] == kind, "CDXJ interpretation differs")
            if kind == "observation":
                require(canonical(legacy["record"]) == canonical(record), "CDXJ observation differs")
            else:
                # D139 has a parser exception string. D140 has a stable reason,
                # the same physical location and the original rejected line.
                require(record["input_record_line"] == legacy["record"]["input_record_line"] == n,
                        "CDXJ rejection moved")
                counts["rejections"] += 1
        require(next(old, None) is None, "D140 omitted CDXJ records")
    return counts


def _compare_sets(root, consumer, current, prior):
    """Check all Q, the physical witnesses and Δ independently of any EED tie."""
    with closing(sqlite3.connect(root / "comparison.sqlite")) as db, db:
        for table in ("legacy", "packets"):
            db.execute(f"CREATE TABLE {table}(h TEXT,y INTEGER,loc TEXT,PRIMARY KEY(h,y,loc)) WITHOUT ROWID")
        for _, row in jsonl(root / "decisions.jsonl"):
            db.execute("INSERT INTO legacy VALUES(?,?,?)", (row["hostname"], row["year"], row["record_locator"]))
        for path in (consumer / "reviews").glob("*/*/review.jsonl"):
            for _, row in jsonl(path):
                if d := row.get("decision"):
                    db.execute("INSERT OR IGNORE INTO packets VALUES(?,?,?)",
                               (d["hostname"], d["year"], d["record_locator"]))
        # Multiple subbatches can retain more witnesses for the same key.
        # Every D139 selected witness must still be present at its exact line.
        require(not db.execute("SELECT * FROM legacy EXCEPT SELECT * FROM packets LIMIT 1").fetchone(),
                "D140 lost a qualified key or its original locator")
        require(not db.execute("SELECT h,y FROM packets EXCEPT SELECT h,y FROM legacy LIMIT 1").fetchone(),
                "D140 gained an unexpected qualification")
        db.execute("CREATE TABLE expected(h TEXT,y INTEGER,PRIMARY KEY(h,y)) WITHOUT ROWID")
        db.executemany("INSERT INTO expected VALUES(?,?)", ((r["hostname"], r["year"]) for _, r in jsonl(prior)))
        for year in YEARS:
            with (root / "delta" / f"{year}.txt").open(encoding="ascii") as stream:
                db.executemany("INSERT INTO expected VALUES(?,?)", ((line.strip(), year) for line in stream))
        for _, row in jsonl(current):
            require(db.execute("DELETE FROM expected WHERE h=? AND y=?",
                               (row["hostname"], row["year"])).rowcount, "unexpected cumulative key")
        require(not db.execute("SELECT 1 FROM expected LIMIT 1").fetchone(), "missing cumulative keys")
        return db.execute("SELECT count(*) FROM legacy").fetchone()[0]


def compare(output, config, admission, original, *, limits=DEFAULT_LIMITS, source_db=None,
            periodical_pages=None, metadata=None, ocr_labels=None):
    """No network and no shared writer. Refuse reuse even after an interrupted run."""
    require(admission["transport"] == "retained" and admission.get("start", 1) == 1
            and admission.get("end") is None, "replay requires the complete retained original")
    require(admission.get("durability", "local-durable") == "local-durable",
            "offline replay only supports local-durable evidence")
    source, kind = admission["source"], config["data_kind"]
    root = Path(output).resolve()
    root.mkdir(parents=True, exist_ok=False)
    control = Frontier(root / "frontier", workers={"replay": [source["format"]]}, consumer_id="offline",
                       data_kind=kind, limits=limits, lease_seconds=86400)
    budget = integer(admission["output_max_bytes"], 1)
    task = control.enqueue(source, provider=admission["provider"], contract=admission["contract"],
                           transport="retained", output_max_bytes=budget, source_db=source_db,
                           periodical_pages=periodical_pages, labels_sha256=admission.get("labels_sha256"))
    with database(control.path) as db:
        descriptor = decode(db.execute("SELECT description FROM tasks").fetchone()[0])
    ref = source["input"]
    copy = root / "inputs" / digest(ref["sha256"])
    _copy(Path(original), copy, ref)
    meta_copy = labels = None
    if source["format"] == "periodical":
        require(metadata is not None, "supply the retained IA metadata")
        meta_copy = copy.parent / digest(source["metadata"]["sha256"])
        _copy(Path(metadata), meta_copy, source["metadata"])
        checksum, labels = ocr.load_labels(ocr_labels)
        require(checksum == descriptor["labels_sha256"], "different OCR label set")
    inbox = Inbox(root / "consumer", "offline", kind, disk_reserve=0, backlog_bytes=budget, limits=limits)
    frozen = freeze(inbox.root, config, isolation="retained_only")
    assets = {**config, "reviewed_pointer": str(inbox.root / "authority" / "current-reviewed.json"),
              "baseline_index": str(root / "baseline-index")}
    _, initial = current_snapshot(assets)
    prior = root / "prior.jsonl"
    _copy(initial, prior, {"sha256": frozen["sha256"], "bytes": initial.stat().st_size})
    started = time.monotonic()
    legacy = _legacy(root, assets, descriptor if source["format"] == "periodical" else source, copy, prior,
                     metadata=meta_copy, labels=labels)
    legacy_s = time.monotonic() - started
    box = Outbox(root / "outbox", "replay", kind, soft=budget, hard=budget, reserve=0)
    worker = Worker(box, control, inputs=copy.parent, limits=limits, ocr_labels=ocr_labels)
    started = time.monotonic()
    total, batches, count = Decimal(0), 0, 0
    while True:
        attempt = worker.tick()
        require(attempt["state"] in ("complete", "partial") and not attempt["late"],
                "replay did not finish its range: " + attempt["reason"])
        remaining = len(attempt["accepted"])
        while remaining:
            result = inbox.pull(control, {"replay": box})
            require(not result.get("errors") and result["state"] in ("pull", "idle"),
                    "incomplete replay transfer")
            remaining -= result["acked"]
        while True:
            result = consume(inbox, assets, processes=1)
            require(result["state"] in ("idle", "consumed"), "replay resource pressure")
            for batch in result["batches"]:
                total += Decimal(batch["net_eed"])
                count += batch["new_count"]
                batches += 1
            if not inbox.ready(1):
                break
        for _ in range(2):
            worker.tick(paused=True)
        require(not box.capacity()["used"], "uncleaned replay Outbox")
        if attempt["state"] == "complete":
            break
    elapsed = time.monotonic() - started
    current, ledger = current_snapshot(assets)
    qualified = _compare_sets(root, inbox.root, ledger, prior)
    require(total == Decimal(legacy["local_reviewed_new_eed"]) and count == sum(legacy["new_by_year"].values()),
            "replay net delta mismatch")
    evidence = {}
    if descriptor["format"] == "cdxj":
        evidence = {"format": "cdxj", "reference": "source_execution",
                    **_compare_cdxj(inbox, copy, root / "parser.jsonl", source)}
    if native.is_native(descriptor):
        verified = links.reassemble(inbox, attempt["attempt_id"], root / "reconstructed")
        manifest = verified["manifest"]
        expected = decode((root / "reference.json").read_bytes())["parser"]
        if descriptor["format"] == "periodical" and native.edition_v3(descriptor):
            new = root / "reconstructed" / (manifest["result"]["sha256"] + ".jsonl")
            if native.edition_v4(descriptor):
                evidence.update(_compare_ocr_v4(root / "parser.jsonl", new, descriptor, copy.parent, labels))
            else:
                evidence.update(_compare_ocr_v3(root / "parser.jsonl", new, copy.read_bytes(), labels))
            if (root / "selection.json").is_file():
                evidence["selection"] = decode((root / "selection.json").read_bytes())
        elif descriptor["format"] == "periodical" and expected["result"] != manifest["result"]:
            # The old stream must survive byte for byte. Check every new span
            # against the actual OCR original, never the carrier date alone.
            new = root / "reconstructed" / (manifest["result"]["sha256"] + ".jsonl")
            raw = copy.read_bytes()
            extra = 0
            with new.open("rb") as stream, (root / "parser.jsonl").open("rb") as old:
                for line in old:
                    require(line == stream.readline(), "literal OCR reference changed")
                for line in stream:
                    rec = decode(line)["record"]
                    row = rec["ocr"]
                    require(row.get("repair") == "dot-space-v1"
                            and raw.startswith(row["raw_token"].encode("ascii"), row["byte_offset"])
                            and not rec["original_url"] and rec["observed_year"] is None
                            and not rec["year_evidence_for_target"], "unbound OCR supplement")
                    extra += 1
            require(extra and extra + expected["stats"]["records"] == manifest["stats"]["records"],
                    "OCR evidence count mismatch")
            evidence["repaired_references"] = extra
        elif descriptor["format"] != "cdxj":
            require(expected["stats"] == manifest["stats"] and expected["result"] == manifest["result"]
                    and sha(root / "parser.jsonl") == manifest["result"]["sha256"],
                    "D139 and D140 evidence records do not agree")
        evidence = {**evidence, "format": source["format"], "result": manifest["result"], "stats": manifest["stats"],
                    "reference": "D139.extract85" if source["format"] == "periodical" else "source_execution"}
    report = {"schema": "d140.offline-comparison.v1", "data_kind": kind, "task_id": task["task_id"],
              "parser_version": descriptor["parser_version"], **evidence, "frozen": frozen, "source_sha256": ref["sha256"],
              "qualified_keys": qualified, "compared_delta_keys": count, "compared_delta_eed": str(total),
              "batches": batches, "production_contribution": "0", "legacy_s": legacy_s, "d140_s": elapsed,
              "checked_ledger_sha256": current["reviewed_sha256"]}
    save(root / "comparison.json", report)
    return report
