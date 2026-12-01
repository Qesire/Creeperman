"""Feed source discovery with navigational links from reviewed local HTML originals."""
import json
import sqlite3
import time
from collections import Counter
from pathlib import Path
from urllib.parse import urlsplit

from .core import YEARS, timestamp_year, url_host
from .extract import decode_body, html_clues
from .source_candidates import COMMON_CRAWL, common_source_url
from .source_frontier import digest, resource, safe_url
from .store import Store

PAGE_BYTES = 1024 * 1024
DECISION_BYTES = 128 * 1024


def original(row, catalog):
    kind = row["evidence_type"]
    url, year = row.get("original_url"), row.get("year")
    if type(year) is not int or year not in YEARS:
        raise ValueError("invalid reviewed source year")
    if kind == "archive_replay":
        if catalog is None:
            raise ValueError("reviewed replays require their local result catalog")
        result = catalog.execute("""SELECT r.record FROM results r JOIN manifests m ON m.hash=r.manifest_hash
            WHERE r.manifest_hash=? AND r.ordinal=? AND m.authority=? AND m.operation='online'""",
            (row["manifest_hash"], row["ordinal"], row["authority"])).fetchone()
        if not result:
            raise ValueError("reviewed replay missing from the catalog")
        capture = json.loads(result[0])
        if COMMON_CRAWL.search(str((capture.get("source_pointer") or {}).get("item", ""))):
            return None
        ref = capture.get("response_ref") or {}
        actual = capture.get("actual_original")
        locator = {"manifest_hash": row["manifest_hash"], "ordinal": row["ordinal"],
                   "timestamp": capture.get("actual_timestamp"), "provider": capture.get("provider")}
        if (capture.get("action") != "replay" or capture.get("state") != "replay_review"
                or capture.get("hostname") != row["hostname"] or capture.get("year") != year
                or (url is not None and url != actual) or timestamp_year(locator["timestamp"]) != year
                or ref.get("sha256") != capture.get("body_sha256")):
            raise ValueError("replay identity, timestamp or digest mismatch")
        url = actual
    else:
        media = row.get("media_provenance") or {}
        if not (row.get("date_semantics") and row.get("record_locator") and url):
            return None
        if media:
            if (row.get("kind") != "source_page_hint" or row.get("source_original_url") != url
                    or row.get("locator") != media.get("member_path") or not media.get("mapping_locator")
                    or COMMON_CRAWL.search(str(media.get("origin_family") or ""))):
                return None
            ref = {"sha256": media["member_sha256"], "bytes": media["member_bytes"]}
            locator = {k: media[k] for k in ("member_path", "mapping_locator", "mapping_sha256", "manifest_sha256")}
        elif row.get("source_format") == "html" and row.get("source_ref"):
            ref = row["source_ref"]
            if ref["sha256"] != row.get("source_sha256"):
                raise ValueError("reviewed HTML digest mismatch")
            locator = {"record_locator": row["record_locator"]}
        else:
            return None
    if not safe_url(url) or url_host(url) != row["hostname"]:
        raise ValueError("reviewed original URL and hostname disagree")
    Store.check_ref(ref)
    return url, ref, locator


def import_page(frontier, store, catalog, row, counts):
    if row.get("validation_status") != "verified_web_year" or row.get("evidence_type") not in (
            "archive_replay", "reviewed_original_material"):
        counts["other_decisions"] += 1
        return
    if not all(row.get(k) for k in ("hostname", "rule_version", "reviewer", "reason", "evidence_id")):
        raise ValueError("incomplete reviewed decision")
    if COMMON_CRAWL.search(str(row.get("origin_family") or "")):
        counts["excluded"] += 1
        return
    bound = original(row, catalog)
    if bound is None:
        counts["no_bound_html"] += 1
        return
    url, ref, locator = bound
    if common_source_url(urlsplit(url)):
        counts["excluded"] += 1
        return
    parent = digest(["reviewed_html_links_v1", row["authority"], url, row["year"], ref["sha256"], locator])
    if frontier.db.execute("SELECT 1 FROM documents WHERE id=?", (parent,)).fetchone():
        counts["already_imported"] += 1
        return
    if ref["bytes"] > PAGE_BYTES:
        counts["oversize_pages"] += 1
        return
    try:
        raw = store.get_local_bytes(ref, limit=PAGE_BYTES)
    except FileNotFoundError:
        counts["missing_local_pages"] += 1
        return
    year = row["year"]
    with frontier.db as db:
        added = db.execute("INSERT OR IGNORE INTO documents VALUES(?,?,?,?)",
                           (parent, ref["sha256"], url, "reviewed-html"))
        if not added.rowcount:
            counts["already_imported"] += 1
            return
        frontier.put_body(raw)
        for link in html_clues(decode_body(raw), url, year, parent, replay_provider=locator.get("provider")):
            target = link["original_url"]
            if (link["reference_role"] != "navigation" or link["hostname"] == row["hostname"]
                    or not safe_url(target) or common_source_url(urlsplit(target))):
                continue
            # Media copies can rewrite links to other files on the disc.
            if row["evidence_type"] != "archive_replay" and not urlsplit(link["raw_reference"]).netloc:
                continue
            position = link["position"]
            record = resource("reviewed_html_outlink", target, url=target,
                              hostname=link["hostname"], raw_reference=link["raw_reference"],
                              anchor_text=link["anchor_text"], position=position, observed_year=None,
                              evidence_tier="B_seed_only", year_evidence_for_target=False,
                              source_original_url=url, source_observed_year=year, source_sha256=ref["sha256"],
                              source_ref=ref, record_locator=locator, source_authority=row["authority"],
                              evidence_id=row["evidence_id"], reference_role="navigation")
            frontier.observe(parent, "reviewed_html", record, f"{position[0]}:{position[1]}")
            counts["external_links"] += 1
        counts["imported_pages"] += 1


def import_reviewed(frontier, decisions, store_root, authority, *, catalog_path=None, offset=0, limit=100):
    if not authority or str(store_root).lower().startswith("s3:") or not 1 <= limit <= 1000 or offset < 0:
        raise ValueError("provide a local store, authority, nonnegative offset and limit of 1..1000")
    if not Path(store_root).is_dir():
        raise FileNotFoundError("local store directory does not exist")
    store = Store(str(store_root))
    catalog = sqlite3.connect(Path(catalog_path).resolve().as_uri() + "?mode=ro", uri=True) if catalog_path else None
    counts = Counter()
    missing = []
    try:
        with Path(decisions).open("rb") as rows:
            if offset:
                rows.seek(offset - 1)
                if rows.read(1) != b"\n":
                    raise ValueError("offset must be at a decision line boundary")
            for _ in range(limit):
                start = rows.tell()
                line = rows.readline(DECISION_BYTES + 1)
                if not line:
                    break
                if len(line) > DECISION_BYTES:
                    raise ValueError(f"oversize decision record at byte {start}")
                if not line.strip():
                    continue
                before = counts["missing_local_pages"]
                try:
                    row = json.loads(line)
                    if not isinstance(row, dict) or row.get("authority") != authority:
                        raise ValueError("decision authority mismatch")
                    import_page(frontier, store, catalog, row, counts)
                except (ValueError, TypeError, KeyError, AttributeError, AssertionError) as exc:
                    raise ValueError(f"invalid decision or original at byte {start}: {exc}") from exc
                if counts["missing_local_pages"] != before:
                    missing.append({"offset": start, "evidence_id": row["evidence_id"]})
                counts["processed_decisions"] += 1
            next_offset = rows.tell()
            return {**counts, "missing": missing, "next_offset": next_offset, "complete": not bool(rows.read(1))}
    finally:
        if catalog is not None:
            catalog.close()


def watch_reviewed(frontier, decisions, store_root, authority, *, catalog_path=None, limit=10):
    """Advance a bounded batch in one immutable export. Replacement files start at offset zero."""
    path = Path(decisions).resolve()
    key = "reviewed-links:" + digest([str(path), str(Path(store_root).resolve()), authority,
                                      str(Path(catalog_path).resolve()) if catalog_path else None])
    def fingerprint():
        s = path.stat()
        return [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns]

    try:
        version = fingerprint()
    except OSError as exc:
        return {"status": "unavailable", "error": str(exc)}
    entry = frontier.db.execute("SELECT value FROM settings WHERE key=?", (key,)).fetchone()
    checkpoint = json.loads(entry[0]) if entry else {}
    if checkpoint.get("version") != version:
        checkpoint = {"version": version, "next_offset": 0}
    if checkpoint.get("status") == "invalid":
        return {k: v for k, v in checkpoint.items() if k != "version"}
    run = digest([key, version])
    db = frontier.db
    db.execute("""CREATE TABLE IF NOT EXISTS reviewed_links_missing(
        run TEXT, offset INTEGER, evidence_id TEXT NOT NULL, next_retry REAL NOT NULL,
        PRIMARY KEY(run,offset)) WITHOUT ROWID""")
    db.execute("CREATE INDEX IF NOT EXISTS reviewed_links_retry ON reviewed_links_missing(run,next_retry,offset)")
    retry = None
    if checkpoint.get("status") in ("complete", "waiting_for_local_pages"):
        retry = db.execute("""SELECT offset FROM reviewed_links_missing WHERE run=? AND next_retry<=?
            ORDER BY next_retry,offset LIMIT 1""", (run, time.time())).fetchone()
        if retry is None:
            return {k: v for k, v in checkpoint.items() if k != "version"}
    try:
        batch = import_reviewed(frontier, path, store_root, authority, catalog_path=catalog_path,
                                offset=retry[0] if retry else checkpoint["next_offset"], limit=1 if retry else limit)
        if version != fingerprint():
            return {"status": "changed_during_read", "next_offset": 0}
        if retry is not None:
            result = {**batch, "retried_offset": retry[0]}
        else:
            checkpoint.update(status="complete" if batch["complete"] else "in_progress", next_offset=batch["next_offset"])
            result = dict(batch)
    except (OSError, sqlite3.Error) as exc:
        # A missing catalog or busy local disk can recover without rewriting the ledger.
        return {"status": "unavailable", "error": str(exc), "next_offset": checkpoint["next_offset"]}
    except (ValueError, TypeError, KeyError) as exc:
        checkpoint.update(status="invalid", error=str(exc))
        result = {}
    with db:
        if retry is not None and checkpoint["status"] != "invalid":
            db.execute("DELETE FROM reviewed_links_missing WHERE run=? AND offset=?", (run, retry[0]))
        db.executemany("INSERT OR REPLACE INTO reviewed_links_missing VALUES(?,?,?,?)",
                       ((run, row["offset"], row["evidence_id"], time.time()+300) for row in result.get("missing", ())))
        checkpoint["missing_pages_pending"] = db.execute(
            "SELECT count(*) FROM reviewed_links_missing WHERE run=?", (run,)).fetchone()[0]
        if checkpoint["status"] in ("complete", "waiting_for_local_pages"):
            checkpoint["status"] = "waiting_for_local_pages" if checkpoint["missing_pages_pending"] else "complete"
        db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (key, json.dumps(checkpoint)))
    return {**result, **{k: v for k, v in checkpoint.items() if k != "version"}}
