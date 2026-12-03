"""Return real links from committed source parsing to the discovery frontier.

The original may remain on its consumer. A complete, hash-verified parser result
and its record locator witness each forwarded link; neither a local original nor
a website-year is invented. Ordinary historical outlinks remain observations.
Only the existing source classifier and catalog routers can create new work.
"""
from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import time

from . import pipeline_metrics, source_candidates
from .core import canonical
from .source_execution import _fingerprint
from .source_frontier import FILE_RE, digest, resource, route_url, safe_url
from .sqlite_runtime import initialize_schema


DDL = """
CREATE TABLE IF NOT EXISTS source_link_handoff_runs(
 parent TEXT PRIMARY KEY,state TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS source_link_handoff_staging(
 parent TEXT NOT NULL,record_line INTEGER NOT NULL,body TEXT NOT NULL,
 PRIMARY KEY(parent,record_line)) WITHOUT ROWID;
"""
_CATEGORIES = {"observation": "observations", "source_link": "source_links", "rejection": "rejected"}


class SourceLinkHandoff:
    """Consume one committed result at a time in bounded local work quanta.

    ``consume`` never uses the queue connection or network. The coordinator
    acknowledges its completion only after the frontier transaction commits.
    Repeating that acknowledgement or reopening the process is replay-safe.
    """

    def __init__(self, frontier):
        self.frontier = frontier
        self.db = frontier.db
        if self.db.in_transaction:
            raise ValueError("initialize source link handoff outside a business transaction")
        initialize_schema(self.db, "source-link-handoff-v1", DDL)
        self._session = None

    def close(self):
        if self._session is not None:
            self._session["stream"].close()
            self._session = None

    def _save(self, parent, state):
        self.db.execute("INSERT INTO source_link_handoff_runs VALUES(?,?) "
                        "ON CONFLICT(parent) DO UPDATE SET state=excluded.state",
                        (parent, canonical(state).decode()))

    @staticmethod
    def _report(parent, state):
        return {"parent": parent, "complete": state["phase"] == "complete",
                "more": state["phase"] != "complete", **state}

    def consume(self, item, *, max_records=1024):
        if type(max_records) is not int or max_records < 1:
            raise ValueError("source link handoff quantum must be positive")
        from .source_queue import SourceQueue

        task, manifest = item["task"], item["manifest"]
        original, result = SourceQueue._validate_result_manifest(task, manifest)
        SourceQueue._cache_binding(original, item["raw_cache"], item["worker"])
        parent = "source-links:" + digest([item["job"], result])
        saved = self.db.execute("SELECT state FROM source_link_handoff_runs WHERE parent=?", (parent,)).fetchone()
        state = json.loads(saved[0]) if saved else None
        if state and state["phase"] == "complete":
            return self._report(parent, state)
        try:
            if state and state["phase"] == "publishing":
                self.close()
                return self._publish(item, parent, state, max_records)
            if self._session is None or self._session["parent"] != parent:
                self.close()
                state = {"phase": "scanning", "records_read": 0, "result_bytes_read": 0,
                         "source_links": manifest["stats"]["source_links"], "staged_links": 0,
                         "published_links": 0, "published_through": 0,
                         "new_candidates": 0, "new_catalog_tasks": 0,
                         "input": original, "parser_result": result}
                # These exact HTML/TEI/text bytes already passed the same link
                # extractor in the page/catalog frontier. Do not duplicate a
                # large finding aid into a second observation set.
                document = task.get("source_document_id")
                indexed = self.db.execute("""SELECT 1 FROM source_document_parses p
                    JOIN documents d ON d.id=p.document_id WHERE p.document_id=?
                    AND p.parser=? AND d.sha=? AND d.source_url=? AND d.format=?""",
                    (document, "source-document-v1:" + task["format"], original["sha256"],
                     task["source_url"], task["format"])).fetchone() if document and task["format"] in ("html", "tei", "text") else None
                if indexed or not state["source_links"]:
                    state.update(phase="complete", reason="source_document_already_indexed" if indexed else "no_source_links")
                    with self.db:
                        self._save(parent, state)
                    return self._report(parent, state)
                path = Path(item["result_path"])
                stream = path.open("rb")
                stamp = _fingerprint(os.fstat(stream.fileno()))
                if stamp != _fingerprint(path.stat()):
                    stream.close()
                    raise ValueError("parser result changed before source link handoff")
                self._session = {"parent": parent, "path": path, "stream": stream,
                                 "stamp": stamp, "hash": hashlib.sha256(), "state": state,
                                 "counts": dict(records=0, observations=0, source_links=0, rejected=0)}
                # Unverified staging has never reached the discovery frontier.
                # After a restart, replay this one incomplete hash pass. A
                # verified publishing cursor below does not need a replay.
                with self.db:
                    self.db.execute("DELETE FROM source_link_handoff_staging WHERE parent=?", (parent,))
                    self._save(parent, state)
            return self._scan(item, parent, self._session, max_records)
        except BaseException:
            self.close()
            raise

    def _scan(self, item, parent, session, maximum):
        task, manifest = item["task"], item["manifest"]
        state, counts, stream = session["state"], session["counts"], session["stream"]
        staged, eof = [], False
        before = state["result_bytes_read"]
        for _ in range(maximum):
            line = stream.readline()
            if not line:
                eof = True
                break
            session["hash"].update(line)
            state["result_bytes_read"] += len(line)
            state["records_read"] += 1
            counts["records"] += 1
            row = json.loads(line)
            kind = row.get("record_type") if isinstance(row, dict) else None
            if (kind not in _CATEGORIES or type(row.get("record_line")) is not int
                    or row["record_line"] != counts["records"]
                    or row.get("input") != manifest["input"] or row.get("source_url") != task["source_url"]
                    or not isinstance(row.get("record"), dict)
                    or any(row.get(key) != task.get(key) for key in
                           ("source_document_id", "source_locator", "record_locator"))):
                raise ValueError("source link parser result binding mismatch")
            counts[_CATEGORIES[kind]] += 1
            if kind == "source_link":
                link = row["record"]
                url = link.get("url")
                if (not isinstance(url, str) or safe_url(url) != url
                        or not isinstance(link.get("context", ""), str)):
                    raise ValueError("invalid observed source link")
                record = resource("file_locator_hint" if FILE_RE.search(url) else "locator_hint",
                    url, url=url, description=link.get("context") or "", anchor_text=link.get("context") or "",
                    **{key: link[key] for key in ("raw_url", "position", "surrounding_context",
                       *source_candidates.HTML_STRUCTURE) if key in link})
                # Omit navigation and other unrelated links from the central
                # metadata store. Their exact original parser rows stay intact.
                if source_candidates.classify(record) or route_url(url):
                    staged.append((parent, counts["records"], canonical(record).decode()))
                    state["staged_links"] += 1
            if state["result_bytes_read"] - before >= 8 * 1024 * 1024:
                break  # A work quantum, never a limit on total result size.
        if eof:
            if ({"sha256": session["hash"].hexdigest(), "bytes": state["result_bytes_read"]} != manifest["result"]
                    or counts != manifest["stats"]):
                raise ValueError("source link parser result digest, size or counters mismatch")
            if (session["stamp"] != _fingerprint(os.fstat(stream.fileno()))
                    or session["stamp"] != _fingerprint(session["path"].stat())):
                raise ValueError("parser result changed during source link handoff")
            state["phase"] = "publishing"
        with self.db:
            self.db.executemany("INSERT OR IGNORE INTO source_link_handoff_staging VALUES(?,?,?)", staged)
            self._save(parent, state)
        if eof:
            self.close()
        return self._report(parent, state)

    def _publish(self, item, parent, state, maximum):
        task, manifest = item["task"], item["manifest"]
        rows = self.db.execute("""SELECT record_line,body FROM source_link_handoff_staging
            WHERE parent=? AND record_line>? ORDER BY record_line LIMIT ?""",
            (parent, state["published_through"], maximum + 1)).fetchall()
        batch = rows[:maximum]
        more = len(rows) > maximum
        with self.db:
            if not self.db.in_transaction:
                self.db.execute("BEGIN IMMEDIATE")
            # The origin is the consumer's immutable input; this row never
            # asserts that its bytes occur in the Hub's `bodies` table.
            self.db.execute("INSERT OR IGNORE INTO source_parsed_link_sources VALUES(?,?,?,?,?,?,?,?)",
                (parent, task["source_url"], manifest["input"]["sha256"], manifest["input"]["bytes"],
                 manifest["result"]["sha256"], manifest["result"]["bytes"], canonical(item["raw_cache"]).decode(),
                 canonical({"storage": "hub_result", "path": str(Path(item["result_path"]).resolve())}).decode()))
            witness = task.get("metadata_witness") or task.get("witness") or {}
            self.frontier.policy.register(parent, kind="document", family=task["origin_family"],
                url=task["source_url"], context="observed links in verified consumer parser output",
                operator="source-link-handoff-v1", parent=witness.get("parent"), state="parsed")
            def records():
                for row in batch:
                    record = json.loads(row["body"])
                    yield row["record_line"], record
                    for route in route_url(record["url"]):
                        known = self.db.execute("SELECT 1 FROM tasks WHERE id=?",
                                                (digest(self.frontier.routed(route)),)).fetchone()
                        self.frontier.enqueue(route, task["origin_family"], 0, 20 + record["rank"], parent,
                            "observed source parser link at record " + str(row["record_line"]))
                        state["new_catalog_tasks"] += int(known is None)
            observed = self.frontier.observe_many(parent, "source_parser", records())
            state["published_links"] += len(batch)
            state["new_candidates"] += observed["new_candidates"]
            if batch:
                state["published_through"] = batch[-1]["record_line"]
                pipeline_metrics.record_batch(self.db, parent + ":" + str(state["published_through"]),
                    stage="discover", family=pipeline_metrics.dimension(task["origin_family"]),
                    counters={"sources_discovered": observed["new_candidates"],
                              "observation_records": observed["new_observations"]}, now=time.time(),
                    context={"job": item["job"], "parser_result_sha256": manifest["result"]["sha256"]})
            if not more:
                state["phase"] = "complete"
                state["reason"] = "observed_links_handed_off"
                self.db.execute("DELETE FROM source_link_handoff_staging WHERE parent=?", (parent,))
            self._save(parent, state)
        return self._report(parent, state)
