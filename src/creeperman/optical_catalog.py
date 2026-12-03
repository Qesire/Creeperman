"""Persistent directory and member work for explicitly scoped, publicly listed optical media."""
from __future__ import annotations

import hashlib
import json
import re
import time
from html.parser import HTMLParser
from pathlib import PurePosixPath
from urllib.parse import quote, unquote, urljoin, urlsplit, urlunsplit

from .core import url_host
from .extract import References, clean_url, decode_body, resolved_html_clues, text_clues
from .source_candidates import common_source_url
from .source_frontier import MAX_BYTES, digest, resource, safe_url

DDL = """
CREATE TABLE IF NOT EXISTS optical_roots(url TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS optical_tasks(
    url TEXT PRIMARY KEY, root TEXT NOT NULL, kind TEXT NOT NULL, state TEXT NOT NULL,
    depth INTEGER NOT NULL, priority INTEGER NOT NULL, sha TEXT, content_type TEXT, error TEXT);
CREATE INDEX IF NOT EXISTS optical_queue ON optical_tasks(state,priority DESC,depth,url);
CREATE TABLE IF NOT EXISTS optical_edges(
    parent TEXT NOT NULL, sha TEXT NOT NULL, child TEXT NOT NULL, locator TEXT NOT NULL,
    kind TEXT NOT NULL, PRIMARY KEY(parent,sha,child,locator)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS optical_results(
    doc TEXT PRIMARY KEY, url TEXT NOT NULL, sha TEXT NOT NULL, state TEXT NOT NULL,
    error TEXT, reference_count INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS optical_known_document ON documents(source_url,format,sha);
CREATE INDEX IF NOT EXISTS optical_imported_html ON documents(source_url,sha) WHERE format='html';
"""
TEXT = {".html", ".htm", ".xhtml", ".shtml", ".txt", ".text", ".guide", ".readme", ".asc",
        ".nfo", ".doc", ".md"}
TEXT_NAMES = {"readme", "contents", "file_id.diz", "filelist", "index", "00index", "files.bbs", "amigaguide", ".files"}
ENCODED_SEPARATORS = re.compile(r"%(?:2f|5c|25)", re.I)
ERROR_PAGE = re.compile(r"\b(?:40[134]|50[0234])\s*[-: ]*\s*(?:error|not found|forbidden|bad gateway|service unavailable)|"
                        r"\b(?:directory listing denied|access denied|page not found|object not found|requested url was not found)\b", re.I)
INDEX_HEADING = re.compile(r"\b(?:index of|directory (?:index|listing)(?: of| for)?|listing (?:of|for)|"
                           r"files (?:on|in|from) (?:this |the )?(?:disc|disk|directory))\b", re.I)


def canonical_url(value, directory=False):
    """Preserve path case. Percent-encode spaces while rejecting ambiguous path boundaries."""
    if not isinstance(value, str) or len(value) > 4096 or any(ord(c) < 32 or ord(c) == 127 for c in value):
        raise ValueError("invalid optical URL")
    p = urlsplit(value)
    host = p.hostname or ""
    if (not re.fullmatch(r"(?:[a-z0-9-]+\.)+[a-z]{2,63}", host)
            or p.username is not None or p.password is not None or common_source_url(p)
            or p.scheme not in ("https", "http") or p.scheme == "http" and host != "cd.textfiles.com"
            or p.port not in (None, 443 if p.scheme == "https" else 80) or p.query or p.fragment):
        raise ValueError("invalid optical origin, query or fragment")
    path = p.path
    decoded = unquote(path)
    if (not path.startswith("/") or path == "/" or "//" in path or "\\" in decoded
            or ENCODED_SEPARATORS.search(path) or re.search(r"%(?![a-f\d]{2})", path, re.I)
            or any(part in (".", "..") for part in decoded.split("/"))
            or any(ord(c) < 32 or ord(c) == 127 for c in decoded)):
        raise ValueError("invalid edition or member path")
    path = quote(path, safe="/%:!$&'()*+,;=@-._~")
    path = re.sub(r"%[a-f\d]{2}", lambda m: m[0].upper(), path, flags=re.I)
    if directory:
        path = path.rstrip("/") + "/"
    return urlunsplit((p.scheme, host, path, "", ""))


def initialize(f, roots=()):
    roots = [canonical_url(root, directory=True) for root in roots]
    f.db.executescript(DDL)
    with f.db:
        f.db.executemany("INSERT OR IGNORE INTO optical_roots VALUES(?)", ((root,) for root in roots))
        if f.db.execute("INSERT OR IGNORE INTO settings VALUES('optical_resource_tiebreak','v1')").rowcount:
            # Earlier versions kept the last equal-rank witness in resources.
            # Recover the same deterministic view for existing saved observations.
            f.db.execute("""UPDATE resources AS r SET body=w.body FROM (
                SELECT o.resource_id, max(o.body) AS body FROM documents d
                JOIN observations o ON o.parent=d.id JOIN resources old ON old.id=o.resource_id
                WHERE d.format='optical-snapshot' AND json_extract(o.body,'$.provider')='optical_catalog'
                  AND json_extract(o.body,'$.rank')=old.rank GROUP BY o.resource_id
            ) w WHERE r.id=w.resource_id AND w.body>r.body""")


def ensure_in_scope(f, value, directory=False):
    url = canonical_url(value, directory)
    row = f.db.execute("""SELECT url FROM optical_roots
        WHERE ?=rtrim(url,'/') OR substr(?,1,length(url))=url ORDER BY length(url) DESC LIMIT 1""", (url, url)).fetchone()
    if row is None:
        raise ValueError("URL outside configured optical editions")
    return url, row[0]


def _enqueue(f, url, root, kind, depth, priority):
    f.db.execute("""INSERT OR IGNORE INTO optical_tasks(url,root,kind,state,depth,priority)
                    VALUES(?,?,?,'queued',?,?)""", (url, root, kind, depth, priority))
    # Existing saved optical originals and actor decisions win over generic HTML imports.
    task = f.db.execute("SELECT state FROM optical_tasks WHERE url=?", (url,)).fetchone()
    if task[0] == "queued":
        spellings = (url, url.rstrip("/") if kind == "directory" else url)
        versions = f.db.execute("""SELECT DISTINCT d.sha FROM documents d JOIN bodies b ON b.sha=d.sha
            WHERE d.source_url IN (?,?) AND d.format='html' LIMIT 2""", spellings).fetchall()
        if len(versions) == 1:
            document = digest(["optical-catalog-v1", url, versions[0][0]])
            f.db.execute("INSERT OR IGNORE INTO documents VALUES(?,?,?,?)", (document, versions[0][0], url, "optical-snapshot"))
            f.db.execute("UPDATE optical_tasks SET sha=?,content_type='text/html',state='saved' WHERE url=?",
                         (versions[0][0], url))


def register_lead(f, url, *, snapshot=None, source_probe=False):
    url, root = ensure_in_scope(f, url, directory=True)
    depth = len([part for part in url[len(root):].split("/") if part])
    _enqueue(f, url, root, "directory", depth, 30)
    if not source_probe:
        f.db.execute("DELETE FROM source_probe_origins WHERE role='optical' AND target=?", (url,))
    # Called with an independent lead or a currently pending catalog candidate.
    if f.db.execute("UPDATE optical_tasks SET error=NULL WHERE url=? AND error='source_deferred'", (url,)).rowcount:
        f.db.execute("DELETE FROM optical_waits WHERE key=?", (url,))
    if snapshot is not None:
        local_type = "local:optical-listing" if isinstance(snapshot, bytes) and snapshot.lstrip().startswith(b"{") else "text/html"
        _store_snapshot(f, url, snapshot, local_type)
    return url


def register_response(f, url, body, content_type=""):
    if content_type.startswith("local:"):
        content_type = "application/octet-stream"
    _store_snapshot(f, url, body, content_type)


def _store_snapshot(f, url, body, content_type):
    if not isinstance(body, bytes) or len(body) > MAX_BYTES:
        raise ValueError("optical response exceeds size limit or is not bytes")
    url, _ = ensure_in_scope(f, url)
    task = f.db.execute("SELECT sha,state,content_type FROM optical_tasks WHERE url=?", (url,)).fetchone()
    if task is None:
        raise ValueError("optical response requires a registered task")
    sha = f.put_body(body)
    doc = digest(["optical-catalog-v1", url, sha])
    local_upgrade = content_type == "local:optical-listing" and content_type != task["content_type"]
    if sha != task["sha"] or local_upgrade or task["state"] not in ("saved", "parsed", "expanded", "invalid", "opaque"):
        previous = None if local_upgrade else f.db.execute(
            "SELECT state,error FROM optical_results WHERE doc=?", (doc,)).fetchone()
        state, error = previous if previous else ("saved", None)
        f.db.execute("UPDATE optical_tasks SET state=?,sha=?,content_type=?,error=? WHERE url=?",
                     (state, sha, content_type, error, url))
    # Keep old versions resolvable even after a newer snapshot is registered.
    f.db.execute("INSERT OR IGNORE INTO documents VALUES(?,?,?,?)", (doc, sha, url, "optical-snapshot"))


class DirectoryIndex(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.heading = []
        self.heading_tag = None
        self.links = []
        self.anchor = None
        self.dir_icon = False
        self.base = None
        self.table_depth = 0
        self.cell = 0

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag in ("h1", "h2", "title"):
            self.heading_tag = tag
        if tag == "base" and self.base is None:
            self.base = a.get("href")
        if tag == "table":
            self.table_depth += 1
        if tag == "tr":
            self.cell = 0
            self.dir_icon = False
        if tag in ("td", "th"):
            self.cell += 1
        if tag == "img" and re.search(r"(?:\[dir\]|(?:^|/)(?:folder|dir)\.(?:gif|png|svg)$)",
                                      (a.get("alt") or "") + "/" + (a.get("src") or ""), re.I):
            self.dir_icon = True
            if self.anchor is not None:
                self.anchor["directory"] = True
        if tag == "a" and a.get("href"):
            line, col = self.getpos()
            self.anchor = {"href": a["href"], "label": "", "directory": self.dir_icon, "locator": f"{line}:{col}",
                           "first_cell": self.table_depth > 0 and self.cell == 1}
            self.links.append(self.anchor)
            self.dir_icon = False

    def handle_endtag(self, tag):
        if tag == "table":
            self.table_depth = max(0, self.table_depth - 1)
        if tag == self.heading_tag:
            self.heading_tag = None
        if tag == "a":
            self.anchor = None

    def handle_data(self, data):
        if self.heading_tag:
            self.heading.append(data)
        if self.anchor is not None:
            self.anchor["label"] += data[:max(0, 256 - len(self.anchor["label"]))]
        if "\n" in data:
            self.dir_icon = False
        if "[DIR]" in data.upper():
            self.dir_icon = True


class MemberReferences(References):
    """Collect diagnostic headings and navigation clues during one HTMLParser pass."""
    def __init__(self):
        super().__init__()
        self.heading = []
        self.heading_tag = None

    def handle_starttag(self, tag, attrs):
        if tag in ("h1", "h2", "title"):
            self.heading_tag = tag
        if tag in ("base", "a", "area"):
            super().handle_starttag(tag, attrs)

    def handle_endtag(self, tag):
        if tag == self.heading_tag:
            self.heading_tag = None
        super().handle_endtag(tag)

    def handle_data(self, data):
        if self.heading_tag:
            self.heading.append(data)
        # Only anchor text survives the optical reference projection.
        for anchor in self.anchors:
            anchor["anchor_text"] = (anchor["anchor_text"] + data)[:500]


def _file_kind(path):
    name = PurePosixPath(unquote(path)).name.lower()
    ext = PurePosixPath(name).suffix
    if ext in TEXT or name in TEXT_NAMES or name.startswith("readme."):
        return "member"
    if not ext and not name.startswith("."):
        return "probe"
    return "asset"


def _links(row, links, base_href=None):
    directory = row["url"].rstrip("/") + "/"
    base = urljoin(directory, base_href) if base_href else directory
    for link in links:
        raw = link["href"].strip()
        try:
            p = urlsplit(raw)
            if (not p.path or p.fragment or p.query or raw.startswith(("#", "?"))
                    or ".." in unquote(p.path).split("/")):
                continue
            # An explicit ./ child is common in directory listings; urljoin resolves it.
            if "\\" in raw or ENCODED_SEPARATORS.search(p.path):
                continue
            url = canonical_url(urljoin(base, raw))
            if not url.startswith(directory) or url == directory:
                continue
            is_dir = link["directory"] or p.path.endswith("/") or link["label"].strip().endswith("/")
            if is_dir:
                url = canonical_url(url, directory=True)
                kind = "directory"
            else:
                kind = _file_kind(p.path)
        except (TypeError, ValueError):
            continue
        yield url, kind, link["locator"]


def _directory(f, row, entries):
    parent = row["url"].rstrip("/") + "/"
    f.db.executemany("INSERT OR IGNORE INTO optical_edges VALUES(?,?,?,?,?)",
                     ((row["url"], row["sha"], parent + path, loc, kind) for path, kind, loc in entries))
    priorities = {"directory": 20, "member": 15, "probe": 5}
    children = {}
    for path, kind, _ in entries:
        if kind != "asset":
            children.setdefault(parent + path, kind)
    if not children:
        return

    # Different directories can link to the same deep child. Assign a new
    # task to the longest configured edition regardless of parent completion
    # order; an already registered snapshot retains its edition provenance.
    root = row["root"]
    # Canonical directory URLs end in ASCII '/'; '0' is its successor.
    nested = {r[0] for r in f.db.execute("SELECT url FROM optical_roots WHERE url>? AND url<?",
                                         (root, root[:-1] + "0"))}
    def pending():
        for url, kind in children.items():
            owner = root
            if nested:
                ancestor = url.rstrip("/") + "/"
                while len(ancestor) > len(root):
                    if ancestor in nested:
                        owner = ancestor
                        break
                    ancestor = ancestor[:ancestor.rfind("/", 0, -1) + 1]
            depth = len([p for p in url[len(owner):].split("/") if p])
            yield url, owner, kind, depth, priorities[kind]

    # The common case has only optical snapshots. Publish the entire listing in
    # bulk and avoid two queries per child to look for a generic HTML import.
    if not f.db.execute("SELECT 1 FROM documents WHERE format='html' LIMIT 1").fetchone():
        f.db.executemany("""INSERT OR IGNORE INTO optical_tasks(url,root,kind,state,depth,priority)
            VALUES(?,?,?,'queued',?,?)""", pending())
        return
    for task in pending():
        _enqueue(f, *task)


def _reference_allowed(target, source_host):
    original = urlsplit(target)
    return (safe_url(target) and original.hostname and original.hostname != source_host
            and original.scheme in ("http", "https") and original.username is None
            and original.password is None and not common_source_url(original))


def _references(row, body, html, parsed=None):
    source_host = urlsplit(row["url"]).hostname
    if html:
        if parsed is None:
            parsed = MemberReferences()
            parsed.feed(body)
            parsed.close()
        for hit in resolved_html_clues(parsed, row["url"], None, None):
            raw = hit["raw_reference"].strip()
            if (hit["reference_role"] != "navigation" or not raw.lower().startswith(("https://", "http://", "//"))
                    or not _reference_allowed(hit["original_url"], source_host)):
                continue
            line, col = hit["position"]
            target = hit["original_url"]
            result = [target, f"{line}:{col}", raw, hit["anchor_text"]]
            # Some early HTML spells a root path as http:///path. urljoin
            # inherits the <base> host; retain that base only for this case.
            if raw != target and not urlsplit(raw).hostname:
                base = row["url"]
                if parsed.base:
                    try:
                        base = clean_url(urljoin(base, parsed.base))
                    except ValueError:
                        pass
                result.append(base)
            yield result
    else:
        for n, line in enumerate(body.splitlines(), 1):
            for i, hit in enumerate(text_clues(line, None, str(n)), 1):
                target = hit["original_url"]
                if target and _reference_allowed(target, source_host):
                    yield [target, f"{n}:{i}", hit["raw_reference"]]


def _observe(f, row, doc, refs):
    for target, loc, raw, *anchor in refs:
        detail = {"raw_reference": raw}
        if anchor:
            detail["anchor_text"] = anchor[0]
        record = resource("optical_member_reference", target, url=target, hostname=urlsplit(target).hostname,
                          source_original_url=row["url"], source_sha256=row["sha"],
                          source_locator={"edition_root": row["root"], "member_url": row["url"], "locator": loc},
                          evidence_tier="B_seed_only", observed_year=None, year_evidence_for_target=False,
                          date_semantics="undated_member_reference", **detail)
        f.observe(doc, "optical_catalog", record, loc)


def _local_entries(raw):
    value = json.loads(raw)
    if not isinstance(value, dict) or not isinstance(value.get("entries"), list):
        raise ValueError("expected an optical listing entries array")
    for i, entry in enumerate(value["entries"]):
        if (not isinstance(entry, dict) or entry.get("type") not in ("directory", "file")
                or not isinstance(entry.get("href"), str) or not entry["href"].strip()):
            raise ValueError(f"invalid optical listing entry {i}")
        yield {"href":entry["href"], "label":"", "directory":entry["type"]=="directory", "locator":f"entries[{i}]"}


def _outcome(state, error=None, *, entries=None, references=None):
    return {"state": state, "error": error, "entries": entries or [], "references": references or []}


def _children(row, entries):
    # Relative paths amortize long repeated mirror prefixes in the return batch.
    prefix = len(row["url"].rstrip("/") + "/")
    return [[url[prefix:], kind, loc] for url, kind, loc in entries]


def _parse(row, raw):
    content_type = (row["content_type"] or "").split(";", 1)[0].strip().lower()
    if content_type == "local:optical-listing":
        return _outcome("expanded", entries=_children(row, _links(row, _local_entries(raw))))
    if not raw.strip():
        return _outcome("invalid", "empty response")
    if b"\0" in raw[:8192]:
        return _outcome("opaque", "binary body")
    text = decode_body(raw)
    suffix = PurePosixPath(urlsplit(row["url"]).path).suffix.lower()
    is_html = (content_type in ("application/xhtml+xml", "text/html") or suffix in {".html", ".htm", ".shtml", ".xhtml"}
               or re.search(r"<(?:!doctype\s+html|html\b|head\b|title\b|h1\b|a\s+href\s*=)", text[:8192], re.I))
    member_parser = None
    if row["kind"] == "directory" or is_html:
        if row["kind"] == "member":
            member_parser = MemberReferences()
        parser = member_parser if member_parser is not None else DirectoryIndex()
        parser.feed(text)
        parser.close()
        title = " ".join(parser.heading)
        if ERROR_PAGE.search(title or text[:500]) or re.fullmatch(r"\s*(?:not found|forbidden|server error)\s*", title, re.I):
            return _outcome("invalid", "error page")
        if row["kind"] in ("directory", "probe"):
            # The publisher's collection page lists disc editions as slashless links in
            # the first column. The file-count and byte-size columns distinguish it from
            # a normal article. Resolve those observed links as directory identities.
            collection = ("cd.textfiles.com: the collection" in title.casefold()
                          and re.search(r"name of cd-rom", text, re.I)
                          and re.search(r"number of files", text, re.I)
                          and re.search(r"size in bytes", text, re.I))
            links = parser.links
            if collection:
                links = ({**a, "directory": True} for a in links if a["first_cell"])
            entries = list(_links(row, links, parser.base))
            listed = (INDEX_HEADING.search(title) or collection and entries
                      or bool(entries) and (any(kind == "directory" for _, kind, _ in entries)
                          or any("parent directory" in a["label"].lower() or a["href"] in ("../", "..") for a in parser.links)))
            if listed:
                return _outcome("expanded", entries=_children(row, entries))
            if row["kind"] == "directory":
                return _outcome("invalid", "unrecognized directory listing")
    if content_type and not (content_type.startswith("text/") or content_type in
                              ("application/xhtml+xml", "application/octet-stream")):
        return _outcome("opaque", "unsupported member content type")
    if sum(byte < 32 and byte not in (9, 10, 12, 13, 27) for byte in raw[:4096]) > 12:
        return _outcome("opaque", "binary member")
    return _outcome("parsed", references=list(_references(row, text, is_html, member_parser)))


def parse_payload(task, body):
    """Extract deterministic JSON-serializable facts without SQLite, network or disk access."""
    if not isinstance(body, bytes) or len(body) > MAX_BYTES or hashlib.sha256(body).hexdigest() != task["sha"]:
        raise ValueError("optical task body fingerprint mismatch")
    try:
        return _parse(task, body)
    except (ValueError, AssertionError, UnicodeError, RecursionError) as exc:
        # A malformed whole listing cannot lend credibility to partial children.
        return _outcome("invalid", (str(exc) or type(exc).__name__)[:2048])


POSITION = re.compile(r"[1-9][0-9]{0,7}:[0-9]{1,8}")
JSON_POSITION = re.compile(r"entries\[[0-9]{1,8}\]")


def _validate_result(row, result):
    if not isinstance(result, dict) or set(result) != {"state", "error", "entries", "references"}:
        raise ValueError("invalid optical result fields")
    state, error = result["state"], result["error"]
    entries, refs = result["entries"], result["references"]
    if (not isinstance(entries, list) or not isinstance(refs, list) or len(entries) + len(refs) > MAX_BYTES // 4
            or state not in ("invalid", "opaque", "expanded", "parsed")):
        raise ValueError("invalid optical result state or list")
    if state in ("invalid", "opaque"):
        if not isinstance(error, str) or not 1 <= len(error) <= 2048 or entries or refs:
            raise ValueError("invalid optical diagnostic")
        return
    if error is not None or (entries and state != "expanded") or (refs and state != "parsed"):
        raise ValueError("inconsistent optical result")
    parent = row["url"].rstrip("/") + "/"
    if state == "expanded" and row["kind"] not in ("directory", "probe") or state == "parsed" and row["kind"] == "directory":
        raise ValueError("result does not match the optical task kind")
    for entry in entries:
        if not isinstance(entry, list) or len(entry) != 3 or not all(isinstance(v, str) for v in entry):
            raise ValueError("invalid optical directory entry")
        path, kind, locator = entry
        if (not path or path.startswith("/") or len(path) > 4096 or kind not in ("directory", "member", "probe", "asset")
                or (kind == "directory") != path.endswith("/")
                or not (POSITION.fullmatch(locator) or JSON_POSITION.fullmatch(locator))
                or canonical_url(parent + path) != parent + path
                or kind != "directory" and kind != _file_kind(path)):
            raise ValueError("invalid optical child path, kind or locator")
    source_host = urlsplit(row["url"]).hostname
    for ref in refs:
        if not isinstance(ref, list) or len(ref) not in (3, 4, 5) or not all(isinstance(v, str) for v in ref):
            raise ValueError("invalid optical reference")
        target, loc, raw, *anchor = ref
        if (not POSITION.fullmatch(loc) or not _reference_allowed(target, source_host)
                or not 1 <= len(raw) <= MAX_BYTES or anchor and len(anchor[0]) > 500):
            raise ValueError("invalid optical reference target, position or text")
        url_host(target)
        if anchor:
            # A protocol-relative literal can inherit either HTTP scheme from
            # the document's <base>. Absolute anchors cannot nominate another host.
            base = clean_url(anchor[1]) if len(anchor) == 2 else urlsplit(target).scheme + "://optical.invalid/"
            if (not raw.lower().startswith(("http://", "https://", "//")) or
                    raw != target and urljoin(base, raw) != target):
                raise ValueError("optical anchor target differs from its literal")
        elif raw != target:
            reconstructed = (h["original_url"] for h in text_clues(raw, None, loc))
            if next(reconstructed, None) != target:
                raise ValueError("optical text target differs from its literal")


def _publish(f, row, result):
    state, error = result["state"], result["error"]
    doc = digest(["optical-catalog-v1", row["url"], row["sha"]])
    if result["entries"]:
        _directory(f, row, result["entries"])
    if result["references"]:
        _observe(f, row, doc, result["references"])
    count = len(result["references"])
    f.db.execute("INSERT OR REPLACE INTO optical_results VALUES(?,?,?,?,?,?)",
                 (doc, row["url"], row["sha"], state, error, count))
    f.db.execute("UPDATE optical_tasks SET state=?,error=? WHERE url=?", (state, error, row["url"]))
    if state in ("expanded", "parsed"):
        # Record completed business work in the same transaction as its facts.
        # A process heartbeat or a restarted watcher is not new crawl progress.
        previous = f.db.execute("SELECT value FROM settings WHERE key='optical-progress-v1'").fetchone()
        progress = json.loads(previous[0]) if previous else {}
        completed = time.time()
        progress["last_progress_epoch"] = max(completed, progress.get("last_progress_epoch", 0))
        if state == "expanded":
            progress["last_directory_expanded_epoch"] = max(completed, progress.get("last_directory_expanded_epoch", 0))
        f.db.execute("INSERT OR REPLACE INTO settings VALUES('optical-progress-v1',?)", (json.dumps(progress),))
    return state, error, count


def apply_result(f, task, result):
    """Publish a worker result using hub-owned provenance inside the caller's fenced transaction."""
    _validate_result(task, result)
    return _publish(f, task, result)


def saved_room(f, high_water, roots):
    clause = " AND root IN (SELECT value FROM json_each(?))" if roots is not None else ""
    args = (json.dumps(roots), high_water) if roots is not None else (high_water,)
    occupied = f.db.execute("SELECT count(*) FROM (SELECT 1 FROM optical_tasks WHERE state='saved'"
                            + clause + " LIMIT ?)", args).fetchone()[0]
    return high_water - occupied


def process_saved(f, limit, *, only_deferred=False, local_below_bytes=0, time_slice=None):
    if type(limit) is not int or not 1 <= limit <= 10000:
        raise ValueError("saved processing limit must be 1..10000")
    if type(local_below_bytes) is not int or not 0 <= local_below_bytes <= MAX_BYTES:
        raise ValueError(f"local_below_bytes must be 0..{MAX_BYTES}")
    result = dict(processed=0, directories=0, members=0, invalid=0, opaque=0, references=0)
    table = "optical_parse_local" if only_deferred else "optical_parse_leases"
    distributed = f.db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
    if only_deferred and not local_below_bytes:
        if not distributed or not f.db.execute("SELECT 1 FROM optical_parse_local LIMIT 1").fetchone():
            return result
    if distributed:
        from .optical_leases import reserve_local, finish_local
    else:
        join = " JOIN bodies b ON b.sha=t.sha" if only_deferred else ""
        size_filter = " AND length(b.bytes)<?" if only_deferred else ""
        parameters = (local_below_bytes,) if only_deferred else ()
        claim = f"""UPDATE optical_tasks SET state='parsing' WHERE url=(
            SELECT t.url FROM optical_tasks t{join} WHERE t.state='saved'{size_filter}
            ORDER BY t.priority DESC,t.depth,t.url LIMIT 1) RETURNING *"""
    deadline = time.monotonic() + time_slice if time_slice is not None else None
    for index in range(limit):
        if index and deadline is not None and time.monotonic() >= deadline:
            break
        if distributed:
            # Compete through the same fences as the fleet. CPU-bound HTML
            # parsing runs without holding the frontier's SQLite writer lock.
            items = reserve_local(f, only_deferred=only_deferred, local_below_bytes=local_below_bytes)
            if not items:
                break
            task = items[0]
            outcome = parse_payload(task, task["body"])
            committed = finish_local(f, task, outcome, _publish)
            if committed is None:
                continue
            state, error, refs = committed
        else:
            with f.db:
                task = f.db.execute(claim, parameters).fetchone()
                if task is None:
                    break
                raw = f.db.execute("SELECT bytes FROM bodies WHERE sha=?", (task["sha"],)).fetchone()[0]
                state, error, refs = _publish(f, task, parse_payload(task, raw))
        result["processed"] += 1
        result[{"expanded": "directories", "parsed": "members", "invalid": "invalid", "opaque":"opaque"}[state]] += 1
        result["references"] += refs
    return result


def summary(f):
    return {"task_states": dict(f.db.execute("SELECT state,count(*) FROM optical_tasks GROUP BY state")),
            "task_kinds": dict(f.db.execute("SELECT kind,count(*) FROM optical_tasks GROUP BY kind")),
            "edge_kinds": dict(f.db.execute("SELECT kind,count(*) FROM optical_edges GROUP BY kind")),
            "reference_observations": f.db.execute("SELECT coalesce(sum(reference_count),0) FROM optical_results").fetchone()[0]}
