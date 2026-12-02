"""Persistent directory and member work for explicitly scoped, publicly listed optical media."""
from __future__ import annotations

import json
import re
from html.parser import HTMLParser
from pathlib import PurePosixPath
from urllib.parse import quote, unquote, urljoin, urlsplit, urlunsplit

from .extract import decode_body, html_clues, text_clues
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


def register_lead(f, url, *, snapshot=None):
    url, root = ensure_in_scope(f, url, directory=True)
    depth = len([part for part in url[len(root):].split("/") if part])
    _enqueue(f, url, root, "directory", depth, 30)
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
                name = PurePosixPath(unquote(p.path)).name.lower()
                ext = PurePosixPath(name).suffix
                if ext in TEXT or name in TEXT_NAMES or name.startswith("readme."):
                    kind = "member"
                elif not ext and not name.startswith("."):
                    kind = "probe"
                else:
                    kind = "asset"
        except (TypeError, ValueError):
            continue
        yield url, kind, link["locator"]


def _directory(f, row, entries):
    for child, kind, loc in entries:
        f.db.execute("INSERT OR IGNORE INTO optical_edges VALUES(?,?,?,?,?)",
                     (row["url"], row["sha"], child, loc, kind))
        if kind != "asset":
            priority = 20 if kind == "directory" else 15 if kind == "member" else 5
            depth = len([p for p in child[len(row["root"]):].split("/") if p])
            _enqueue(f, child, row["root"], kind, depth, priority)


def _record(f, row, target, loc, detail):
    original = urlsplit(target)
    if (not safe_url(target) or not original.hostname or original.hostname == urlsplit(row["url"]).hostname
            or original.scheme not in ("http", "https") or original.username is not None
            or original.password is not None or common_source_url(original)):
        return False
    ordinal = str(loc)
    record = resource("optical_member_reference", target, url=target, hostname=original.hostname,
                      source_original_url=row["url"], source_sha256=row["sha"],
                      source_locator={"edition_root": row["root"], "member_url": row["url"], "locator": ordinal},
                      evidence_tier="B_seed_only", observed_year=None, year_evidence_for_target=False,
                      date_semantics="undated_member_reference", **detail)
    doc = digest(["optical-catalog-v1", row["url"], row["sha"]])
    f.observe(doc, "optical_catalog", record, ordinal)
    return True


def _member(f, row, body, html):
    count = 0
    if html:
        for hit in html_clues(body, row["url"], None, None):
            raw = hit["raw_reference"].strip()
            if hit["reference_role"] != "navigation" or not raw.lower().startswith(("https://", "http://", "//")):
                continue
            line, col = hit["position"]
            count += _record(f, row, hit["original_url"], f"{line}:{col}", {"raw_reference":raw,"anchor_text":hit["anchor_text"]})
    else:
        for n, line in enumerate(body.splitlines(), 1):
            for i, hit in enumerate(text_clues(line, None, str(n)), 1):
                if hit["original_url"]:
                    count += _record(f, row, hit["original_url"], f"{n}:{i}", {"raw_reference":hit["raw_reference"]})
    return count


def _local_entries(raw):
    value = json.loads(raw)
    if not isinstance(value, dict) or not isinstance(value.get("entries"), list):
        raise ValueError("expected an optical listing entries array")
    for i, entry in enumerate(value["entries"]):
        if (not isinstance(entry, dict) or entry.get("type") not in ("directory", "file")
                or not isinstance(entry.get("href"), str) or not entry["href"].strip()):
            raise ValueError(f"invalid optical listing entry {i}")
        yield {"href":entry["href"], "label":"", "directory":entry["type"]=="directory", "locator":f"entries[{i}]"}


def _parse(f, row):
    raw = row["bytes"]
    content_type = (row["content_type"] or "").split(";", 1)[0].strip().lower()
    if content_type == "local:optical-listing":
        _directory(f, row, _links(row, _local_entries(raw)))
        return "expanded", None, 0
    if not raw.strip():
        return "invalid", "empty response", 0
    if b"\0" in raw[:8192]:
        return "opaque", "binary body", 0
    text = decode_body(raw)
    suffix = PurePosixPath(urlsplit(row["url"]).path).suffix.lower()
    is_html = (content_type in ("application/xhtml+xml", "text/html") or suffix in {".html", ".htm", ".shtml", ".xhtml"}
               or re.search(r"<(?:!doctype\s+html|html\b|head\b|title\b|h1\b|a\s+href\s*=)", text[:8192], re.I))
    if row["kind"] == "directory" or is_html:
        parser = DirectoryIndex()
        parser.feed(text)
        parser.close()
        title = " ".join(parser.heading)
        if ERROR_PAGE.search(title or text[:500]) or re.fullmatch(r"\s*(?:not found|forbidden|server error)\s*", title, re.I):
            return "invalid", "error page", 0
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
                _directory(f, row, entries)
                return "expanded", None, 0
            if row["kind"] == "directory":
                return "invalid", "unrecognized directory listing", 0
    if content_type and not (content_type.startswith("text/") or content_type in
                              ("application/xhtml+xml", "application/octet-stream")):
        return "opaque", "unsupported member content type", 0
    if sum(byte < 32 and byte not in (9, 10, 12, 13, 27) for byte in raw[:4096]) > 12:
        return "opaque", "binary member", 0
    return "parsed", None, _member(f, row, text, is_html)


def process_saved(f, limit):
    if type(limit) is not int or not 1 <= limit <= 10000:
        raise ValueError("saved processing limit must be 1..10000")
    result = dict(processed=0, directories=0, members=0, invalid=0, opaque=0, references=0)
    for _ in range(limit):
        with f.db:
            # Claim before reading the body. A parsing or DB failure rolls the claim and child rows back together.
            task = f.db.execute("""UPDATE optical_tasks SET state='parsing' WHERE url=(
                    SELECT url FROM optical_tasks WHERE state='saved' ORDER BY priority DESC,depth,url LIMIT 1)
                    RETURNING *""").fetchone()
            if task is None:
                break
            row = dict(task)
            row["bytes"] = f.db.execute("SELECT bytes FROM bodies WHERE sha=?", (row["sha"],)).fetchone()[0]
            f.db.execute("SAVEPOINT optical_parse")
            try:
                state, error, refs = _parse(f, row)
            except (ValueError, AssertionError, UnicodeError) as exc:
                # HTMLParser reports malformed declarations as AssertionError.
                # Partial observations/children must not survive an invalid parse.
                f.db.execute("ROLLBACK TO optical_parse")
                state, error, refs = "invalid", str(exc) or type(exc).__name__, 0
            f.db.execute("RELEASE optical_parse")
            doc = digest(["optical-catalog-v1", row["url"], row["sha"]])
            f.db.execute("INSERT OR REPLACE INTO optical_results VALUES(?,?,?,?,?,?)",
                         (doc, row["url"], row["sha"], state, error, refs))
            f.db.execute("UPDATE optical_tasks SET state=?,error=? WHERE url=?", (state, error, row["url"]))
        result["processed"] += 1
        result[{"expanded": "directories", "parsed": "members", "invalid": "invalid", "opaque":"opaque"}[state]] += 1
        result["references"] += refs
    return result


def summary(f):
    return {"task_states": dict(f.db.execute("SELECT state,count(*) FROM optical_tasks GROUP BY state")),
            "task_kinds": dict(f.db.execute("SELECT kind,count(*) FROM optical_tasks GROUP BY kind")),
            "edge_kinds": dict(f.db.execute("SELECT kind,count(*) FROM optical_edges GROUP BY kind")),
            "reference_observations": f.db.execute("SELECT coalesce(sum(reference_count),0) FROM optical_results").fetchone()[0]}
