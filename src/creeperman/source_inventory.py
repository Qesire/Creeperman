"""Native catalogue relationships for retained historical media inventories.

Discmaster's edition rows and Origin links describe objects; they are not
ordinary outlinks from a historical web page. A file receives an acquisition
edition claim only after its exact name appears both in the edition inventory
and in the original publisher's file metadata. Nothing here dates a website.
"""
from __future__ import annotations

import json
import re
from urllib.parse import parse_qs, unquote, urljoin, urlsplit

from . import source_archive95
from .core import canonical
from .sqlite_runtime import initialize_schema

SCHEMA = "source-native-inventory-v2"
ADAPTER = "discmaster-edition-v1"
_IA_OPTICAL_COLLECTIONS = frozenset({"cd-roms", "cdromsoftware", "coverdiscs",
    "coverdiscs_misc", "vintagesoftware", "macworld-cds"})
_IA_WEB_GUIDE_TITLE = re.compile(r"\b(?:best web[ -]?sites|web[ -]?guide)\b", re.I)
_IA_CYBER_GUIDE_EDITION = re.compile(r"Internet Cyber Guide 0[23]", re.I)
_IA_WEB_GUIDE_NON_DIRECTORY = re.compile(r"\b(?:toolkits?|tutorials?|web design|web development)\b", re.I)
_IA_OPTICAL_CARRIER = re.compile(r"\b(?:cd[ -]?rom|cover[ -]?(?:disc|cd)|iso image)\b", re.I)
MATCHED_HOLDING = "matched-archive-holding-v1"
DDL = """
CREATE TABLE IF NOT EXISTS source_inventory_editions(
 url TEXT NOT NULL,year INTEGER,document TEXT NOT NULL,locator TEXT NOT NULL,
 PRIMARY KEY(url,document,locator)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_inventory_bindings(
 provider TEXT NOT NULL,key TEXT NOT NULL,file_name TEXT NOT NULL,
 document TEXT NOT NULL,locator TEXT NOT NULL,body TEXT NOT NULL,
 PRIMARY KEY(provider,key,file_name,document,locator)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_inventory_pending(
 provider TEXT NOT NULL,key TEXT NOT NULL,PRIMARY KEY(provider,key)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_inventory_document_changes(
 document TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_inventory_archive95(
 key TEXT NOT NULL,document TEXT NOT NULL,body TEXT NOT NULL,
 status TEXT NOT NULL DEFAULT 'awaiting_catalog',
 PRIMARY KEY(key,document)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_inventory_document_context(
 document TEXT PRIMARY KEY,context TEXT NOT NULL) WITHOUT ROWID;
"""


def _replay_archive95(db):
    db.execute("""INSERT OR IGNORE INTO source_inventory_document_changes
        SELECT id FROM documents WHERE format='html'
        AND (source_url IN ('https://archive95.net/sources','http://archive95.net/sources')
             OR source_url LIKE 'https://archive95.net/sources/%'
             OR source_url LIKE 'http://archive95.net/sources/%')""")


def initialize(db):
    initialize_schema(db, SCHEMA, DDL, version="3", migrate=_replay_archive95)


def ia_web_guide(record):
    """Recognize catalogue titles for curated web directories on optical media."""
    if record.get("provider") != "ia" or record.get("kind") != "collection_record":
        return False
    title = str(record.get("title") or "")
    if (not (_IA_WEB_GUIDE_TITLE.search(title) or _IA_CYBER_GUIDE_EDITION.fullmatch(title) or matched_holding(record))
            or _IA_WEB_GUIDE_NON_DIRECTORY.search(title)):
        return False
    collections = record.get("collection")
    if isinstance(collections, str):
        collections = [collections]
    return (any(isinstance(value, str) and value.casefold() in _IA_OPTICAL_COLLECTIONS
                for value in (collections if isinstance(collections, list) else ()))
            or bool(_IA_OPTICAL_CARRIER.search(str(record.get("description") or ""))))


def native_url(url):
    source = urlsplit(str(url or ""))
    return source_archive95.accepts(url) or source.hostname == "discmaster.textfiles.com" and (
        source.path.startswith("/cd-rom") and bool(parse_qs(source.query).get("search")) or
        re.fullmatch(r"/browse/[0-9]+", source.path) is not None and not source.query)


def context_changed(db, urls):
    """Wake only retained native documents whose object evidence changed."""
    for url in {alias for url in urls for alias in source_archive95.aliases(url)}:
        if native_url(url):
            db.execute("""INSERT OR IGNORE INTO source_inventory_document_changes
                SELECT id FROM documents WHERE source_url=? AND format='html'""", (url,))


def project_document(frontier, raw, document, source_url):
    """Native object context can arrive after the HTML extractor completed."""
    from .source_frontier import digest, route_url
    empty = {"observation_records": 0, "new_observations": 0, "new_candidates": 0, "new_witnesses": 0}
    if not native_url(source_url):
        return empty
    db = frontier.db
    basis = _basis(db, source_url)
    editions = [dict(row) for row in db.execute("""SELECT year,document,locator
        FROM source_inventory_editions WHERE url=? ORDER BY year,document,locator""", (source_url,))]
    adapter = source_archive95.ADAPTER if source_archive95.accepts(source_url) else ADAPTER
    context_parts = [adapter, basis, editions]
    if adapter == source_archive95.ADAPTER:
        context_parts.append(source_archive95.REVISION)
    context = digest(context_parts)
    prior = db.execute("SELECT context FROM source_inventory_document_context WHERE document=?", (document,)).fetchone()
    if prior and prior[0] == context:
        return empty
    observed = empty
    if basis:
        node = db.execute("SELECT family FROM discovery_nodes WHERE id=?", (frontier.policy.resolve(document),)).fetchone()
        family = node[0] if node else "source-discovery"
        def projected_records():
            for n, record in enumerate(records(frontier, raw, document, source_url, basis=basis)):
                yield "inventory:" + adapter + ":" + context + ":" + str(n), record
                for task in route_url(record["url"]):
                    frontier.enqueue(task, family, 0, 20 + record["rank"], document,
                        "original catalog of media edition at " + record["inventory_locator"])
        observed = frontier.observe_many(document, "local_document", projected_records())
        if observed["new_observations"] and db.execute(
                "SELECT 1 FROM sqlite_schema WHERE name='page_expansion_changes'").fetchone():
            db.execute("""INSERT OR IGNORE INTO page_expansion_changes SELECT ?
                WHERE EXISTS(SELECT 1 FROM page_tasks WHERE document_id=?)""", (document, document))
        for row in db.execute("SELECT DISTINCT e.child FROM edges e JOIN tasks t ON t.id=e.child WHERE e.parent=?", (document,)):
            frontier.review_catalog_task(row[0])
    db.execute("INSERT OR REPLACE INTO source_inventory_document_context VALUES(?,?)", (document, context))
    return observed


def project_document_changes(frontier, limit=128):
    """Bounded metadata-only replay; no observations scan and no original GET."""
    db = frontier.db
    changes = db.execute("SELECT document FROM source_inventory_document_changes ORDER BY document LIMIT ?", (limit,)).fetchall()
    projected = observations = 0
    with db:
        for change in changes:
            document = change[0]
            db.execute("DELETE FROM source_inventory_document_changes WHERE document=?", (document,))
            row = db.execute("""SELECT d.source_url,b.bytes FROM documents d JOIN bodies b USING(sha)
                WHERE d.id=? AND d.format='html'""", (document,)).fetchone()
            if row:
                result = project_document(frontier, row["bytes"], document, row["source_url"])
                observations += result["new_observations"]
                projected += int(bool(result["observation_records"]))
    return {"considered": len(changes), "projected": projected, "new_observations": observations,
            "more": bool(db.execute("SELECT 1 FROM source_inventory_document_changes LIMIT 1").fetchone())}


def signal(record):
    from .source_page_discovery import HOLDINGS_VERSION, described_holding
    if record.get("inventory_projection") == HOLDINGS_VERSION:
        scope = described_holding(record)
        if (scope and record.get("inventory_locator") and record.get("inventory_source")
                and record.get("title") == scope["subject"] and record.get("holdings_years") == scope["years"]):
            return "named holding with described historical web contents"
        return None
    if matched_holding(record):
        return "catalogued item matches a witnessed historical holding"
    if record.get("inventory_projection") == source_archive95.ADAPTER:
        return source_archive95.signal(record)
    if record.get("inventory_projection") != ADAPTER:
        return None
    source = urlsplit(str(record.get("inventory_source") or ""))
    target = urlsplit(str(record.get("url") or ""))
    relation = record.get("inventory_relation")
    if source.hostname != "discmaster.textfiles.com" or not record.get("inventory_basis"):
        return None
    if relation == "series_edition" and source.path.startswith("/cd-rom"):
        if target.hostname == source.hostname and re.fullmatch(r"/browse/[0-9]+", target.path):
            return "edition in observed retained-web inventory"
    if relation == "original_catalog" and (source.path.startswith("/cd-rom") or re.fullmatch(r"/browse/[0-9]+", source.path)):
        if target.hostname == "archive.org" and re.fullmatch(r"/details/[^/]+", target.path):
            return "original catalogue named by observed media edition"
    return None


def holding_title_matches(title, subject):
    if not isinstance(title, str) or not isinstance(subject, str):
        return False
    tokens = re.findall(r"[^\W_]+", title.casefold())
    wanted = re.findall(r"[^\W_]+", subject.casefold())
    # A prefix with complete words describes the named edition. Provider full
    # text search can also return items that merely mention the series.
    return len(wanted) >= 2 and tokens[:len(wanted)] == wanted


def matched_holding(record):
    proof = record.get("holding_match")
    return (isinstance(proof, dict) and proof.get("revision") == MATCHED_HOLDING
            and bool(proof.get("witness_parent")) and bool(proof.get("witness_locator"))
            and holding_title_matches(record.get("title"), proof.get("subject")))


def _basis(db, url):
    from .source_page_relevance import object_context
    for candidate in source_archive95.aliases(url):
        found = object_context(db, candidate)
        if found:
            return found
        if db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_research_operations'").fetchone():
            row = db.execute("""SELECT id,asset_id,body FROM source_research_operations
                WHERE kind='page_inventory' AND target=? AND active=1 AND status='open' LIMIT 1""", (candidate,)).fetchone()
            if row:
                return {"research_operation": row["id"], "asset": row["asset_id"],
                        "evidence": json.loads(row["body"]).get("evidence", [])}
    return None


def _text(element):
    return " ".join(element.text_content().split())


def _record(url, title, year, source, locator, relation, basis):
    from .source_frontier import resource
    return resource("collection_record", url, url=url, title=title,
        inventory_projection=ADAPTER, inventory_source=source, inventory_locator=locator,
        inventory_relation=relation, inventory_basis=basis,
        metadata_locator=source + ":" + locator,
        date_fields=[{"dateType": "edition", "date": str(year),
                      "dateInformation": "Catalog edition year; not a website capture date"}] if year else [])


def _archive95_records(frontier, raw, document, source_url, basis):
    from lxml import html
    from .extract import decode_body
    from .source_frontier import resource, route_url

    tree = html.fromstring(decode_body(raw))
    if source_archive95.path(source_url) == source_archive95.ROOT:
        for url, title, coverage in source_archive95.inventory(tree, source_url):
            locator = "data-sources:" + source_archive95.path(url)
            yield resource("collection_record", url, url=url, title=title, temporalCoverage=coverage,
                inventory_projection=source_archive95.ADAPTER, inventory_source=source_url,
                inventory_locator=locator, inventory_relation="series_edition", inventory_basis=basis,
                metadata_locator=source_url + ":" + locator)
        return
    metadata = source_archive95.metadata(tree, source_url)
    if metadata is None:
        return
    detail = source_archive95.detail(tree, source_url, source_metadata=metadata)
    status = ("archive_date_unparsed" if metadata["coverage"] is None else
              "source_contract_required" if metadata["carrier_type"] != "CD-ROM" else
              "original_catalog_unresolved" if detail is None else "awaiting_catalog")
    # A source description survives even when its carrier has no supported
    # original binding. Its raw links remain metadata, never guessed ISO jobs.
    yield resource("archive95_source_metadata", source_url, url=source_url,
        title=metadata["title"], inventory_projection=source_archive95.ADAPTER,
        inventory_source=source_url, inventory_locator="edition:source-metadata",
        inventory_basis=basis, inventory_status=status, source_metadata=metadata,
        metadata_locator=source_url + ":edition:source-metadata")
    if detail is None:
        return
    origin, title, coverage, archive_date = detail
    tasks = route_url(origin)
    if not tasks:
        return
    locator = "edition:archive-date-and-links"
    key = tasks[0]["key"]
    binding = {"adapter": source_archive95.ADAPTER, "source_url": source_url, "document": document,
               "locator": locator, "edition_title": title, "original_catalog": origin,
               "archive_date": archive_date, "coverage": coverage, "basis": basis}
    db = frontier.db
    db.execute("INSERT OR IGNORE INTO source_inventory_archive95(key,document,body) VALUES(?,?,?)",
               (key, document, canonical(binding).decode()))
    db.execute("INSERT OR IGNORE INTO source_inventory_pending VALUES('ia',?)", (key,))
    if source_archive95.target_period(coverage):
        yield resource("collection_record", origin, url=origin, title=title, temporalCoverage=coverage,
            inventory_projection=source_archive95.ADAPTER, inventory_source=source_url,
            inventory_locator=locator, inventory_relation="original_catalog", inventory_basis=basis,
            metadata_locator=source_url + ":" + locator)


def records(frontier, raw, document, source_url, *, basis=None):
    """Parse the native table schema with libxml's tolerant HTML parser."""
    basis = basis or _basis(frontier.db, source_url)
    if not basis or not raw.strip():
        return
    if source_archive95.accepts(source_url):
        yield from _archive95_records(frontier, raw, document, source_url, basis)
        return
    source = urlsplit(source_url)
    if source.hostname != "discmaster.textfiles.com":
        return
    series = source.path.startswith("/cd-rom") and bool(parse_qs(source.query).get("search"))
    edition = re.fullmatch(r"/browse/[0-9]+", source.path) is not None and not source.query
    if not (series or edition):
        return
    from lxml import html
    from .source_frontier import route_url
    initialize(frontier.db)
    tree = html.fromstring(raw)
    if series:
        for table_index, table in enumerate(tree.xpath("//table")):
            headers = table.xpath(".//tr[th][1]/th")
            columns = {_text(cell).casefold(): index for index, cell in enumerate(headers)}
            if not {"title", "year", "origin"} <= columns.keys():
                continue
            for index, row in enumerate(table.xpath(".//tr")):
                cells = row.xpath("./td")
                if len(cells) <= max(columns[name] for name in ("title", "year", "origin")):
                    continue
                links = cells[columns["title"]].xpath(".//a[@href]")
                if len(links) != 1 or not re.fullmatch(r"/browse/[0-9]+", links[0].get("href", "")):
                    continue
                year_text = _text(cells[columns["year"]])
                year = int(year_text) if re.fullmatch(r"[12][0-9]{3}", year_text) else None
                title, url = _text(links[0]), urljoin(source_url, links[0].get("href"))
                locator = f"table:{table_index}:edition-row:{index}"
                frontier.db.execute("INSERT OR IGNORE INTO source_inventory_editions VALUES(?,?,?,?)",
                                    (url, year, document, locator))
                yield _record(url, title, year, source_url, locator, "series_edition", basis)
                for origin in cells[columns["origin"]].xpath(".//a[@href]"):
                    target = urljoin(source_url, origin.get("href"))
                    if any(task["provider"] == "ia" and task["action"] == "detail" for task in route_url(target)):
                        yield _record(target, title, year, source_url, locator + ":origin", "original_catalog", basis)
        return
    titles = tree.xpath("//title")
    title = _text(titles[0]) if titles else source.path
    # The native edition heading precedes all file tables. File Date columns
    # are member metadata and must never replace the catalogue edition year.
    prefix = raw.decode("utf-8", "replace").split("<table", 1)[0]
    header = html.fromstring(prefix)
    matched = next((match for element in header.xpath("//tt")
        if (match := re.match(r"^([12][0-9]{3})\s+(?:Compilation|Magazine\s*-\s*(?:Coverdisc|Digital)|"
                             r"Education\s*&\s*Reference|Collection)\b", _text(element)))), None)
    prior = frontier.db.execute("SELECT * FROM source_inventory_editions WHERE url=? AND year IS NOT NULL", (source_url,)).fetchall()
    prior_years = {row["year"] for row in prior}
    year = int(matched[1]) if matched else next(iter(prior_years)) if len(prior_years) == 1 else None
    origins = []
    for link in header.xpath("//a[@href]"):
        target = urljoin(source_url, link.get("href"))
        for task in route_url(target):
            if task["provider"] == "ia" and task["action"] == "detail":
                origins.append((target, task["key"]))
    if len(set(origins)) != 1:
        return
    origin, key = origins[0]
    yield _record(origin, title, year, source_url, "edition-header:origin", "original_catalog", basis)
    for index, row in enumerate(tree.xpath("//table//tr")):
        cells = row.xpath("./td")
        if len(cells) < 2:
            continue
        links = cells[0].xpath(".//a[@href]")
        if len(links) != 1:
            continue
        name = links[0].text_content().strip()
        path = unquote(urlsplit(urljoin(source_url, links[0].get("href"))).path)
        if not re.search(r"\.(?:iso|bin|cdr|zip|7z)$", name, re.I) or path != source.path + "/" + name:
            continue
        locator = "archive-row:" + str(index)
        binding = {"adapter": ADAPTER, "source_url": source_url, "document": document,
                   "locator": locator, "file_name": name, "edition_title": title, "edition_year": year,
                   "edition_years": [int(matched[1])] if matched else sorted(prior_years),
                   "original_catalog": origin, "basis": basis}
        if not matched:
            binding["edition_year_witnesses"] = [dict(row) for row in prior]
        frontier.db.execute("""INSERT INTO source_inventory_bindings VALUES('ia',?,?,?,?,?)
            ON CONFLICT(provider,key,file_name,document,locator) DO UPDATE SET body=excluded.body
            WHERE body!=excluded.body""",
                            (key, name, document, locator, canonical(binding).decode()))
        frontier.db.execute("INSERT OR IGNORE INTO source_inventory_pending VALUES('ia',?)", (key,))


def catalog_changed(db, provider, records):
    if provider != "ia" or not db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_inventory_bindings'").fetchone():
        return
    for record in records:
        key = record.get("record_id") or (record.get("identity") if record.get("kind") == "collection_record" else None)
        if key:
            db.execute("""INSERT OR IGNORE INTO source_inventory_pending
                SELECT provider,key FROM source_inventory_bindings WHERE provider=? AND key=?
                UNION SELECT 'ia',key FROM source_inventory_archive95 WHERE key=?""", (provider, key, key))


def project_pending(frontier, limit=128):
    """Join retained metadata, including when either side arrived first."""
    from .source_candidates import source_file_attachment
    from .source_semantics import describe
    db = frontier.db
    initialize(db)
    targets = db.execute("SELECT provider,key FROM source_inventory_pending ORDER BY provider,key LIMIT ?", (limit + 1,)).fetchall()
    projected = 0
    with db:
        for provider, key in targets[:limit]:
            bindings = {}
            for row in db.execute("SELECT * FROM source_inventory_bindings WHERE provider=? AND key=?", (provider, key)):
                bindings.setdefault(row["file_name"], []).append(row)
            rows = db.execute("""SELECT o.* FROM tasks t JOIN observations o ON o.parent=t.id
                    WHERE t.provider=? AND t.action='detail' AND json_extract(t.spec,'$.key')=?
                    AND json_extract(o.body,'$.kind')='file_descriptor'""", (provider, key)).fetchall()
            files = [(row, json.loads(row["body"])) for row in rows]
            originals = [(row, record) for row, record in files
                         if not record.get("inventory_binding") and source_file_attachment(record)]
            if provider == "ia":
                projected += _project_archive95(frontier, key, originals)
            for row, record in originals:
                if record.get("file_role") != "original":
                    continue
                for binding_row in bindings.get(record.get("file_name"), []):
                    binding = json.loads(binding_row["body"])
                    years = binding.get("edition_years", [binding["edition_year"]] if binding.get("edition_year") else [])
                    if not years:
                        continue
                    # Both retained metadata identities are required. A catalog
                    # title, family or same-item relation never binds sibling files.
                    source = db.execute("SELECT sha FROM documents WHERE id=?", (binding_row["document"],)).fetchone()
                    if not source:
                        continue
                    proof = {**binding, "metadata_sha256": source[0], "catalog_parent": row["parent"],
                             "catalog_resource_id": row["resource_id"], "catalog_locator": row["locator"]}
                    declared = {"kind": "file_descriptor", "identity": record["identity"], "url": record["url"],
                        "metadata_locator": binding["source_url"] + ":" + binding["locator"],
                        "date_fields": [{"dateType": "edition", "date": str(year)} for year in years]}
                    derived = {**record, "source_role": "original", "source_semantics": describe(declared),
                               "inventory_binding": proof}
                    from .source_frontier import digest
                    outcome = frontier.observe(row["parent"], provider, derived,
                                               "inventory-bound-file:" + digest(proof))
                    projected += outcome["new_witnesses"]
            db.execute("DELETE FROM source_inventory_pending WHERE provider=? AND key=?", (provider, key))
    return {"file_witnesses_projected": projected, "more": len(targets) > limit}



def _project_archive95(frontier, key, originals):
    from .source_frontier import digest
    from .source_semantics import describe

    db = frontier.db
    scopes = db.execute("""SELECT s.*,d.sha FROM source_inventory_archive95 s
        JOIN documents d ON d.id=s.document WHERE s.key=? ORDER BY s.document""", (key,)).fetchall()
    if not scopes:
        return 0
    status, matched = source_archive95.carrier(originals)
    if not originals and not db.execute("""SELECT 1 FROM tasks t JOIN observations o ON o.parent=t.id
        WHERE t.provider='ia' AND t.action='detail' AND json_extract(t.spec,'$.key')=?
        AND json_extract(o.body,'$.catalog_record_complete')=1 LIMIT 1""", (key,)).fetchone():
        status = "awaiting_catalog"
    projected = 0
    for scope in scopes:
        db.execute("UPDATE source_inventory_archive95 SET status=? WHERE key=? AND document=? AND status!=?",
                   (status, key, scope["document"], status))
        if matched is None:
            continue
        row, record = matched
        binding = json.loads(scope["body"])
        proof = {**binding, "metadata_sha256": scope["sha"], "file_name": record["file_name"],
                 "catalog_parent": row["parent"], "catalog_resource_id": row["resource_id"],
                 "catalog_locator": row["locator"]}
        declaration = {**record, "temporalCoverage": binding["coverage"],
                       "metadata_locator": binding["source_url"] + ":" + binding["locator"]}
        derived = {**record, "source_role": "original", "source_semantics": describe(declaration),
                   "inventory_binding": proof}
        result = frontier.observe(row["parent"], "ia", derived, "inventory-bound-file:" + digest(proof))
        projected += result["new_witnesses"]
    return projected
