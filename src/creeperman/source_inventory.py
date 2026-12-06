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

from .core import canonical
from .sqlite_runtime import initialize_schema

SCHEMA = "source-native-inventory-v2"
ADAPTER = "discmaster-edition-v1"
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
CREATE TABLE IF NOT EXISTS source_inventory_document_context(
 document TEXT PRIMARY KEY,context TEXT NOT NULL) WITHOUT ROWID;
"""


def initialize(db):
    initialize_schema(db, SCHEMA, DDL)


def native_url(url):
    source = urlsplit(str(url or ""))
    return source.hostname == "discmaster.textfiles.com" and (
        source.path.startswith("/cd-rom") and bool(parse_qs(source.query).get("search")) or
        re.fullmatch(r"/browse/[0-9]+", source.path) is not None and not source.query)


def context_changed(db, urls):
    """Wake only retained native documents whose object evidence changed."""
    for url in set(urls):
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
    context = digest([ADAPTER, basis, editions])
    prior = db.execute("SELECT context FROM source_inventory_document_context WHERE document=?", (document,)).fetchone()
    if prior and prior[0] == context:
        return empty
    observed = empty
    if basis:
        node = db.execute("SELECT family FROM discovery_nodes WHERE id=?", (frontier.policy.resolve(document),)).fetchone()
        family = node[0] if node else "source-discovery"
        def projected_records():
            for n, record in enumerate(records(frontier, raw, document, source_url)):
                yield "inventory:" + ADAPTER + ":" + context + ":" + str(n), record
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


def _basis(db, url):
    from .source_page_relevance import object_context
    found = object_context(db, url)
    if found:
        return found
    if db.execute("SELECT 1 FROM sqlite_schema WHERE name='source_research_operations'").fetchone():
        row = db.execute("""SELECT id,asset_id,body FROM source_research_operations
            WHERE kind='page_inventory' AND target=? AND active=1 AND status='open' LIMIT 1""", (url,)).fetchone()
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


def records(frontier, raw, document, source_url):
    """Parse the native table schema with libxml's tolerant HTML parser."""
    source = urlsplit(source_url)
    if source.hostname != "discmaster.textfiles.com":
        return
    series = source.path.startswith("/cd-rom") and bool(parse_qs(source.query).get("search"))
    edition = re.fullmatch(r"/browse/[0-9]+", source.path) is not None and not source.query
    if not (series or edition):
        return
    basis = _basis(frontier.db, source_url)
    if not basis:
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
                SELECT provider,key FROM source_inventory_bindings WHERE provider=? AND key=?""", (provider, key))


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
            for row in db.execute("""SELECT o.* FROM tasks t JOIN observations o ON o.parent=t.id
                    WHERE t.provider=? AND t.action='detail' AND json_extract(t.spec,'$.key')=?
                    AND json_extract(o.body,'$.kind')='file_descriptor'""", (provider, key)).fetchall():
                record = json.loads(row["body"])
                if record.get("inventory_binding") or not source_file_attachment(record) or record.get("file_role") != "original":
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
