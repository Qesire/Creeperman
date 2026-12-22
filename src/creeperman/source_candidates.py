"""Review queue of source objects observed on retained pages and in catalog responses."""
from __future__ import annotations

import hashlib
import json
import re
from time import monotonic
from urllib.parse import unquote, urlsplit

from . import archive_derivatives, source_relevance, source_semantics
from .core import canonical
from .source_formats import declared_parser
from .source_precheck import locator_key

# An ordinary page, paper DOI or software download needs a collection-level
# signal of its own. The year of the citing page says nothing about the link.
COLLECTION = re.compile(
    r"\b(?:web(?:site)?[ -](?:archives?|crawls?|corpus|graphs?|director(?:y|ies)|collections?)|"
    r"(?:internet|software|site|link)[ -]director(?:y|ies)|(?:url|host|seed)[ -](?:list|inventory)|"
    r"link[ -]graph|crawl[ -]log|open directory project|yellow pages|cover[ -]?(?:cd|disc|disk)|"
    r"(?:world[ -])?online[ -]digest|internet(?:[ -]on[ -]a)?[ -]cd|offline[ -]web|archived websites|annuaire (?:web|internet)|webarchiv|webkatalog|directorio web|arquivo da web)\b"
    r"|网站目录|网页归档|ウェブアーカイブ", re.I)
ARCHIVE_FILE = re.compile(r"(?:\.(?:cdxj?|warc|arc|wet|wat)|(?:^|[/_.-])(?:urls|hosts|seeds|url-list)"
                          r"(?:\.(?:csv|txt|tsv|jsonl))?)(?:\.(?:gz|bz2|xz|zst))?$", re.I)
DATA_FILE = re.compile(r"\.(?:zip|7z|tar|tgz|gz|bz2|xz|zst|iso|bin|cue|cdr|rdf|xml|jsonl?|csv|tsv|txt|mbox)$", re.I)
COMMON_CRAWL = re.compile(r"common[\s_-]*crawl", re.I)
DATA_SECTION = re.compile(r"\b(?:(?:public|open|available|archived|research) data|datasets?|data sets?|collections?|finding aids|source catalogs?|data repositories)\b|数据集|馆藏|数据目录", re.I)
OTHER_SECTION = re.compile(r"\b(?:tools?|tutorials?|training|documentation|blogs?|scholarship|licen[cs](?:es?|ing)|copyright|citations?|citing|acknowledg(?:e)?ments?|contact|software|service providers|videos?|mailing lists?|libraries|workshops?|social media|community resources|(?:reading|awesome|recommended) lists?)\b|教程|工具|博客", re.I)
NON_SOURCE_PAGE = re.compile(r"\b(?:tutorials?|walkthrough|blog posts?|toolkit|notebooks?|software library|extension)\b", re.I)
UTILITY_ANCHOR = re.compile(r"(?:contact(?: us| the (?:publisher|authors?))?|(?:any )?questions|help|privacy(?: policy)?|terms of use|home|about(?: us)?)[ ?.!]*", re.I)
ARCHIVE_ANCHOR = re.compile(r"\b(?:archive|collection|dataset|catalog(?:ue)?|inventory|corpus|directory)\b", re.I)
HTML_STRUCTURE = ("section_headings", "item_context", "primary_item_link", "item_element", "html_region", "link_rel")
CATALOG_TERM = re.compile(r"\b(?:WARC|CDXJ?|web (?:crawling|archiving|harvesting|curation)|archived (?:online|web) (?:news|pages|sites|articles))\b", re.I)
HOLDINGS = re.compile(r"\b(?:contains?|includes?|comprises?|provides?|holds?|consists? of|collection of|corpus of|inventory of)\b", re.I)
RETAINED_WEB = re.compile(
    r"\b(?:contain(?:s|ing|ed)?|includ(?:es?|ed|ing)|holds?|compris(?:es?|ed|ing))\b[^.;\n]{0,100}"
    r"\b(?:offline (?:web(?:site)? (?:content|pages?|resources?)|copies? of [^.;\n]{0,45}web(?:sites?| resources?| pages?))|"
    r"(?:archived|captured|saved) (?:websites?|web pages?))\b", re.I)
METHOD = re.compile(r"\b(?:generated|created|compiled|collected|extracted|scraped|obtained|retrieved)\b.{0,45}\b(?:from|using|via|through|with|by)\b|\b(?:refers? to|cites?|references?|compares? (?:with|to))\b", re.I)
RESTRICTED = re.compile(r"\b(?:restricted|closed|embargoed)(?:[ ._-]*access)?\b|/access_right/(?:c_16ec|c_f1cf|c_14cb)\b", re.I)
ACCESS_REASON = "Provider declares restricted access; check permission for the original"
CURSOR = "source-candidates-backfill-v7-target-relevance"
SEMANTICS_CURSOR = "source-candidate-date-adapters-v2-ia-temporal-coverage"
SEMANTICS_BATCH_SIZE = 64
SEMANTICS_WRITE_WINDOW = .025
IA_TEMPORAL_REVISION = "source-ia-temporal-coverage-v1"
STATES = ("pending", "checked", "deferred", "dismissed")

DDL = """
CREATE TABLE IF NOT EXISTS source_candidates(
    id TEXT PRIMARY KEY, url TEXT NOT NULL, version TEXT NOT NULL, kind TEXT NOT NULL,
    priority INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'pending', reason TEXT,
    UNIQUE(url,version));
CREATE INDEX IF NOT EXISTS source_candidate_queue ON source_candidates(state,priority DESC,id);
CREATE TABLE IF NOT EXISTS source_candidate_witnesses(
    candidate_id TEXT, parent TEXT, resource_id TEXT, locator TEXT, signal TEXT NOT NULL,
    PRIMARY KEY(candidate_id,parent,resource_id,locator)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_candidate_decisions(
    seq INTEGER PRIMARY KEY, candidate_id TEXT NOT NULL, state TEXT NOT NULL, reason TEXT NOT NULL,
    recorded_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP);
CREATE TABLE IF NOT EXISTS source_parsed_link_sources(
    parent TEXT PRIMARY KEY,source_url TEXT NOT NULL,source_sha256 TEXT NOT NULL,
    source_bytes INTEGER NOT NULL,parser_sha256 TEXT NOT NULL,parser_bytes INTEGER NOT NULL,
    original_location TEXT NOT NULL,parser_location TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS source_candidate_semantics(
    candidate_id TEXT NOT NULL,parent TEXT NOT NULL,resource_id TEXT NOT NULL,locator TEXT NOT NULL,
    revision TEXT NOT NULL,state TEXT NOT NULL,relations TEXT NOT NULL,core_years TEXT NOT NULL,
    PRIMARY KEY(candidate_id,parent,resource_id,locator)) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS source_candidate_semantics_delete AFTER DELETE ON source_candidates BEGIN
    DELETE FROM source_candidate_semantics WHERE candidate_id=old.id;
END;
CREATE TRIGGER IF NOT EXISTS source_witness_semantics_delete AFTER DELETE ON source_candidate_witnesses BEGIN
    DELETE FROM source_candidate_semantics WHERE candidate_id=old.candidate_id
        AND parent=old.parent AND resource_id=old.resource_id AND locator=old.locator;
END;
"""

# A consumer checkpoints the increasing sequence in its own database. Keep just
# the newest signal per candidate; another witness or an explicit reopening
# makes a previously skipped object visible again.
PAGE_KINDS = ("collection_listing", "directory_page", "catalog_record", "archive_derivative_catalog")
FILE_KINDS = ("archive_index", "source_file", "archive_derivative")
FILE_FEED_KEY = "source-file-feed-v1"
_ROUTE_KINDS = "(" + ",".join(f"'{k}'" for k in PAGE_KINDS) + ")"
_ROUTE_DDL = """
CREATE TABLE IF NOT EXISTS source_probe_changes(
    seq INTEGER PRIMARY KEY AUTOINCREMENT, candidate_id TEXT UNIQUE NOT NULL);
CREATE TABLE IF NOT EXISTS source_probe_receipts(
    feed TEXT NOT NULL, candidate_id TEXT NOT NULL, target TEXT NOT NULL,
    PRIMARY KEY(feed,candidate_id,target)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS source_probe_origins(
    role TEXT NOT NULL, target TEXT NOT NULL, catalog TEXT NOT NULL, candidate_id TEXT NOT NULL,
    PRIMARY KEY(role,target,catalog,candidate_id)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS optical_known_document ON documents(source_url,format,sha);
"""
# Triggers also capture observations from earlier producers sharing an upgraded DB.
for _name, _event, _candidate, _when in (
    ("witness", "INSERT ON source_candidate_witnesses", "new.candidate_id", "1"),
    ("reopen", "UPDATE OF state,kind ON source_candidates", "new.id",
     "old.state!=new.state OR old.kind!=new.kind"),
):
    _ROUTE_DDL += f"""
CREATE TRIGGER IF NOT EXISTS source_probe_{_name} AFTER {_event}
WHEN ({_when}) AND EXISTS(SELECT 1 FROM source_candidates
    WHERE id={_candidate} AND state='pending' AND kind IN {_ROUTE_KINDS})
BEGIN
    DELETE FROM source_probe_changes WHERE candidate_id={_candidate};
    INSERT INTO source_probe_changes(candidate_id) VALUES({_candidate});
END;
"""
# A previously queued optical directory can acquire a retained listing later.
# Look up both common spellings through the unique (url,version) index.
_matches = f"""SELECT id FROM source_candidates WHERE state='pending' AND kind IN {_ROUTE_KINDS}
    AND url IN (new.source_url,rtrim(new.source_url,'/'),rtrim(new.source_url,'/')||'/')"""
_ROUTE_DDL += f"""
CREATE TRIGGER IF NOT EXISTS source_probe_snapshot AFTER INSERT ON documents
WHEN new.format IN ('html','optical-snapshot') BEGIN
    DELETE FROM source_probe_changes WHERE candidate_id IN ({_matches});
    INSERT INTO source_probe_changes(candidate_id) {_matches};
END;
CREATE TRIGGER IF NOT EXISTS source_probe_delete AFTER DELETE ON source_candidates BEGIN
    DELETE FROM source_probe_changes WHERE candidate_id=old.id;
END;
"""
DDL += _ROUTE_DDL

# File consumption has its own compact changefeed. A candidate remains pending
# until an explicit review decision, so repeatedly scanning all pending files
# would otherwise revisit every completed acquisition on every worker pull.
# Include withdrawals and deletions: consumers must see a previously actionable
# object leave the queue as well as see it enter or acquire another witness.
_FILE_KINDS = "(" + ",".join(f"'{kind}'" for kind in FILE_KINDS) + ")"
_FILE_DDL = """
CREATE TABLE IF NOT EXISTS source_file_changes(
    seq INTEGER PRIMARY KEY AUTOINCREMENT,candidate_id TEXT UNIQUE NOT NULL);
"""
for _name, _event, _candidate, _when in (
    ("insert", "INSERT ON source_candidates", "new.id", f"new.kind IN {_FILE_KINDS}"),
    ("update", "UPDATE OF state,priority,kind,url,version ON source_candidates", "new.id",
     f"(old.kind IN {_FILE_KINDS} OR new.kind IN {_FILE_KINDS}) AND "
     "(old.state IS NOT new.state OR old.priority IS NOT new.priority OR old.kind IS NOT new.kind "
     "OR old.url IS NOT new.url OR old.version IS NOT new.version)"),
    ("delete", "DELETE ON source_candidates", "old.id", f"old.kind IN {_FILE_KINDS}"),
    ("witness", "INSERT ON source_candidate_witnesses", "new.candidate_id",
     f"EXISTS(SELECT 1 FROM source_candidates WHERE id=new.candidate_id AND kind IN {_FILE_KINDS})"),
):
    _FILE_DDL += f"""
CREATE TRIGGER IF NOT EXISTS source_file_{_name} AFTER {_event}
WHEN {_when} BEGIN
    DELETE FROM source_file_changes WHERE candidate_id={_candidate};
    INSERT INTO source_file_changes(candidate_id) VALUES({_candidate});
END;
"""
DDL += _FILE_DDL
DDL += f"""
CREATE TABLE IF NOT EXISTS source_file_supply_progress(
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    discovered INTEGER NOT NULL, last_discovered_utc TEXT);
INSERT OR IGNORE INTO source_file_supply_progress VALUES(1,0,NULL);
CREATE TRIGGER IF NOT EXISTS source_file_supply_progress_insert AFTER INSERT ON source_candidates
WHEN new.kind IN {_FILE_KINDS} BEGIN
    UPDATE source_file_supply_progress
    SET discovered=discovered+1, last_discovered_utc=strftime('%Y-%m-%dT%H:%M:%fZ','now');
END;
"""


def file_supply_progress(db):
    """New original candidates in the shared ledger since this metric was installed."""
    row = db.execute("SELECT discovered,last_discovered_utc FROM source_file_supply_progress").fetchone()
    return {"discovered": row[0], "last_discovered_utc": row[1]}


WITNESSES = """SELECT w.candidate_id,w.parent,w.resource_id,w.locator,w.signal,
        o.body AS observation,coalesce(d.source_url,a.url,s.source_url,n.url) AS source_url,
        coalesce(d.sha,a.sha,s.source_sha256) AS source_sha256,
        s.source_bytes,s.parser_sha256,s.parser_bytes,s.original_location,s.parser_location
    FROM source_candidate_witnesses w JOIN observations o USING(parent,resource_id,locator)
    LEFT JOIN documents d ON d.id=w.parent LEFT JOIN attempts a ON a.task_id=w.parent
    LEFT JOIN source_parsed_link_sources s ON s.parent=w.parent
    LEFT JOIN discovery_nodes n ON n.id=w.parent"""


def initialize(db):
    # Freeze the upper bound once on an old DB. New observations enter through
    # Frontier.observe even when their composite key sorts before this cursor.
    with db:
        # This adapter-only upgrade revisits compact candidate witnesses, not
        # the much larger scholarly/reference observation graph. New witnesses
        # already use the current adapter through record_observation.
        db.execute("""INSERT OR IGNORE INTO settings(key,value)
            SELECT ?,json_array(0,coalesce(max(rowid),0)) FROM source_candidates""", (SEMANTICS_CURSOR,))
        if db.execute("INSERT OR IGNORE INTO settings VALUES(?,lower(hex(randomblob(16))))", (FILE_FEED_KEY,)).rowcount:
            db.execute(f"""INSERT OR IGNORE INTO source_file_changes(candidate_id)
                SELECT id FROM source_candidates WHERE kind IN {_FILE_KINDS} ORDER BY rowid""")
        if db.execute("INSERT OR IGNORE INTO settings VALUES('source-probe-feed-v1',lower(hex(randomblob(16))))").rowcount:
            db.execute(f"""INSERT OR IGNORE INTO source_probe_changes(candidate_id)
                SELECT id FROM source_candidates WHERE state='pending' AND kind IN {_ROUTE_KINDS} ORDER BY rowid""")
        created = db.execute("""INSERT OR IGNORE INTO settings(key,value)
            SELECT ?, coalesce((SELECT json_array(parent,resource_id,locator) FROM observations
              ORDER BY parent DESC,resource_id DESC,locator DESC LIMIT 1),'null')
            WHERE NOT EXISTS (SELECT 1 FROM settings WHERE key=?)""", (CURSOR, CURSOR))
        if (created.rowcount and not db.execute("SELECT 1 FROM settings WHERE key='source-candidates-backfill-v5'").fetchone()
                and db.execute("SELECT 1 FROM settings WHERE key IN ('source-candidates-backfill-v1','source-candidates-backfill-v2','source-candidates-backfill-v3','source-candidates-backfill-v4')").fetchone()):
            # Rebuild automatic classifications from retained observations. Keep
            # every explicit disposition and its provenance across parser upgrades.
            old = "SELECT id FROM source_candidates c WHERE NOT EXISTS (SELECT 1 FROM source_candidate_decisions d WHERE d.candidate_id=c.id)"
            db.execute("DELETE FROM source_candidate_witnesses WHERE candidate_id IN (" + old + ")")
            db.execute("DELETE FROM source_candidates WHERE id IN (" + old + ")")


def common_source_url(parts):
    host = parts.hostname or ""
    if host == "commoncrawl.org" or host.endswith(".commoncrawl.org"):
        return True
    if host.endswith(".amazonaws.com") and (
            COMMON_CRAWL.fullmatch(host.split(".")[0]) or re.match(r"^/common[ _-]*crawl/", parts.path, re.I)):
        return True
    return host == "archive.org" and re.match(r"^/(?:details|download|metadata)/common[ _-]*crawl", parts.path, re.I)


def catalog_signal(record, title, description):
    from .source_inventory import ia_web_guide, signal as inventory_signal
    relationship = inventory_signal(record)
    if relationship:
        return relationship
    from .source_bulk_inventory import contemporary_directory, member
    if member(record):
        return "bound bulk inventory carrier"
    if contemporary_directory(record):
        return "contemporary directory publication metadata"
    if ia_web_guide(record):
        return "Internet Archive web guide on optical media"
    if record.get("provider") == "ia" and record.get("kind") == "collection_record":
        from .source_directory_growth import title_signal
        if title_signal(record.get("title")):
            return "directory title for catalog inspection"
    # The subject of a dataset can differ entirely from its collection method.
    # A mention in a reference, or a single peripheral tag, needs independent
    # support before it can turn a catalog match into acquisition work.
    if COLLECTION.search(title) or CATALOG_TERM.search(title):
        return "collection title"
    subjects = {x.strip().casefold() for x in record.get("subjects") or [] if isinstance(x, str) and x.strip()}
    topical = {s for s in subjects if COLLECTION.fullmatch(s) or CATALOG_TERM.fullmatch(s)}
    if topical and (len(topical) >= 2 or len(subjects) == 1):
        return "collection subject metadata"
    for sentence in re.split(r"[.!?;\n]", description):
        for holding in HOLDINGS.finditer(sentence):
            detail = sentence[holding.end():holding.end() + 140]
            source = COLLECTION.search(detail) or CATALOG_TERM.search(detail)
            if source and not METHOD.search(sentence[:holding.end() + source.start()]):
                return "described collection contents"
    return None


def is_software(metadata_type):
    if isinstance(metadata_type, dict):
        metadata_type = metadata_type.get("resourceTypeGeneral") or metadata_type.get("type") or metadata_type.get("id")
    return str(metadata_type).casefold() == "software"


def source_file_attachment(record):
    """Reject only explicit non-source attachments, before parent lookups."""
    name = str(record.get("file_name") or unquote(urlsplit(record.get("url") or "").path).rsplit("/", 1)[-1]).casefold()
    return not (name.endswith((".jpg", ".jpeg", ".png", ".gif", ".webp", ".svg", ".exe"))
                or archive_derivatives.NON_DATA.search(name)
                or record.get("provider") == "ia" and name.endswith(("_meta.xml", "_files.xml", "_reviews.xml")))


def _pdf_source(record, title, container, catalog):
    """Retain original directory PDFs, not merely papers mentioning archives."""
    metadata_type = record.get("source_resource_type") or (catalog or {}).get("resource_type")
    if isinstance(metadata_type, dict):
        metadata_type = metadata_type.get("resourceTypeGeneral") or metadata_type.get("type")
    if str(metadata_type).casefold() in (
            "journalarticle", "journal-article", "proceedings-article", "conference-paper", "preprint"):
        return False
    name = str(record.get("file_name") or "").casefold()
    if (re.search(r"\b(?:paper|article|study|citation|abstract|license)\b", title, re.I)
            or re.search(r"(?:^|[-_.])(?:paper|article|abstract|licen[cs]e|readme)(?:[-_.]|$)", name)):
        return False
    if COLLECTION.search(title):
        return True
    return (record["kind"] == "file_descriptor"
            and (catalog or {}).get("kind") in ("dataset_record", "collection_record")
            and bool(COLLECTION.search(container) or COLLECTION.search((catalog or {}).get("title") or "")))


def excluded_page_link(record):
    """Keep explicit non-source page roles consistent across discovery routes.

    A fallback action word such as Metadata or Download must not override the
    containing Tools/Tutorials section, a utility link, or navigation chrome.
    Typed dataset relationships still need their own collection binding; this
    helper only reports exclusions and never grants acquisition permission.
    """
    if record.get("html_region") in ("nav", "footer", "aside"):
        return "non_content_page_region"
    rels = set(str(record.get("link_rel") or "").lower().split())
    if rels.intersection({"license", "author", "dct:publisher", "dc:publisher"}):
        return "non_source_link_relation"
    for heading in reversed(record.get("section_headings") or []):
        if OTHER_SECTION.search(heading) and not re.search(r"software director(?:y|ies)", heading, re.I):
            return "non_source_page_section"
        if DATA_SECTION.search(heading):
            break
    anchor = str(record.get("anchor_text") or "").strip()
    title = " ".join(str(record.get(key) or "") for key in ("anchor_text", "title"))
    if anchor and UTILITY_ANCHOR.fullmatch(anchor):
        return "utility_page_link"
    target = urlsplit(str(record.get("url") or ""))
    host, path = target.hostname or "", unquote(target.path)
    title_role = NON_SOURCE_PAGE.search(title)
    if (host in ("youtu.be", "youtube.com", "www.youtube.com") or host.startswith(("blog.", "blogs."))
            or re.search(r"/(?:blogs?|tutorials?|walkthrough|compliance-management)/", path, re.I)
            or title_role and not (title_role[0].casefold() == "software library" and described_source_item(record))):
        return "non_source_page_subject"
    if ((host in ("github.com", "gitlab.com", "codeberg.org") or host.endswith(".github.io"))
            and not record.get("metadata_relation") and not ARCHIVE_FILE.search(path) and not DATA_FILE.search(path)):
        return "unbound_code_or_documentation_page"
    return None


def described_source_item(record):
    """An item's own contents can identify a source whose title is opaque.

    This is deliberately bound to the primary link and its enclosing item,
    not surrounding page prose or a finding-aid's general subject. It grants a
    metadata route only; it supplies no file or website-year qualification.
    """
    if (not record.get("primary_item_link")
            or record.get("item_element") not in ("li", "tr", "dd", "dt", "p")):
        return False
    label = " ".join(str(record.get("anchor_text") or "").split())
    item = " ".join(str(record.get("item_context") or "").split())
    if not label or not item.casefold().startswith(label.casefold()):
        return False
    body = item[len(label):]
    match = RETAINED_WEB.search(body)
    return bool(match and not METHOD.search(body[:match.end()])
                and not re.search(r"\b(?:not|never|without|no)\b", body[:match.end()], re.I))


def classify(record, container="", *, catalog=None):
    url = locator_key(record.get("url"))
    if not url:
        return None
    kind = record["kind"]
    if is_software(record.get("source_resource_type") or record.get("resource_type")):
        return None
    target = urlsplit(url)
    if target.hostname in ("doi.org", "dx.doi.org"):
        # Registry tasks resolve the DOI to typed collection metadata.
        return None
    path = unquote(target.path)
    title = " ".join(str(record.get(k) or "") for k in ("title", "anchor_text", "file_name"))
    description = str(record.get("description") or "")
    if (common_source_url(target) or COMMON_CRAWL.match(title.strip()) or
            COMMON_CRAWL.search(str(record.get("origin_family") or ""))):
        return None
    if kind == "optical_member_reference":
        # Preserve this cited address on the historical seed export, even when
        # its URL resembles a downloadable archive filename.
        return None
    if kind == "reviewed_html_outlink" and record.get("provider") == "reviewed_html":
        return url, "historical_link_seed", 6, "external navigation in reviewed HTML"
    if kind == "scholarly_record" and isinstance(record.get("resource_type"), dict) and record["resource_type"].get("resourceTypeGeneral") == "Collection":
        kind = "collection_record"  # DataCite observations from before collection typing.
    if kind in ("file_descriptor", "file_locator_hint") and archive_derivatives.NON_DATA.search(record.get("file_name") or path.rsplit("/", 1)[-1]):
        return None
    if kind in ("scholarly_record", "doi_relation", "unresolved_reference"):
        return None
    cue = COLLECTION.search(title + " " + path.replace("_", " ").replace("/", " "))
    looks_like_file = kind in ("file_locator_hint", "file_descriptor") or DATA_FILE.search(path)
    if path.lower().endswith((".jpg", ".png", ".exe")):
        return None
    if kind == "file_descriptor" and target.hostname == "archive.org" and path.lower().endswith(("_meta.xml", "_files.xml", "_reviews.xml")):
        return None
    headings = record.get("section_headings") or []
    section = None
    if kind in ("file_locator_hint", "locator_hint"):
        if excluded_page_link(record):
            return None
        for heading in reversed(headings):
            if DATA_SECTION.search(heading):
                section = heading
                break
    filename = record.get("file_name") or path.rsplit("/", 1)[-1]
    from .source_bulk_inventory import exploratory_carrier
    if exploratory_carrier(record, catalog):
        return url, "source_file", 16, "bound contemporary carrier; native inspection"
    if str(filename).casefold().endswith(".pdf") or str(record.get("format") or "").casefold() in ("pdf", "application/pdf"):
        if _pdf_source(record, title, container, catalog):
            return url, "source_file", 20, "original directory document; parser support checked at intake"
        return None
    derivative = archive_derivatives.file_signal(record, catalog or {})
    if derivative:
        return (url, *derivative)
    if record.get("file_role") == "derivative" or archive_derivatives.PACKAGE.fullmatch(record.get("file_name") or path.rsplit("/", 1)[-1]):
        return None
    if ARCHIVE_FILE.search(path) or kind == "file_descriptor" and ARCHIVE_FILE.search(str(filename)):
        return url, "archive_index", 30, "archive filename"
    if (kind == "file_descriptor" and record.get("provider") == "ia"
            and record.get("file_role") == "original" and declared_parser(record.get("format")) == "iso9660"
            and (catalog or {}).get("catalog_record_complete") is True):
        from .source_inventory import ia_web_guide
        if ia_web_guide(catalog):
            return url, "source_file", 20, "original optical image of catalogued web guide"
    if (kind == "file_descriptor" and record.get("source_role") == "original"
            and declared_parser(record.get("format")) is not None):
        # An explicitly described historical HTML/document can be an original.
        # Its object-bound temporal scope is still required at intake; parser
        # support and this declaration alone never authorize acquisition.
        return url, "source_file", 20, "explicit original descriptor; relevance checked at intake"
    if (kind == "file_descriptor" and record.get("metadata_relation") == "distribution_download"
            and (catalog or {}).get("kind") in ("dataset_record", "collection_record")
            and catalog_signal(catalog, catalog.get("title") or "", catalog.get("description") or "")):
        # schema.org DataDownload/DCAT downloadURL explicitly binds a file to
        # its dataset. An endpoint may have no extension; use its publisher's
        # archive format while retaining the parent signal requirement.
        declared = declared_parser(record.get("format"))
        if declared in ("cdx", "cdxj", "warc", "arc", "urls", "hosts"):
            return url, "archive_index", 30, "typed archive distribution format"
        if declared in ("iso9660", "archive-tar", "archive-zip", "archive-parquet", "archive-auk"):
            return url, "source_file", 20, "typed archive collection distribution"
        if declared in ("html", "text", "tei", "dmoz-rdf"):
            return url, "source_file", 20, "typed historical collection document"
    if looks_like_file and DATA_FILE.search(path):
        if cue or COLLECTION.search(description) or (kind == "file_descriptor" and COLLECTION.search(container)):
            return url, "source_file", 20, "collection file"
        return None
    if kind in ("collection_record", "dataset_record"):
        if record.get("derivative_hints"):
            return url, "archive_derivative_catalog", 21, "archive dataset metadata names derivative files or fields"
        signal = catalog_signal(record, title, description)
        return (url, "catalog_record", 18, signal) if signal else None
    if kind == "locator_hint" and record.get("anchor_text"):
        host = target.hostname or ""
        if described_source_item(record):
            return url, "directory_page", 18, "item describes retained web content"
        if section and record.get("item_context"):
            if not record.get("primary_item_link"):
                return None
            # A paragraph can sit beside a dataset list or refer to its author.
            # Require an object-identifying label outside an actual list/row.
            if record.get("item_element") in ("li", "tr", "dd", "dt") or ARCHIVE_ANCHOR.search(record["anchor_text"]):
                return url, "collection_listing", 16, "listed under " + section
        if not cue or host in ("github.com", "gitlab.com", "codeberg.org") or host.endswith(".github.io"):
            return None
        if re.search(r"/(?:doi|papers?|articles?|abs)/", path, re.I) or re.search(r"\b(?:paper|article|study)\b", title, re.I):
            return None
        return url, "directory_page", 12, "collection anchor or URL"
    return None


def initial_state(record, url, container=None, *, semantics=None):
    # These are already known portal scopes; a particular edition or item has
    # its own URL and receives its own review. The EOT scope is recorded in
    # docs/LITERATURE_AND_DISCOVERY_OPERATORS.md, source L23.
    if url in {"https://web.archive.org/web/", "https://web.archive.org/", "https://eotarchive.org/"}:
        return "deferred", "Known archive portal; identify a specific unprocessed edition or collection"
    rights = record.get("license_hint") or ""
    access = record.get("access_hint")
    private_item = isinstance(access, dict) and any(
        str(access.get(key)).lower() in ("true", "1", "yes") for key in ("private", "restricted_item"))
    if private_item or RESTRICTED.search(str(rights)) or isinstance(access, str) and RESTRICTED.search(access):
        return "deferred", ACCESS_REASON
    reason = source_semantics.outside_reason(
        semantics if semantics is not None else semantics_for_record(record, catalog=container))
    if reason:
        return "deferred", reason
    name = record.get("file_name") or urlsplit(url).path.rsplit("/", 1)[-1]
    if record["kind"] in ("file_descriptor", "file_locator_hint", "locator_hint") and archive_derivatives.AGGREGATE_FILE.search(name):
        return "deferred", "Domain frequency aggregate; locate dated underlying capture rows"
    return "pending", None


def catalog_for_witness(db, parent, record):
    """Resolve a file's own catalog within the retained response, not globally."""
    catalog = {}
    provider, record_id = record.get("provider"), record.get("record_id")
    if not record_id and provider in ("ia", "zenodo", "datacite", "crossref"):
        task = db.execute("SELECT spec FROM tasks WHERE id=? AND action='detail'", (parent,)).fetchone()
        record_id = json.loads(task[0])["key"] if task else None
    if record_id and provider:
        ids = [hashlib.sha256(canonical([provider, kind, record_id])).hexdigest()
               for kind in ("collection_record", "dataset_record", "scholarly_record")]
        row = db.execute("SELECT body FROM observations WHERE parent=? AND resource_id IN (?,?,?) LIMIT 1",
                         (parent, *ids)).fetchone()
        catalog = json.loads(row[0]) if row else {}
    return catalog


def semantics_for_record(record, *, catalog=None):
    """Combine current metadata with explicit, object-bound acquisition scope.

    Legacy derived summaries are rebuilt from their source fields. Canonical
    declarations retain their assertions and binding; combine/evaluate validate
    those again instead of trusting a supplied state or target-year summary.
    """
    derived = source_semantics.describe(record, catalog=catalog)
    declared = record.get("source_semantics")
    if isinstance(declared, dict) and declared.get("schema") == source_semantics.SCHEMA:
        return source_relevance.combine([derived, declared])
    return derived


def semantics_for_witness(db, parent, record):
    return semantics_for_record(record, catalog=catalog_for_witness(db, parent, record))


def _record_semantics(db, candidate, parent, resource_id, locator, semantics):
    # Only candidate witnesses get this compact summary, not every observation.
    # Replayed unchanged metadata causes no profile update or feed churn.
    db.execute("""INSERT INTO source_candidate_semantics VALUES(?,?,?,?,?,?,?,?)
        ON CONFLICT(candidate_id,parent,resource_id,locator) DO UPDATE SET
        revision=excluded.revision,state=excluded.state,relations=excluded.relations,core_years=excluded.core_years
        WHERE revision IS NOT excluded.revision OR state IS NOT excluded.state
            OR relations IS NOT excluded.relations OR core_years IS NOT excluded.core_years""",
        (candidate, parent, resource_id, str(locator), source_semantics.SCHEMA, semantics["state"],
         json.dumps(semantics["relations"]), json.dumps(semantics["core_years"])))
    row = db.execute("""SELECT state,reason FROM source_candidates WHERE id=?
        AND NOT EXISTS (SELECT 1 FROM source_candidate_decisions WHERE candidate_id=?)""",
        (candidate, candidate)).fetchone()
    if row is None or row[0] not in ("pending", "deferred"):
        return
    temporal_reason = (row[1] or "").startswith((
        "Declared source coverage", "Archive derivative collection title",
        "Only post-2001 measurement dates"))
    if row[0] == "deferred" and not temporal_reason:
        return
    # An old witness without a v1 summary remains unknown until its incremental
    # backfill is reached; a later contradictory witness cannot silently close it.
    states = db.execute("""SELECT coalesce(s.state,'unknown'),s.relations
        FROM source_candidate_witnesses w LEFT JOIN source_candidate_semantics s
        USING(candidate_id,parent,resource_id,locator) WHERE w.candidate_id=?""", (candidate,)).fetchall()
    if states and all(state[0] == "outside" for state in states):
        relations = sorted({value for state in states for value in json.loads(state[1])})
        reason = source_semantics.outside_reason({"state": "outside", "relations": relations})
        target = "deferred"
    else:
        reason, target = None, "pending"
    if row[0] != target or row[1] != reason:
        db.execute("UPDATE source_candidates SET state=?,reason=? WHERE id=?", (target, reason, candidate))


def file_version(record):
    checksum = str(record.get("declared_checksum") or "").lower()
    for algorithm in ("sha256", "sha1", "md5"):
        explicit = record.get("declared_" + algorithm)
        if explicit:
            return algorithm + ":" + str(explicit).lower()
        if checksum.startswith(algorithm + ":"):
            return checksum
    return checksum or str(record.get("version") or "")


def record_observation(db, parent, resource_id, locator, record, *, context=None):
    if record["kind"] == "file_descriptor" and not source_file_attachment(record):
        return 0, 0
    proposal = None if record["kind"] == "file_descriptor" else classify(record)
    if proposal is None and record["kind"] != "file_descriptor":
        return 0, 0
    # The catalog can name the collection on the parent only. Resolve the
    # record_id within this response, not against a global/latest resource.
    # Search pages may describe multiple totally unrelated collections.
    context = {} if context is None else context
    if "node" not in context:
        context["node"] = db.execute("SELECT family,url FROM discovery_nodes WHERE id IN (?,?,?)",
                                     (parent, "document:" + parent, "catalog:" + parent)).fetchone()
    node = context["node"]
    family, source_url = node if node else ("", "")
    if COMMON_CRAWL.search(family) or common_source_url(urlsplit(source_url)):
        return 0, 0
    record_id = record.get("record_id")
    provider = record.get("provider")
    if not record_id and provider in ("ia", "zenodo", "datacite", "crossref"):
        if "detail_key" not in context:
            task = db.execute("SELECT spec FROM tasks WHERE id=? AND action='detail'", (parent,)).fetchone()
            context["detail_key"] = json.loads(task[0])["key"] if task else None
        record_id = context["detail_key"]
    parent_title = ""
    container = {}
    if record_id and provider:
        containers = context.setdefault("containers", {})
        key = (provider, record_id)
        if key not in containers:
            ids = [hashlib.sha256(canonical([provider, typ, record_id])).hexdigest()
                   for typ in ("collection_record", "dataset_record", "scholarly_record")]
            match = db.execute("SELECT body FROM observations WHERE parent=? AND resource_id IN (?,?,?) LIMIT 1",
                               (parent, *ids)).fetchone()
            containers[key] = json.loads(match[0]) if match else {}
        container = containers[key]
        parent_title = container.get("title") or ""
        if is_software(container.get("resource_type")) and record["kind"] == "file_descriptor":
            return 0, 0
        if container and "derivative_hints" not in container and record["kind"] == "file_descriptor":
            # A pre-upgrade file can sort before its parent record during backfill.
            container["derivative_hints"] = archive_derivatives.describe(parent_title, container.get("description") or "")
        if (COMMON_CRAWL.match(parent_title.strip()) or COMMON_CRAWL.search(str(record_id))
                or COMMON_CRAWL.search(str(container.get("collection") or ""))):
            return 0, 0
    if proposal is None:
        proposal = classify(record, parent_title + " " + family, catalog=container)
        if proposal is None:
            return 0, 0
    url, kind, score, signal = proposal
    # Preserve independently observed file revisions, even at a stable URL.
    version = file_version(record)
    candidate = hashlib.sha256(canonical([url, version])).hexdigest()
    semantics = semantics_for_record(record, catalog=container)
    state, reason = initial_state(record, url, container, semantics=semantics)
    new = db.execute("INSERT OR IGNORE INTO source_candidates(id,url,version,kind,priority,state,reason) VALUES(?,?,?,?,?,?,?)",
                     (candidate, url, version, kind, score, state, reason)).rowcount
    if not new:
        db.execute("UPDATE source_candidates SET priority=?,kind=? WHERE id=? AND priority<?",
                   (score, kind, candidate, score))
        if reason == ACCESS_REASON:
            db.execute("""UPDATE source_candidates SET state='deferred',reason=? WHERE id=? AND state='pending'
                AND NOT EXISTS (SELECT 1 FROM source_candidate_decisions WHERE candidate_id=?)""",
                       (reason, candidate, candidate))
        elif reason and not reason.startswith("Declared source coverage"):
            # Reopening a temporal deferral cannot erase a newly understood
            # non-temporal blocker such as an undated domain aggregate.
            db.execute("""UPDATE source_candidates SET state='deferred',reason=? WHERE id=?
                AND (state='pending' OR reason LIKE 'Declared source coverage%'
                     OR reason LIKE 'Archive derivative collection title%' OR reason LIKE 'Only post-2001 measurement dates%')
                AND NOT EXISTS (SELECT 1 FROM source_candidate_decisions WHERE candidate_id=?)""",
                       (reason, candidate, candidate))
    witness = db.execute("INSERT OR IGNORE INTO source_candidate_witnesses VALUES(?,?,?,?,?)",
                         (candidate, parent, resource_id, str(locator), signal)).rowcount
    _record_semantics(db, candidate, parent, resource_id, locator, semantics)
    return new, witness


def retained_html_structure(db, parent):
    from .source_frontier import document_links

    doc = db.execute("""SELECT d.source_url,b.bytes FROM documents d JOIN bodies b ON b.sha=d.sha
        WHERE d.id=? AND d.format='html'""", (parent,)).fetchone()
    if doc is None:
        return {}
    return {(tuple(x["position"]), x["url"]): {k: x[k] for k in HTML_STRUCTURE}
            for x in document_links(doc[1], "html", doc[0])}


def retained_catalog_fields(db, parent, provider):
    from .source_frontier import normalize_doi

    body = db.execute("SELECT a.sha,b.bytes FROM attempts a JOIN bodies b ON b.sha=a.sha WHERE a.task_id=?", (parent,)).fetchone()
    if body is None:
        return {}
    if hashlib.sha256(body[1]).hexdigest() != body[0]:
        raise ValueError("retained catalog body hash mismatch")
    raw = body[1]
    # Offline repair retains the failed acquisition body and records a separate
    # verified JSON projection. Backfill must follow that binding, while the
    # witness SQL above continues to cite the original acquisition SHA.
    if db.execute("SELECT 1 FROM sqlite_schema WHERE type='table' AND name='source_catalog_recoveries'").fetchone():
        recovery = db.execute("SELECT raw_sha,derived_sha FROM source_catalog_recoveries WHERE task_id=?", (parent,)).fetchone()
        if recovery is not None:
            if recovery[0] != body[0]:
                raise ValueError("retained catalog recovery does not bind this attempt")
            derived = db.execute("SELECT bytes FROM bodies WHERE sha=?", (recovery[1],)).fetchone()
            if derived is None or hashlib.sha256(derived[0]).hexdigest() != recovery[1]:
                raise ValueError("retained catalog recovery body missing or corrupt")
            raw = derived[0]
    payload = json.loads(raw)
    if provider == "ia":
        catalog = payload.get("metadata") or {}
        record_id = catalog.get("identifier")
        if not isinstance(record_id, str) or not record_id:
            return {}
        # Only the explicitly temporal field has range semantics. IA date/year
        # remain publication claims; generic coverage can describe geography.
        fields = {"file_temporal_coverage": {item["name"]: item["temporalCoverage"]
                  for item in payload.get("files", []) if isinstance(item, dict)
                  and isinstance(item.get("name"), str) and item.get("temporalCoverage") is not None}}
        if catalog.get("temporalCoverage") is not None:
            fields["temporalCoverage"] = catalog["temporalCoverage"]
        return {record_id: fields}
    if provider == "zenodo":
        rows = payload.get("hits", {}).get("hits") if "hits" in payload else [payload]
        return {str(row["id"]): {"resource_type": row["metadata"].get("resource_type") or {},
                                  "subjects": row["metadata"].get("keywords") or []} for row in rows}
    rows = payload.get("data") or []
    if isinstance(rows, dict):
        rows = [rows]
    result = {}
    for row in rows:
        attrs = row["attributes"]
        doi = normalize_doi(attrs.get("doi") or row.get("id"))
        result[doi] = {"subjects": [s["subject"] for s in attrs.get("subjects") or [] if isinstance(s, dict) and s.get("subject")]}
    return result


def _refresh_ia_temporal_witness(frontier, parent, resource_id, locator, record, retained):
    """Append a corrected projection of one retained IA file, preserving old rows."""
    if (record.get("provider") != "ia" or record.get("kind") != "file_descriptor"
            or record.get("metadata_extractor") == IA_TEMPORAL_REVISION):
        return
    if parent not in retained:
        retained[parent] = retained_catalog_fields(frontier.db, parent, "ia")
    fields = retained[parent].get(record.get("record_id"))
    if not fields:
        return
    catalog = catalog_for_witness(frontier.db, parent, record)
    if catalog.get("identity") != record.get("record_id") or catalog.get("provider") != "ia":
        return
    file_fields = fields["file_temporal_coverage"]
    own = ({"temporalCoverage": file_fields[record["file_name"]]}
           if record.get("file_name") in file_fields else {})
    inherited = ({"temporalCoverage": fields["temporalCoverage"]} if "temporalCoverage" in fields else {})
    if not (any(record.get(key) != value for key, value in own.items())
            or any(catalog.get(key) != value for key, value in inherited.items())):
        return
    corrected = {**record, **own}
    corrected["source_semantics"] = semantics_for_record(corrected, catalog={**catalog, **inherited})
    corrected["metadata_extractor"] = IA_TEMPORAL_REVISION
    # A separate locator retains both the old projection and its correction.
    # The unchanged parent still binds the observation to the acquisition SHA.
    position = "metadata:" + IA_TEMPORAL_REVISION + ":" + hashlib.sha256(
        canonical([resource_id, str(locator)])).hexdigest()
    frontier.observe(parent, "ia", corrected, position)


def refresh_semantics(frontier, limit=512):
    """Reproject existing witnesses once after a metadata adapter correction.

    The finite high-water mark and rowid cursor avoid rescanning the DOI graph
    or all candidates on every tick. Completed consumption receipts and explicit
    candidate decisions are untouched. The file changefeed wakes blocked intake.
    """
    if type(limit) is not int or limit < 1:
        raise ValueError("provide a positive semantic refresh batch size")
    scanned = 0
    while scanned < limit:
        count, complete = _refresh_semantics_batch(frontier, min(limit - scanned, SEMANTICS_BATCH_SIZE))
        scanned += count
        if complete:
            break
    return {"scanned": scanned, "complete": complete}


def _refresh_semantics_batch(frontier, limit):
    db = frontier.db
    saved = db.execute("SELECT value FROM settings WHERE key=?", (SEMANTICS_CURSOR,)).fetchone()
    after, through = json.loads(saved[0]) if saved else (0, 0)
    if after >= through:
        return 0, True
    with db:
        # A competing refresher may have advanced the cursor since the read.
        db.execute("UPDATE settings SET value=value WHERE key=?", (SEMANTICS_CURSOR,))
        saved = db.execute("SELECT value FROM settings WHERE key=?", (SEMANTICS_CURSOR,)).fetchone()
        after, through = json.loads(saved[0]) if saved else (0, 0)
        if after >= through:
            return 0, True
        rows = db.execute("""SELECT rowid,id,kind FROM source_candidates
            WHERE rowid>? AND rowid<=? ORDER BY rowid LIMIT ?""", (after, through, limit)).fetchall()
        retained_ia = {}
        processed = 0
        deadline = monotonic() + SEMANTICS_WRITE_WINDOW
        for row in rows:
            witnesses = db.execute("""SELECT w.parent,w.resource_id,w.locator,o.body
                FROM source_candidate_witnesses w JOIN observations o USING(parent,resource_id,locator)
                WHERE w.candidate_id=?""", (row["id"],)).fetchall()
            for parent, resource_id, locator, raw in witnesses:
                record = json.loads(raw)
                _record_semantics(db, row["id"], parent, resource_id, locator,
                                  semantics_for_witness(db, parent, record))
                _refresh_ia_temporal_witness(frontier, parent, resource_id, locator, record, retained_ia)
            if row["kind"] in FILE_KINDS:
                db.execute("DELETE FROM source_file_changes WHERE candidate_id=?", (row["id"],))
                db.execute("INSERT INTO source_file_changes(candidate_id) VALUES(?)", (row["id"],))
            processed += 1
            after = row["rowid"]
            if monotonic() >= deadline:
                break
        if processed == len(rows) and len(rows) < limit:
            after = through
        db.execute("UPDATE settings SET value=? WHERE key=?", (json.dumps([after, through]), SEMANTICS_CURSOR))
    return processed, after >= through


def harvest(frontier, limit=1000):
    """Incrementally classify pre-upgrade observations; commit the checkpoint with its candidates."""
    if type(limit) is not int or limit < 1:
        raise ValueError("observation limit must be positive")
    db = frontier.db
    refresh_semantics(frontier, limit=min(limit, 512))
    count = added = witnesses = 0
    through = json.loads(db.execute("SELECT value FROM settings WHERE key=?", (CURSOR,)).fetchone()[0])
    if through is None:
        return {"scanned": 0, "new_candidates": 0, "new_witnesses": 0, "backfill_complete": True}
    with db:
        # Acquire the write transaction before reading the shared checkpoint.
        db.execute("UPDATE settings SET value=value WHERE key=?", (CURSOR,))
        through = json.loads(db.execute("SELECT value FROM settings WHERE key=?", (CURSOR,)).fetchone()[0])
        if through is not None:
            saved = db.execute("SELECT value FROM settings WHERE key=?", (CURSOR + "-after",)).fetchone()
            last = json.loads(saved[0]) if saved else ["", "", ""]
            rows = db.execute("""SELECT parent,resource_id,locator,body FROM observations
                WHERE (parent,resource_id,locator)>(?,?,?) AND (parent,resource_id,locator)<=(?,?,?)
                ORDER BY parent,resource_id,locator LIMIT ?""", (*last, *through, limit))
            previous = None
            structure = {}
            context_parent, context = None, {}
            for parent, resource_id, locator, raw in rows:
                if parent != context_parent:
                    context_parent, context = parent, {}
                record = json.loads(raw)
                extra = None
                if record.get("provider") == "local_document" and ("html_region" not in record or "section_headings" not in record):
                    if parent != previous:
                        structure = retained_html_structure(db, parent)
                        previous = parent
                    extra = structure.get((tuple(record.get("position", ())), record.get("url")))
                elif (record.get("provider") == "datacite" and record.get("resource_type") and "subjects" not in record or
                      record.get("provider") == "zenodo" and "resource_type" not in record and "source_resource_type" not in record):
                    if parent != previous:
                        structure = retained_catalog_fields(db, parent, record["provider"])
                        previous = parent
                    if record.get("record_id") in structure and record["kind"] == "file_descriptor":
                        extra = {"source_resource_type": structure[record["record_id"]]["resource_type"]}
                    elif record.get("identity") in structure:
                        extra = structure[record["identity"]]
                if record["kind"] in ("dataset_record", "collection_record") and "derivative_hints" not in record and not is_software((extra or record).get("resource_type")):
                    hints = archive_derivatives.describe(record.get("title") or "", record.get("description") or "")
                    if hints:
                        extra = {**(extra or {}), "derivative_hints": hints}
                if extra:
                    record.update(extra)
                    db.execute("UPDATE observations SET body=? WHERE parent=? AND resource_id=? AND locator=?",
                               (canonical(record).decode(), parent, resource_id, locator))
                n, w = record_observation(db, parent, resource_id, locator, record, context=context)
                added += n
                witnesses += w
                count += 1
                last = [parent, resource_id, locator]
            if count < limit or last == through:
                through = None
                db.execute("UPDATE settings SET value='null' WHERE key=?", (CURSOR,))
            db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (CURSOR + "-after", json.dumps(last)))
    return {"scanned": count, "new_candidates": added, "new_witnesses": witnesses, "backfill_complete": through is None}


def pending(frontier, limit=50, state="pending"):
    if state not in STATES or type(limit) is not int or limit < 1:
        raise ValueError("provide a valid candidate state and a positive limit")
    rows = frontier.db.execute("""SELECT c.*, (SELECT count(*) FROM source_candidate_witnesses w
        WHERE w.candidate_id=c.id) AS witnesses FROM source_candidates c
        WHERE c.state=? ORDER BY c.priority DESC,c.id LIMIT ?""", (state, limit))
    result = []
    for row in rows:
        witness = dict(frontier.db.execute(WITNESSES + """ WHERE w.candidate_id=?
            ORDER BY w.parent,w.resource_id,w.locator LIMIT 1""", (row["id"],)).fetchone())
        witness["observation"] = json.loads(witness["observation"])
        result.append({**dict(row), "candidate_id": row["id"], "witness": witness})
    return result


def set_disposition(frontier, candidate_id, state, reason):
    if state not in STATES or not isinstance(reason, str) or not reason.strip():
        raise ValueError("candidate disposition needs a valid state and reason")
    with frontier.db as db:
        change = db.execute("UPDATE source_candidates SET state=?,reason=? WHERE id=? AND (state!=? OR reason IS NOT ?)",
                            (state, reason, candidate_id, state, reason))
        if change.rowcount:
            db.execute("INSERT INTO source_candidate_decisions(candidate_id,state,reason) VALUES(?,?,?)",
                       (candidate_id, state, reason))
        elif db.execute("SELECT 1 FROM source_candidates WHERE id=?", (candidate_id,)).fetchone() is None:
            raise ValueError("unknown source candidate")
    return {"candidate_id": candidate_id, "state": state, "reason": reason}
