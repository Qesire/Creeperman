"""Observed source-page routes and schema.org/DCAT distribution projection.

JSON-LD extraction reuses extruct. Only locally declared Dataset/Distribution
fields are projected; contexts and node references never trigger HTTP requests.
Metadata dates remain publisher claims, not historical website observations.
"""
from __future__ import annotations

from html.parser import HTMLParser
from urllib.parse import unquote, urljoin, urlsplit
import re

NAMESPACES = {
    "schema": "https://schema.org/",
    "dcat": "http://www.w3.org/ns/dcat#",
    "dct": "http://purl.org/dc/terms/",
    "dcterms": "http://purl.org/dc/terms/",
    "dc": "http://purl.org/dc/elements/1.1/",
}
KNOWN_NAMESPACES = tuple(NAMESPACES.values()) + ("http://schema.org/",)
STRUCTURED_VERSION = "source-jsonld-dataset-v2"
NAVIGATION_VERSION = "source-catalog-navigation-v1"
DOCUMENT_METADATA_VERSION = "source-document-metadata-v5-witnessed-holdings"
HOLDINGS_VERSION = "described-archive-holdings-v1"
PAGE_ASSET = re.compile(r"\.(?:svgz?|png|jpe?g|gif|webp|ico|css|m?js|map|woff2?|ttf|eot|mp[34]|webm|ogg)$", re.I)

_HOLDING_RANGE = re.compile(r"\s+(?:(?:vol(?:umes?)?|n[°ºo.]|issues?|no\.)\s*)?\d{1,3}\s*[-–]\s*\d{1,3}\s*$", re.I)
_HOLDING_GROUP = re.compile(r"\s+\((?:all archived volumes|most volumes up to (?:19|20)\d\d)\)$", re.I)
_HOLDING_PERIOD = re.compile(r"(?<!\d)(199[6-9]|200[01])(?!\d)(?:\s*(?:to|through|[-–])\s*(199[6-9]|200[01])(?!\d))?", re.I)
_HOLDING_SKIP = re.compile(r"\b(?:won.t add|out of scope|excluded|rejected|discarded|withdrawn)\b", re.I)


def described_holding(link):
    """A named holding with retained-web contents and explicit period in one item."""
    from .source_candidates import described_source_item

    label = " ".join(str(link.get("anchor_text") or "").split())
    context = " ".join(str(link.get("item_context") or "").split())
    if (not described_source_item(link) or link.get("html_region") in ("nav", "aside", "footer")
            or any(_HOLDING_SKIP.search(heading) for heading in link.get("section_headings") or ())):
        return None
    years = set()
    for match in _HOLDING_PERIOD.finditer(context[len(label):]):
        start, end = int(match[1]), int(match[2] or match[1])
        years.update(range(start, end + 1))
    subject = _HOLDING_GROUP.sub("", _HOLDING_RANGE.sub("", label)).strip(" .:-")
    if not years or not (4 <= len(subject) <= 140) or len([part for part in subject.split() if any(c.isalpha() for c in part)]) < 2:
        return None
    return {"subject": subject, "years": sorted(years), "label": label}


def described_item_records(raw, source_url, *, links=None):
    """Upgrade retained item descriptions without re-fetching their pages.

    Old anchor positions stay immutable. The projection carries the same
    primary-link and item boundary used for fresh pages, in its own namespace.
    """
    from .source_candidates import described_source_item, excluded_page_link
    from .source_frontier import digest, document_links, resource
    if links is None:
        links = document_links(raw, "html", source_url)
    for source in links:
        # Frontier supplies the already materialized anchors. Their locator
        # and item context survive classification upgrades without another
        # whole-page anchor parse or rewriting the old observation.
        link = {key: source[key] for key in ("url", "raw_url", "position", "surrounding_context",
            "section_headings", "item_context", "primary_item_link", "item_element", "html_region", "link_rel") if key in source}
        link["context"] = source.get("context", source.get("anchor_text", ""))
        record = {**link, "kind": "locator_hint", "anchor_text": link["context"]}
        locator = "html:a:" + ":".join(map(str, link.get("position", [])))
        if holding := described_holding(record):
            yield resource("collection_record", "holding:" + digest([source_url, locator]), url=link["url"],
                title=holding["subject"], description=record["item_context"],
                inventory_projection=HOLDINGS_VERSION, holdings_label=holding["label"],
                holdings_years=holding["years"], inventory_locator=locator,
                inventory_source=source_url, metadata_locator=source_url + ":" + locator,
                anchor_text=holding["label"], item_context=record["item_context"],
                **{key: record[key] for key in ("section_headings", "item_element", "html_region", "primary_item_link")
                   if key in record})
        if described_source_item(record) and not excluded_page_link(record):
            yield resource("locator_hint", link["url"], url=link["url"],
                description=link["context"], anchor_text=link["context"],
                inventory_projection="primary-item-contents-v1",
                inventory_locator=locator,
                **{key: value for key, value in link.items() if key not in ("url", "context")})


def pagination_link(record, parent_url, root_url=None):
    """An explicit next edge may traverse one source inventory, not a site.

    Parent relevance and configured scope are checked by the caller. The
    relation only carries navigation authority; it supplies no file coverage
    or historical evidence and does not authorize other links on the page.
    """
    from .source_pages import page_url
    rels = set(str(record.get("link_rel") or "").lower().split())
    if "next" not in rels or rels.intersection({"nofollow", "prev", "author", "license"}):
        return False
    child, parent = page_url(record.get("url")), page_url(parent_url)
    root = page_url(root_url) if root_url else parent
    if not child or not parent or not root:
        return False
    target, previous, origin = map(urlsplit, (child, parent, root))
    if (target.scheme, target.netloc) != (previous.scheme, previous.netloc) or (
            target.scheme, target.netloc) != (origin.scheme, origin.netloc):
        return False
    path = unquote(origin.path).rstrip("/")
    return (not PAGE_ASSET.search(unquote(target.path)) and
            (unquote(target.path).rstrip("/") == path or unquote(target.path).startswith(path + "/")))


def navigation_records(raw, source_url):
    """Project head next links separately so old anchor locators stay stable."""
    from .source_frontier import resource

    class NavigationParser(HTMLParser):
        def __init__(self):
            super().__init__(convert_charrefs=True)
            self.base = source_url
            self.base_seen = False
            self.links = []

        def handle_starttag(self, tag, attrs):
            values = dict(attrs)
            if tag == "base" and not self.base_seen and values.get("href"):
                self.base = urljoin(source_url, values["href"])
                self.base_seen = True
            if tag == "link" and values.get("href") and "next" in str(values.get("rel") or "").lower().split():
                self.links.append((values["href"], values.get("rel"), self.getpos()))

    parser = NavigationParser()
    parser.feed(raw.decode("utf-8", "replace"))
    for href, relation, position in parser.links:
        url = _url(href, parser.base)
        if url:
            locator = "html:link:" + ":".join(map(str, position))
            yield resource("locator_hint", url, url=url, link_rel=relation,
                           navigation_extractor=NAVIGATION_VERSION, navigation_locator=locator,
                           description="Declared next page", anchor_text="Next", html_region="head")


def source_link_signal(record, *, collection_context=False):
    """Admit a collection object or its declared relation, not a generic href.

    The same exclusions apply inside and outside configured scopes. Words such
    as Metadata, Files or Download do not undo a rejected tool/navigation link.
    """
    from .source_candidates import PAGE_KINDS, COLLECTION, classify, excluded_page_link
    if (excluded_page_link(record)
            or PAGE_ASSET.search(unquote(urlsplit(str(record.get("url") or "")).path))):
        return None
    extractor = record.get("metadata_extractor")
    if extractor and extractor != STRUCTURED_VERSION:
        return None  # Reproject retained metadata with its own child time fields.
    proposal = classify(record)
    if proposal and proposal[1] in PAGE_KINDS:
        # A list item under "Datasets" identifies a candidate object, not its
        # relevance to historical websites. Require the item's own subject;
        # broad section headings and inherited family labels cannot supply it.
        if proposal[1] != "collection_listing" or COLLECTION.search(" ".join(
                str(record.get(key) or "") for key in ("title", "anchor_text", "file_name"))
                + " " + unquote(urlsplit(proposal[0]).path).replace("_", " ").replace("/", " ")):
            return proposal[3]
    relation = record.get("metadata_relation")
    parent = record.get("metadata_parent")
    if (extractor == STRUCTURED_VERSION and relation in ("distribution_access", "dataset_version")
            and isinstance(parent, dict) and parent.get("kind") in ("dataset_record", "collection_record")
            and parent.get("identity") == record.get("record_id")):
        bound = classify(parent)
        if bound and bound[1] in PAGE_KINDS:
            return relation
    rels = set(str(record.get("link_rel") or "").lower().split())
    if collection_context and rels.intersection({"describedby", "item", "enclosure"}):
        return "declared source relationship"
    return None


def _context(value, inherited):
    mapping = dict(inherited)
    for item in value if isinstance(value, list) else [value]:
        if isinstance(item, dict):
            for key, target in item.items():
                if isinstance(target, dict):
                    target = target.get("@id")
                if isinstance(target, str):
                    mapping[key] = target
        elif isinstance(item, str):
            if item.rstrip("/") in ("http://schema.org", "https://schema.org"):
                mapping["@vocab"] = item.rstrip("/") + "/"
            else:
                # An opaque context can redefine names such as Dataset or
                # temporalCoverage. Do not assign schema.org semantics to it.
                mapping["@vocab"] = "unresolved-context:" + item + "#"
        elif item is None:
            mapping = {}
    return mapping


def _term(value, context):
    if not isinstance(value, str) or value.startswith("@"):
        return value
    expanded = context.get(value, value)
    if expanded.startswith("@"):
        return expanded
    if ":" in expanded and not expanded.startswith(("http:", "https:")):
        prefix, suffix = expanded.split(":", 1)
        namespace = context.get(prefix)
        if namespace:
            expanded = namespace + suffix
    elif ":" not in expanded:
        expanded = context.get("@vocab", "unresolved-term:") + expanded
    for namespace in KNOWN_NAMESPACES:
        if expanded.startswith(namespace):
            return expanded[len(namespace):]
    return expanded


def _nodes(items):
    pending = [(value, f"item:{index}", {}) for index, value in reversed(list(enumerate(items)))]
    while pending:
        value, locator, inherited = pending.pop()
        if isinstance(value, list):
            pending.extend((child, locator + f"/{index}", inherited)
                           for index, child in reversed(list(enumerate(value))))
        elif isinstance(value, dict):
            context = _context(value["@context"], inherited) if "@context" in value else inherited
            node = {}
            for key, item in value.items():
                if key != "@context":
                    _merge(node, _term(key, context), item)
            types = node.get("@type", [])
            node["@type"] = [_term(kind, context) for kind in types] if isinstance(types, list) else [_term(types, context)]
            yield node, locator, value
            pending.extend((child, locator + "/" + key, context) for key, child in reversed(list(node.items()))
                           if isinstance(child, (dict, list)) and key not in ("@type",))


def _values(value):
    return value if isinstance(value, list) else [value] if value is not None else []


def _merge(node, field, value):
    if field in node and node[field] != value:
        old = _values(node[field])
        node[field] = old + [item for item in _values(value) if item not in old]
    else:
        node[field] = value


def _text(value):
    if isinstance(value, dict):
        return _text(value.get("@value") or value.get("name") or value.get("@id"))
    if isinstance(value, list):
        return " ".join(filter(None, (_text(item) for item in value)))
    return str(value) if isinstance(value, (str, int, float)) else ""


def _resolve(value, index, source_url, objects):
    if isinstance(value, list):
        return [_resolve(item, index, source_url, objects) for item in value]
    if isinstance(value, str):
        key=value if value.startswith("_:") else urljoin(source_url,value)
        return index.get(key,value)
    if not isinstance(value, dict):
        return value
    original = objects.get(id(value))
    if original is not None and original[0] is value:
        value = original[1]
    identity = value.get("@id")
    if not isinstance(identity, str):
        return value
    key = identity if identity.startswith("_:") else urljoin(source_url, identity)
    return {**value, **index.get(key, {})}


def _url(value, source_url):
    from .source_frontier import safe_url
    if isinstance(value, dict):
        value = value.get("@id") or value.get("url")
    if not isinstance(value, str) or not value.strip() or value.startswith("_:"):
        return None
    url = safe_url(urljoin(source_url, value))
    return url if url and urlsplit(url).scheme in ("http", "https") else None


def _first_url(value, source_url):
    return next((url for item in _values(value) if (url := _url(item, source_url))), None)


def _temporal_fields(node, index, source_url, objects):
    """Keep the period of this object separate from its parent dataset."""
    fields = {
        "temporalCoverage": _resolve(node.get("temporalCoverage") or node.get("temporal"), index, source_url, objects),
        "metadata_date": node.get("datePublished") or node.get("issued"),
        "metadata_modified": node.get("dateModified") or node.get("modified"),
    }
    dates = node.get("date_fields", node.get("dateFields"))
    if dates is not None:
        fields["date_fields"] = _resolve(dates, index, source_url, objects)
    for field in ("startDate", "endDate", "publicationYear"):
        if field in node:
            fields[field] = node[field]
    return fields


def structured_records(raw, source_url):
    """Yield normalized source resources with retained JSON-LD item locators.

    Reuse extruct's HTML/JSON handling. A malformed optional script does not
    discard ordinary anchors or other valid scripts. This is a narrow Dataset
    projection, not a JSON-LD processor; unknown remote contexts stay unknown.
    """
    if b"application/ld+json" not in raw.lower():
        return
    try:
        from extruct.jsonld import JsonLdExtractor
        from extruct.utils import parse_html
        from lxml.etree import ParserError
    except ImportError as exc:
        raise ValueError('Structured source metadata requires the source dependencies; run pip install -e ".[source]"') from exc
    from .source_frontier import resource, digest

    extractor = JsonLdExtractor()
    try:
        tree = parse_html(raw, encoding="UTF-8")
    except (ValueError, ParserError):
        return
    scripts = tree.xpath('descendant-or-self::script[translate(@type, "ABCDEFGHIJKLMNOPQRSTUVWXYZ",'
                        ' "abcdefghijklmnopqrstuvwxyz")="application/ld+json"]')
    nodes, objects = [], {}
    for ordinal, script in enumerate(scripts):
        script.set("type", "application/ld+json")
        try:
            items = extractor.extract_items(script, base_url=source_url)
        except (ValueError, TypeError, RecursionError):
            continue
        for node, locator, original in _nodes(items):
            nodes.append((node, f"jsonld:script:{ordinal}:{locator}"))
            objects[id(original)] = (original, node)
    index = {}
    for node, locator in nodes:
        identity = node.get("@id")
        if isinstance(identity, str):
            key = identity if identity.startswith("_:") else urljoin(source_url, identity)
            merged = index.setdefault(key, {})
            for field, value in node.items():
                _merge(merged, field, value)
    emitted = set()
    for candidate, locator in nodes:
        node = _resolve(candidate, index, source_url, objects)
        if not set(_values(node.get("@type"))).intersection({"Dataset", "DatasetSeries"}):
            continue
        raw_identity = node.get("@id")
        identity = (urljoin(source_url, raw_identity) if isinstance(raw_identity, str) and not raw_identity.startswith("_:")
                    else source_url + "#dataset-" + digest(raw_identity or locator))
        if identity in emitted:
            continue
        emitted.add(identity)
        title = _text(node.get("name") or node.get("title"))
        description = _text(node.get("description"))
        landing = (_first_url(node.get("url"), source_url)
                   or _first_url(node.get("landingPage"), source_url)
                   or _url(raw_identity, source_url)
                   or source_url)
        fields = {
            "record_id": identity, "resource_type": {"resourceTypeGeneral": "Collection" if "DatasetSeries" in node["@type"] else "Dataset"},
            "metadata_locator": locator, "metadata_extractor": STRUCTURED_VERSION,
            "metadata_relation": "dataset_landing", "metadata_source_url": source_url,
            "metadata_raw_id": raw_identity,
            **_temporal_fields(node, index, source_url, objects),
            "version": node.get("version"), "license_hint": node.get("license"),
            "access_hint": node.get("accessRights"), "subjects": node.get("keywords") or [],
        }
        dataset = resource("collection_record" if "DatasetSeries" in node["@type"] else "dataset_record", identity,
                           title=title, description=description, url=landing, **fields)
        yield dataset
        parent = {key: dataset[key] for key in ("identity", "kind", "title", "description", "url")}
        for relation in ("hasVersion", "isVersionOf", "previousVersion", "prev", "next", "seriesMember", "inSeries"):
            for number, original in enumerate(_values(node.get(relation))):
                related = _resolve(original, index, source_url, objects)
                target = (_first_url(related.get("url") or related.get("landingPage"), source_url)
                          if isinstance(related, dict) else None) or _url(related, source_url)
                if target:
                    own = related if isinstance(related, dict) else {}
                    own_title = _text(own.get("name") or own.get("title"))
                    yield resource("locator_hint", identity + "#" + relation + ":" + target,
                        title=own_title, description=_text(own.get("description")),
                        url=target, anchor_text=own_title or "Dataset version", record_id=identity,
                        metadata_parent=parent, **_temporal_fields(own, index, source_url, objects),
                        metadata_relation="dataset_version", metadata_locator=locator + f"/{relation}/{number}",
                        metadata_source_url=source_url, metadata_extractor=STRUCTURED_VERSION)
        distributions = _values(node.get("distribution"))
        for number, original in enumerate(distributions):
            distribution = _resolve(original, index, source_url, objects)
            if not isinstance(distribution, dict):
                continue
            distribution_locator = locator + f"/distribution/{number}"
            for field in ("contentUrl", "downloadURL"):
                for file_number, value in enumerate(_values(distribution.get(field))):
                    url = _url(value, source_url)
                    if not url:
                        continue
                    name = unquote(urlsplit(url).path).rsplit("/", 1)[-1] or "content"
                    size = distribution.get("byteSize", distribution.get("contentSize"))
                    size = size if type(size) in (int, float) or isinstance(size, str) and size.isdigit() else None
                    yield resource("file_descriptor", identity + "#" + field + ":" + url,
                        title=_text(distribution.get("name") or distribution.get("title")),
                        description=_text(distribution.get("description")), url=url, record_id=identity, file_name=name,
                        format=_text(distribution.get("encodingFormat") or distribution.get("mediaType") or distribution.get("format")) or None,
                        size=size, metadata_locator=distribution_locator + "/" + field + f"/{file_number}",
                        metadata_extractor=STRUCTURED_VERSION, metadata_source_url=source_url,
                        metadata_relation="distribution_download", version=distribution.get("version") or node.get("version"),
                        **_temporal_fields(distribution, index, source_url, objects),
                        license_hint=distribution.get("license") or node.get("license"),
                        access_hint=distribution.get("accessRights") or node.get("accessRights"))
            access = _first_url(distribution.get("accessURL"), source_url)
            if access:
                own_title = _text(distribution.get("name") or distribution.get("title"))
                yield resource("locator_hint", identity + "#access:" + access, title=own_title,
                    description=_text(distribution.get("description")), url=access,
                    anchor_text=own_title or "Dataset access", record_id=identity, metadata_parent=parent,
                    **_temporal_fields(distribution, index, source_url, objects),
                    metadata_relation="distribution_access", metadata_locator=distribution_locator + "/accessURL",
                    metadata_source_url=source_url, metadata_extractor=STRUCTURED_VERSION)
