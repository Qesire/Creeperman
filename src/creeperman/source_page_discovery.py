"""Observed source-page routes and schema.org/DCAT distribution projection.

JSON-LD extraction reuses extruct. Only locally declared Dataset/Distribution
fields are projected; contexts and node references never trigger HTTP requests.
Metadata dates remain publisher claims, not historical website observations.
"""
from __future__ import annotations

import re
from urllib.parse import unquote, urljoin, urlsplit

NAMESPACES = {
    "schema": "https://schema.org/",
    "dcat": "http://www.w3.org/ns/dcat#",
    "dct": "http://purl.org/dc/terms/",
    "dcterms": "http://purl.org/dc/terms/",
    "dc": "http://purl.org/dc/elements/1.1/",
}
KNOWN_NAMESPACES = tuple(NAMESPACES.values()) + ("http://schema.org/",)
SOURCE_ACTION = re.compile(
    r"\b(?:datasets?|data\s*sets?|collections?|catalog(?:ue)?s?|finding aids?|"
    r"downloads?|distributions?|manifests?|versions?|editions?|"
    r"schema|readme|metadata|files?|WARC|CDXJ?|ARC|Parquet)\b|数据集|下载|馆藏|元数据", re.I)
NOT_SOURCE_ACTION = re.compile(
    r"\b(?:sign[ -]?in|log[ -]?in|sign[ -]?up|contact|privacy|"
    r"terms of (?:use|service)|donat(?:e|ion)|newsletter)\b", re.I)
STRUCTURED_VERSION = "source-jsonld-dataset-v1"


def source_link_signal(record):
    """A source follow-up must be observed and carry a useful link role."""
    if record.get("html_region") in ("nav", "footer"):
        return None
    rels = set(str(record.get("link_rel") or "").lower().split())
    if rels.intersection({"license", "author", "dct:publisher", "dc:publisher"}):
        return None
    label = str(record.get("anchor_text") or record.get("description") or "")
    if NOT_SOURCE_ACTION.search(label):
        return None
    if record.get("metadata_relation") in ("distribution_access", "dataset_landing", "dataset_version"):
        return record["metadata_relation"]
    if rels.intersection({"describedby", "item", "enclosure"}):
        return "declared source relationship"
    if SOURCE_ACTION.search(label):
        return "source action anchor"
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
            "metadata_date": node.get("datePublished") or node.get("issued"),
            "metadata_modified": node.get("dateModified") or node.get("modified"),
            "temporalCoverage": _resolve(node.get("temporalCoverage") or node.get("temporal"), index, source_url, objects),
            "version": node.get("version"), "license_hint": node.get("license"),
            "access_hint": node.get("accessRights"), "subjects": node.get("keywords") or [],
        }
        yield resource("collection_record" if "DatasetSeries" in node["@type"] else "dataset_record", identity,
                       title=title, description=description, url=landing, **fields)
        for relation in ("hasVersion", "isVersionOf", "previousVersion", "prev", "next", "seriesMember", "inSeries"):
            for number, original in enumerate(_values(node.get(relation))):
                related = _resolve(original, index, source_url, objects)
                target = (_first_url(related.get("url") or related.get("landingPage"), source_url)
                          if isinstance(related, dict) else None) or _url(related, source_url)
                if target:
                    yield resource("locator_hint", identity + "#" + relation + ":" + target,
                        title=_text(related.get("name") or related.get("title")) if isinstance(related, dict) else "",
                        description=_text(related.get("description")) if isinstance(related, dict) else "",
                        url=target, anchor_text=title + " dataset version",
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
                        temporalCoverage=_resolve(distribution.get("temporalCoverage") or distribution.get("temporal"), index, source_url, objects),
                        metadata_date=distribution.get("datePublished") or distribution.get("issued"),
                        metadata_modified=distribution.get("dateModified") or distribution.get("modified"),
                        license_hint=distribution.get("license") or node.get("license"),
                        access_hint=distribution.get("accessRights") or node.get("accessRights"))
            access = _first_url(distribution.get("accessURL"), source_url)
            if access:
                yield resource("locator_hint", identity + "#access:" + access, title=title,
                    description=description, url=access, anchor_text=title + " dataset access",
                    metadata_relation="distribution_access", metadata_locator=distribution_locator + "/accessURL",
                    metadata_source_url=source_url, metadata_extractor=STRUCTURED_VERSION)
