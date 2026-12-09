"""A finite extraction language: no generated-code execution, HTTP, or LLM.

JSON scripts are read before any DOM cleaning. XPath fields are evaluated
inside one item and cannot escape to a sibling's dates. Compiler output is a
versioned data plan plus an optional ordinary Python wrapper around run_rule.
"""
from __future__ import annotations

from functools import lru_cache
import hashlib
import json
import re
from urllib.parse import unquote, urljoin, urlsplit

from ..core import canonical

SCHEMA = "creeperman-parser-rule-v1"
ENGINE_VERSION = "deterministic-source-parser-v1"
KINDS = {"collection_record", "dataset_record", "file_descriptor", "locator_hint"}
FIELDS = {"url", "title", "description", "format", "size", "record_id",
          "temporalCoverage", "metadata_date", "metadata_modified", "edition_date", "page_edition_date", "version"}
# Keep every semantic field, including future additions. A whitelist silently
# missed startDate/endDate on an existing JSON-LD route during independent QA.
ORACLE_EXCLUDED = frozenset(("rank", "year_mentions", "parser_rule_id", "parser_rule_version",
                            "parser_rule_revision", "parser_page_type", "parser_channel"))
_NAME = re.compile(r"[a-z][a-z0-9_-]{0,79}\Z")
_ATTRIBUTE = r"[A-Za-z_][A-Za-z0-9_.-]*(?::[A-Za-z_][A-Za-z0-9_.-]*)?"
_LITERAL = r"(?:'[^']*'|\"[^\"]*\")"
_STEP = (r"(?:" + _ATTRIBUTE + r"|\*)(?:\[(?:[1-9][0-9]*|@" + _ATTRIBUTE
         + r"(?:\s*=\s*" + _LITERAL + r")?)\])*" )
_LOCAL_XPATH = re.compile(r"(?:@" + _ATTRIBUTE + r"|\.//?" + _STEP
                          + r"(?://?" + _STEP + r")*(?:/@" + _ATTRIBUTE + r")?)\Z")


class ContractError(ValueError):
    """The declared template matched but did not satisfy its extraction contract."""


def _keys(value, allowed, required, label):
    if not isinstance(value, dict) or set(value) - allowed or not required <= value.keys():
        raise ValueError(label + " has missing or unsupported fields")


def _text(value, label):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(label + " must be a nonempty string")


def _xpath(expression, *, relative=False):
    from lxml import etree
    _text(expression, "XPath")
    if len(expression) > 2048:
        raise ValueError("XPath exceeds compiler limit")
    if relative:
        # A deliberately small node-selection language, not arbitrary XPath
        # expressions. This is a correctness boundary, not a Python sandbox.
        if not _LOCAL_XPATH.fullmatch(expression):
            raise ValueError("field XPath must stay within its item")
    try:
        return etree.XPath(expression, smart_strings=True)
    except etree.XPathError as exc:
        raise ValueError("invalid XPath: " + str(exc)) from exc


def _pointer(path, *, items=False):
    if not isinstance(path, str) or (path and not path.startswith("/")) or len(path) > 2048:
        raise ValueError("JSON path must be an RFC 6901 pointer")
    if re.search(r"~(?![01])", path):
        raise ValueError("invalid JSON pointer escape")
    parts = [part.replace("~1", "/").replace("~0", "~") for part in path.split("/")[1:]]
    if not items and "*" in parts:
        raise ValueError("field pointers select one value inside one item")
    return parts


@lru_cache(maxsize=128)
def _plan(encoded):
    spec = json.loads(encoded)
    _keys(spec, {"schema", "id", "version", "host", "page_type", "path_prefix", "path_template", "channels",
                 "empty_xpath", "limits"},
          {"schema", "id", "version", "host", "page_type", "path_prefix", "channels"}, "rule")
    if spec["schema"] != SCHEMA:
        raise ValueError("unsupported parser rule schema")
    for name in ("id", "page_type"):
        if not isinstance(spec[name], str) or not _NAME.fullmatch(spec[name]):
            raise ValueError("invalid rule " + name)
    _text(spec["version"], "version")
    from ..source_frontier import safe_url
    host = spec["host"]
    if (not isinstance(host, str) or host != host.lower() or
            not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?\.[a-z]{2,63}", host)
            or not safe_url("https://" + host + "/")):
        raise ValueError("rule requires one exact hostname")
    path = spec["path_prefix"]
    if (not isinstance(path, str) or not path.startswith("/") or path.startswith("//")
            or any(c in path for c in "?#\\") or any(c.isspace() for c in path)
            or any(p in (".", "..") for p in unquote(path).split("/"))):
        raise ValueError("path_prefix must be an absolute page path")
    template = spec.get("path_template")
    if template is not None:
        if (not isinstance(template, str) or not template.startswith("/") or template.endswith("/")
                or any(c in template for c in "?#\\") or any(c.isspace() for c in template)
                or any(part in ("", ".", "..") or (("{" in part or "}" in part) and part != "{integer}")
                       for part in template.split("/")[1:])):
            raise ValueError("path_template permits literal segments and {integer} only")
    limits = spec.get("limits", {})
    _keys(limits, {"max_input_bytes", "max_records"}, set(), "limits")
    for key, maximum in (("max_input_bytes", 64 * 1024 * 1024), ("max_records", 100000)):
        if key in limits and (type(limits[key]) is not int or not 0 < limits[key] <= maximum):
            raise ValueError("invalid " + key)
    channels = spec["channels"]
    if not isinstance(channels, list) or not 1 <= len(channels) <= 8:
        raise ValueError("one to eight ordered extraction channels required")
    compiled, ids = [], set()
    for channel in channels:
        _keys(channel, {"id", "source", "kind", "items", "fields", "script_id", "script_type", "required_kinds", "empty_items"},
              {"id", "source"}, "channel")
        if not isinstance(channel["id"], str) or not _NAME.fullmatch(channel["id"]) or channel["id"] in ids:
            raise ValueError("channel IDs must be distinct names")
        ids.add(channel["id"])
        mode = channel["source"]
        if mode == "structured":
            if set(channel) - {"id", "source", "required_kinds"}:
                raise ValueError("structured channel reuses the existing JSON-LD extractor")
            required = channel.get("required_kinds", ["file_descriptor"])
            if not isinstance(required, list) or not required or any(kind not in KINDS for kind in required):
                raise ValueError("structured required_kinds must name its complete target set")
            compiled.append((channel, None, {}))
            continue
        if "required_kinds" in channel:
            raise ValueError("required_kinds applies only to structured channels")
        if mode not in ("json_script", "xpath") or channel.get("kind") not in KINDS:
            raise ValueError("unsupported channel source or resource kind")
        if not isinstance(channel.get("fields"), dict) or "url" not in channel["fields"]:
            raise ValueError("channel requires field definitions including url")
        if not channel["fields"]["url"].get("required"):
            raise ValueError("url must be required")
        if mode == "xpath":
            if "script_id" in channel or "script_type" in channel or "empty_items" in channel:
                raise ValueError("XPath channels cannot select scripts")
            item_selector = _xpath(channel.get("items"))
        else:
            if ("script_id" in channel) == ("script_type" in channel):
                raise ValueError("JSON channel requires exactly one script_id or script_type")
            _text(channel.get("script_id", channel.get("script_type")), "JSON script selector")
            item_selector = _pointer(channel.get("items"), items=True)
            if "empty_items" in channel:
                _pointer(channel["empty_items"])
                if channel["items"] != channel["empty_items"] + "/*":
                    raise ValueError("empty_items must identify the channel's item array")
        selectors = {}
        for name, field in channel["fields"].items():
            if name not in FIELDS:
                raise ValueError("unsupported output field: " + str(name))
            _keys(field, {"path", "required", "lookup", "clean"}, {"path"}, "field")
            if "required" in field and type(field["required"]) is not bool:
                raise ValueError("required must be boolean")
            if field.get("clean", "space") not in ("space", "strip"):
                raise ValueError("clean must be space or strip")
            lookup = field.get("lookup")
            if lookup is not None and (not isinstance(lookup, dict) or not lookup
                    or any(not isinstance(k, str) or not isinstance(v, str) for k, v in lookup.items())):
                raise ValueError("lookup must explicitly map strings to strings")
            selectors[name] = (_xpath(field["path"], relative=True) if mode == "xpath"
                               else _pointer(field["path"]))
        compiled.append((channel, item_selector, selectors))
    empty = _xpath(spec["empty_xpath"]) if "empty_xpath" in spec else None
    return spec, compiled, empty


def validate_spec(spec):
    """Validate and copy a plan; no implicit fields alter its content identity."""
    if isinstance(spec, dict) and spec.get("schema") == "creeperman-text-rule-v1":
        from . import text_rules
        return text_rules.validate_spec(spec)
    try:
        encoded = canonical(spec).decode()
        return json.loads(canonical(_plan(encoded)[0]))
    except (TypeError, AttributeError) as exc:
        raise ValueError("rule must contain JSON-compatible definitions") from exc


def rule_revision(spec):
    if isinstance(spec, dict) and spec.get("schema") == "creeperman-text-rule-v1":
        from . import text_rules
        return text_rules.rule_revision(spec)
    return _revision(validate_spec(spec))


def _revision(spec):
    return hashlib.sha256(ENGINE_VERSION.encode() + b"\n" + canonical(spec)).hexdigest()


def applies(spec, source_url):
    try:
        parsed = urlsplit(source_url)
        prefix = spec["path_prefix"].rstrip("/")
        if "path_template" in spec:
            expected = spec["path_template"].split("/")[1:]
            actual = parsed.path.rstrip("/").split("/")[1:]
            if len(expected) != len(actual) or any(
                    not re.fullmatch(r"[0-9]+", got) if want == "{integer}" else want != got
                    for want, got in zip(expected, actual)):
                return False
        return (parsed.scheme in ("http", "https") and parsed.hostname == spec["host"]
                and not parsed.username and not parsed.password
                and parsed.port in (None, 80 if parsed.scheme == "http" else 443)
                and (not prefix or parsed.path == prefix or parsed.path.startswith(prefix + "/")))
    except (ValueError, TypeError, KeyError):
        return False


def _escape(part):
    return str(part).replace("~", "~0").replace("/", "~1")


def _json_items(root, parts, locator):
    pending = [(root, locator)]
    for part in parts:
        found = []
        for value, path in pending:
            if part == "*" and isinstance(value, list):
                found.extend((item, path + "/" + str(i)) for i, item in enumerate(value))
            elif isinstance(value, dict) and part in value:
                found.append((value[part], path + "/" + _escape(part)))
            elif isinstance(value, list) and re.fullmatch(r"0|[1-9][0-9]*", part) and int(part) < len(value):
                found.append((value[int(part)], path + "/" + part))
        pending = found
    return pending


def _tree(raw):
    from lxml import html
    # Metadata bodies use UTF-8 throughout the existing Pages path. Do not
    # execute JS, expand external entities, or fetch remote JSON-LD contexts.
    parser = html.HTMLParser(encoding="utf-8", no_network=True)
    tree = html.fromstring(raw, parser=parser)
    # libxml recovery can return a prefix after resource/depth limits. Ordinary
    # legacy-HTML repairs remain allowed; a truncated tree is not a full parse.
    if any(error.level_name == "FATAL" or "Excessive depth" in error.message
           or "Resource limit" in error.message for error in parser.error_log):
        raise ContractError("html_parser_truncated_input")
    return tree


def _node_value(item, selector, mode, locator):
    from lxml import etree
    if mode == "json_script":
        return _json_items(item, selector, locator)
    values = selector(item)
    if not isinstance(values, list):
        raise ContractError("field XPath must select nodes or attributes")
    out = []
    for value in values:
        if isinstance(value, etree._Element):
            out.append((value.text_content(), "xpath:" + value.getroottree().getpath(value)))
        elif isinstance(value, etree._ElementUnicodeResult):
            parent = value.getparent()
            path = parent.getroottree().getpath(parent) if parent is not None else locator
            suffix = "/@" + value.attrname if value.is_attribute else "/text()"
            out.append((str(value), "xpath:" + path + suffix))
        else:
            raise ContractError("field XPath returned a computed value")
    return out


def _field(value, spec, name):
    if value is None:
        if spec.get("required"):
            raise ContractError("null required field: " + name)
        return None
    if not isinstance(value, (str, int, float)) or isinstance(value, bool):
        raise ContractError("non-scalar field: " + name)
    if isinstance(value, float):
        raise ContractError("floating-point field is not supported: " + name)
    text = str(value)
    text = " ".join(text.split()) if spec.get("clean", "space") == "space" else text.strip()
    if len(text) > 4000:
        raise ContractError("field exceeds retained evidence limit: " + name)
    if "lookup" in spec:
        if text not in spec["lookup"]:
            raise ContractError("unknown lookup value: " + name)
        text = spec["lookup"][text]
    if not text:
        if spec.get("required"):
            raise ContractError("empty required field: " + name)
        return None
    if name == "size":
        if not re.fullmatch(r"[0-9]{1,20}", text):
            raise ContractError("size must be an exact nonnegative integer")
        return int(text)
    return text


def _record(item, locator, channel, selectors, source_url, rule, revision, *, base_url=None):
    from ..source_frontier import resource, safe_url
    values, evidence = {}, {}
    for name, field in channel["fields"].items():
        found = _node_value(item, selectors[name], channel["source"], locator)
        if not found:
            if field.get("required"):
                raise ContractError("missing required field: " + name)
            continue
        if len(found) != 1:
            raise ContractError("ambiguous field: " + name)
        raw_value, position = found[0]
        value = _field(raw_value, field, name)
        if value is not None:
            values[name] = value
            evidence[name] = {"locator": position, "raw_value": raw_value}
    target = safe_url(urljoin(base_url or source_url, values.pop("url")))
    if not target or urlsplit(target).scheme not in ("http", "https"):
        raise ContractError("url must resolve to an explicit public HTTP(S) source")
    title, description = values.pop("title", ""), values.pop("description", "")
    if "edition_date" in values:
        values["date_fields"] = [{"dateType": "edition", "date": values.pop("edition_date"),
                                  "dateInformation": "Item edition claim; not a website capture date"}]
    if "page_edition_date" in values:
        # A catalogue page may link to an Archive item containing several
        # editions. Keep this page's imprint as context, not target coverage.
        values["parser_context_claims"] = [{"subject_url": source_url, "applies_to": "source_page",
            "dateType": "edition", "date": values.pop("page_edition_date"),
            "source_locator": evidence["page_edition_date"]["locator"], "verification_state": "publisher_claim"}]
    if channel["kind"] == "file_descriptor":
        values["file_name"] = unquote(urlsplit(target).path).rsplit("/", 1)[-1] or "content"
    return resource(channel["kind"], target, url=target, title=title, description=description,
        metadata_locator=locator, metadata_source_url=source_url,
        parser_rule_id=rule["id"], parser_rule_version=rule["version"], parser_rule_revision=revision,
        parser_page_type=rule["page_type"], parser_channel=channel["id"], parser_locator=locator,
        parser_source_url=source_url, parser_evidence=evidence, **values)


def run_rule(spec, raw, source_url):
    """Run the first applicable channel, returning failures without partial rows.

    A selected channel with bad fields is a failure, not permission to silently
    fall through to another selector. Missing items may try the next channel.
    """
    spec, channels, empty = _plan(canonical(spec).decode())
    revision = _revision(spec)
    base = {"rule_id": spec["id"], "revision": revision, "channel": None, "error": None}
    if not applies(spec, source_url):
        return {**base, "status": "not_applicable", "records": []}
    if not isinstance(raw, bytes):
        raise TypeError("runtime input must be original bytes")
    limits = spec.get("limits", {})
    if len(raw) > limits.get("max_input_bytes", 8 * 1024 * 1024):
        return {**base, "status": "failed_contract", "records": [], "error": "input_limit_exceeded"}
    try:
        tree = None
        base_url = source_url
        for channel, item_selector, selectors in channels:
            base["channel"] = channel["id"]
            if channel["source"] == "structured":
                from ..source_page_discovery import structured_records
                # Apply the same completeness check as DOM channels. The
                # existing extractor still handles JSON-LD graph semantics.
                if b"application/ld+json" in raw.lower() and tree is None:
                    tree = _tree(raw)
                records = list(structured_records(raw, source_url))
                if not set(channel.get("required_kinds", ["file_descriptor"])) <= {r["kind"] for r in records}:
                    continue
                # JSON-LD merges nodes across scripts. The first declaration is
                # not necessarily the source of a date: bind to the local graph
                # with all script positions/digests rather than invent precision.
                from ..source_semantics import describe
                scripts = tree.xpath('//script[translate(@type,"ABCDEFGHIJKLMNOPQRSTUVWXYZ",'
                                     '"abcdefghijklmnopqrstuvwxyz")="application/ld+json"]') if tree is not None else []
                graph_sources = [{"locator": "xpath:" + script.getroottree().getpath(script),
                                  "sha256": hashlib.sha256((script.text or "").encode()).hexdigest()}
                                 for script in scripts]
                graph = "jsonld:graph:" + hashlib.sha256(canonical(graph_sources)).hexdigest()
                for record in records:
                    locator = graph + ":node:" + record["metadata_locator"]
                    record["metadata_locator"] = locator
                    record.pop("source_semantics", None)
                    semantics = describe(record)
                    if semantics["assertions"]:
                        record["source_semantics"] = semantics
                    record.update(parser_rule_id=spec["id"], parser_rule_version=spec["version"],
                        parser_rule_revision=revision, parser_page_type=spec["page_type"],
                        parser_channel=channel["id"], parser_locator=locator, parser_source_url=source_url,
                        parser_evidence={"structured_item": {"locator": locator,
                            "raw_value": record.get("metadata_raw_id") or record["identity"]},
                            "structured_graph": {"locator": graph, "raw_value": graph_sources}})
            else:
                if tree is None:
                    tree = _tree(raw)
                # HTML's first declared base governs DOM href values; URLs in
                # application JSON retain the response URL as their base.
                bases = tree.xpath("//base[@href]/@href")
                if bases:
                    base_url = urljoin(source_url, bases[0])
                if channel["source"] == "xpath":
                    items = item_selector(tree)
                    if not isinstance(items, list) or any(not hasattr(item, "tag") for item in items):
                        raise ContractError("item XPath must select elements")
                    selected = [(item, "xpath:" + item.getroottree().getpath(item)) for item in items]
                else:
                    scripts = tree.xpath("//script")
                    selected = []
                    matched = 0
                    declared_empty = False
                    for ordinal, script in enumerate(scripts):
                        match = (script.get("id") == channel["script_id"] if "script_id" in channel else
                                 (script.get("type") or "").lower() == channel["script_type"].lower())
                        if not match:
                            continue
                        matched += 1
                        # A duplicate unique script ID signals an ambiguous template.
                        if "script_id" in channel and matched > 1:
                            raise ContractError("duplicate JSON script id")
                        try:
                            root = json.loads(script.text or "")
                        except (ValueError, RecursionError) as exc:
                            raise ContractError("invalid JSON script") from exc
                        selected.extend(_json_items(root, item_selector, f"json:script:{ordinal}"))
                        if "empty_items" in channel:
                            containers = _json_items(root, _pointer(channel["empty_items"]), "")
                            declared_empty |= any(value == [] for value, _ in containers)
                    if not selected and declared_empty:
                        return {**base, "status": "empty", "records": []}
                if len(selected) > limits.get("max_records", 10000):
                    raise ContractError("record_limit_exceeded")
                records = [_record(item, locator, channel, selectors, source_url, spec, revision,
                                   base_url=base_url if channel["source"] == "xpath" else source_url)
                           for item, locator in selected]
            if len(records) > limits.get("max_records", 10000):
                raise ContractError("record_limit_exceeded")
            if records:
                keys = [(record["kind"], record["url"]) for record in records]
                if len(set(keys)) != len(keys):
                    raise ContractError("duplicate resource identity inside one channel")
                return {**base, "status": "ok", "records": records}
        if empty is not None:
            tree = tree if tree is not None else _tree(raw)
            if empty(tree):
                return {**base, "status": "empty", "records": []}
        raise ContractError("no_items_and_no_declared_empty_state")
    except (ValueError, TypeError, KeyError, RecursionError) as exc:
        return {**base, "status": "failed_contract", "records": [], "error": str(exc)[:256]}
    except Exception as exc:
        # lxml uses its own exception hierarchy. Preserve a compact diagnostic
        # while preventing this optional rule from aborting the original parser.
        return {**base, "status": "failed_contract", "records": [],
                "error": type(exc).__name__ + ": " + str(exc)[:200]}


def oracle_result(result):
    """Stable, complete labeled-test view, including provenance and date roles."""
    return {"status": result["status"], "records": [
        {key: value for key, value in row.items() if key not in ORACLE_EXCLUDED}
        for row in result["records"]]}
