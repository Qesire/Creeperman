"""Finite text-record extraction rules for decoded historical originals.

This engine complements the HTML runtime: it consumes decoded text (README,
FILE_ID.DIZ, BBS lists, ls-lR, INDEX.TXT, directory members) and emits
Observation records with explicit date semantics and evidence locators.  No
generated code, network access or model inference runs here.  Generic rule
output stays pending review; source-limited review rules adjudicate years.

Regex execution prefers a linear-time engine (google-re2) when installed.  The
portable fallback accepts only a conservative bounded subset: no backreferences,
no lookaround, no nested quantifiers, no quantified alternation groups, bounded
repetition and pattern length.
"""
from __future__ import annotations

from datetime import datetime
from fnmatch import fnmatchcase
from functools import lru_cache
import hashlib
import json
import re
from urllib.parse import urljoin, urlsplit

from ..core import canonical

SCHEMA = "creeperman-text-rule-v1"
ENGINE_VERSION = "deterministic-text-rule-v2"
MODES = {"line", "text_block", "fixed_width", "state_machine", "table", "lookup"}
FIELD_TYPES = {"text", "http_url", "date", "integer"}
DATE_FORMATS = {"yyyy-MM-dd": "%Y-%m-%d", "yyyyMMdd": "%Y%m%d", "yyyy-MM": "%Y-%m",
                "yyyy": "%Y", "MM/dd/yyyy": "%m/%d/%Y", "dd.MM.yyyy": "%d.%m.%Y",
                "MMM d yyyy": "%b %d %Y", "MMMM d yyyy": "%B %d %Y"}
MAX_PATTERN = 512
MAX_FIELDS = 16
_NAME = re.compile(r"[a-z][a-z0-9_-]{0,79}\Z")

try:
    import re2 as _linear
except ImportError:
    _linear = None

_BACKREF = re.compile(r"\(\?P=|\\[1-9]")
_LOOKAROUND = re.compile(r"\(\?<?[=!]")
# Quantified groups with inner quantifiers or alternation ((a+)+, (a|aa)+)
# are the classic exponential-backtracking families.  The subset is enforced
# uniformly so an adopted rule behaves identically on RE2 and fallback nodes.
_NESTED_QUANT = re.compile(r"\([^()]*[+*][^()]*\)\s*[+*{]|\([^()]*\{\d+,\d*\}[^()]*\)\s*[+*{]"
                           r"|\([^()]*\|[^()]*\)\s*[+*{]")
_BIG_REPEAT = re.compile(r"\{\d*,?(\d+)\}")


class ContractError(ValueError):
    """The declared record shape matched but violated its extraction contract."""


def _compile(pattern, *, flags=0):
    if not isinstance(pattern, str) or not 0 < len(pattern) <= MAX_PATTERN:
        raise ValueError("pattern must be a bounded nonempty string")
    if _BACKREF.search(pattern) or _LOOKAROUND.search(pattern):
        raise ValueError("backreferences and lookaround are outside the finite rule language")
    if _NESTED_QUANT.search(pattern):
        raise ValueError("nested quantifiers are outside the finite rule language")
    if any(int(m) > 1000 for m in _BIG_REPEAT.findall(pattern)):
        raise ValueError("repetition bound exceeds the finite rule language")
    if _linear is not None:
        options = _linear.Options()
        options.log_errors = False
        try:
            return _linear.compile(("(?m)" if flags & re.MULTILINE else "") + pattern, options=options)
        except _linear.error as exc:
            raise ValueError("invalid bounded pattern: " + str(exc)[:160]) from exc
    try:
        return re.compile(pattern, flags | re.ASCII)
    except (re.error, ValueError) as exc:
        raise ValueError("invalid bounded pattern: " + str(exc)[:160]) from exc


def _keys(value, allowed, required, label):
    if not isinstance(value, dict) or set(value) - allowed or not required <= value.keys():
        raise ValueError(label + " has missing or unsupported fields")


def _field_spec(name, field, mode):
    _keys(field, {"type", "required", "role", "pattern", "group", "column", "format",
                  "semantic", "subject", "lookup", "clean"}, {"type"}, "field " + name)
    if field["type"] not in FIELD_TYPES:
        raise ValueError("unsupported field type: " + str(field["type"]))
    if "required" in field and type(field["required"]) is not bool:
        raise ValueError("required must be boolean")
    if field.get("clean", "space") not in ("space", "strip"):
        raise ValueError("clean must be space or strip")
    if "lookup" in field and (not isinstance(field["lookup"], dict) or not field["lookup"]
                              or any(not isinstance(k, str) or not isinstance(v, str)
                                     for k, v in field["lookup"].items())):
        raise ValueError("lookup must explicitly map strings to strings")
    if field["type"] == "date":
        if field.get("format") not in DATE_FORMATS:
            raise ValueError("date field needs a supported explicit format")
        _keys(field, {"type", "required", "role", "pattern", "group", "column", "format",
                      "semantic", "subject", "lookup", "clean"},
              {"type", "format", "semantic"}, "date field " + name)
        if not isinstance(field["semantic"], str) or not field["semantic"].strip():
            raise ValueError("date field must declare its semantics")
        if field.get("subject", "document") not in ("document", "edition", "website", "communication", "member"):
            raise ValueError("unknown date subject")
    if mode in ("fixed_width", "table"):
        if "column" not in field or not isinstance(field["column"], str):
            raise ValueError("column fields must name their source column")
        if "pattern" in field:
            raise ValueError("column fields cannot also select a pattern")
    elif mode in ("line", "text_block"):
        if "pattern" not in field:
            raise ValueError("pattern fields must declare their extraction pattern")
        _compile(field["pattern"])
        if "group" in field and (type(field["group"]) is not int or field["group"] < 0):
            raise ValueError("group must be a nonnegative integer")
    else:
        # state_machine transitions and lookup dictionaries supply values by
        # field name; an optional pattern may refine the captured text.
        if "column" in field:
            raise ValueError("captured fields cannot name a column")
        if "pattern" in field:
            _compile(field["pattern"])


@lru_cache(maxsize=128)
def _plan(encoded):
    spec = json.loads(encoded)
    _keys(spec, {"schema", "id", "version", "input_kind", "scope", "channel", "limits"},
          {"schema", "id", "version", "input_kind", "scope", "channel"}, "text rule")
    if spec["schema"] != SCHEMA:
        raise ValueError("unsupported text rule schema")
    if not isinstance(spec["id"], str) or not _NAME.fullmatch(spec["id"]):
        raise ValueError("invalid text rule id")
    if type(spec["version"]) is not int or spec["version"] < 1:
        raise ValueError("text rule version must be a positive integer")
    if spec["input_kind"] != "decoded_text":
        raise ValueError("text rules consume decoded_text only")
    scope = spec["scope"]
    _keys(scope, {"origin_family", "member_pattern"}, {"origin_family"}, "scope")
    if not isinstance(scope["origin_family"], str) or not scope["origin_family"].strip():
        raise ValueError("scope requires an origin family")
    if "member_pattern" in scope and (not isinstance(scope["member_pattern"], str)
                                      or not scope["member_pattern"] or len(scope["member_pattern"]) > 256):
        raise ValueError("member_pattern must be a bounded glob")
    limits = spec.get("limits", {})
    _keys(limits, {"max_input_bytes", "max_record_bytes", "max_records"}, set(), "limits")
    for key, maximum, default in (("max_input_bytes", 64 * 1024 * 1024, 8 * 1024 * 1024),
                                  ("max_record_bytes", 1024 * 1024, 16384),
                                  ("max_records", 100000, 10000)):
        if key in limits and (type(limits[key]) is not int or not 0 < limits[key] <= maximum):
            raise ValueError("invalid " + key)
    channel = spec["channel"]
    _keys(channel, {"mode", "fields", "record_start", "record_end", "columns", "separator",
                    "header", "header_pattern", "states", "start", "record_end_states", "dictionary"},
          {"mode", "fields"}, "channel")
    mode = channel["mode"]
    if mode not in MODES:
        raise ValueError("unsupported text channel mode")
    fields = channel["fields"]
    if not isinstance(fields, dict) or not 1 <= len(fields) <= MAX_FIELDS:
        raise ValueError("one to sixteen named fields required")
    if not any(isinstance(f, dict) and f.get("type") == "http_url" and f.get("required")
               for f in fields.values()):
        raise ValueError("text rules require one required http_url field")
    for name, field in fields.items():
        if not isinstance(name, str) or not _NAME.fullmatch(name):
            raise ValueError("field names must be lower-case identifiers")
        _field_spec(name, field, mode)
    compiled = {"mode": mode,
                "field_patterns": {name: _compile(field["pattern"]) for name, field in fields.items()
                                   if "pattern" in field}}
    if mode == "text_block":
        if "record_start" not in channel:
            raise ValueError("text_block requires record_start")
        compiled["start"] = _compile(channel["record_start"], flags=re.MULTILINE)
        compiled["end"] = _compile(channel["record_end"], flags=re.MULTILINE) if "record_end" in channel else None
    elif mode == "fixed_width":
        columns = channel.get("columns")
        if not isinstance(columns, list) or not 1 <= len(columns) <= 64:
            raise ValueError("fixed_width requires 1..64 columns")
        names = set()
        for column in columns:
            _keys(column, {"name", "start", "width"}, {"name", "start", "width"}, "column")
            if (not isinstance(column["name"], str) or column["name"] in names
                    or type(column["start"]) is not int or column["start"] < 0
                    or type(column["width"]) is not int or not 0 < column["width"] <= 4096):
                raise ValueError("invalid fixed-width column")
            names.add(column["name"])
        if not {f["column"] for f in fields.values()} <= names:
            raise ValueError("fields reference undeclared columns")
        compiled["columns"] = columns
    elif mode == "table":
        separator = channel.get("separator", "\t")
        if not isinstance(separator, str) or not 0 < len(separator) <= 8:
            raise ValueError("table separator must be a short literal")
        header = channel.get("header")
        if header is not None and (not isinstance(header, list) or not 1 <= len(header) <= 64
                                   or any(not isinstance(h, str) for h in header)):
            raise ValueError("table header must be explicit column names")
        if header is None and "header_pattern" not in channel:
            raise ValueError("table requires an explicit header or header_pattern")
        if "header_pattern" in channel:
            compiled["header_pattern"] = _compile(channel["header_pattern"])
        compiled["separator"], compiled["header"] = separator, header
        if not {f["column"] for f in fields.values()} <= set(header or []):
            if header is not None:
                raise ValueError("fields reference undeclared header columns")
    elif mode == "state_machine":
        states, start = channel.get("states"), channel.get("start")
        if not isinstance(states, dict) or not 1 <= len(states) <= 32 or start not in states:
            raise ValueError("state_machine requires bounded states and a valid start")
        ends = channel.get("record_end_states", [])
        if not isinstance(ends, list) or not set(ends) <= set(states):
            raise ValueError("record_end_states must name declared states")
        compiled_states = {}
        for name, state in states.items():
            _keys(state, {"transitions"}, {"transitions"}, "state " + name)
            transitions = state["transitions"]
            if not isinstance(transitions, list) or not 1 <= len(transitions) <= 16:
                raise ValueError("each state needs 1..16 ordered transitions")
            compiled_transitions = []
            for transition in transitions:
                _keys(transition, {"match", "next", "capture"}, {"match", "next"}, "transition")
                if transition["next"] not in states:
                    raise ValueError("transition targets an undeclared state")
                capture = transition.get("capture", {})
                if not isinstance(capture, dict) or not set(capture) <= set(fields):
                    raise ValueError("capture must name declared fields")
                if any(type(g) is not int or g < 0 for g in capture.values()):
                    raise ValueError("capture groups must be nonnegative integers")
                compiled_transitions.append((_compile(transition["match"]), transition["next"], capture))
            compiled_states[name] = compiled_transitions
        compiled.update(states=compiled_states, start=start, ends=set(ends))
    elif mode == "lookup":
        dictionary = channel.get("dictionary")
        if not isinstance(dictionary, dict) or not 1 <= len(dictionary) <= 10000:
            raise ValueError("lookup requires an explicit bounded dictionary")
        if any(not isinstance(k, str) or not isinstance(v, dict) for k, v in dictionary.items()):
            raise ValueError("lookup dictionary maps strings to field objects")
        compiled["dictionary"] = dictionary
    return spec, channel, compiled


def validate_spec(spec):
    try:
        encoded = canonical(spec).decode()
        return json.loads(canonical(_plan(encoded)[0]))
    except (TypeError, AttributeError) as exc:
        raise ValueError("text rule must contain JSON-compatible definitions") from exc


def rule_revision(spec):
    validated = validate_spec(spec)
    return hashlib.sha256(ENGINE_VERSION.encode() + b"\n" + canonical(validated)).hexdigest()


def applies(spec, origin_family, member_path=None):
    scope = spec.get("scope") or {}
    if scope.get("origin_family") != origin_family:
        return False
    pattern = scope.get("member_pattern")
    return pattern is None or (isinstance(member_path, str) and fnmatchcase(member_path, pattern))


def _clean(value, field):
    text = str(value)
    return " ".join(text.split()) if field.get("clean", "space") == "space" else text.strip()


def _extract_fields(record, fields, compiled, mode, locator):
    """Return (values, evidence, dates) or raise ContractError for this record."""
    values, evidence, dates = {}, {}, []
    for name, field in fields.items():
        raw = None
        if mode in ("fixed_width", "table", "state_machine", "lookup"):
            raw = record.get(field["column"] if mode in ("fixed_width", "table") else name)
            if raw is not None and "pattern" in field:
                match = compiled["field_patterns"][name].search(str(raw))
                raw = match.group(field.get("group", 1) if match.groups() else 0) if match else None
        else:
            match = compiled["field_patterns"][name].search(record)
            if match:
                raw = match.group(field.get("group", 1) if match.groups() else 0)
        if raw is None or not str(raw).strip():
            if field.get("required"):
                raise ContractError("missing required field: " + name)
            continue
        text = _clean(raw, field)
        if len(text) > 4000:
            raise ContractError("field exceeds retained evidence limit: " + name)
        if "lookup" in field:
            if text not in field["lookup"]:
                raise ContractError("unknown lookup value: " + name)
            text = field["lookup"][text]
        position = locator + ":field:" + name
        if field["type"] == "integer":
            if not re.fullmatch(r"[0-9]{1,20}", text):
                raise ContractError("integer field is not an exact nonnegative integer: " + name)
            values[name] = int(text)
        elif field["type"] == "date":
            try:
                parsed = datetime.strptime(text, DATE_FORMATS[field["format"]])
            except ValueError as exc:
                raise ContractError("date does not match its declared format: " + name) from exc
            dates.append({"field": name, "value": text, "canonical": parsed.date().isoformat(),
                          "year": parsed.year, "semantic": field["semantic"],
                          "subject": field.get("subject", "document"), "locator": position})
            values[name] = text
        else:
            values[name] = text
        evidence[name] = {"raw_value": str(raw), "locator": position}
    return values, evidence, dates


def _observation(values, evidence, dates, spec, revision, context, locator, ordinal):
    from ..core import url_host
    from ..source_frontier import safe_url
    url_field = next(name for name, field in spec["channel"]["fields"].items()
                     if field["type"] == "http_url" and field.get("required"))
    raw_url = values[url_field]
    base = context.get("source_url") or ""
    url = safe_url(urljoin(base, raw_url) if base else raw_url)
    if not url or urlsplit(url).scheme not in ("http", "https"):
        raise ContractError("url must resolve to an explicit public HTTP(S) reference")
    hostname = url_host(url)
    role = spec["channel"]["fields"][url_field].get("role", "text_reference")
    semantics = dates[0]["semantic"] if dates else "undated_text_reference"
    return {**{name: value for name, value in values.items() if name != url_field},
            "hostname": hostname, "original_url": url, "observed_year": None,
            "kind": "text_rule_reference", "locator": locator,
            "reference_role": role, "year_evidence_for_target": False,
            "date_semantics": semantics, "dates": dates,
            "rule_id": spec["id"], "rule_version": spec["version"], "rule_revision": revision,
            "rule_channel": spec["channel"]["mode"], "field_evidence": evidence,
            "raw_reference": raw_url, "record_ordinal": ordinal}


def _records(text, channel, compiled, limits):
    """Split decoded text into bounded candidate records with stable locators."""
    mode = compiled["mode"]
    max_record = limits.get("max_record_bytes", 16384)
    lines = text.splitlines()
    if mode == "line":
        for n, line in enumerate(lines, 1):
            if line.strip():
                yield line, f"line:{n}"
    elif mode == "text_block":
        start, end = compiled["start"], compiled["end"]
        block, first = [], None
        for n, line in enumerate(lines, 1):
            if start.search(line):
                if block:
                    yield "\n".join(block), f"lines:{first}-{n - 1}"
                block, first = [line], n
            elif block:
                if end is not None and end.search(line):
                    block.append(line)
                    yield "\n".join(block), f"lines:{first}-{n}"
                    block, first = [], None
                else:
                    block.append(line)
        if block:
            yield "\n".join(block), f"lines:{first}-{len(lines)}"
    elif mode == "fixed_width":
        for n, line in enumerate(lines, 1):
            if line.strip():
                yield {c["name"]: line[c["start"]:c["start"] + c["width"]] for c in compiled["columns"]}, f"line:{n}"
    elif mode == "table":
        header, separator = compiled["header"], compiled["separator"]
        for n, line in enumerate(lines, 1):
            if not line.strip():
                continue
            parts = line.split(separator)
            if header is None:
                match = compiled["header_pattern"].search(line)
                if match:
                    header = [match.group(i + 1) for i in range(len(match.groups()))] or None
                    if header is None:
                        raise ContractError("header_pattern must capture column names")
                    continue
                raise ContractError("table record precedes its header")
            if len(parts) > len(header):
                raise ContractError("table row exceeds declared columns")
            yield dict(zip(header, parts)), f"line:{n}"
    elif mode == "state_machine":
        state, captured, first = compiled["start"], {}, None
        for n, line in enumerate(lines, 1):
            for pattern, nxt, capture in compiled["states"][state]:
                match = pattern.search(line)
                if match:
                    if first is None:
                        first = n
                    for name, group in capture.items():
                        captured[name] = match.group(group) if match.groups() else match.group(0)
                    state = nxt
                    if state in compiled["ends"]:
                        yield dict(captured), f"lines:{first}-{n}"
                        captured, first = {}, None
                    break
        if captured:
            yield dict(captured), f"lines:{first}-{len(lines)}"
    elif mode == "lookup":
        for n, line in enumerate(lines, 1):
            key = " ".join(line.split())
            if key in compiled["dictionary"]:
                yield dict(compiled["dictionary"][key]), f"line:{n}"


def run_rule(spec, text, context=None):
    """Run one adopted text rule over decoded text, returning complete records.

    ``context`` binds source_url, origin_family, member_path, record_locator and
    the original digest.  Records missing required fields are skipped with an
    explicit reason; the run never emits partial observations.
    """
    context = context or {}
    spec, channel, compiled = _plan(canonical(spec).decode())
    revision = rule_revision(spec)
    base = {"schema": SCHEMA, "rule_id": spec["id"], "revision": revision,
            "engine": "re2" if _linear is not None else "re-bounded",
            "status": "ok", "records": [], "skipped": []}
    if not applies(spec, context.get("origin_family"), context.get("member_path")):
        return {**base, "status": "not_applicable"}
    if not isinstance(text, str):
        raise TypeError("text rule input must be decoded text")
    limits = spec.get("limits", {})
    if len(text.encode("utf-8", errors="replace")) > limits.get("max_input_bytes", 8 * 1024 * 1024):
        return {**base, "status": "failed_contract", "error": "input_limit_exceeded"}
    max_record = limits.get("max_record_bytes", 16384)
    max_records = limits.get("max_records", 10000)
    locator_base = context.get("record_locator") or "document"
    ordinal = 0
    try:
        for record, position in _records(text, channel, compiled, limits):
            ordinal += 1
            if ordinal > max_records:
                return {**base, "status": "failed_contract", "records": [], "error": "record_limit_exceeded"}
            body = record if isinstance(record, str) else "\n".join(str(v) for v in record.values())
            if len(body.encode("utf-8", errors="replace")) > max_record:
                base["skipped"].append({"locator": locator_base + ":" + position, "reason": "record_too_large"})
                continue
            locator = locator_base + ":" + position
            try:
                values, evidence, dates = _extract_fields(record, channel["fields"], compiled, compiled["mode"], locator)
                observation = _observation(values, evidence, dates, spec, revision, context, locator, ordinal)
            except ContractError as exc:
                base["skipped"].append({"locator": locator, "reason": str(exc)[:200]})
                continue
            except ValueError as exc:
                base["skipped"].append({"locator": locator, "reason": "invalid_url: " + str(exc)[:160]})
                continue
            base["records"].append(observation)
    except ContractError as exc:
        return {**base, "status": "failed_contract", "records": [], "error": str(exc)[:256]}
    if not base["records"] and not base["skipped"]:
        base["status"] = "empty"
    return base
