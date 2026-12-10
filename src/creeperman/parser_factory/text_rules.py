"""Finite text-record extraction rules for decoded historical originals.

This engine complements the HTML runtime: it consumes decoded text (README,
FILE_ID.DIZ, BBS lists, ls-lR, INDEX.TXT, directory members) and emits
Observation records with explicit date semantics and evidence locators.  No
generated code, network access or model inference runs here.  Generic rule
output stays pending review; source-limited review rules adjudicate years.

Regex execution requires the linear-time google-re2 engine. Without it, Python
re is used only to validate syntax; no candidate regex runs. The language also
bounds input, records, patterns and repetitions, and excludes backreferences
and lookaround. A string-based pattern filter alone cannot prove safe execution.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from fnmatch import fnmatchcase
from functools import lru_cache
import hashlib
import json
import re

from ..core import canonical

SCHEMA = "creeperman-text-rule-v1"
ENGINE_VERSION = "deterministic-text-rule-v3"
MODES = {"line", "text_block", "fixed_width", "state_machine", "table", "lookup"}
FIELD_TYPES = {"text", "http_url", "date", "integer"}
DATE_FORMATS = {"yyyy-MM-dd": "%Y-%m-%d", "yyyyMMdd": "%Y%m%d", "yyyy-MM": "%Y-%m",
                "yyyy": "%Y", "MM/dd/yyyy": "%m/%d/%Y", "dd.MM.yyyy": "%d.%m.%Y",
                "MMM d yyyy": "%b %d %Y", "MMMM d yyyy": "%B %d %Y"}
MAX_PATTERN = 512
MAX_FIELDS = 16
MAX_LITERALS = 100000
_NAME = re.compile(r"[a-z][a-z0-9_-]{0,79}\Z")

try:
    import re2 as _linear
except ImportError:
    _linear = None

_BACKREF = re.compile(r"\(\?P=|\\[1-9]")
_LOOKAROUND = re.compile(r"\(\?<?[=!]")
# Quantified groups with inner quantifiers or alternation ((a+)+, (a|aa)+)
# are the classic exponential-backtracking families. This readability filter
# is not a safety proof; actual rule execution always requires RE2.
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
        pattern = _compile(field["pattern"])
        if "group" in field and (type(field["group"]) is not int or field["group"] < 0):
            raise ValueError("group must be a nonnegative integer")
        if field.get("group", 1 if pattern.groups else 0) > pattern.groups:
            raise ValueError("field group is outside its pattern")
    else:
        # state_machine transitions and lookup dictionaries supply values by
        # field name; an optional pattern may refine the captured text.
        if "column" in field:
            raise ValueError("captured fields cannot name a column")
        if "pattern" in field:
            pattern = _compile(field["pattern"])
            if (type(field.get("group", 0)) is not int or field.get("group", 0) < 0
                    or field.get("group", 1 if pattern.groups else 0) > pattern.groups):
                raise ValueError("field group is outside its pattern")


@lru_cache(maxsize=128)
def _plan(encoded, engine):
    # Include the actual backend in the cache key. A definition checked while
    # RE2 is unavailable must never execute its cached Python re objects later.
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
                pattern = _compile(transition["match"])
                if any(group > pattern.groups for group in capture.values()):
                    raise ValueError("transition capture group is outside its pattern")
                compiled_transitions.append((pattern, transition["next"], capture))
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
        return json.loads(canonical(_plan(encoded, _linear)[0]))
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


@dataclass(frozen=True)
class _FieldInput:
    value: str
    start: int | None
    end: int | None
    boundary: str = "record"


@dataclass(frozen=True)
class _Record:
    text: str
    start: int
    end: int
    fields: dict | None = None


def _extract_fields(record, fields, compiled, mode, locator):
    """Return (values, evidence, dates) or raise ContractError for this record."""
    values, evidence, dates = {}, {}, []
    for name, field in fields.items():
        selected = None
        if mode in ("fixed_width", "table", "state_machine", "lookup"):
            selected = record.fields.get(field["column"] if mode in ("fixed_width", "table") else name)
        else:
            selected = _FieldInput(record.text, record.start, record.end)
        if selected is not None and "pattern" in field:
            match = compiled["field_patterns"][name].search(selected.value)
            if match:
                group = field.get("group", 1 if match.groups() else 0)
                begin, end = match.span(group)
                selected = (_FieldInput(match.group(group),
                    selected.start + begin if selected.start is not None else None,
                    selected.start + end if selected.start is not None else None,
                    selected.boundary) if begin >= 0 else None)
            else:
                selected = None
        raw = selected.value if selected is not None else None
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
        evidence[name] = {"raw_value": str(raw), "locator": position,
                          "character_start": selected.start, "character_end": selected.end,
                          "basis": "source_text" if selected.start is not None else "rule_lookup",
                          "boundary": selected.boundary}
    return values, evidence, dates


def _literal_field(name, field, value, evidence, record, text, literal_index):
    """A regex selects an existing complete literal; it cannot create a host.

    Whole-document scanning keeps newline uncertainty visible across records.
    Explicit table columns also supply a real field boundary. Source character
    spans are retained even when a safe URI envelope authorizes reconstruction.
    """
    from ..source_text import literal_rows

    start, end = evidence["character_start"], evidence["character_end"]
    if start is None or end is None:
        raise ContractError("url has no literal source span: " + name)
    raw = text[start:end]
    start += len(raw) - len(raw.lstrip())
    end -= len(raw) - len(raw.rstrip())
    literal = literal_index.get(start)
    # Delimited fields may end at a separator that is legal inside a URI.
    # A fixed-width field may not cut through a contiguous host or path.
    native = evidence["boundary"] in ("table", "fixed_width")
    if native and (literal is None or literal["extraction"]["character_end"] > end):
        if literal is not None and literal["extraction"]["status"] != "accepted" and any(
                any(char in text[change["start"]:change["end"]] for char in "\r\n")
                for change in literal["extraction"]["reconstruction"]):
            raise ContractError("url literal crosses an ambiguous record boundary: " + name)
        if (evidence["boundary"] == "fixed_width" and end < record.end
                and not text[end].isspace() and text[end] not in '<>\"\''):
            raise ContractError("fixed-width url cuts through a token: " + name)
        candidates = list(literal_rows(text[start:end], channel="text_rule_field"))
        if len(candidates) == 1:
            literal = candidates[0]
            extraction = literal["extraction"]
            extraction["character_start"] += start
            extraction["character_end"] += start
            extraction["fragments"] = [[a + start, b + start] for a, b in extraction["fragments"]]
            for change in extraction["reconstruction"]:
                change["start"] += start
                change["end"] += start
            literal["position"] = ["character", extraction["character_start"]]
    if (literal is None or literal["extraction"]["status"] != "accepted"
            or not literal.get("hostname")):
        raise ContractError("url is not a complete accepted source literal: " + name)
    extraction = literal["extraction"]
    # The scanner can retain harmless prose punctuation after a literal.
    # Excluding only that suffix is allowed; shortening a host/path is not.
    fragments = extraction["fragments"]
    joined = "".join(text[a:b] for a, b in fragments)
    suffix = len(joined) - len(literal["reference_value"])
    required_end = extraction["character_end"] - max(0, suffix)
    if start != extraction["character_start"] or not required_end <= end <= extraction["character_end"]:
        raise ContractError("url pattern does not cover its complete source literal: " + name)
    if "lookup" in field and value != literal["reference_value"]:
        raise ContractError("url lookup cannot replace an observed reference: " + name)
    return literal


def _observation(values, evidence, dates, spec, revision, context, locator, ordinal,
                 record, text, literal_index):
    url_field = next(name for name, field in spec["channel"]["fields"].items()
                     if field["type"] == "http_url" and field.get("required"))
    literal = None
    for name, field in spec["channel"]["fields"].items():
        if field["type"] == "http_url" and name in values:
            accepted = _literal_field(name, field, values[name], evidence[name], record, text, literal_index)
            values[name] = accepted["reference_value"]
            if name == url_field:
                literal = accepted
    role = spec["channel"]["fields"][url_field].get("role", "text_reference")
    semantics = dates[0]["semantic"] if dates else "undated_text_reference"
    return {**{name: value for name, value in values.items() if name != url_field},
            "hostname": literal["hostname"], "original_url": literal["original_url"], "observed_year": None,
            "kind": "text_rule_reference", "locator": locator,
            "reference_role": role, "year_evidence_for_target": False,
            "date_semantics": semantics, "dates": dates,
            "rule_id": spec["id"], "rule_version": spec["version"], "rule_revision": revision,
            "rule_channel": spec["channel"]["mode"], "field_evidence": evidence,
            "raw_reference": literal["raw_reference"], "reference_value": literal["reference_value"],
            "literal_kind": literal["kind"],
            "extraction": {**literal["extraction"], "channel": "text_rule_field"},
            "record_ordinal": ordinal}


def retained_literal(record):
    """Recognize retained rule references whose spelling and spans agree.

    This checks the parser record contract, not website-year evidence. Legacy
    regex-only records lack token completion proof and need fresh corroboration.
    """
    from ..core import url_host
    from ..source_text import trim_url

    extraction = record.get("extraction") or {}
    raw, value = record.get("raw_reference"), record.get("reference_value")
    if (record.get("kind") != "text_rule_reference" or not isinstance(extraction, dict)
            or extraction.get("channel") != "text_rule_field" or extraction.get("status") != "accepted"
            or not isinstance(raw, str) or not isinstance(value, str)
            or not re.fullmatch(r"[0-9a-f]{64}", str(record.get("rule_revision", "")))):
        return False
    start, end = extraction.get("character_start"), extraction.get("character_end")
    fragments = extraction.get("fragments")
    if (type(start) is not int or type(end) is not int or not 0 <= start < end or len(raw) != end - start
            or not isinstance(fragments, list) or not fragments):
        return False
    if any(char.isspace() or ord(char) < 32 or ord(char) == 127 for char in value):
        return False  # urlsplit silently discards some controls; they are not URL facts.
    changes = extraction.get("reconstruction")
    if not isinstance(changes, list) or len(changes) != len(fragments) - 1 or extraction.get("suppressed_boundaries"):
        return False
    last, parts = start, []
    for index, span in enumerate(fragments):
        if (not isinstance(span, list) or len(span) != 2 or any(type(v) is not int for v in span)
                or not last <= span[0] < span[1] <= end):
            return False
        if index:
            gap, change = raw[last - start:span[0] - start], changes[index - 1]
            if (not gap or any(char not in " \t\r\n" for char in gap) or not isinstance(change, dict)
                    or change.get("kind") != "line_wrap" or change.get("start") != last or change.get("end") != span[0]
                    or change.get("basis") not in ("angle_delimited_uri", "quoted_uri")
                    or raw[last - start - 1:last - start] == "-" and any(char in gap for char in "\r\n")):
                return False
        parts.append(raw[span[0] - start:span[1] - start])
        last = span[1]
    joined = "".join(parts)
    if fragments[0][0] != start or last != end or trim_url(joined) != value:
        return False
    fields = record.get("field_evidence")
    if not isinstance(fields, dict):
        return False
    needed = end - (len(joined) - len(value))
    proven = False
    for field in fields.values():
        if not isinstance(field, dict) or field.get("basis") != "source_text":
            continue
        a, b, spelling = field.get("character_start"), field.get("character_end"), field.get("raw_value")
        if (type(a) is int and type(b) is int and 0 <= a <= start and b >= needed
                and isinstance(spelling, str) and len(spelling) == b - a
                and spelling[start - a:min(b, end) - a] == raw[:min(b, end) - start]):
            proven = True
            break
    if not proven:
        return False
    try:
        if value.lower().startswith("www."):
            return (record.get("literal_kind") == "literal_www" and record.get("original_url") is None
                    and url_host("http://" + value) == record.get("hostname"))
        return (record.get("literal_kind") == "text_url" and record.get("original_url") == value
                and url_host(value) == record.get("hostname"))
    except (ValueError, TypeError):
        return False


def _records(text, channel, compiled, limits):
    """Split decoded text into bounded candidate records with stable locators."""
    mode = compiled["mode"]
    lines, offset = [], 0
    for n, raw in enumerate(text.splitlines(keepends=True), 1):
        line = raw.splitlines()[0] if raw.splitlines() else ""
        lines.append((n, offset, offset + len(line), line))
        offset += len(raw)
    if mode == "line":
        for n, begin, end, line in lines:
            if line.strip():
                yield _Record(line, begin, end), f"line:{n}"
    elif mode == "text_block":
        start, end = compiled["start"], compiled["end"]
        first, begin, last = None, None, None
        for n, at, stop, line in lines:
            if start.search(line):
                if first is not None:
                    yield _Record(text[begin:last], begin, last), f"lines:{first}-{n - 1}"
                first, begin = n, at
            elif first is not None:
                if end is not None and end.search(line):
                    yield _Record(text[begin:stop], begin, stop), f"lines:{first}-{n}"
                    first, begin = None, None
            last = stop
        if first is not None:
            yield _Record(text[begin:last], begin, last), f"lines:{first}-{len(lines)}"
    elif mode == "fixed_width":
        for n, begin, end, line in lines:
            if line.strip():
                fields = {}
                for column in compiled["columns"]:
                    a, b = min(len(line), column["start"]), min(len(line), column["start"] + column["width"])
                    fields[column["name"]] = _FieldInput(line[a:b], begin + a, begin + b, "fixed_width")
                yield _Record(line, begin, end, fields), f"line:{n}"
    elif mode == "table":
        header, separator = compiled["header"], compiled["separator"]
        for n, begin, end, line in lines:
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
            fields, at = {}, begin
            for name, part in zip(header, parts):
                fields[name] = _FieldInput(part, at, at + len(part), "table")
                at += len(part) + len(separator)
            yield _Record(line, begin, end, fields), f"line:{n}"
    elif mode == "state_machine":
        state, captured, first, begin = compiled["start"], {}, None, None
        for n, at, end, line in lines:
            for pattern, nxt, capture in compiled["states"][state]:
                match = pattern.search(line)
                if match:
                    if first is None:
                        first, begin = n, at
                    for name, group in capture.items():
                        a, b = match.span(group)
                        if a >= 0:
                            captured[name] = _FieldInput(match.group(group), at + a, at + b)
                    state = nxt
                    if state in compiled["ends"]:
                        yield _Record(text[begin:end], begin, end, dict(captured)), f"lines:{first}-{n}"
                        captured, first, begin = {}, None, None
                    break
        if captured:
            end = lines[-1][2]
            yield _Record(text[begin:end], begin, end, dict(captured)), f"lines:{first}-{len(lines)}"
    elif mode == "lookup":
        for n, begin, end, line in lines:
            key = " ".join(line.split())
            if key in compiled["dictionary"]:
                fields = {}
                for name, value in compiled["dictionary"][key].items():
                    value = str(value)
                    at = line.find(value) if value and line.count(value) == 1 else -1
                    fields[name] = _FieldInput(value, begin + at if at >= 0 else None,
                                              begin + at + len(value) if at >= 0 else None)
                yield _Record(line, begin, end, fields), f"line:{n}"


def run_rule(spec, text, context=None):
    """Run one adopted text rule over decoded text, returning complete records.

    ``context`` binds source_url, origin_family, member_path, record_locator and
    the original digest.  Records missing required fields are skipped with an
    explicit reason; the run never emits partial observations.
    """
    context = context or {}
    spec, channel, compiled = _plan(canonical(spec).decode(), _linear)
    revision = rule_revision(spec)
    base = {"schema": SCHEMA, "rule_id": spec["id"], "revision": revision,
            "engine": "re2" if _linear is not None else "unavailable",
            "status": "ok", "records": [], "skipped": []}
    if not applies(spec, context.get("origin_family"), context.get("member_path")):
        return {**base, "status": "not_applicable"}
    if not isinstance(text, str):
        raise TypeError("text rule input must be decoded text")
    if _linear is None:
        return {**base, "status": "failed_contract", "error": "regex_engine_unavailable"}
    limits = spec.get("limits", {})
    if len(text.encode("utf-8", errors="replace")) > limits.get("max_input_bytes", 8 * 1024 * 1024):
        return {**base, "status": "failed_contract", "error": "input_limit_exceeded"}
    max_record = limits.get("max_record_bytes", 16384)
    max_records = limits.get("max_records", 10000)
    locator_base = context.get("record_locator") or "document"
    from ..source_text import LiteralScanner
    scanner, literal_index = LiteralScanner(channel="text_rule_field"), {}
    for begin in range(0, len(text) + 65536, 65536):
        rows = (scanner.feed(text[begin:begin + 65536]) if begin < len(text) else scanner.finish())
        for row in rows:
            literal_index[row["extraction"]["character_start"]] = row
            if len(literal_index) > MAX_LITERALS:
                return {**base, "status": "failed_contract", "error": "literal_limit_exceeded"}
        if scanner.finished:
            break
    ordinal = 0
    try:
        for record, position in _records(text, channel, compiled, limits):
            ordinal += 1
            if ordinal > max_records:
                return {**base, "status": "failed_contract", "records": [], "error": "record_limit_exceeded"}
            if len(record.text.encode("utf-8", errors="replace")) > max_record:
                base["skipped"].append({"locator": locator_base + ":" + position, "reason": "record_too_large"})
                continue
            locator = locator_base + ":" + position
            try:
                values, evidence, dates = _extract_fields(record, channel["fields"], compiled, compiled["mode"], locator)
                observation = _observation(values, evidence, dates, spec, revision, context, locator, ordinal,
                                           record, text, literal_index)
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
