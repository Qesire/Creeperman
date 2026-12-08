"""Validate one private, source-bound exact lookup before owner admission."""
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

from .core import YEARS, canonical, url_host
from .extract import clean_url, decode_body
from .media_mapping import MediaSyntax, member_key, resolve_reference
from .online import MAX_RESPONSE

SCHEMA = "creeperman-private-mirror-capture-intent-v1"
ORIGIN_KIND = "retained_exact_mirror_reference"


def _bounded(path):
    with path.open("rb") as stream:
        body = stream.read(MAX_RESPONSE + 1)
    if len(body) > MAX_RESPONSE:
        raise ValueError("retained capture input exceeds the member size bound")
    return body


def load(path):
    """Bind the exact Teleport navigation URL to its retained native bytes."""
    path = Path(path)
    intent = json.loads(_bounded(path))
    content = _bounded(path.with_suffix(".html"))
    return validate(intent, content), content


def validate(intent, content):
    try:
        source, member, locator = (intent[k] for k in ("source", "member", "locator"))
        url, hostname, years = (intent[k] for k in ("original_url", "exact_hostname", "target_years"))
        if (intent["schema"] != SCHEMA or intent["observed_year"] is not None
                or intent["same_host_fallback"] is not False or not isinstance(years, list)
                or not years or any(type(year) is not int or year not in YEARS for year in years)
                or len(set(years)) != len(years) or clean_url(url) != url or url_host(url) != hostname):
            raise ValueError("capture intent must name an exact URL and finite historical query years")
        original, final = (urlsplit(source[k]) for k in ("url", "validator_url"))
        if (original.scheme != "https" or original.netloc != "archive.org" or not original.path.startswith("/download/")
                or final.scheme != "https" or not final.hostname.endswith(".archive.org")
                or final.username or final.password or final.port is not None
                or not re.fullmatch(r'"[^"\r\n]+"', source["strong_etag"])
                or not re.fullmatch(r"[0-9a-f]{40}", source["provider_declared_sha1"])):
            raise ValueError("capture intent needs an Archive.org original and strong range validator")
        path = member["path"]
        member_key(path)
        first, last = member["extent_inclusive"]
        size = source["object_bytes"]
        if (any(type(value) is not int for value in (first, last, size))
                or not 0 <= first <= last < size or last + 1 - first != len(content)
                or hashlib.sha256(content).hexdigest() != member["sha256"]):
            raise ValueError("retained member does not match the exact extent identity")
        start, end = locator["url_span_half_open"]
        wanted = {"tag": "a", "attribute": "href", "raw_reference": locator["relative_href"],
                  "teleport_original": url, "position": locator["position"]}
        if (any(type(value) is not int for value in (start, end)) or not 0 <= start < end <= len(content)
                or content[start:end] != url.encode("ascii")
                or (locator["tag"], locator["attribute"], locator["attribute_source"], locator["role"])
                    != ("a", "href", "tppabs", "rewritten navigation")):
            raise ValueError("retained member does not bind the exact navigation locator")
        syntax = MediaSyntax()
        syntax.feed(decode_body(content))
        for reference in syntax.refs:
            if (all(reference[k] == value for k, value in wanted.items())
                    and resolve_reference(reference, original=None, member=path, mode="teleport",
                        base=None, bindings={}) == (url, "teleport-tppabs-preceding-attribute")):
                break
        else:
            raise ValueError("exact navigation reference is missing from the retained HTML")
    except (AttributeError, KeyError, TypeError, UnicodeError) as exc:
        raise ValueError("invalid retained exact capture intent") from exc
    return {"schema": SCHEMA, "source": source, "member": member, "locator": locator,
            "observed_year": None, "exact_hostname": hostname, "original_url": url,
            "target_years": sorted(years), "same_host_fallback": False}


def identity(intent):
    return hashlib.sha256(canonical(intent)).hexdigest()
