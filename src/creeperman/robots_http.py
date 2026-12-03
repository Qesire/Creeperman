"""HTTP robots representation handling, separate from source admission.

A successfully validated representation can finish the operation waiting for
it even when its reusable HTTP freshness is zero (RFC 9111 sections 4/4.3).
Callers persist that operation's parsed decision, never invent a positive TTL.
"""
from __future__ import annotations

from datetime import time as daytime
from email.utils import parsedate_to_datetime
import inspect
import math
import re
from types import SimpleNamespace

MAX_FRESHNESS = 86400  # RFC 9309 section 2.4, not a source collection budget.
POLICY_HEADERS = {"cache-control", "etag", "last-modified", "date", "age", "expires", "vary", "content-type"}


def normalized(headers):
    return {str(k).lower(): str(v) for k, v in headers.items()}


def is_robots_body(headers, body):
    """Reject known error-document containers before parsing textual rules."""
    beginning = body.removeprefix(b"\xef\xbb\xbf").lstrip()
    return ("html" not in headers.get("content-type", "").lower()
            and not beginning.startswith((b"<", b"{", b"[")) and b"\x00" not in body[:4096])


def fetch(fetcher, url, headers=None):
    """Support existing one-argument adapters without retrying a failed GET."""
    try:
        inspect.signature(fetcher).bind(url, headers=headers or {})
    except (TypeError, ValueError):
        return fetcher(url)
    return fetcher(url, headers=headers or {})


def _directives(headers):
    result = {}
    for item in re.split(r',(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)', headers.get("cache-control", "")):
        key, _, value = item.strip().partition("=")
        if key:
            result.setdefault(key.lower(), []).append(value.strip().strip('"'))
    return result


def _date(value):
    try:
        parsed = parsedate_to_datetime(value).timestamp()
        return parsed if math.isfinite(parsed) else None
    except (TypeError, ValueError, OverflowError):
        return None


def cache_policy(headers, checked, *, requested_at=None):
    headers = normalized(headers)
    directives = _directives(headers)
    no_store = "no-store" in directives
    vary_star = "*" in {v.strip().lower() for v in headers.get("vary", "").split(",")}
    lifetime = MAX_FRESHNESS
    if "max-age" in directives:
        values = directives["max-age"]
        try:
            lifetime = int(values[0]) if len(values) == 1 and re.fullmatch(r"[0-9]+", values[0]) else 0
        except ValueError:
            lifetime = 0
    elif "expires" in headers:
        expiry = _date(headers["expires"])
        date = _date(headers.get("date"))
        lifetime = max(0, expiry - (checked if date is None else date)) if expiry is not None else 0
    date = _date(headers.get("date"))
    apparent_age = max(0, checked - (checked if date is None else date))
    try:
        age = float(headers.get("age", "0"))
        if not math.isfinite(age) or age < 0:
            age = 0
    except ValueError:
        age = 0
    response_delay = max(0, checked - requested_at) if requested_at is not None else 0
    remaining = max(0, min(MAX_FRESHNESS, lifetime) - max(apparent_age, age + response_delay))
    if no_store or vary_star or "no-cache" in directives:
        remaining = 0
    return {"expires": checked + remaining, "no_store": no_store, "vary_star": vary_star}


def same_variant(cached, user_agent):
    vary = {v.strip().lower() for v in cached.get("headers", {}).get("vary", "").split(",") if v.strip()}
    # The shared cache retains the request's User-Agent, not Accept/cookies or
    # other header values. Different engines send different Accept values; an
    # unrecorded Vary dimension cannot establish representation identity.
    return vary <= {"user-agent"} and ("user-agent" not in vary or cached.get("user_agent") == user_agent)


def conditional_headers(url, cached, user_agent):
    if not cached or cached.get("url") != url or not same_variant(cached, user_agent):
        return {}
    headers = cached.get("headers", {})
    policy = cache_policy(headers, cached.get("checked", 0))
    if policy["no_store"] or policy["vary_star"] or cached.get("body") is None or cached.get("code") not in (200, 404, 410):
        return {}
    result = {}
    for header, condition in (("etag", "If-None-Match"), ("last-modified", "If-Modified-Since")):
        value = headers.get(header)
        if value and not any(ord(c) < 32 or ord(c) == 127 for c in value):
            result[condition] = value
    return result


def revalidated(cached, url, request_headers, response_headers, user_agent):
    """A 304 is metadata for a matching retained entity, never an empty policy."""
    expected = conditional_headers(url, cached, user_agent)
    if not expected or request_headers != expected:
        raise ValueError("robots 304 has no matching conditional representation")
    headers = normalized(response_headers)
    old_etag, new_etag = cached["headers"].get("etag"), headers.get("etag")
    if new_etag and (not old_etag or (old_etag != new_etag if not new_etag.startswith("W/")
                                    else old_etag.removeprefix("W/") != new_etag.removeprefix("W/"))):
        raise ValueError("robots 304 validator does not match retained representation")
    if not old_etag and headers.get("last-modified") and headers["last-modified"] != cached["headers"].get("last-modified"):
        raise ValueError("robots 304 modification date does not match retained representation")
    merged = {**cached["headers"], **headers}
    # Age belongs to this validation response, not the previous transfer.
    if "age" not in headers:
        merged.pop("age", None)
    if "date" not in headers:
        merged.pop("date", None)
    return cached["code"], cached["body"], merged


def decision(parser, url, user_agent, interval=0):
    rate = parser.request_rate(user_agent)
    delay = max(interval, parser.crawl_delay(user_agent) or 0)
    if rate and rate.requests > 0:
        delay = max(delay, rate.seconds / rate.requests)
    windows = []
    for window in (parser.visit_time(user_agent), rate):
        if window is not None and window.start_time is not None and window.end_time is not None:
            windows.append([window.start_time.isoformat(), window.end_time.isoformat()])
    return {"allowed": parser.can_fetch(url, user_agent), "delay": delay, "windows": windows}


def window_ready(value, now):
    # Imported lazily: page and network adapters both use this module.
    from .source_pages import robots_window_ready
    windows = [SimpleNamespace(start_time=daytime.fromisoformat(start), end_time=daytime.fromisoformat(end))
               for start, end in value.get("windows", [])]
    return robots_window_ready(windows, now)
