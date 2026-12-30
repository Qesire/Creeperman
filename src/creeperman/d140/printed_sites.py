"""A website address printed in a verified issue is a dated listing.

Keep the original parser observation unchanged. The issue supplies one year,
the printed field supplies one host, and the existing edition writer binds
both to the exact row. No capture lookup, publisher template or inferred URL.
"""
import re
import time

from ..core import YEARS, host, url_host
from .common import digest, require

RECIPE = "printed-site-v1"


def reference(record):
    """Use only the literal retained Web token. A mailbox is not a website."""
    o = record.get("ocr") or {}
    raw, name = o.get("raw_token"), o.get("hostname")
    if (o.get("role") != "literal_web_address" or o.get("repair")
            or not isinstance(raw, str) or not isinstance(name, str)
            or record.get("hostname") != name or o.get("literal_url") != record.get("original_url")):
        return None
    try:
        token = raw.lower()
        if token in ("http://" + name, "https://" + name):
            if url_host(raw) != name:
                return None
        elif not (re.match(r"www[0-9]*\.", token) and token == name and host(token) == name):
            if o.get("entry_relation") != "printed_website_address":
                return None
            from .periodical_v3 import labelled
            if not (token == name and host(token) == name and labelled(o)):
                return None
        url = o.get("literal_url")
        if url is not None and (not isinstance(url, str) or not url.startswith(raw) or url_host(url) != name):
            return None
    except (ValueError, TypeError):
        return None
    return url or raw


def witness(task, record):
    """Replay the identity and date already authenticated on the issue receipt."""
    from . import native, ocr, periodical_v2
    from .directory_pattern import predates_delegation

    ref = reference(record)
    if not ref:
        return None
    o = record["ocr"]
    context = task.get("d140") or {}
    source = context.get("task") or {}
    edition = source.get("edition") or {}
    binding = (context.get("manifest") or {}).get("binding") or {}
    year, name, pos = o.get("year"), o["hostname"], o.get("byte_offset")
    stamp = o.get("field_date")
    if (source.get("format") != "periodical" or task.get("format") != "text"
            or type(year) is not int or year not in YEARS or predates_delegation(name, year)
            or year != edition.get("year") or year != record.get("publication_year")
            or record.get("publication_date") != stamp or not stamp
            or not edition.get("id") or o.get("edition") != edition["id"]
            or o.get("series") != edition.get("series")
            or o.get("catalogue_sha256") != edition.get("query_sha256")
            or o.get("catalogue_row") != edition.get("doc_index")
            or o.get("date_url") != source.get("source_url") or o.get("date_locator") != "metadata.date"
            or not all(re.fullmatch("[a-f0-9]{64}", str(x)) for x in (binding.get("proof"), o.get("date_sha256")))
            or binding.get("input") != task["input"] or o.get("sha256") != task["input"]["sha256"]
            or binding.get("url") != task["source_url"] or o.get("source_url") != task["source_url"]
            or type(pos) is not int or not 0 <= pos <= task["input"]["bytes"]-len(ref.encode())
            or o.get("locator") != record.get("locator")
            or o.get("locator") != str(o.get("source_file")) + ":byte:" + str(pos)):
        return None
    if not (periodical_v2.verify_date(edition, o) if native.edition_v2(source)
            else ocr.edition_date(edition, stamp)):
        return None
    label = {}
    if o.get("entry_relation") == "printed_website_address":
        from .periodical_v3 import labelled
        if not native.edition_v4(source) or not labelled(o):
            return None
        label = {k: o[k] for k in ("entry_context", "entry_context_locator")}
    return dict(recipe=RECIPE, issue_id=edition["id"], publication_date=stamp, year=year,
                date_basis=f"{o['date_url']} metadata.date = {stamp}", metadata_sha256=o["date_sha256"],
                source_url=task["source_url"], input_sha256=o["sha256"], hostname=name,
                entry_location=o["locator"], byte_offset=pos, listing=ref, original_url=o.get("literal_url"),
                entry_relation="printed_website_address", raw_token=o["raw_token"], **label)


# Only search for conflicting byte ranges in retained text. The original
# authority itself is never excluded, including a bare www / www2 address.
_URI = re.compile(rb"""(?i)(?<![a-z0-9_.@-])(?:[a-z][a-z0-9+.-]*://|www[0-9]*\.[a-z0-9.-]+(?=[/:?#]))[^\s<>"'\x80-\xff]+""")


def embedded_offsets(task, records, *, body=None):
    """Find retained Web tokens inside another URI in this authenticated file.

    An optional original is for offline audit. Neither a digest of surrounding
    text nor the absence of literal_url is evidence of an FTP prefix.
    """
    from bisect import bisect_left, bisect_right
    from hashlib import sha256
    from urllib.parse import unquote, urlsplit

    filename = unquote(urlsplit(task["source_url"]).path.rsplit("/", 1)[-1])
    fields = [o for r in records if (o := r.get("ocr")) and o.get("source_file") == filename
              and o.get("source_url") == task["source_url"] and o.get("sha256") == task["input"]["sha256"]]
    tokens = {o["byte_offset"]: o["raw_token"].encode("ascii") for o in fields
              if o.get("role") == "literal_web_address" and not o.get("repair")}
    ordered, blocked = sorted(tokens), set()

    def scan(base, raw):
        for uri in _URI.finditer(raw):
            # The same spelling elsewhere is a different observation.
            left = bisect_right(ordered, base + uri.start())
            right = bisect_left(ordered, base + uri.end())
            for offset in ordered[left:right]:
                if raw.startswith(tokens[offset], offset - base, uri.end()):
                    blocked.add(offset)

    if body is not None:
        require(len(body) == task["input"]["bytes"] and sha256(body).hexdigest() == task["input"]["sha256"],
                "wrong original OCR for interval audit")
        scan(0, body)
        return blocked
    for o in fields:
        if url := o.get("literal_url"):
            scan(o["byte_offset"], url.encode("utf-8"))
        if context := o.get("entry_context"):
            span = re.fullmatch(re.escape(filename) + r":byte:(\d+)-(\d+)", o.get("entry_context_locator", ""))
            raw = context.encode("utf-8")
            if span and int(span[1]) + len(raw) == int(span[2]) <= task["input"]["bytes"]:
                scan(int(span[1]), raw)
    return blocked


def compile_plan(item, context, frozen, prior):
    """Use one existing processed segment and make one immutable T2 request."""
    from .. import source_review
    from . import edition_awards, issue_growth_review

    start = time.monotonic()
    task = item["task"]
    edition = task["d140"]["task"]["edition"]
    require(item["job_state"] == "parsed" and item["job"] == task["d140"]["manifest"]["batch_id"]
            and task["d140"]["task"]["format"] == "periodical", "wrong issue receipt")
    records, positions = issue_growth_review._rows(item, edition)
    blocked = embedded_offsets(task, records)
    entries, seen = [], set()
    year = edition["year"]
    context.index.verify_sources()
    for record in records:
        if record["ocr"]["byte_offset"] in blocked:
            continue
        name = record["hostname"]
        key = year, name
        if key in seen or key in prior or context.index.contains(*key) or source_review._integrity(name, year, context):
            continue
        pos = positions.get(source_review._directory_entry_key(record))
        field = witness(task, record)
        if field and pos:
            entries.append(dict(selector=source_review.directory_entry_selector(record),
                                line=pos[0], row_sha256=pos[1], witness=field))
            seen.add(key)
    context.index.verify_sources()
    if not entries:
        return None
    first = entries[0]["witness"]
    spec = dict(id=RECIPE+"-"+first["input_sha256"][:16], profile="reviewed_directory",
                source_url=task["source_url"], input_sha256=first["input_sha256"],
                edition_year=year, entry_relation="printed_website_address", reviewer="D141/"+RECIPE,
                source_authority=f"{edition['series']} / {edition['id']}",
                date_locator=first["date_basis"], year_semantics="Website printed in this issue year only.",
                reason="Literal website address at the cited byte offset of the authenticated issue.")
    plan = dict(schema=edition_awards.SCHEMA, kind=context.data_kind, trial="T2",
                authority=context.binding["id"], policy=context.policy_sha256, freeze=digest(frozen),
                rule_version=context.rule_version, entries=entries, batch=item["job"], version=item["version"],
                parser=item["parser"]["result"], source_id=task["source_id"], spec=spec,
                review_cost=dict(requests=0, bytes=0, wall_millis=max(1,round(1000*(time.monotonic()-start)))))
    edition_awards.decisions(item,plan,context,frozen)
    return plan


def submit(inbox, context, frozen, followup, journal, approved, *, limit, seconds):
    """Compatibility entry point for the existing edition timer."""
    from . import printed_schedule
    return printed_schedule.submit(inbox, context, frozen, followup, journal, approved,
                                   limit=limit, seconds=seconds)


def run(home):
    from . import printed_schedule
    return printed_schedule.run(home)
