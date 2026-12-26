"""Offline comparison on a single pinned, preformatted GovInfo edition.

D140_GAO_HTML=/private/gao.htm PYTHONPATH=src python audit/engineering/check_gao_directory_20261227.py
Only aggregate counts leave the replay. No outbound requests, task admission,
edition approval, baseline lookup or annual credit are performed.
"""
from collections import Counter, defaultdict
import hashlib
import json
import os
from pathlib import Path
import re
from urllib.parse import urlsplit

from creeperman import source_execution
from creeperman.core import url_host
from creeperman.d140.common import decode, require
from creeperman.d140.ocr import load_labels

URL = "https://www.govinfo.gov/content/pkg/GAOREPORTS-GGD-97-86S/html/GAOREPORTS-GGD-97-86S.htm"
SIZE = 843652
SHA = "0ac63e387917606cd243c383541ab3f17467aacc01c7f8e574254ad63d851f97"
MARK = b"<wlink:"
TABLE = re.compile(rb" +Table (\d+)")
ADDRESS = b"Internet address of WWW site"
COLUMN = 39  # Zero-based byte offset on each physical line, verified for every table.


def ordinary(raw):
    task = dict(schema=source_execution.SCHEMA, source_id="gao-ggd-97-86s", source_url=URL,
                origin_family="gao", format="html", input=dict(sha256=SHA, bytes=SIZE))
    manifest, data = source_execution.parse_bytes(task, raw)
    require(manifest["input"] == task["input"], "different HTML input")
    rows = [decode(line) for line in data.splitlines()]
    seen = [r["record"] for r in rows if r["record_type"] == "observation"]
    require(len(seen) == manifest["stats"]["observations"]
            and all(r.get("observed_year") is None and r["year_evidence_for_target"] is False
                    and r["extraction"]["status"] == "accepted" for r in seen), "different HTML semantics")
    hosts = {r["hostname"] for r in seen}
    urls = {r["original_url"] for r in seen if r.get("original_url")}
    return dict(stats=manifest["stats"], kinds=dict(Counter(r["kind"] for r in seen)),
                distinct_hosts=len(hosts), distinct_explicit_urls=len(urls)), hosts, urls


def address_fields(raw):
    """Retain each address column's input byte ranges. Never reflow the adjacent site name."""
    lines = raw.split(b"\n")
    offsets = [0]
    for line in lines:
        offsets.append(offsets[-1] + len(line) + 1)
    table = 0
    active = False
    headers = 0
    for i, line in enumerate(lines):
        if m := TABLE.fullmatch(line):
            require(not active and table == headers and int(m[1]) == table + 1, "unexpected table")
            table += 1
        if ADDRESS in line:
            require(not active and table == headers + 1 and line[COLUMN:] == ADDRESS
                    and b"Name of WWW site" in line[:COLUMN], "different address header")
            active = True
            headers += 1
        if line == b"-" * 80:
            require(active, "unexpected table boundary")
            active = False
        if MARK not in line:
            continue
        require(active and line.count(MARK) == 1 and line.index(MARK) >= COLUMN, "unbound field")
        start = line.index(MARK)
        spans = [(offsets[i] + start, offsets[i] + len(line))]
        for j in range(i + 1, len(lines)):
            part = lines[j]
            if not part[COLUMN:] or MARK in part or part == b"-" * 80:
                break
            spans.append((offsets[j] + COLUMN, offsets[j] + len(part)))
        field = b"".join(raw[a:b] for a, b in spans)
        require(field.startswith(MARK) and field.count(b">") == 1, "ambiguous field boundary")
        embedded, _, visible = field[len(MARK):].partition(b">")
        yield table, start, line[16:COLUMN].strip(), embedded, visible.lstrip(b" "), spans
    require(table == headers == 43 and not active, "incomplete directory")


def literal(value):
    """Validate the exact spelling with the shared candidate policy. Do not fix typos."""
    if not value.startswith(b"http://"):
        return "scheme", None
    if not re.fullmatch(rb"[A-Za-z0-9:/?#\[\]@!$&'()*+,;=%._~-]+", value) or re.search(
            rb"%(?![A-Fa-f0-9]{2})", value):
        return "characters", None
    url = value.decode("ascii")
    try:
        parsed = urlsplit(url)
        if parsed.username is not None or parsed.port == 0 or parsed.netloc.endswith(":"):
            return "authority", None
        name = url_host(url)
    except ValueError:
        return "authority", None
    return "valid", (name, url)


def authority_issue(source):
    """Disjoint diagnostics for authority failures, without repairing anything."""
    try:
        name = urlsplit(source.decode("ascii")).hostname
    except ValueError:
        return "parse_error"
    if not name:
        return "empty"
    if re.fullmatch(r"[0-9.]+", name):
        return "numeric"
    if "." not in name:
        return "single_label"
    if ".." in name:
        return "consecutive_dots"
    if "_" in name:
        return "underscore"
    return "other"


def replay(path):
    require(path.is_file() and not path.is_symlink() and path.stat().st_size == SIZE, "wrong retained file")
    raw = path.read_bytes()
    require(hashlib.sha256(raw).hexdigest() == SHA and raw.isascii(), "different GAO edition")
    lines = raw.split(b"\n")
    # The supplement's publication and typical reporting interval describe
    # different events. The second date in the preface names the parent report.
    require(b"REPORTNUM:  GGD-97-86S" in lines[32] and b"DATE:  06/01/1997" in lines[37]
            and lines[81] == b"June 1997" and b"generally between" in lines[123]
            and b"November 1996 and April 1997" in lines[124]
            and b"42 federal" in lines[97] and b"Table 8" in lines[6822], "scope changed")
    html, observed, explicit = ordinary(raw)
    label_hash, labels = load_labels()
    hosts, urls, named, single_line = set(), set(), set(), set()
    reasons, flags, counts = Counter(), Counter(), Counter()
    tables, bad_authorities = defaultdict(set), Counter()
    for table, start, title, source, visible, spans in address_fields(raw):
        counts[table] += 1
        flags["continued_marker"] += spans[0][1] - spans[0][0] <= len(MARK) + len(source)
        flags["shifted_column"] += start != COLUMN
        flags["missing_first_row_name"] += not bool(title)
        flags["different_visible_copy"] += source != visible
        if source != visible:
            reasons["mismatched_copy"] += 1
            continue
        if start != COLUMN:
            reasons["shifted_column"] += 1
            continue
        reason, pair = literal(source)
        reasons[reason] += 1
        if not pair:
            if reason == "authority":
                bad_authorities[authority_issue(source)] += 1
            continue
        name, url = pair
        hosts.add(name)
        urls.add(url)
        tables[table].add(name)
        if title:
            named.add(name)
            flags["valid_with_first_row_name"] += 1
        if spans[0][1] - spans[0][0] > len(MARK) + len(source):
            single_line.add(name)
    require(sum(counts.values()) == sum(reasons.values()) == raw.count(MARK), "unaccounted field")
    absent = {h for h in hosts if h.rsplit(".", 1)[-1].encode("ascii") not in labels}
    return dict(schema="d140.gao-directory-audit.v1", source="GAO/GGD-97-86S", input=dict(bytes=SIZE, sha256=SHA),
                edition_month="1997-06", usual_reporting_months=["1996-11", "1997-04"],
                organizations=42, tables=len(counts), ordinary_html=html,
                address_column=dict(markers=sum(counts.values()), dispositions=dict(reasons),
                    diagnostics=dict(flags), invalid_authority_detail=dict(bad_authorities),
                    distinct_urls=len(urls), distinct_hosts=len(hosts),
                    hosts_with_first_row_name=len(named), hosts_only_in_wrapped_markers=len(hosts-single_line),
                    distinct_hosts_summed_over_tables=sum(map(len, tables.values())),
                    unknown_tld_hosts=len(absent), tld_list_sha256=label_hash,
                    www_hosts=sum(h.startswith("www.") for h in hosts),
                    explicit_www_and_base_pairs=sum(h.startswith("www.") and h[4:] in hosts for h in hosts)),
                comparison=dict(shared_hosts=len(hosts & observed), field_only_hosts=len(hosts - observed),
                    html_only_hosts=len(observed - hosts), named_field_only_hosts=len(named - observed),
                    field_only_unknown_tld_hosts=len(absent - observed),
                    exact_urls_also_in_html=len(urls & explicit),
                    gross_host_count_change_percent=round(100*(len(hosts)-len(observed))/len(observed), 4)),
                per_site_capture_year_verified=False, edition_approval=None, baseline_delta=None, net_eed=None)


if __name__ == "__main__":
    print(json.dumps(replay(Path(os.environ["D140_GAO_HTML"])), sort_keys=True, indent=2))
