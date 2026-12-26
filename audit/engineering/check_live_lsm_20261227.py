"""Offline-only replay of the December 2001 ibiblio LSM volume.

D140_LIVE_LSM=/private/capture PYTHONPATH=src python audit/engineering/check_live_lsm_20261227.py
The input directory contains the three bodies below plus <role>.headers and
<role>.measurement.json from curl. Never emit the private headers, selectors
or rows. These are independent checks, with no task submission or settlement.
"""
from collections import Counter
import gzip
import hashlib
from http.client import parse_headers
from io import BytesIO
import json
import os
from pathlib import Path

from creeperman import source_execution
from creeperman.d140 import acquire, directory_bot, document, lsm_directory as lsm, native, protocol
from creeperman.d140.common import fingerprint, require
from creeperman.source_review import directory_entry_selector


NAME = "LSM.2001-12-01.gz"
URL = lsm.ARCHIVE + NAME
INPUTS = {
    "robots": ("robots.txt", "https://www.ibiblio.org/robots.txt",
               "73da0fc63a33f74b9c1a336b2bbee540c86dcd7539a8116e499823ada826ba6f"),
    "catalog": ("catalog.html", lsm.ARCHIVE,
                "d3ffd64d58fff089d2f39df5e343e3da9086af8a785fa6f9edb39682179560c1"),
    "volume": (NAME, URL, "2431b373204f8a5aedf2100652f60a3e0ec635506638a09a9a3e4cd030c4191d"),
}


def capture(root):
    costs, responses = {}, {}
    for role, (filename, url, digest) in INPUTS.items():
        raw = (root / filename).read_bytes()
        require(hashlib.sha256(raw).hexdigest() == digest, "different retained body")
        record = json.loads((root / (role + ".measurement.json")).read_bytes())
        headers = (root / (role + ".headers")).read_bytes()
        # curl also recorded a proxy CONNECT response. Replay only the final response.
        status, lines = headers.rstrip().split(b"\r\n\r\n")[-1].split(b"\r\n", 1)
        fields = parse_headers(BytesIO(lines))
        code = int(status.split()[1])
        require(record["method"] == "GET" and record["exitcode"] == record["num_redirects"] == 0
                and record["url_effective"] == url and code == record["response_code"] == 200
                and len(raw) == record["size_download"] == int(fields["Content-Length"])
                and 0 < record["time_starttransfer"] <= record["time_total"] < 60, "different HTTP capture")
        costs[role] = dict(status=code, bytes=len(raw), sha256=digest,
                           headers_sha256=hashlib.sha256(headers).hexdigest(),
                           first_byte_s=record["time_starttransfer"], total_s=record["time_total"])
        responses[url] = (code, fields, raw)
    return costs, responses


def bare_input(source):
    """Test a pinned original without granting or inferring an operator purpose."""
    result = {}
    for transport in ("retained", "https"):
        try:
            protocol.admitted(source, provider="ibiblio", contract="retained-lsm-v1",
                              data_kind="recorded", transport=transport)
        except ValueError as exc:
            require(str(exc) == "original not admitted for full consumption: original_purpose_unresolved",
                    "different admission result")
            result[transport] = "original_purpose_unresolved"
        else:
            raise ValueError("unexpected admission of an unscoped source")
    return result


def transport_probe(responses):
    """Exercise the HTTPS reader independently in memory, with no socket or durable lease."""
    class Response(BytesIO):
        def getheaders(self):
            return self.fields.items()

    def local(url, agent, timeout):
        code, fields, raw = responses[url]
        response = Response(raw)
        response.status, response.fields = code, fields
        return response

    require(responses[URL][1]["Content-Encoding"] == "x-gzip", "different transfer representation")
    cost = dict(requests=0, bytes=0, unknown=False)
    limit = len(responses[URL][2])
    robots_bytes = len(responses[INPUTS["robots"][1]][2])
    budget = dict(source_url=URL, requests_max=2, bytes_max=limit + robots_bytes, expires_at=120, interval_s=0)
    now = 0

    def advance(seconds):
        nonlocal now
        now += seconds

    reader = acquire.Acquisition({"grant": budget}, cost, lambda _: None, agent="Creeperman-D140",
                                 timeout=10, clock=lambda: now, sleep=advance, opener=local)
    out = BytesIO()
    try:
        reader.read(URL, out, limit, exact=True)
    except acquire.Stop as exc:
        require((exc.outcome, exc.reason) == ("blocked", "unexpected_encoding")
                and cost["requests"] == 2 and cost["bytes"] == robots_bytes and out.tell() == 0
                and now == cost["interval_s"] == 2,
                "different transport result")
        return dict(content_encoding="x-gzip", outcome=exc.outcome, reason=exc.reason,
                    volume_bytes_written=out.tell(), robots_delay_s=cost["interval_s"])
    raise ValueError("unexpected transport success")


def observations(rows):
    seen = Counter()
    for row in rows:
        require(not row["year_evidence_for_target"] and row["observed_year"] is None,
                "parser assigned a target year")
        seen[fingerprint(directory_entry_selector(row))] += 1
    return seen


def coverage(decisions, seen):
    counts = Counter()
    keys, missing = set(), set()
    for d in decisions:
        n = seen[fingerprint(d["selector"])]
        counts[n] += 1
        if n == 1:
            keys.add((d["selector"]["hostname"], d["year"]))
        elif n == 0:
            missing.add(d["witness"]["url_offset"])
    return dict(undated_observations=sum(seen.values()), matches_per_decision=dict(counts),
                distinct_hosts=len({host for host, _ in keys}), exact_host_years=len(keys),
                by_year=dict(Counter(year for _, year in keys))), keys, missing


def replay(root):
    http, responses = capture(root)
    ref = {k: http["volume"][k] for k in ("bytes", "sha256")}
    volume = root / NAME
    source = dict(source_id="ibiblio-lsm-2001-12-01", origin_family="ibiblio", source_url=URL,
                  format="text", charset="iso-8859-1", input=ref)
    admission = bare_input(source)
    transport = transport_probe(responses)
    # Inspect the private local original separately from both gates.
    probe = dict(source, acquisition={"checksums": {"sha256": ref["sha256"]}},
                 options={"charset": source["charset"]})
    verified, _, _, compressed = document._verify(volume, probe, lambda *_: None)
    require(verified == ref and compressed, "different retained verification")
    with gzip.open(volume, "rb") as stream:
        body = stream.read(native.MAX_OBJECT + 1)
    require(len(body) <= native.MAX_OBJECT, "oversize gzip member")
    counts = {}
    decisions = list(lsm.read_site_decisions(
        volume, root / "catalog.html", url=URL, original=ref, catalog_sha256=http["catalog"]["sha256"],
        expanded=len(body), counts=counts))
    for d in decisions:
        w = d["witness"]
        require(w["catalog_date"] == "2001-12-01" and w["input_sha256"] == ref["sha256"]
                and d["selector"]["position"] == ["character", w["url_offset"]]
                and d["selector"]["reference"] == w["original_url"] and int(w["edition"][:4]) == d["year"]
                and hashlib.sha256(body[w["start"]:w["end"]]).hexdigest() == w["entry_sha256"]
                and body.startswith(w["original_url"].encode("latin1"), w["url_offset"], w["end"])
                and w["start"] <= w["url_offset"] and w["start"] <= w["date_field_offset"] < w["end"],
                "invalid entry witness")
    manifest, encoded = source_execution.parse_bytes(dict(source, schema=source_execution.SCHEMA), responses[URL][2])
    require(manifest["input"] == ref and manifest["compression"] == "gzip", "different parser input")
    rows = [json.loads(line) for line in encoded.splitlines()]
    seen = observations(r["record"] for r in rows if r["record_type"] == "observation")
    ambiguous = {r["record"]["position"][1] for r in rows if r["record_type"] == "rejection"
                 and r["record"].get("extraction", {}).get("status") == "ambiguous"}
    generic, prior, missing = coverage(decisions, seen)
    generic["unmatched_offsets_rejected_as_ambiguous"] = len(ambiguous & missing)
    specialized, fresh, _ = coverage(decisions, observations(lsm.site_observations(body, source_url=URL)))
    require(decisions and specialized["matches_per_decision"] == {1: len(decisions)} and prior <= fresh,
            "changed selector coverage")
    return dict(schema="d140.live-lsm-audit.v1", status="diagnostic_only", http=http,
                total_bytes=sum(v["bytes"] for v in http.values()),
                total_request_s=round(sum(v["total_s"] for v in http.values()), 6),
                bare_input=admission, offline_transport_probe=transport,
                expanded_bytes=len(body), expanded_sha256=hashlib.sha256(body).hexdigest(),
                recipe=lsm.SITE_RECIPE, implementation=directory_bot.implementation(lsm.SITE_RECIPE),
                counts=counts, witnessed_blocks=len({d["witness"]["start"] for d in decisions}),
                date_precision=dict(Counter(d["witness"]["date_precision"] for d in decisions)),
                generic_text=generic, site_observations=specialized, site_only_host_years=len(fresh - prior),
                approval=None, baseline_delta=None, net_eed=None)


if __name__ == "__main__":
    print(json.dumps(replay(Path(os.environ["D140_LIVE_LSM"])), sort_keys=True, indent=2))
