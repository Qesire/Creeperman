"""Cross-publication validation of native Netscape bookmark rules.

Freeze the verified receipt identities *before* looking at test predictions.
The caller retains that manifest and the returned report in its private audit
store. station_tick persists only audit decisions in the existing candidate DB.
Predictions are pure and run on both originals and generated controls.
Neither this module nor the predictor may register, publish, or award a row.
"""
from __future__ import annotations

from bisect import bisect_right
from collections import Counter
from datetime import datetime, timedelta, timezone
import hashlib
from html import unescape
from pathlib import Path
import re
import time
from urllib.parse import urlsplit

from .common import database, decode, digest, fingerprint, identifier, integer, require, seconds, wire

SCHEMA = "d141.bookmark-validation.v1"


def _seal(**data):
    return dict(data, digest=fingerprint(data))


def _verify(data):
    payload = dict(data)
    require(payload.pop("digest", None) == fingerprint(payload) and data["schema"] == SCHEMA,
            "changed validation receipt")


def _identity(proof):
    url = proof["url"]
    host = urlsplit(url).hostname
    require(host and urlsplit(url).scheme in ("https", "http"), "invalid publication URL")
    return dict(attempt_id=identifier(proof["attempt_id"]), provider=identifier(proof["provider"]),
                url=url, bytes=integer(proof["bytes"], 1), sha256=digest(proof["sha256"]))


def freeze(training, candidates, *, domain, release):
    """Split verified_page proofs. The caller supplies the station's PSL resolver.

    A publisher with a mirror under another name connects both groups. Group
    the entire connected component before assigning either side of the split.
    Never select a different representative after seeing a bad prediction.
    """
    sources, seen = [], set()
    for role, receipts in (("training", training), ("holdout", candidates)):
        for proof in receipts:
            item = _identity(proof)
            host = urlsplit(item["url"]).hostname
            publisher = domain(host)
            require(publisher and (host == publisher or host.endswith("." + publisher)),
                    "unknown publication domain")
            require(item["attempt_id"] not in seen, "repeated sampling receipt")
            seen.add(item["attempt_id"])
            item.update(publisher=publisher, role=role)
            sources.append(item)
    _partition(sources)
    return _seal(schema=SCHEMA, release=digest(release), samples=sources)


def _partition(sources):
    groups = {}

    def root(key):
        groups.setdefault(key, key)
        while key != groups[key]:
            groups[key] = groups[groups[key]]
            key = groups[key]
        return key

    for item in sources:
        groups[root("domain:" + item["publisher"])] = root(item["sha256"])
    used = {}
    for item in sources:
        if item["role"] == "outside_scope":
            continue
        group = root(item["sha256"])
        if group in used:
            item.update(role="excluded", reason="non_independent_publication", overlaps=used[group])
        else:
            used[group] = item["attempt_id"]


# This reader deliberately does not use HTMLParser, the candidate's selectors,
# the production URL extractor or its timestamp implementation.
_TOKEN = re.compile(
    r"""<!--.*?(?:-->|\Z)|<(script|style|textarea|template|noscript|title)\b[^>]*>.*?(?:</\1\s*>|\Z)"""
    r"""|<(!doctype|/?[a-z][a-z0-9:-]*)(\s(?:[^<>"']|"[^"]*"|'[^']*')*)?>""", re.I | re.S)
_ATTR = re.compile(r"""\s+([^\s=/>]+)(?:\s*=\s*("[^"]*"|'[^']*'|[^\s>]+))?""")
_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _attributes(raw):
    fields = {}
    for token in _ATTR.finditer(raw):
        name = token[1].casefold()
        if name in fields:
            return None
        value = token[2] or ""
        fields[name] = unescape(value[1:-1] if value.startswith(("'", '"')) else value)
    return fields


def _observation(fields):
    if not fields or fields.keys() & {"private", "onclick", "download", "hidden"}:
        return "ambiguous_or_nonpublic"
    value = fields.get("add_date", "")
    if not re.fullmatch("[0-9]{9,10}", value):
        return "missing_anchor_date"
    dt = _EPOCH + timedelta(seconds=int(value))
    if not 1996 <= dt.year <= 2001:
        return "outside_core"
    if (dt - timedelta(hours=12)).year != (dt + timedelta(hours=14)).year:
        return "timezone_boundary"
    modified = fields.get("last_modified") or "0"
    if modified != "0" and (not re.fullmatch("[0-9]{8,10}", modified)
                            or (_EPOCH + timedelta(seconds=int(modified))).year > dt.year):
        return "changed_or_unknown_address"
    href = fields.get("href", "")
    try:
        url = urlsplit(href)
        if (url.scheme in ("http", "https") and url.hostname and url.username is None
                and not re.search(r"[\s<>\\]", href)):
            return dt, url.hostname.removesuffix("."), href, value, fields.get("last_modified"), fields.get("last_visit")
    except ValueError:
        pass
    return "invalid_reference"


def _read(text):
    starts = [0] + [m.end() for m in re.finditer("\n", text)]
    anchors, rejected = {}, Counter()
    dt_end = None
    depth = 0
    native = False
    for tag in _TOKEN.finditer(text):
        name = (tag[2] or "").casefold()
        attrs = tag[3] or ""
        if name == "!doctype":
            native = attrs.strip().casefold() == "netscape-bookmark-file-1"
        elif name == "dl":
            depth += 1
        elif name == "/dl":
            depth = max(0, depth - 1)
        elif name == "a":
            if native and depth and dt_end is not None and not text[dt_end:tag.start()].strip():
                fact = _observation(_attributes(attrs))
                if isinstance(fact, str):
                    rejected[fact] += 1
                else:
                    line = bisect_right(starts, tag.start())
                    anchors[line, tag.start() - starts[line-1]] = fact
            else:
                rejected["outside_native_record"] += 1
        dt_end = tag.end() if name == "dt" else None
    return anchors, rejected


def _matches(row, proof, anchors):
    s, w = row["selector"], row["witness"]
    line, column = s["position"]
    if type(line) is not int or type(column) is not int or (line, column) not in anchors:
        return False
    dt, host, href, seconds, modified, visit = anchors[line, column]
    stamp = f"ADD_DATE={seconds} at {line}:{column} / {dt.isoformat()}"
    return (s["locator"] == "document" and w["source_url"] == proof["url"]
            and w["input_sha256"] == proof["sha256"] and s["reference"] == w["original_url"] == href
            and s["hostname"] == w["hostname"] == host and type(row["year"]) is int and row["year"] == dt.year
            and w["edition"] == dt.date().isoformat() and w["add_seconds"] == seconds
            and w["modified_seconds"] == modified and w["visit_seconds"] == visit
            and w["date_basis"].endswith(stamp))


def _control(text, change):
    """Keep folder dates intact. Only perturb the anchors' own attributes."""
    def mutate(token):
        if (token[2] or "").lower() != "a":
            return token[0]
        remove = "last_modified" if change else "add_date"
        attrs = _ATTR.sub(lambda a: "" if a[1].lower() == remove else a[0], token[3] or "")
        marker = ' LAST_MODIFIED="1500000000"' if change else ""
        return "<a" + marker + attrs + ">"
    return _TOKEN.sub(mutate, text)


def _audit(proof, raw, predict):
    require(isinstance(raw, bytes) and len(raw) == proof["bytes"]
            and hashlib.sha256(raw).hexdigest() == proof["sha256"], "changed publication")
    try:
        encoding, text = "utf8", raw.decode("utf8")
    except UnicodeDecodeError:
        encoding, text = "latin1", raw.decode("latin1")
    anchors, rejected = _read(text)
    rows = list(predict(proof["url"], raw))
    supported, failures = set(), []
    for row in rows:
        try:
            key = row["year"], row["selector"]["hostname"]
            if _matches(row, proof, anchors) and key not in supported:
                supported.add(key)
                continue
        except (TypeError, ValueError, KeyError, AttributeError):
            pass
        failures.append(fingerprint(row))
    negatives = []
    for change, name in enumerate(("no_anchor_date", "later_edit")):
        body = _control(text, change).encode(encoding)
        predicted = list(predict(proof["url"], body))
        negatives.append(dict(case=name, sha256=hashlib.sha256(body).hexdigest(),
                              proposed=len(predicted), selectors=fingerprint(predicted)))
    # These remaining literals include legitimate policy exclusions. They
    # measure the raw-to-proposal gap, not a known count of false negatives.
    raw_keys = {(v[0].year, v[1]) for v in anchors.values()}
    gap = sorted(raw_keys - supported)
    return dict(attempt_id=proof["attempt_id"], publisher=proof["publisher"],
                raw_keys=len(raw_keys), excluded=dict(rejected), supported=len(supported),
                unmatched_raw=len(gap), unmatched_digest=fingerprint(gap), proposed=len(rows),
                predictions=fingerprint(rows), failed_predictions=failures, synthetic_controls=negatives)


def evaluate(manifest, load, predict, *, previous=None):
    """load(attempt_id) returns (raw, verified_page proof); predict(url, raw) is pure.

    The result covers selector accuracy only. It does not prove publisher
    authority, full recall, prospective independence from prior exploration,
    eligibility for settlement or EED. Never publish this private manifest.
    """
    _verify(manifest)
    training = [r for r in manifest["samples"] if r["role"] == "training"]
    holdout = [r for r in manifest["samples"] if r["role"] == "holdout"]
    reports, reasons = [], set()
    if not training or not holdout:
        reasons.add("no_independent_split")
    for source in holdout if training else ():
        raw, proof = load(source["attempt_id"])
        require(all(source[k] == v for k,v in _identity(proof).items()), "foreign holdout receipt")
        result = _audit(source, raw, predict)
        reports.append(result)
        if not result["supported"]:
            reasons.add("no_supported_predictions")
        if result["failed_predictions"]:
            reasons.add("unreproduced_predictions")
        if any(n["proposed"] for n in result["synthetic_controls"]):
            reasons.add("failed_negative_controls")
    action = "hold" if reasons else "supported_subset"
    if previous is not None:
        _verify(previous)
        require(previous["manifest"] == manifest["digest"], "different validation split")
        if previous["action"] == "supported_subset" and previous["reports"] != reports:
            reasons.add("changed_observations_or_predictions")
            action = "withdraw"
    return _seal(schema=SCHEMA, manifest=manifest["digest"], release=manifest["release"],
                 action=action, reasons=sorted(reasons), reports=reports,
                 supersedes=previous["digest"] if previous is not None else None)


_DDL = """
CREATE TABLE IF NOT EXISTS validation_releases(
    epoch TEXT PRIMARY KEY, pin TEXT, activated REAL, training_sha TEXT, known INTEGER, fitted INTEGER);
CREATE TABLE IF NOT EXISTS validation_samples(
    epoch TEXT, attempt TEXT, publisher TEXT, sha TEXT, decision TEXT, detail BLOB, checked REAL,
    PRIMARY KEY(epoch,attempt));
"""


def _activation(home):
    raw = (home / "program.json").read_bytes()
    pin = hashlib.sha256(raw).hexdigest()
    # Installation is not activation. During startup the launcher may still
    # be waiting for systemd. Never manufacture a cutoff from now or mtime.
    active = None
    with (home / "station-releases.jsonl").open("rb") as journal:
        for line in journal:
            if line.endswith(b"\n"):
                event = decode(line)
                if event["event"] == "active":
                    active = event
    if not active or active["qualification"]["pin"] != pin:
        return None
    require(active["qualification"]["program"] == decode(raw), "unbound release journal")
    return pin, seconds(active["at"])


def _enroll(db, src, activation):
    # Enroll the pre-release inventory by immutable receipt identity, even if
    # an unadopted probe body has already expired. No old body is re-parsed.
    seen, future, fitted = [], [], set()
    for provider, key, task, rule in db.execute("""
            SELECT o.provider,r.sha,r.task,r.rule FROM rules r JOIN prospects p USING(url)
            JOIN origins o USING(domain) WHERE r.created<=? ORDER BY r.task""", (activation,)):
        seen.append(dict(publisher=provider, sha256=key, attempt_id=task, role="training"))
        if "dt/a[add_date]" in decode(rule).get("shapes", ()):
            fitted.add(key)
    for aid, provider, url_hash, sha, issued, paid in src.execute("""
            SELECT a.attempt_id,a.provider,a.url_sha256,r.sha256,a.issued,a.reported
            FROM discovery_attempts a JOIN discovery_responses r USING(attempt_id)
            WHERE a.provider GLOB 'directory-found-*' AND a.lane='pages' AND a.node_id='seeder'
            AND a.reason='directory_index_received' AND a.reported<a.expires ORDER BY a.reported,a.attempt_id"""):
        item = dict(publisher=provider, sha256=sha, attempt_id=aid)
        if paid <= activation:
            seen.append(dict(item, role="training"))
        else:
            future.append(dict(item, url_hash=url_hash, paid=paid, issued=issued, role="holdout"))
    return seen, future, len(fitted)


def _inspect(home, db, src, item, activation, predict):
    from . import directory_replay
    # provider is the registered hash of the PSL publication domain.
    matches = [(url, when, domain) for url, when, domain in db.execute("""
        SELECT p.url,p.at,p.domain FROM prospects p JOIN origins o USING(domain)
        WHERE o.provider=?""", (item["publisher"],)) if fingerprint(url) == item["url_hash"]]
    if not matches:
        return "unbound_source", {}
    url, when, domain = matches[0]
    require(item["publisher"] == "directory-found-" + fingerprint(domain)[:14], "different publisher")
    if min(when, item["issued"]) <= activation:
        return "old_card", {}
    path = home / "paid" / ("learned-" + item["url_hash"]) / "index.json"
    if not path.is_file():
        # The paid receipt can become visible just before the body is published.
        return ("deferred" if time.time() - item["paid"] < 600 else "missing_original"), {}
    raw, proof = directory_replay.verified_page(src, decode(path.read_bytes()))
    require(proof["url"] == url and proof["provider"] == item["publisher"]
            and proof["attempt_id"] == item["attempt_id"] and proof["sha256"] == item["sha256"],
            "foreign paid sample")
    if not re.search(rb"(?i)<!DOCTYPE\s+NETSCAPE-Bookmark-file-1\s*>", raw):
        return "outside_scope", {}
    result = _audit(dict(proof, publisher=domain), raw, predict)
    if result["failed_predictions"] or any(n["proposed"] for n in result["synthetic_controls"]):
        action = "withdraw"
    elif result["supported"]:
        action = "supported_subset"
    else:
        action = "hold"
    # Keep the failure list reproducible from the input and predictor pin
    # without storing a second evidence ledger.
    failed = result.pop("failed_predictions")
    result.update(failed_count=len(failed), failures_sha=fingerprint(failed))
    return action, result


def station_tick(home, *, frontier="state/frontier/frontier.sqlite", limit=3, wall_seconds=4.0):
    """Single station owner. Bound the number of new bodies and time between bodies.

    No source fetch, service mutation, approval or ledger write. The enrollment
    is deterministic under restarts. A later mirror can retract an apparent
    independent hit, without overwriting its prior decision.
    """
    from . import directory_pattern, portal
    home = Path(home)
    deadline = time.monotonic() + seconds(wall_seconds)
    integer(limit, 1)
    active = _activation(home)
    if not active:
        return dict(action="waiting_for_activation")
    pin, at = active
    epoch = fingerprint([pin, at])
    path = home / "candidates.sqlite"
    require(path.is_file(), "missing candidate database")
    with database(path, schema=_DDL) as db, portal.readonly(frontier) as src:
        known, future, fitted = _enroll(db, src, at)
        baseline = fingerprint(known)
        db.execute("INSERT OR IGNORE INTO validation_releases VALUES(?,?,?,?,?,?)",
                   (epoch, pin, at, baseline, len(known), fitted))
        actual = db.execute("SELECT training_sha FROM validation_releases WHERE epoch=?", (epoch,)).fetchone()
        require(actual[0] == baseline, "changed validation baseline")
        records = {aid:(decision, detail) for aid,decision,detail in db.execute(
            "SELECT attempt,decision,detail FROM validation_samples WHERE epoch=?", (epoch,))}
    changed = 0
    for item in future:
        if records.get(item["attempt_id"], (None,))[0] == "outside_scope":
            item["role"] = "outside_scope"
    _partition(known + future)
    for item in future:
        if changed >= limit or time.monotonic() >= deadline:
            break
        aid = item["attempt_id"]
        prior = records.get(aid)
        if prior and (item["role"] != "excluded" or prior[0] in ("excluded","withdraw")):
            continue
        if item["role"] == "excluded":
            decision = "excluded"
            detail = dict(overlaps=item["overlaps"], reason=item["reason"])
            if prior:
                detail["previous"] = decode(prior[1])
        else:
            try:
                with database(path) as db, portal.readonly(frontier) as src:
                    decision, detail = _inspect(home, db, src, item, at,
                        lambda url, raw: directory_pattern.derive(url, raw)[1])
            except (ValueError, KeyError, TypeError, UnicodeError) as exc:
                decision, detail = "hold", dict(reason="invalid_sample", error=type(exc).__name__)
            if decision == "deferred":
                break
        payload = wire(_seal(schema=SCHEMA, epoch=epoch, attempt=aid, decision=decision, detail=detail))
        with database(path, write=True) as db:
            db.execute("INSERT OR REPLACE INTO validation_samples VALUES(?,?,?,?,?,?,?)",
                       (epoch, aid, item["publisher"], item["sha256"], decision, payload, time.time()))
        records[aid] = decision, payload
        changed += 1
        if decision == "outside_scope" and any(r.get("overlaps") == aid for r in future):
            break  # Resplit before considering later publications on this domain.
    counts = Counter(status for status,_ in records.values())
    action = ("withdraw" if counts["withdraw"] else "supported_subset" if
              fitted and counts["supported_subset"] and not counts["hold"] else "hold")
    return dict(epoch=epoch, pin=pin, activated=at, training_sha=baseline, fitted=fitted, counts=dict(counts),
                action=action, changed=changed, pending=len(future)-len(records))
