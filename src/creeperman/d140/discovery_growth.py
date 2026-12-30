"""Build narrow, repeatable discovery questions from retained public finding aids.

No network, queue, raw documents or accounting live here. A proposed search
asks about an actual named collection and one kind of derivative. A year in
a catalogue title is a routing hint only. The Pages owner still checks robots
and the ordinary intake path still decides whether a file can be consumed.
"""
from __future__ import annotations

import json
import re
from collections import Counter
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.parse import urlsplit

from .. import source_archive95, source_frontier, source_pages, source_query_planner
from ..source_network import public_url
from .common import digest, fingerprint, require, sha

SCHEMA = "d140.discovery-growth.v1"
SURVEY = "d140.growth-survey.v1"
HOSTS = ("archive95.net", "lab.kb.nl", "netpreserve.org", "webarchiv.cz", "zenodo.org")
ENGINES = {"datacite": "api.datacite.org", "zenodo": "zenodo.org"}
# These are retrieval questions, not eligibility rules for websites.
DERIVATIVES = {
    "link-graph": ("link graph", "web graph", "hyperlink network", "outlinks"),
    "crawl-index": ("CDXJ", "crawl index", "capture index", "crawl log"),
    "site-directory": ("website directory", "seed list", "URL list", "host list"),
}
_DATES = "(1996 OR 1997 OR 1998 OR 1999 OR 2000 OR 2001)"
_ARCHIVE = re.compile(r"\b((?:[A-Z][a-zA-Z\u00c0-\u024f-]+|[A-Z]{2,}) Web Archive)\b")
_EDITION = re.compile(r"^/sources/([a-z0-9][a-z0-9-]*)/list/?$")
_ID = re.compile(r"^/(?:records?/|doi/10\.5281/zenodo\.)(\d{1,16})/?$")
_BAD_TITLE = re.compile(r"(?i)https?://|[@<>]|(?:\d+\.){3}\d+|[a-f0-9]{40,}|\b(?:password|secret|token|WARC|ARC)\b")


def seen_key(provider, action, key):
    """Cursor, retry and revisit are never new search questions."""
    return fingerprint([provider, action, " ".join(key.split()).casefold()])


def public_link(value):
    """Only observed, unparameterized public paths on the configured domain set."""
    if not isinstance(value, str) or len(value) > 340 or not re.fullmatch(
            r"https://[a-z0-9.]+/[A-Za-z0-9_.~/-]*", value):
        return None
    if (urlsplit(value).netloc not in HOSTS or source_pages.page_url(value) != value
            or re.search(r"(?i)(?:\d+\.){3}\d+|token|signature|credential|[a-z0-9]{40,}", value)):
        return None
    return value


def identity(url):
    # Only coalesce known aliases. Arbitrary paths can be case-sensitive.
    p = urlsplit(url)
    if p.netloc == "zenodo.org" and (m := _ID.fullmatch(p.path)):
        return "zenodo:" + m[1]
    if p.netloc == "netpreserve.org" and p.path.rstrip("/").lower() == "/projects/linkgate":
        return "netpreserve.org/projects/linkgate"
    return url.rstrip("/")


def archive95_coverage(root):
    """Return already-retained mapping IDs, without loading the lists/URLs or a tarball."""
    root = Path(root)
    sources = json.loads((root / "sources.json").read_bytes())
    result = {}
    for slug in sorted(sources):
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]*", slug):
            continue
        path = root / "archives" / (slug + ".json")
        if path.is_file() and path.stat().st_size > 2:
            result["https://archive95.net/sources/" + slug + "/list"] = sha(path)
    return result


def _profile(url, parent, pending):
    """An observed new object, never an invented path or a whole-site wildcard."""
    p, q = urlsplit(url), urlsplit(parent)
    path, origin = p.path.rstrip("/"), q.path.rstrip("/")
    if p.netloc != q.netloc:
        return None
    if p.netloc == "archive95.net":
        if _EDITION.fullmatch(path) and origin == path[:-5] and parent in pending:
            if any(1996 <= y <= 2001 for _, _, years, _ in pending[parent] for y in years):
                return "edition-list", 76
    if p.netloc == "lab.kb.nl" and origin.startswith("/dataset/web-collection-"):
        if re.fullmatch(r"/sites/default/files/documenten/[\w.-]*euronet[\w.-]*\.csv", path, re.I):
            return "euronet-register", 100
        if re.fullmatch(r"/dataset/web-collection-[a-z0-9-]+", path):
            return "web-collection", 77
        if re.fullmatch(r"/taxonomy/term/\d+", path) and url in pending:
            return "web-collection-taxonomy", 52
    if p.netloc == "netpreserve.org" and origin.startswith("/projects/"):
        if path.lower() == "/projects/linkgate":
            return "link-graph", 92
        if path == "/projects/collaborative-collections":
            return "collaborative-collections", 70
    if p.netloc == "webarchiv.cz" and origin.startswith("/en/topic-collections"):
        if path == origin + "/urls.csv" and re.fullmatch(r"/en/topic-collections/[\w-]+", origin):
            return "topic-site-list", 95
        if path == "/en/topic-collections":
            return "topic-index", 81
        if origin == "/en/topic-collections" and re.fullmatch(r"/en/topic-collections/[\w-]+", path):
            return "topic-collection", 73
    return None


def _question(provider, anchor, kind, historical):
    # Native quoted phrases and fields only. This does not filter publication
    # date, which would exclude newly published historical research datasets.
    literal = source_query_planner.query_for(provider, anchor)
    require(literal is not None, "unrepresentable collection title")
    words = " OR ".join(json.dumps(s) for s in DERIVATIVES[kind])
    terms = ("(titles.title:(" + words + ") OR subjects.subject:(" + words + "))"
             if provider == "datacite" else "(" + words + ")")
    return literal + " AND " + terms + ("" if historical else " AND " + _DATES)


def _anchors(url, title, years):
    """Generate questions for derivatives, never requests for a WARC or a backup."""
    p = urlsplit(url)
    if _BAD_TITLE.search(title):
        return
    if p.netloc == "zenodo.org" and _ID.fullmatch(p.path):
        for match in _ARCHIVE.finditer(title):
            name = match[1]
            if name not in {"The Web Archive", "A Web Archive"}:
                yield name, ("link-graph", "crawl-index"), bool(years)
    elif p.netloc == "archive95.net" and source_archive95.DETAIL.fullmatch(p.path):
        # The old inventory has the direct host mapping. A separately
        # published linkage derivative is a different, narrowly named object.
        if years and re.fullmatch(r"[A-Za-z0-9 -]{3,65} Archived Pages", title):
            yield title, ("link-graph",), True
    elif p.netloc == "lab.kb.nl" and p.path.startswith("/dataset/web-collection-"):
        if "-euronet-internet-" in p.path:
            yield "Euronet", ("site-directory", "link-graph"), False
    elif p.netloc == "netpreserve.org" and p.path.rstrip("/").lower() == "/projects/linkgate":
        yield "LinkGate", ("link-graph",), False


def _reviewed_signals(feedback):
    """Accept only operator-side settled signals as a sorting tie breaker.

    Multiple receipts for a family do not multiply the vote. Metadata, raw
    parser counts, exploratory hints and B-only figures never contribute.
    """
    result = set()
    for row in feedback:
        try:
            digest(row["settlement"])
            value = Decimal(str(row["net_eed"]))
            if (type(row["new_count"]) is int and row["new_count"] > 0
                    and value.is_finite() and value > 0 and row.get("trial")
                    and public_link(row["source_url"])):
                result.add(identity(row["source_url"]))
        except (KeyError, ValueError, InvalidOperation):
            continue
    return result


def plan(snapshot, *, seeds, scopes, providers, routes, retained=(), consumed=(), feedback=()):
    """Compile a deterministic review plan. Only the native owners can admit it."""
    require(snapshot["schema"] == SURVEY and not snapshot.get("omitted"), "incomplete discovery survey")
    require(seeds["schema"] == source_frontier.SCHEMA and scopes["schema"] == source_pages.SCHEMA,
            "wrong native configuration")
    providers = set(providers)
    seen = set(snapshot["seen"])
    seen.update(seen_key(s["provider"], s.get("action", "search"), s["key"]) for s in seeds["seeds"])
    seed_pages = {identity(u) for s in scopes["scopes"] for u in s["seeds"]}
    visited = {identity(u) for u, _, _ in snapshot["pages"]}
    parsed = {u for u, _, state in snapshot["pages"] if state in {"parsed", "reused_local"} and public_link(u)}
    covered = {identity(u) for u in retained}
    ignored = {identity(u) for u in consumed}
    refused = {identity(u) for u, allowed in snapshot["robots"] if allowed is not True}
    pending, diagnostics = {}, Counter()
    for url, kind, state, title, years, proof in snapshot["candidates"]:
        if not public_link(url):
            continue
        if state != "pending":
            ignored.add(identity(url))
        elif proof and kind in {"catalog_record", "directory_page", "collection_listing", "archive_index",
                               "source_file", "archive_derivative"}:
            pending.setdefault(url, []).append((kind, title, years, digest(proof)))
    settled = _reviewed_signals(feedback)
    positive = set(settled)
    pages, files, queries = {}, {}, {}
    # A pending exact spelling is preferred over an unclassified alias.
    for url, parent, _, _, proof in sorted(snapshot["links"], key=lambda r: (r[0] not in pending, r[0], r[1])):
        if not public_link(url) or parent not in parsed or not public_link(parent):
            diagnostics["unverified_link"] += 1
            continue
        k = identity(url)
        if k in settled:
            # A settled linked file can support a different question on
            # this exact parent. Never borrow successes from a whole host.
            positive.add(identity(parent))
            diagnostics["already_settled"] += 1
            continue
        if k in refused or identity(parent) in refused:
            diagnostics["robots_denied"] += 1
            continue
        if k in ignored or identity(parent) in ignored or k in visited or k in seed_pages:
            diagnostics["known_page_or_disposition"] += 1
            continue
        if k in covered:
            diagnostics["retained_locally"] += 1
            continue
        if k in pages or k in files:
            diagnostics["alias"] += 1
            continue
        host = urlsplit(url).netloc
        profile = _profile(url, parent, pending)
        if (not profile or host not in routes or not routes[host].get("provider")
                or routes[host].get("transport", "https") != "https"):
            diagnostics["outside_profile_or_route"] += 1
            continue
        kind, priority = profile
        fact = dict(url=url, parent=parent, proof=digest(proof), group=kind,
                    family="growth-" + routes[host]["provider"] + "-" + kind, priority=priority,
                    prior_settled=identity(parent) in positive, provider=routes[host]["provider"])
        if url.endswith(".csv"):
            files[k] = dict(fact, action="native_intake" if url in pending else "source_witness_required")
        else:
            in_scope = any(source_pages.in_scope(url, sc) for sc in scopes["scopes"])
            pages[k] = dict(fact, requires_exact_path=not in_scope)

    # Keep title, date and locator together. Each operation is still unique.
    # Prefer a dated witness for the same question, independent of row order.
    questions = set()
    records = ((url, item) for url in sorted(pending)
               for item in sorted(pending[url], key=lambda x: (not x[2], x[3])))
    for url, (obj_kind, title, years, proof) in records:
        if identity(url) in refused | ignored or urlsplit(url).netloc not in routes:
            diagnostics["inactive_subject"] += 1
            continue
        if obj_kind not in {"catalog_record", "collection_listing", "directory_page"}:
            continue
        if (rid := _ID.fullmatch(urlsplit(url).path)) and urlsplit(url).netloc == "zenodo.org":
            if seen_key("zenodo", "detail", rid[1]) in seen:
                diagnostics["already_issued_record_detail"] += 1
            else:
                # The existing gap planner owns unresolved DOI and record-ID
                # lookups. Do not launch a peer search before their results.
                diagnostics["await_native_detail"] += 1
                continue
        for subject, derivatives, historical in _anchors(url, title, years):
            key = identity(url), subject.casefold()
            if key in questions:
                continue
            questions.add(key)
            if identity(url) in positive:
                # A new, accepted observation opens sibling evidence types
                # under the same name. The history check still owns identity.
                derivatives = tuple(DERIVATIVES)
            for group in derivatives:
                for provider, host in ENGINES.items():
                    if (provider not in providers or routes.get(host, {}).get("provider") != provider
                            or routes[host].get("transport", "https") != "https"):
                        continue
                    query = _question(provider, subject, group, historical)
                    op = seen_key(provider, "search", query)
                    if op in seen or op in queries:
                        diagnostics["duplicate_catalog_operation"] += 1
                        continue
                    task = source_frontier.spec(provider, "search", query)
                    endpoint = source_frontier.endpoint(task)
                    require(urlsplit(endpoint).netloc == host and public_url(endpoint) == endpoint, "bad endpoint")
                    family = "growth-" + group + "-" + fingerprint(subject.casefold())[:12]
                    queries[op] = dict(group=group, subject=subject, family=family, provider=provider,
                                       parent=url, proof=proof, prior_settled=identity(url) in positive,
                                       priority=88 if group == "link-graph" else 80, operation=op,
                                       task=task, endpoint=endpoint)
    def ordered(rows):
        return sorted(rows.values(), key=lambda x: (-x["priority"], -int(x["prior_settled"]),
                                                     x["family"], x.get("url", x.get("operation"))))

    result = dict(schema=SCHEMA, catalog=ordered(queries), pages=ordered(pages), files=ordered(files),
                  diagnostics=dict(diagnostics), configuration=fingerprint([seeds, scopes]),
                  source=fingerprint(snapshot), accounting="discovery_only")
    return {**result, "id": fingerprint(result)}


def overlay(proposal, *, seeds, scopes, exact_paths=False):
    """Render native seed and scope configs incorporating only selected additions.

    Pass exact_paths=True for all specific observed paths or a set of approved
    URLs. Existing scope and search families remain intact. Metadata adds no
    acquisition or settlement grant. Never install an untrusted worker plan.
    """
    require(proposal["schema"] == SCHEMA and proposal["configuration"] == fingerprint([seeds, scopes])
            and proposal["id"] == fingerprint({k: v for k, v in proposal.items() if k != "id"}),
            "changed discovery plan or base configuration")
    additions, extra = [], []
    for row in proposal["catalog"]:
        task = row["task"]
        require(task == source_frontier.spec(**task) and task["provider"] in ENGINES and task["action"] == "search"
                and task["page"] == 1 and row["endpoint"] == source_frontier.endpoint(task), "invalid search")
        additions.append(dict(family=row["family"], provider=task["provider"], key=task["key"], one_shot=True))
    for row in proposal["pages"]:
        url = row["url"]
        if row["requires_exact_path"] and exact_paths is not True and url not in (exact_paths or ()):
            continue
        require(public_link(url) == url, "unverified page")
        parsed = urlsplit(url)
        scope = dict(mode="observed-source", observed_url=url, observed_parent=row["parent"],
                     host=parsed.netloc, paths=[parsed.path], seeds=[url], allow_query=False,
                     family=row["family"], allow_pagination=False)
        source_pages.validate_scope(scope)
        extra.append(scope)
    return dict(seeds={**seeds, "seeds": [*seeds["seeds"], *additions]},
                scopes={**scopes, "scopes": [*scopes["scopes"], *extra]},
                added_seeds=additions, added_scopes=extra)
