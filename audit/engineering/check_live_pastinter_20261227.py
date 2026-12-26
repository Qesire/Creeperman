"""Offline verification of captured Pastinter searches, including rejected searches.

D140_LIVE_PRINT points at a private observation root. Run with PYTHONPATH=src:scripts.
The application has no network grant. Only title/ISBN-checked rows are submitted
as local retained inputs in a temporary recorded Frontier. No A, B or awards.
"""
from collections import Counter
import json
import os
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from lxml import html

from audit_publisher_directories import catalog_crosscheck, crosscheck, text
from creeperman import source_review, source_semantics
from creeperman.d140 import evidence, material_routes, publisher_discovery as d, publisher_directories as pd
from creeperman.d140.common import DEFAULT_LIMITS, MIB, fingerprint, require
from creeperman.d140.frontier import Frontier
from creeperman.d140.inbox import Inbox
from creeperman.d140.outbox import Outbox
from creeperman.d140.worker import Worker


def run(work, pages):
    inputs = work / "inputs"
    inputs.mkdir()
    policy = dict(interval_s=2, window_seconds=3600, requests=1, bytes=MIB, hosts=["dir.pastinter.net"])
    central = Frontier(work / "frontier", consumer_id="pc", data_kind="recorded",
                       workers={"w": ["html"]}, providers={"print": policy})
    outbox = Outbox(work / "outbox", "w", "recorded", soft=10*MIB, hard=15*MIB, reserve=0)
    worker = Worker(outbox, central, inputs=inputs)
    inbox = Inbox(work / "inbox", "pc", "recorded", disk_reserve=0, backlog_bytes=30*MIB)
    for ref, raw, entries in pages:
        if not entries:
            continue
        url = ref["url"]
        # Describe only the content of these reprinted listings. Neither the
        # page fetch date nor this scheduling annotation gives a row its year.
        basis = {e["witness"]["date_basis"] for e in entries}
        meta = source_semantics.describe(dict(
            kind="file_descriptor", identity=url, url=url,
            metadata_locator="pastinter-v1:" + fingerprint(sorted(basis)),
            temporalCoverage=sorted({str(e["year"]) for e in entries})))
        task = dict(source_id="pastinter-page-" + ref["sha256"][:24], source_url=url,
                    source_role="original", format="html", origin_family="pastinter",
                    source_semantics=meta, input={k: ref[k] for k in ("sha256", "bytes")})
        (inputs / ref["sha256"]).write_bytes(raw)
        options = dict(transport="retained", provider="print", contract="reviewed-object-v1",
                       output_max_bytes=4*MIB)
        require(central.enqueue(task, **options)["state"] == "READY", "admission")
        done = worker.tick()
        require(done["state"] == "complete" and not done["cost"]["requests"], "retained transfer")
        item, = central.list_pending("pc")["batches"]
        manifest = item["manifest"]
        pulled = inbox.pull(central, {"w": outbox})
        require(pulled["acked"] == 1 and not pulled["errors"], "ack")
        rows = list(evidence.records(inbox.file(manifest["batch_id"]), item["task"], manifest, DEFAULT_LIMITS))
        matches = Counter(source_review._directory_entry_key(row["record"]) for row in rows
                          if row["record_type"] == "observation" and row["record"]["kind"] == "html_reference"
                          and (row["record"].get("extraction") or {}).get("status", "accepted") == "accepted")
        hits = sum(matches[source_review._entry_selector_key(e["selector"])] == 1 for e in entries)
        require(hits == len(entries), "unmatched selector")
        yield dict(rows=len(rows), hits=hits)


PLAIN = ["中学", "免费空间", "同学录", "开发区", "校友", "校园网"]
QUOTED = ['"中学"', '"同学录"', '"校友"']
DOTTED = ["163.net", "yeah.net"]
REFINED = ["校友会", "经济技术开发区", "163", "yeah"]
TERMS = PLAIN + REFINED + QUOTED + DOTTED
CAPTURE = "43be945583f46a5a3cc1f58a1d6368e14e79fc221ac6a857e3d1e578c7b67bc4"
# Compare service behavior for duplicate results. Never alter a document used for evidence.
FOOTER = re.compile(rb"Page generated at: [0-9-]{10} [0-9:]{8}")


def diagnostics(failures, load):
    require({x["term"] for x in failures} == set(QUOTED + DOTTED), "unexpected search mismatch")
    results = {}
    for task in failures:
        term = task["term"]
        raw = load("print", task["url"])
        page = pd._Page(raw)
        normalized = term.replace('"', '').replace('.', '')
        require(page.title() == f"Search Results for {normalized} - pastinter.net directory"
                and task["reason"] == "different result page", "unexpected title")
        if term in QUOTED:
            prior = load("print", d.query(normalized, "zh"))
            require(raw != prior and FOOTER.subn(b"", raw) == FOOTER.subn(b"", prior)
                    and len(FOOTER.findall(raw)) == 1, "different search results")
            results[term] = "duplicate_except_generation_time"
        else:
            require(any(page.text(t) == "Page 1 of 0 (0 results)" for t in page.find("span")),
                    "unexpected normalized results")
            results[term] = "zero_results_for_dotless_term"
    return results


def summary(root):
    load = d.retained(root)
    captured = {}
    for path in (root / "print").glob("*.json"):
        r = json.loads(path.read_bytes())
        url = r["url"]
        require(path.stem == fingerprint(url) and r["code"] == 200 and 0 < r["seconds"] < 31
                and load("print", url) is not None, "bad HTTP receipt")
        captured[url] = r
    require(fingerprint(captured) == CAPTURE, "different observation set")
    plan = d.partitions({"zh": TERMS}, ())
    state = d.discover(plan, load)
    rejected = diagnostics(state["problems"], load)
    raw = load("print", pd.PRINT + "/books")
    library = pd.books(pd.PRINT + "/books", raw)
    catalog_crosscheck(raw, library)
    wanted = {p["url"]: p for p in state["pages"].values() if p["kind"] == "search"}
    pages, editions, detail_ids = [], set(), set()
    keys, hosts, years, totals = set(), set(), Counter(), Counter()
    domains = ["163.net", "yeah.net", "go.163.com"]
    groups = {base: set() for base in domains}
    stats = []
    for _, ref, raw in sorted(d.retained_inputs(root, state), key=lambda row: row[0]):
        url = ref["url"]
        require(material_routes.identify(ref) == ("review_required", ("pastinter-v1",)), "route mismatch")
        entries = pd.entries(url, raw, catalog=library)
        crosscheck(raw, url, entries, {})
        pages.append((ref, raw, entries))
        current = {(e["selector"]["hostname"], e["year"]) for e in entries}
        term = None
        row = dict(kind="detail", entries=len(entries), unique_keys=len(current),
                   first_in_sample=len(current - keys), seconds=captured[url]["seconds"])
        if url in wanted:
            task = wanted[url]
            term = task["term"]
            cells = html.fromstring(raw.decode()).xpath('//td[span[@class="url"]]')
            require(len(cells) == len(task["data"]["ids"]), "DOM count mismatch")
            row.update(kind="search", term=term, number=task["number"], results=task["data"]["results"],
                       visible=len(cells), literal_hits=sum(term in text(cell) for cell in cells))
            totals.update(visible=len(cells), literal_hits=row["literal_hits"])
        if term in ("163", "yeah"):
            if term == "163":
                detail_ids.update(task["data"]["ids"])
                for e in entries:
                    name = e["selector"]["hostname"]
                    if name.endswith(".163.net") and name != "www.163.net":
                        editions.add((name, e["year"], e["witness"]["book"]["publication"]))
            for suffix, pool in groups.items():
                target = {(name, y) for name, y in current if name.endswith("." + suffix)}
                if suffix == term + ".net":
                    row["new_non_www_suffix_keys"] = sum(name != "www." + suffix for name, _ in target - pool)
                pool.update(target)
        years.update(y for _, y in current - keys)
        hosts.update(h for h, _ in current)
        keys.update(current)
        stats.append(row)
    require(len(pages) == 17 and len(captured) == 2 + len(pages) + len(rejected),
            "missing or unrelated observation")
    with TemporaryDirectory() as tmp:
        results = list(run(Path(tmp), pages))
    require(sum(row["entries"] for row in stats) == sum(r["hits"] for r in results), "delivery gap")

    def elapsed(pages):
        return round(sum(p["seconds"] for p in pages), 6)

    token = [row for row in stats if row.get("term") == "163"]
    require([row["number"] for row in token] == [1, 2, 3, 4, 5], "unexpected order")
    dated = {(host, year) for host, year, _ in editions}
    hosted = dict(distinct_detail_ids=len(detail_ids), seconds=elapsed(token),
                  by_publication=dict(Counter(date for _, _, date in editions)),
                  non_www_163_net_hosts=len({host for host, _ in dated}),
                  non_www_163_net_keys=len(dated),
                  both_years=len({h for h, y in dated if y == 2000} & {h for h, y in dated if y == 2001}))
    return dict(schema="d140.pastinter-live-audit.v1", baseline_delta=None, net_eed=None, approved=None,
                capture_fingerprint=fingerprint(captured), http_200=len(captured), books=len(library),
                body_bytes=sum(r["bytes"] for r in captured.values()), transfer_seconds=elapsed(captured.values()),
                mismatches=rejected, mismatch_seconds=elapsed(captured[p["url"]] for p in state["problems"]),
                details=sum(row["kind"] == "detail" for row in stats), search_pages=len(wanted),
                **totals, page_stats=stats, by_year=dict(years), distinct_hosts=len(hosts),
                exact_host_years=len(keys), delivered_batches=len(results), token_163=hosted,
                parser_rows=sum(r["rows"] for r in results), selector_matches=sum(r["hits"] for r in results),
                token_query_suffixes={s: dict(hosts=len({h for h, _ in pool}), keys=len(pool),
                         non_www_keys=sum(h != "www." + s for h, _ in pool)) for s, pool in groups.items()})


if __name__ == "__main__":
    print(json.dumps(summary(Path(os.environ["D140_LIVE_PRINT"])), ensure_ascii=False, indent=2, sort_keys=True))
