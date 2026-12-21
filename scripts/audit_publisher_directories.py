"""Replay frozen publisher HTML, cross-check independent markup and produce private B-outer proposals.

Use the 'source' extra for the audit-only lxml parser. The runtime recipe needs
only the standard library. No HTTP, cloud, ledger changes or settlement here.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import tempfile
from collections import Counter, defaultdict
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from lxml import html

from creeperman import extract, source_review
from creeperman.baseline_index import BaselineIndex
from creeperman.d140 import publisher_directories as pd
from creeperman.d140.common import fingerprint, require


def read(path):
    return json.loads(path.read_bytes())


def retained(root, url):
    receipt_path = root / (fingerprint(url) + ".json")
    r = read(receipt_path)
    require(r["url"] == url and r["code"] == 200 and re.fullmatch("[a-f0-9]{64}", r["sha256"]),
            "unusable publisher response")
    path = root / (r["sha256"] + ".body")
    data = path.read_bytes()
    require(len(data) == r["bytes"] and hashlib.sha256(data).hexdigest() == r["sha256"],
            "changed publisher original")
    return dict(path=str(path.resolve()), receipt=str(receipt_path.resolve()), url=url,
                sha256=r["sha256"], bytes=len(data)), data


def selected(root, family):
    urls = []
    for receipt in sorted((root / family).glob("*.json")):
        if not re.fullmatch("[a-f0-9]{64}", receipt.stem):
            continue
        obj = read(receipt)
        url = obj.get("url", "")
        if obj.get("code") != 200:
            continue
        if family == "print" and url.startswith((pd.PRINT + "/search?", pd.PRINT + "/url/")):
            urls.append(url)
        if family == "scout" and re.fullmatch(re.escape(pd.SCOUT) + r"\d{4}/\d{4}", url):
            urls.append(url)
    return sorted(set(urls), key=lambda u: ("/url/" not in u, u))


def text(tag):
    return " ".join(tag.text_content().split())


def catalog_crosscheck(raw, library):
    """An independent DOM join on title and both exact labelled fields."""
    observed = {}
    for cell in html.fromstring(raw.decode()).xpath("//td[span/b]"):
        title = text(cell.xpath("./span/b")[0])
        fields = dict(text(f).split(": ", 1) for f in cell.xpath("./span") if ": " in text(f)
                      and not f.xpath(".//b"))
        if {"Publication date", "ISBN"} <= fields.keys():
            observed[title] = (fields["Publication date"], fields["ISBN"])
    for title, book in library.items():
        require(observed[title] == (book["publication"], book["isbn"]), "DOM catalogue mismatch")


def independent_rows(page, url):
    """Check explicit book and website are in the same cell, without the runtime parser."""
    pairs = set()
    if "/search?" in url:
        for cell in page.xpath('//td[span[@class="url"]]'):
            titles = [text(t) for t in cell.xpath("./b")]
            [site] = [text(t) for t in cell.xpath('./span[@class="url"]')]
            links = [a.get("href") for a in cell.xpath('.//a') if text(a) == "Visit live"]
            if links == [site]:
                pairs.update((title, site) for title in titles)
    else:
        for table in page.xpath('//table[thead/tr/th[normalize-space(.)="Book Title"]]'):
            links = [text(t) for t in page.xpath('//h3[starts-with(., "Details for ")]/tt')]
            pairs.update((text(td), link) for td in table.xpath("./tbody/tr/td[1]") for link in links)
    return pairs


def crosscheck(body, url, rows, scout_index):
    # Use the exact parser used by retained HTML observations, independently
    # from the publisher recipe, so layout/encoding drift cannot move a selector.
    raw = body.decode("utf-8")
    selectors = Counter(source_review._directory_entry_key(r)
                        for r in extract.html_clues(raw, url, None, "document") if r.get("hostname"))
    dom = html.fromstring(raw)
    if url.startswith(pd.SCOUT):
        listed = scout_index[url]["edition"]
        hrefs = {(a.get("href"), text(a)) for a in dom.xpath(
            '//div[contains(@class,"field-name-body")]//a[@href]')}
    else:
        pairs = independent_rows(dom, url)
    seen = set()
    for e in rows:
        key = source_review._entry_selector_key(e["selector"])
        require(key and selectors[key] == 1 and (e["year"], key) not in seen, "selector mismatch")
        seen.add((e["year"], key))
        w = e["witness"]
        if url.startswith(pd.SCOUT):
            require(listed == w["edition"] and (w["original_url"], w["original_url"]) in hrefs,
                    "publisher index or visible Scout URL mismatch")
        else:
            for book in [w["book"], *w["corroborating"]]:
                require((book["title"], w["original_url"]) in pairs
                        and int(book["publication"][:4]) == e["year"], "DOM directory mismatch")


def split(family, url):
    # Retrospective, fixed groups. A term never spans both sides via pagination.
    if family == "scout":
        group = url[-9:-2]
    else:
        group = parse_qs(urlsplit(url).query).get("search_text", ["detail"])[0].casefold()
    return "holdout" if int(fingerprint([family, group])[:8], 16) % 4 == 0 else "development"


def baseline(review, index_path):
    root, conf = review.parent, read(review)
    years = {r["year"]: r for r in read(root / conf["audit"])["years"]}
    pointer = read(root / conf["reviewed_pointer"])
    old = (root / pointer["ledger"]).read_bytes()
    require(hashlib.sha256(old).hexdigest() == pointer["sha256"], "bad prior ledger")
    prior = {(r["year"], r["hostname"]) for r in map(json.loads, old.splitlines())}
    return (BaselineIndex(Path(conf["baseline"]), years, index_path, build_if_missing=False),
            prior, dict(years={k: y["sha256"] for k, y in years.items()}, prior_sha256=pointer["sha256"]))


def run(args):
    catalog, data = retained(args.root / "print", pd.PRINT + "/books")
    about, _ = retained(args.root / "print", pd.PRINT + "/about")
    library = pd.books(catalog["url"], data)
    catalog_crosscheck(data, library)
    index, prior, binding = baseline(args.review, args.index)
    overview, outside, originals = {}, {}, []
    scout_index = read(args.root / "scout" / "catalog.json")["indexed"]
    with index:
        index.verify_sources()
        for family in args.family:
            counts, keys, outer = defaultdict(Counter), defaultdict(set), defaultdict(set)
            for url in selected(args.root, family):
                original, body = retained(args.root / family, url)
                originals.append((url, original["sha256"]))
                proposals = pd.entries(url, body, catalog=library)
                crosscheck(body, url, proposals, scout_index)
                groups = ("all", split(family, url))
                for g in groups:
                    counts[g]["pages"] += 1
                    counts[g]["entries"] += len(proposals)
                    counts[g]["no_entry_pages"] += int(not proposals)
                for entry in proposals:
                    pd.spec(dict(source_url=url, input=original), entry)
                    y, host = key = (entry["year"], entry["selector"]["hostname"])
                    for g in groups:
                        keys[g].add(key)
                    if index.contains(y, host):
                        continue
                    for g in groups:
                        outer[g].add(key)
                    rec = dict(**original, year=y, hostname=host, entry=entry,
                               catalog=catalog if family == "print" else None,
                               prior_hit=key in prior, warnings=[])
                    if host.startswith("wwww."):
                        rec["warnings"].append("literal_wwww_verify_spelling_do_not_repair")
                    if key in outside:
                        outside[key]["alternates"].append(rec)
                    else:
                        outside[key] = dict(rec, alternates=[])
            overview[family] = {g: dict(c, unique=len(keys[g]), b_outer=len(outer[g]),
                                        prior_hits=len(outer[g] & prior)) for g, c in counts.items()}
        index.verify_sources()
    return dict(schema="d140.publisher-proposals.v1", catalog=catalog, about=about,
                corpus=fingerprint(sorted(originals)), binding=binding, overview=overview,
                records=[outside[k] for k in sorted(outside)])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for key in ("root", "review", "index", "proposals"):
        p.add_argument("--" + key, required=True, type=Path)
    p.add_argument("--family", nargs="+", choices=["print", "scout"], default=["print", "scout"])
    args = p.parse_args()
    result = run(args)
    with tempfile.NamedTemporaryFile(dir=args.proposals.parent, delete=False) as out:
        out.write(json.dumps(result, ensure_ascii=False, indent=2).encode())
        out.flush()
        os.fsync(out.fileno())
    os.replace(out.name, args.proposals)
    print(json.dumps(dict(corpus=result["corpus"], overview=result["overview"],
                          proposed=len(result["records"])), indent=2))


if __name__ == "__main__":
    main()
