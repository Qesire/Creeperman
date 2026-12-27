"""Offline, replayable discovery of publisher directories.

Read-only with respect to the observation store. This module neither fetches
URLs nor grants evidence approval. A checkpoint covers declared partitions,
not the entire publisher's collection. Only a retained Next link authorizes
another search page. Query reordering and repeated lot_ prefixes are not page
identities.
"""
from __future__ import annotations

import hashlib
import math
import re
from collections import deque
from datetime import date
from fractions import Fraction
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urljoin, urlsplit

from ..core import YEARS
from .common import decode, digest, fingerprint, integer, require, save, seconds
from .publisher_directories import PRINT, SCOUT, _Page

SCHEMA = "d140.publisher-discovery.v1"
HOME = PRINT + "/"
ARCHIVE = SCOUT + "past"
ZH = tuple("""上海 上网 个人 个人主页 个人网站 中文 主页 主页空间 书屋 书店 云南 互联 人才 企业 传媒 信息港
俱乐部 免费主页 公司 出版社 动画 北京 医药 医院 协会 南京 厦门 台北 台湾 吉林 商会 商务 商城 四川 图书馆
在线 地方 大学 大连 天津 学会 学报 学校 宁波 安徽 家园 山东 工业 工作室 工作站 工厂 广东 广告 广州 广播
广西 成都 房地产 报社 摄影 收藏 政府 教育 文化 文学 旅游 旅行社 时空 服装 机械 杂志 杭州 校园 武汉 江苏
江西 河北 浙江 深圳 游戏 湖北 湖南 热线 爱好者 电脑 电视 画廊 研究所 社区 福建 科学 科技 网上 网上家园
网友 网吧 网络 网络服务 美术 西安 计算机 论坛 设计 证券 贸易 资讯 超市 足球 软件 软件下载 重庆 陕西 集团
青岛 音乐 香港 黄页 黑龙江""".split())
EN = tuple(("Australia|BBS|ISP|New Zealand|angelfire|associations|chamber of commerce|clubs|"
            "community|directories|education|free homepages|free web|free web space|free websites|"
            "geocities|home pages|homestead|internet service provider|library|museum|online community|"
            "personal sites|regional|shareware|small business|software|tripod|university|web hosting|"
            "web space|webring|yellow pages").split("|"))
DEFAULT = {"zh": ZH, "en": EN}
_SEARCH = PRINT + "/search"
_REPORT = re.compile(re.escape(SCOUT) + r"(\d{4})/(\d{2})(\d{2})")
_INDEX = re.compile(re.escape(ARCHIVE) + r"(?:\?page=([1-9]\d*))?")
_LOT = re.compile(r"(?:lot_)+([a-f0-9]{4})")
_COUNTER = re.compile(r"Page (\d+) of (\d+) \((\d+) results?\)")
_DETAILS = re.compile(r"/url/([a-f0-9]{24})")
_LANGS = {"zh", "en", "ko", "ja", "es"}


def _date(url):
    match = _REPORT.fullmatch(url)
    require(match, "unrecognized Scout URL")
    return date(*map(int, match.groups()))


def _archive_number(url):
    match = _INDEX.fullmatch(url)
    require(match, "unrecognized Scout index")
    return int(match[1] or 0)


def query(term, language):
    """Use the publisher's narrow search form. Do not synthesize page offsets."""
    require(language in _LANGS and isinstance(term, str) and term.strip()
            and " ".join(term.split()) == term, "invalid query")
    return _SEARCH + "?" + urlencode(dict(search_text=term, search_lang_scope="dropdown",
                                         selected_language=language))


def partitions(terms=None, years=YEARS, *, catalog=None):
    """A JSON-serializable declaration. Pass {} or () to omit either family.

    A catalog is a hint to locate previously fetched official issue indexes.
    Verify each catalog entry against actual publisher HTML before traversal.
    """
    terms = DEFAULT if terms is None else terms
    searches = []
    for lang in sorted(terms):
        require(not isinstance(terms[lang], str), "expected terms per language")
        for term in sorted(set(terms[lang])):
            searches.append(dict(language=lang, term=term, url=query(term, lang)))
    years = sorted(set(years))
    require(all(type(y) is int and y in YEARS for y in years), "unsupported Scout year")
    indexes = {}
    sampled = []
    if catalog is not None and years:
        for url, witness in sorted(catalog["indexed"].items()):
            day = _date(url)
            if day.year not in years:
                continue
            require(day.isoformat() == witness["edition"] and type(witness["position"]) is int
                    and witness["position"] >= 0, "catalog date or position mismatch")
            parent = witness["index"]
            _archive_number(parent)
            entry = indexes.setdefault(parent, dict(sha256=digest(witness["index_sha256"]), expected={}))
            require(entry["sha256"] == witness["index_sha256"], "mixed index versions")
            entry["expected"][url] = witness["position"]
        sampled = sorted(set(url for url in catalog.get("previously_sampled", ())
                             if _date(url).year in years))
    return dict(searches=searches, years=years, indexes=indexes, sampled=sampled)


def _validate_plan(plan):
    """Check persisted declarations before using any URL supplied by them."""
    for row in plan["searches"]:
        require(row["url"] == query(row["term"], row["language"]), "noncanonical search URL")
    require(all(type(y) is int and y in YEARS for y in plan["years"]), "unsupported year")
    for url in plan["sampled"]:
        require(_date(url).year in plan["years"], "out-of-scope sample")
    for index, source in plan["indexes"].items():
        _archive_number(index)
        digest(source["sha256"])
        require(all(_date(url).year in plan["years"] and type(pos) is int and pos >= 0
                    for url, pos in source["expected"].items()), "invalid catalog witness")


def _receipt(root, site, url):
    directory = Path(root) / site
    path = directory / (fingerprint(url) + ".json")
    if not path.is_file():
        return None
    receipt = decode(path.read_bytes())
    require(receipt["url"] == url, "different receipt URL")
    if receipt["code"] != 200:
        return None  # Provider cooldown and retry timing remain in the scheduler.
    raw = (directory / (digest(receipt["sha256"]) + ".body")).read_bytes()
    require(len(raw) == receipt["bytes"] and _sha(raw) == receipt["sha256"], "changed original")
    return receipt, raw


def retained(root):
    """Loader for D140's fingerprint(url).json + sha256.body receipt layout."""
    def load(site, url):
        item = _receipt(root, site, url)
        return item[1] if item else None
    return load


def retained_record(receipt, raw):
    # Older observation stores lack times. Order those after timed pages,
    # with select() using the URL as the deterministic tie breaker.
    order = ("at" not in receipt, seconds(receipt.get("at", 0)))
    ref = {k: receipt[k] for k in ("url", "sha256", "bytes")}
    elapsed = seconds(receipt["seconds"]) if receipt.get("seconds") is not None else 0
    if "page_get_ns" in receipt:
        # Round up once, after combining header and body timings. Older
        # receipts cannot disaggregate the origin's shared robots retrieval.
        ref["elapsed_ms"] = (integer(receipt["page_get_ns"], 1) + 999_999) // 1_000_000
    elif elapsed:
        ref["elapsed_ms"] = math.ceil(elapsed * 1000)
    return order, ref, raw


def retained_inputs(root, state):
    """Replay witnessed issues, search pages and already retained detail originals.

    A search ID locates a local receipt only. It never supplies a website, an
    edition, a scheduling edge or a reason to fetch a missing detail page.
    """
    verify(state)
    details = set()

    for page in state["pages"].values():
        if page["kind"] == "search" and page["number"] == 1:
            form = state["pages"][page["parent"]["key"]]
            require(page["language"] in form["data"]["languages"], "unavailable search language")
        if page["url"] in state["plan"]["indexes"]:
            require(page["sha256"] == state["plan"]["indexes"][page["url"]]["sha256"],
                    "wrong Scout catalog original")
        original = _receipt(root, page["site"], page["url"])
        require(original and original[0]["sha256"] == page["sha256"] and len(original[1]) == page["bytes"]
                and _parse(page, original[1], state["plan"]) == page["data"], "changed discovery page")
        if page["kind"] in ("search", "issue"):
            yield retained_record(*original)
        if page["kind"] == "search":
            details.update(page["data"]["ids"])
    for identifier in sorted(details):
        original = _receipt(root, "print", PRINT + "/url/" + identifier)
        if original:
            yield retained_record(*original)


def _sha(body):
    return hashlib.sha256(body).hexdigest()


def _same(url, href, path):
    require(isinstance(href, str) and href and not re.search(r"[\x00-\x1f\\#]", href),
            "invalid publisher link")
    dest, source = urlsplit(urljoin(url, href)), urlsplit(url)
    require(dest.scheme == source.scheme == "https" and dest.netloc == source.netloc
            and dest.path == path and not dest.fragment, "foreign publisher link")
    return dest


def _form(doc):
    forms = [t for t in doc.find("form") if t.attrs.get("method", "get").lower() == "get"
             and t.attrs.get("action") == "/search"]
    require(len(forms) == 1, "missing search form")
    form = forms[0]
    fields = [t.attrs for t in doc.find("input", form)]
    require(any(t.get("name") == "search_text" for t in fields)
            and any(t.get("name") == "search_lang_scope" and t.get("value") == "dropdown" for t in fields),
            "unknown search form")
    languages = sorted({t.attrs["value"] for v in doc.find("select", form)
                        if v.attrs.get("name") == "selected_language"
                        for t in doc.find("option", v) if t.attrs.get("value") in _LANGS})
    require(languages, "no available language")
    return dict(languages=languages, position=list(form.pos))


def _scope(pairs, term, lang):
    params = dict(pairs)
    require(len(params) == len(pairs) and params.pop("search_text", None) == term, "changed search")
    params.pop("page", None)
    if params.get("search_lang_scope") == "dropdown":
        require(params == {"search_lang_scope": "dropdown", "selected_language": lang}, "changed language")
        return []
    require(all(params.pop(k, None) == "on" for k in ("si_title", "si_url", "si_desc")),
            "changed search fields")
    require(params and all(_LOT.fullmatch(k) and v == "on" for k, v in params.items()), "unknown search scope")
    tokens = sorted({_LOT.fullmatch(k)[1] for k in params})
    require(len(tokens) == len(params), "ambiguous book scope")
    return tokens


def _search(doc, task):
    term, lang, number, url = (task[k] for k in ("term", "language", "number", "url"))
    require(doc.title() == f"Search Results for {term} - pastinter.net directory", "different result page")
    spans = [m for t in doc.find("span") if (m := _COUNTER.fullmatch(doc.text(t)))]
    require(len(spans) == 1, "ambiguous pagination counter")
    page, total, count = map(int, spans[0].groups())
    require(page == number and 1 <= page <= max(total, 1) and (total > 0) == (count > 0),
            "wrong page counter")
    ids, next_links = [], []
    for a in doc.find("a"):
        href = a.attrs.get("href") or ""
        if m := _DETAILS.fullmatch(href):
            ids.append(m[1])
        if doc.text(a).casefold() == "next":
            next_links.append(a)
    require(len(next_links) == int(page < total), "missing or ambiguous next link")
    require((count == 0 and not ids) or (0 < len(ids) <= count), "missing result rows")
    size = task.get("page_size") or len(ids)
    require((not task.get("counts") or task["counts"] == [total, count])
            and (not count or (total - 1) * size < count <= total * size
                 and len(ids) == min(size, count - (page - 1) * size)), "changed or partial results")
    out = dict(total_pages=total, results=count, page_size=size, ids=ids, following=None)
    if next_links:
        anchor = next_links[0]
        p = _same(url, anchor.attrs.get("href"), "/search")
        pairs = parse_qsl(p.query, strict_parsing=True, keep_blank_values=True, errors="strict")
        lots = _scope(pairs, term, lang)
        require(dict(pairs).get("page") == str(page + 1) and (page == 1 or lots == task["lots"]),
                "page skip or changed book partition")
        out["following"] = dict(url=_SEARCH + "?" + urlencode(pairs), position=list(anchor.pos), lots=lots)
    return out


def _archive(doc, task, expected):
    require(doc.title() == "Issues of the Scout Report from all years | Internet Scout",
            "unknown issue index")
    url, number = task["url"], task["number"]
    rows, links = [], {}
    for anchor in doc.find("a"):
        href = anchor.attrs.get("href") or ""
        title = anchor.attrs.get("title")
        if title in ("Go to next page", "Go to previous page"):
            side = "older" if title == "Go to next page" else "newer"
            dest = _same(url, href, "/report/past").geturl()
            require(side not in links and _archive_number(dest) == number + (1 if side == "older" else -1),
                    "invalid Scout pagination")
            links[side] = dict(url=dest, position=list(anchor.pos))
        if not re.fullmatch(r"/report/\d{4}/\d{4}", href):
            continue
        target = urljoin(url, href)
        day = _date(target).isoformat()
        stamps = [a.attrs.get("content", "") for a in doc.find("span", anchor)
                  if a.has("date-display-single")]
        require(len(stamps) == 1 and stamps[0].startswith(day + "T")
                and (not rows or rows[-1]["edition"] > day), "issue date or order mismatch")
        rows.append(dict(url=target, edition=day, position=list(anchor.pos), ordinal=len(rows)))
    require(rows, "empty issue index")
    if expected:
        positions = {r["url"]: r["ordinal"] for r in rows}
        require(all(positions.get(k) == v for k, v in expected["expected"].items()), "index row mismatch")
    return dict(rows=rows, **links)


def _parse(task, raw, plan):
    kind = task["kind"]
    doc = _Page(raw)
    if kind == "form":
        return _form(doc)
    if kind == "search":
        return _search(doc, task)
    if kind == "index":
        return _archive(doc, task, plan["indexes"].get(task["url"]))
    require(kind == "issue" and doc.title().startswith("The Scout Report ")
            and doc.title().endswith(" | Internet Scout"), "unrecognized issue")
    return dict(edition=_date(task["url"]).isoformat(), title=doc.title())


def _task(kind, url, number, parent=None, position=None, **info):
    site = "print" if kind in ("form", "search") else "scout"
    logical = [site, kind, info.get("language"), info.get("term"), number]
    ref = None if parent is None else dict(key=parent["key"], url=parent["url"],
                                          sha256=parent["sha256"], digest=parent["digest"],
                                          position=position)
    return dict(key=fingerprint(logical), site=site, kind=kind, url=url, number=number, parent=ref, **info)


def _roots(plan):
    if plan["searches"]:
        yield _task("form", HOME, 0)
    if plan["years"]:
        for url in sorted(plan["indexes"]) or [ARCHIVE]:
            yield _task("index", url, _archive_number(url))


def _follow(plan, page):
    data, kind = page["data"], page["kind"]
    if kind == "form":
        for q in plan["searches"]:
            yield _task("search", q["url"], 1, page, data["position"], term=q["term"],
                        language=q["language"], lots=[])
    elif kind == "search" and data["following"]:
        following = data["following"]
        yield _task("search", following["url"], page["number"] + 1, page, following["position"],
                    language=page["language"], term=page["term"], lots=following["lots"],
                    page_size=data["page_size"], counts=[data["total_pages"], data["results"]])
    elif kind == "index":
        years = plan["years"]
        for row in data["rows"]:
            day = date.fromisoformat(row["edition"])
            if day.year in years:
                yield _task("issue", row["url"], day.toordinal(), page, row["position"],
                            year=day.year, ordinal=row["ordinal"])
        for side, year, need in (("older", data["rows"][-1]["edition"], min(years)),
                                 ("newer", data["rows"][0]["edition"], max(years))):
            if (int(year[:4]) >= need if side == "older" else int(year[:4]) <= need) and side in data:
                link = data[side]
                yield _task("index", link["url"], _archive_number(link["url"]), page, link["position"])


def _hash(record):
    return fingerprint({k: v for k, v in record.items() if k != "digest"})


def _seen(pages):
    return fingerprint(sorted((k, v["url"], v["sha256"], v["digest"]) for k, v in pages.items()))


def verify(state, *, expected=None):
    """Verify the checkpoint and chain to its original pages. Optionally pin its digest."""
    require(state["schema"] == SCHEMA and state["digest"] == _hash(state)
            and (expected is None or expected == state["digest"]), "checkpoint changed")
    _validate_plan(state["plan"])
    pages = state["pages"]
    require(_seen(pages) == state["seen_digest"], "seen set changed")
    # Multiple neighboring Scout indexes can point to the same index.
    # Match any genuine edge, but never allow an orphan or a dropped partition.
    edges = {}
    for task in _roots(state["plan"]):
        edges.setdefault(task["key"], []).append(task)
    for page in pages.values():
        for task in _follow(state["plan"], page):
            edges.setdefault(task["key"], []).append(task)
    keys, urls = set(), set()
    for item in [*pages.values(), *state["pending"], *state["sampled"], *state["problems"]]:
        key, url = item["key"], item["url"]
        require(key not in keys and url not in urls, "duplicate page or URL")
        keys.add(key)
        urls.add(url)
        if key in pages:
            require(item == pages[key] and item["digest"] == _hash(item), "changed page summary")
        if p := item["parent"]:
            parent = pages.get(p["key"])
            require(parent and parent["url"] == p["url"] and parent["sha256"] == p["sha256"]
                    and parent["digest"] == p["digest"], "missing or changed parent")
        require(any(all(item.get(k) == v for k, v in edge.items()) for edge in edges.get(key, ())),
                "page does not match parent link")
    require(set(edges) == keys, "incomplete discovery checkpoint")
    return state


def discover(plan, load, *, previous=None):
    """Reconcile a declarative plan against actual custody on every run.

    load(site, url) returns bytes for a retained HTTP 200 or None. Reuse a
    decoded page only on an exact body and traversal match. If a previously
    retained page is missing, resume from that gap rather than its children.
    """
    _validate_plan(plan)
    cache = verify(previous)["pages"] if previous else {}
    same = previous is not None and previous["plan"] == plan
    queue = deque(_roots(plan))
    pages, pending, sampled, problems, known, routed = {}, [], [], [], {}, {}
    while queue:
        task = queue.popleft()
        url, site, key = task["url"], task["site"], task["key"]
        if key in known:
            require(known[key] == url, "inconsistent duplicate traversal")
            continue
        require(url not in routed, "same URL would cover different partitions")
        known[key], routed[url] = url, key
        body_sha = None
        try:
            if task["kind"] == "search" and task["number"] == 1:
                form = pages[task["parent"]["key"]]
                require(task["language"] in form["data"]["languages"], "unavailable search language")
            raw = load(site, url)
            if raw is None:
                (sampled if url in plan["sampled"] else pending).append(task)
                continue
            body_sha = _sha(raw)
            if url in plan["indexes"]:
                require(body_sha == plan["indexes"][url]["sha256"], "wrong Scout catalog original")
            prior = cache.get(key)
            if (same and prior and prior["sha256"] == body_sha
                    and all(prior.get(k) == v for k, v in task.items())):
                page = prior
            else:
                page = dict(task, sha256=body_sha, bytes=len(raw), data=_parse(task, raw, plan))
                page["digest"] = _hash(page)
            children = list(_follow(plan, page))
        except (ValueError, KeyError, OSError, TypeError) as error:
            problems.append(dict(task, reason=str(error), sha256=body_sha))
            continue
        pages[key] = page
        queue.extend(children)
    state = dict(schema=SCHEMA, plan=plan, pages=pages, seen_digest=_seen(pages),
                 pending=pending, sampled=sampled, problems=problems)
    state["digest"] = _hash(state)
    return verify(state)


def checkpoint(path, state):
    """Atomic local checkpoint. Keep the returned digest with the run receipt."""
    save(Path(path), verify(state), replace=True)
    return state["digest"]


def restore(path, *, expected=None):
    return verify(decode(Path(path).read_bytes()), expected=expected)


def coverage(state):
    """Separate known page gaps, unique row IDs and previously sampled issues."""
    verify(state)
    terms = {(x["language"], x["term"]): dict(language=x["language"], term=x["term"],
                                              pages=0, total=None, rows=0, ids=set())
             for x in state["plan"]["searches"]}
    years = {str(y): dict(listed=0, retained=0, sampled=0, pending=0, problems=0)
             for y in state["plan"]["years"]}
    all_ids, counts = set(), []
    for status, records in (("retained", state["pages"].values()), ("sampled", state["sampled"]),
                            ("pending", state["pending"]), ("problems", state["problems"])):
        for entry in records:
            if entry["kind"] == "issue":
                year = years[str(entry["year"])]
                year["listed"] += 1
                year[status] += 1
            elif entry["kind"] == "search" and status == "retained":
                row = terms[entry["language"], entry["term"]]
                data = entry["data"]
                row["pages"] += 1
                row["total"] = max(1, data["total_pages"])  # Empty partitions still have a first response.
                row["rows"] += len(data["ids"])
                row["ids"].update(data["ids"])
                all_ids.update(data["ids"])
    for row in terms.values():
        row["unique"] = len(row.pop("ids"))
        row["remaining"] = row["total"] - row["pages"] if row["total"] is not None else None
        counts.append(row)
    return dict(queries=counts, pages=sum(r["pages"] for r in counts), rows=sum(r["rows"] for r in counts),
                unique_ids=len(all_ids), known_remaining=sum(r["remaining"] or 0 for r in counts),
                unmeasured=sum(r["remaining"] is None for r in counts),
                completed=sum(r["remaining"] == 0 for r in counts), years=years,
                pending=len(state["pending"]), problems=len(state["problems"]),
                complete=not state["problems"] and not state["pending"] and not state["sampled"])


def ranked(state, *, site=None, credits=None, reserved=()):
    """One next URL per unfinished partition, in deterministic yield order.

    credits maps URL to {sha256, units}. Supply one metric for the entire run,
    either verified net units or an explicitly labeled offline proxy. Missing
    measurements use the pooled mean. A zero score never suppresses a URL.
    With elapsed_ms, compare recent marginal units per millisecond. One
    pooled page regularizes single observations, including an early zero.
    With no timings, preserve the original per-page ranking exactly.
    """
    verify(state)
    require(site in (None, "print", "scout"), "unknown site")
    reserved = set(reserved)
    credits = credits or {}
    samples = {}
    for page in state["pages"].values():
        if page["kind"] != "search" or page["url"] not in credits:
            continue
        credit = credits[page["url"]]
        require(credit["sha256"] == page["sha256"] and type(credit["units"]) is int
                and credit["units"] >= 0, "foreign or invalid feedback")
        ms = integer(credit["elapsed_ms"], 1) if "elapsed_ms" in credit else None
        key = page["language"], page["term"]
        samples.setdefault(key, []).append((page["number"], credit["units"], ms))
    timed = any(ms is not None for rows in samples.values() for _, _, ms in rows)
    if timed:
        # Checkpoints are serialized in hash order. Only the witnessed page
        # number determines the trailing window, never the mapping order.
        samples = {k: sorted(rows)[-4:] for k, rows in samples.items()}
    rows = [v for group in samples.values() for v in group]
    mean = Fraction(sum(v for _, v, _ in rows), len(rows) or 1)
    durations = [ms for _, _, ms in rows if ms is not None]
    cost = Fraction(sum(durations), len(durations)) if durations else Fraction(1)
    scores = {key: (mean + sum(v for _, v, _ in group)) /
                   (cost + sum(ms or cost for _, _, ms in group))
              for key, group in samples.items()}

    def order(t):
        return (-scores.get((t.get("language"), t.get("term")), mean / cost), t["number"], t["url"])

    return sorted((t for t in state["pending"] if t["url"] not in reserved and t["key"] not in reserved
                   and (site is None or t["site"] == site)), key=order)


def main(argv=None):
    """Offline operator entry point. Only the state and output files are written."""
    import argparse
    import json

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, type=Path, help="retained print/ and scout/ observations")
    parser.add_argument("--state", required=True, type=Path, help="persistent checkpoint")
    parser.add_argument("--output", required=True, type=Path, help="JSON list of next URLs")
    parser.add_argument("--site", choices=("print", "scout"), help="filter output only")
    parser.add_argument("--expected", help="digest of the previous checkpoint")
    parser.add_argument("--terms", type=Path, help="JSON object of language to term lists")
    parser.add_argument("--years", nargs="*", type=int, choices=YEARS, default=YEARS)
    parser.add_argument("--reserved", type=Path, help="JSON list of in-flight URLs or logical keys")
    parser.add_argument("--credits", type=Path, help="URL to {sha256, units, optional elapsed_ms}")
    args = parser.parse_args(argv)
    require(args.output.resolve() != args.state.resolve(), "output and checkpoint must be distinct")
    previous = restore(args.state, expected=args.expected) if args.state.exists() else None
    require(previous is not None or args.expected is None, "missing named checkpoint")
    catalog = args.root / "scout" / "catalog.json"
    terms = decode(args.terms.read_bytes()) if args.terms else None
    plan = partitions(terms, args.years, catalog=decode(catalog.read_bytes()) if catalog.is_file() else None)
    reserved = json.loads(args.reserved.read_bytes()) if args.reserved else []
    credits = decode(args.credits.read_bytes()) if args.credits else {}
    require(isinstance(reserved, list) and all(isinstance(t, str) for t in reserved)
            and isinstance(credits, dict), "invalid scheduler inputs")
    state = discover(plan, retained(args.root), previous=previous)
    ready = ranked(state, site=args.site, credits=credits, reserved=reserved)
    urls = [t["url"] for t in ready]
    summary = coverage(state)
    summary["partitions"] = len(summary.pop("queries"))
    stamp = checkpoint(args.state, state)
    save(args.output, urls, replace=True)
    print(json.dumps(dict(summary, state_digest=stamp, seen_digest=state["seen_digest"],
                          output_digest=fingerprint(urls), urls=len(urls)), sort_keys=True))


if __name__ == "__main__":
    main()
