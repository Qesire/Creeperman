"""Single writer for physical public-search receipts. Never grants a source."""
from __future__ import annotations

import hashlib
from collections import defaultdict
from decimal import Decimal
from email.utils import parsedate_to_datetime
from functools import lru_cache
import json
import os
from pathlib import Path
import re
import time
import urllib.request as request
from urllib.parse import quote

from .common import decode, fingerprint, require, save, wire
from .directory_growth import public
from . import directory_exploration as exploration

HOME = Path("private/cloud/search-factory")
INDEX = Path("state/directory/indexes")
ENGINES = {
    "wiby": ("https://wiby.me/json/?q=", 24),
    "mwmbl": ("https://api.mwmbl.org/api/v2/search/?q=", 300),
}
# Only transcribe landing URLs as returned. No implicit HTTP to HTTPS rewrites.
TERMS = {
 "review": ("site of the week", "site of the day", "cool sites", "web sites", "web picks",
            "web site reviews", "web awards", "sites of the month", "web guide", "cool links"),
 "directory": ("links", "web links", "favorite links", "useful links", "internet resources",
               "links page", "hotlist", "other sites", "bookmarks", "web directory"),
 "serial": ("newsletter links", "new sites", "what's new", "web resources", "internet guide",
            "web review", "new links", "links of the week", "sites to see", "internet links"),
}


# Plan identity and the physical request are stored separately in the receipt.


class NoRedirect(request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def endpoint(engine,query,page):
    return ENGINES[engine][0]+quote(query,safe="")+("&p="+str(page) if page>1 else "")


@lru_cache(maxsize=2)
def _load_report(path, revision):
    return decode(path.read_bytes())


def _performance(home):
    path = home / "fresh.json"
    try:
        stat = path.stat()
    except FileNotFoundError:
        return {}
    report=_load_report(path, (stat.st_ino, stat.st_mtime_ns, stat.st_size))
    if "credit_trace" in report:
        from .directory_checkpoint import verified_report
        from .directory_outcomes import same_hour
        checked=verified_report(home,report,history=True)
        if checked is None:
            # Keep exploration alive while awaiting a new immutable export.
            return dict(report, unattended_by_format={}, same_hour_by_format={}, by_search={},
                        per_search={k:dict(v,unattended_net_eed="0",same_hour_net_eed="0")
                                    for k,v in report["per_search"].items()})
        # The checkpoint authenticates the trace. Recompute rewards from it
        # instead of trusting a mutable aggregate, including on old reports.
        # Old traces lacking the format can still credit the physical query.
        report=checked
        queries, formats = defaultdict(Decimal), defaultdict(Decimal)
        for credit in report["credit_trace"]:
            if (credit.get("engine") not in ENGINES or credit.get("search") is None
                    or credit.get("found") is None or credit.get("published") is None
                    or not same_hour(credit,report["baseline"])):
                continue
            weight = Decimal(credit["weight"])
            queries[str(credit["search"])] += weight
            if credit.get("format") in ("bookmarks", "calendar", "links"):
                formats[credit["format"]] += weight
        return dict(report, same_hour_by_format={k:dict(net_eed=str(v)) for k,v in formats.items()},
                    per_search={k:dict(v,same_hour_net_eed=str(queries[k])) for k,v in report["per_search"].items()})
    return report


def _gains(home):
    report = _performance(home)
    # A manual first card followed by a native hit must not buy more native turns.
    if "per_search" in report:
        return {k: exploration.reward(m) for k, m in report["per_search"].items()}
    return {k: float(m["net_eed"]) for k, m in report.get("by_search", {}).items()}


def next_page(rows, home, strategy=None, *, earned_only=False):
    # Only follow full pages. Value comes from new published pairs with a
    # verified path to this query. The first pages still get exploration.
    by_query = {}
    lift = _gains(home)
    for i,r in enumerate(rows):
        if r["engine"]!="wiby":
            continue
        q = r["effective_query"]
        n = r.get("page",1)
        earlier=by_query.get(q,(0,0,0,0))
        gain=lift.get(str(i),0)
        # A previous release could file a later page under a different
        # planner strategy. Never restart pagination at that boundary.
        by_query[q]=(earlier[0]+gain,max(n,earlier[1]),r["count"] if n>=earlier[1] else earlier[2],
                     max(earlier[3],n if gain>0 else 0),earlier[4] if len(earlier)>4 else r["strategy"])
    # Prefer a page whose physical query already paid off. Do not let the
    # presence of the English word "links" outrank actual settlement.
    options = [(score>0,score/n,-n,q) for q,(score,n,count,last,tag) in by_query.items()
               if (not strategy or tag==strategy) and count>=10 and (not earned_only or score>0) and
               (n-last<8 if score>0 else n<3)]
    if options:
        _,_,n,q=max(options)
        return q,1-n


def explore_page(rows, metrics):
    """Use an exploration turn on a full page exposing new independent domains.

    A new publisher can justify testing the next page, never a reward. Stop
    growing a chain on a short page or when its newest page only repeats
    prior publishers. Use the same unpaid pagination limit as next_page.
    """
    last = {}
    for i, row in enumerate(rows):
        if row.get("engine") != "wiby" or not row.get("effective_query"):
            continue
        q, page = row["effective_query"], row.get("page", 1)
        if q not in last or page > last[q][0]:
            last[q] = (page, i, row.get("count", 0))
    options = []
    for q, (page, i, count) in last.items():
        m = metrics.get(str(i), {})
        fresh = m.get("new_domains", 0)
        if page >= 3 or count < 10 or not fresh or m.get("duplicate_urls", 0) >= count:
            continue
        # Only a physical new-domain observation can advance unpaid search.
        # Ranking is independent of listing qualification and first credit.
        cost = 1 + m.get("total_requests", 0)
        options.append((m.get("new_admissions", 0) / cost, fresh / cost, -page, i, q))
    if options:
        *_, negative, i, q = max(options)
        return q, 1 - negative


def call(engine, query, page=1):
    req = request.Request(endpoint(engine,query,page), headers={
        "User-Agent":"Creeperman/1.0 (directory research)", "Accept":"application/json"})
    with request.build_opener(NoRedirect).open(req, timeout=14) as reply:
        body = reply.read(2**20+1)
        require(reply.status==200 and len(body)<=2**20,"invalid API response")
    data = json.loads(body)
    rows = data if engine=="wiby" else data["results"]
    require(isinstance(rows,list) and len(rows)<=500 and
            all(isinstance(x,dict) and isinstance(x.get("URL",x.get("url")),str) for x in rows),
            "invalid API cards")
    return rows, hashlib.sha256(body).hexdigest()


# These are query families, never source grants. A real receipt and
# a later publication are required before a family can earn any weight.
TOPICS = exploration.TOPICS
PATTERNS = (
    '"bookmarks for" {year}', '+bookmarks +{year}', 'netscape bookmarks {year}',
    'bookmarks {year} {topic}', '"new links in" {year}', '{year} {topic} links page updated',
    '+{year} +links', '{year} new links', '+links +updated +{year}', '{year} links',
    '+links +modified +{year}', '{year} links updated', '+{year} +sites', 'links {year} directory',
    '+{year} +links web', '{year} links collection', '+{year} +links resources', '{year} hot links',
    '+{year} +linkliste', '+{year} +liens', '+{year} +enlaces',
    '"last updated" {year} links {topic}', '"last modified" {year} links {topic}',
    '{year} {topic} links', '{year} {topic} web sites', '{year} links updated {topic}',
    '{year} {topic} resources', '{year} {topic} bookmarks', '{year} {topic} favorite links',
    '{year} {topic} hotlist', '{year} web links {topic}', '{year} recommended links {topic}',
    '{year} {topic} new links', '{year} {topic} cool links', '{year} {topic} links modified',
    '{year} {topic} links page', '{year} {topic} useful links', '{year} {topic} links directory',
    '+{year} +links {topic}', '+{year} +updated +links {topic}', '+{year} +links modified {topic}',
    '+{year} +directory {topic}', '+{year} +bookmarks {topic}', '+{year} +links +resources {topic}',
)
YEARS = (1997,1996,1998,1999,2000,2001)


def focused(engine,rows,home,prior):
    """Use actual net EED to choose query families. Leave half of the turns for exploration."""
    feedback = _gains(home)
    samples = [0]*len(PATTERNS)
    earned = [0.0]*len(PATTERNS)
    for i,r in enumerate(rows):
        if r.get("engine")!=engine:
            continue
        key = r.get("pattern")
        if key not in PATTERNS:
            continue
        slot = PATTERNS.index(key)
        samples[slot]+=1
        earned[slot]+=feedback.get(str(i),0)
    turns = sum(samples)
    order = sorted(range(len(samples)),key=lambda i:(samples[i],i))
    if turns%2 and max(earned)>0:
        order.sort(key=lambda i:-earned[i]/(samples[i]+2))
    for slot in order:
        pattern = PATTERNS[slot]
        if engine!="wiby" and "+" in pattern:
            continue
        for offset in range((len(TOPICS) if "{topic}" in pattern else 1)*len(YEARS)):
            index = (samples[slot]+offset)%(len(TOPICS)*len(YEARS))
            year = YEARS[(slot+index)%len(YEARS)]
            topic = TOPICS[(slot*7+index)%len(TOPICS)]
            q = pattern.format(year=year,topic=topic)
            if q not in prior:
                return q,pattern
    return None,None


def productive(home,engine,prior):
    """Spend a portion of future searches on proven publication formats.

    Learn the query family from net publication receipts across providers.
    Never transfer the original provider's credit to the next engine.
    """
    report=_performance(home)
    performance=report.get("same_hour_by_format",
        report.get("unattended_by_format",{} if "per_search" in report else report.get("by_format",{})))
    if not performance:
        return None
    family=max(performance,key=lambda k:float(performance[k]["net_eed"]))
    if float(performance[family]["net_eed"])<=0:
        return None
    roots={"bookmarks":('"bookmarks for"','netscape bookmarks','bookmarks.html',
                        'bookmarks university','personal bookmarks'),
           "calendar":('"new links in"','"new links"','"new sites"'),
           "links":('"last updated" links','"last modified" links','links page')}[family]
    for root in roots:
        if root not in prior:
            return root
    # A format with strong evidence should rotate years before consuming
    # a long series of secondary, often modern queries for one year.
    if family=="bookmarks" and engine=="mwmbl":
        for term in ('"bookmarks for"','netscape bookmarks','"bookmark file"'):
            for year in YEARS:
                query=term+" "+str(year)
                if query not in prior:
                    return query
    for year in YEARS:
        for root in roots:
            query=root+" "+str(year)
            if query not in prior:
                return query
    if engine=="wiby":
        # The year often lives only in the exported timestamp attribute.
        # Search the URL as well as visible prose; the parser must still
        # verify the publisher's literal per-link dates on the acquired body.
        if family=="bookmarks":
            for term in ("bookmarks","links","internet","web","netscape","science","university","search"):
                for part in ("bookmarks.htm","bookmark.htm","bookmarks","bookmark"):
                    query="site:"+part+" "+term
                    if query not in prior:
                        return query
        for suffix in ("edu","ac.uk","edu.au","ca","edu.tw","de","nl","fr","se","ch","jp","cz","it","org","net"):
            for root in roots:
                query="site:"+suffix+" "+root
                if query not in prior:
                    return query
    for topic in TOPICS:
        for root in roots:
            query=root+" "+topic
            if query not in prior:
                return query
    return None


def adjacent(home,engine,rows,prior):
    """Explore siblings of a paid query on the engine that actually earned it."""
    lift=_gains(home)
    families={}
    for i,r in enumerate(rows):
        if r.get("engine")!=engine:
            continue
        earned=lift.get(str(i),0)
        if earned<=0:
            continue
        q=r["effective_query"].strip().lower()
        # Generate only short positive phrases. Never carry host, URL,
        # exclusion or other provider-specific operators into a new search.
        if not 1 <= len(q) <= 62:
            continue
        year=re.search(r"\b(?:199[6-9]|200[01])\b",q)
        stem=" ".join(re.sub(r"\b(?:199[6-9]|200[01])\b","",q).replace('"',"").split())
        if not stem or not all(c.isalpha() or c==" " for c in stem):
            continue
        key=(stem,bool(year and year.start()==0))
        families[key]=families.get(key,0.0)+earned
    options=[]
    for (stem,first),value in families.items():
        variants=[f"{y} {stem}" if first else f"{stem} {y}" for y in YEARS]
        noun=next((p for p in stem.split() if re.fullmatch(
            r"bookmarks?|links?|sites?|directory|resources|hotlist",p)),None)
        if engine=="wiby" and noun:
            # One common noun and an academic/country suffix reach different
            # indexes than repeating several words from the original title.
            variants=[f"site:{s} {noun}" for s in (
                "edu","ac.uk","de","edu.au","ca","nl","fr","ac.jp","cz","it",
                "fi","se","hu","ch","at","es","no","pl","org","net")]+variants
        elif stem.isascii():
            variants.extend(f"{stem} {month} {year}" for month in
                ("january","july","october","april") for year in YEARS)
        covered=sum(v in prior for v in variants)
        candidate=next((q for q in variants if q not in prior),None)
        if candidate:
            options.append((value/(1+covered),candidate))
    return max(options)[1] if options else None


SCHEMA = "d140.directory-search.v1"


def outstanding(rows):
    """Unsent first pages in old receipts, oldest plan first. Never rewrite them."""
    sent = {r["effective_query"] for r in rows if r.get("engine") in ENGINES
            and r.get("page",1)==1 and "effective_query" in r}
    return [i for i,r in enumerate(rows)
            if not r.get("execution") and r.get("engine") in ENGINES
            and r["query"] not in sent and r.get("effective_query")!=r["query"]]


def deferred(rows):
    """First positions of newer requests still lacking a physical first page.

    The planner may select a different strategy before returning to a held
    phrase. Keep one witness per phrase, separate from pre-upgrade debt.
    """
    seen={r.get("effective_query") for r in rows
          if r.get("engine") in ENGINES and r.get("page",1)==1}
    seen.update(r.get("query") for r in rows if r.get("engine") in ENGINES and not r.get("execution"))
    pending=[]
    for i,r in enumerate(rows):
        if r.get("engine") not in ENGINES:
            continue
        q=(r.get("execution") or {}).get("requested_query")
        if q and q not in seen:
            pending.append(i)
            seen.add(q)
    return pending


def _scope(home):
    initial=home/"initial.json"
    return hashlib.sha256(initial.read_bytes()).hexdigest() if initial.exists() else "uninitialized"


def short_forms(row):
    """A zero-result plan can suggest a shorter search, never a source."""
    if (row.get("mode") not in ("planner","catch_up","resume") or row.get("count")!=0
            or row.get("page",1)!=1 or not row.get("execution")):
        return ()
    q=row["effective_query"].lower()
    year=re.search(r"(?<![0-9])(?:199[6-9]|200[01])(?![0-9])",q)
    if not year or (len(q)<30 and not re.search(r"[\u3000-\u9fff\uac00-\ud7a3]",q)):
        return ()
    year=year.group()
    kinds=(
        ("linkliste|verzeichnis|verweise",("linkliste","linksammlung")),
        ("liens|annuaire|revue|site du mois",("liens","annuaire")),
        ("enlaces|directorio|recursos",("enlaces","recursos")),
        ("リンク|サイト|ホームページ",("リンク集","リンク")),
        ("網站|網址|链接|網站推薦|网站",("網站","网址")),
        ("bookmark|signets",("bookmarks","bookmark")),
        ("newsletter|bulletin|back issues|magazine|serial",("new links","new sites","web picks")),
        ("librar|resources|subject|webliograph",("web resources","internet resources","webliography")),
        ("site of|site review|awards|best sites",("site of the week","site of the day","web awards")),
    )
    words=next((terms for p,terms in kinds if re.search(p,q)),("links","links page","hotlist"))
    variants=[term+" "+year for term in words]
    if row["engine"]=="wiby":
        # Wiby's site: filter can match the path. Bound it to a known
        # directory shape, never a user-controlled domain or operator.
        variants=[f"site:{part} {year}" for part in ("links.htm","links","hotlist","resources")] + variants
    # Keep earlier variants replayable. Language-specific terms take priority
    # on a new physical request, including short CJK plans with few spaces.
    local=(
        (r"リンク|サイト|ホームページ|図書館|バックナンバー",("リンク集","おすすめサイト","新着サイト")),
        (r"網站|網址|链接|網站推薦|网站|圖書館|網際網路|網路資源",("網站目錄","網站推薦","网站目录","网路资源")),
        (r"도서관|정보원|사이트",("관련사이트","링크")),
        (r"verzeich|verweise|bibliothek|surftipps|linktipps",("Linksammlung","Linkliste","Surftipps")),
        (r"annuaire|répertoire|bibliothèque|signets|sélection",("liens utiles","annuaire","signets")),
        (r"enlaces|recursos|sitios|boletín|hemeroteca",("enlaces","sitios recomendados")),
        (r"risorse|rivista|italiane|biblioteche",("risorse internet","siti utili")),
    )
    terms=next((terms for pattern,terms in local if re.search(pattern,q)),())
    return tuple(dict.fromkeys([term+" "+year for term in terms]+variants))


def compact(rows,engine,prior):
    failed=[(i,r) for i,r in enumerate(rows) if r["engine"]==engine and short_forms(r)]
    if len(failed)<4:
        return None
    used={r.get("pattern") for r in rows if r.get("mode")=="compact"}
    for i,r in reversed(failed):
        ref=f"short-{i}-{r['sha256']}"
        if ref in used:
            continue
        for term in short_forms(r):
            if term not in prior:
                return term,ref
    return None


def _execution(home,request,engine,query,page,debt,*,scope=None):
    if scope is None:
        scope=_scope(home)
    return dict(scope=scope,id=fingerprint([scope,engine,query,page]),request_id=fingerprint(request),
                requested_query=request["query"],requested_strategy=request["strategy"],debt=debt)


def _check_execution(home,receipt,rows,n,*,scope=None):
    """A receipt binds the physical page separately from the request that gave it a turn."""
    info=receipt.get("execution")
    if info is None:
        return
    request=receipt["request"]
    plan=receipt["plan"]
    engine,query,page=receipt["engine"],receipt["effective_query"],receipt["page"]
    debt=info["debt"]
    url=endpoint(engine,query,page)
    require(request["schema"]==SCHEMA and request["completed"]==n and
            info==_execution(home,request,engine,query,page,debt,scope=scope) and
            receipt["endpoint"]==url and plan["query"] in (url,query) and
            plan["completed"]==n and (page==1 or plan["query"]==url),
            "unbound physical search")
    if receipt["mode"]=="compact":
        ref=re.fullmatch(r"short-([0-9]{1,10})-([0-9a-f]{64})",receipt.get("pattern") or "")
        require(ref and int(ref[1])<n,"missing physical source for short search")
        prior=rows[int(ref[1])]
        require(prior["engine"]==engine and prior["sha256"]==ref[2] and query in short_forms(prior)
                and debt is None and page==1,"wrong compact search")
    if receipt["mode"]=="explore":
        pattern=receipt["pattern"]
        family=pattern.removeprefix(exploration.PREFIX)
        require(pattern.startswith(exploration.PREFIX) and family in exploration.FAMILIES
                and query in exploration.variants(family) and plan["strategy"]==exploration.FAMILIES[family][0]
                and page==1 and debt is None and receipt.get("parent") is None
                and ("work_prior_sha256" not in receipt or
                     re.fullmatch("[0-9a-f]{64}",receipt["work_prior_sha256"])),
                "wrong independent short search")
    if receipt["mode"]=="planner":
        require(query==request["query"] and page==1 and debt is None
                and plan["strategy"]==request["strategy"],"wrong planner request")
    if receipt["mode"]=="resume":
        ref=re.fullmatch(r"resume-([0-9]{1,10})-([0-9a-f]{64})",receipt.get("pattern") or "")
        require(ref and int(ref[1])<n and page==1 and debt is None and receipt.get("parent") is None,
                "missing deferred request")
        prior=rows[int(ref[1])]
        held=prior["execution"]
        require(prior["sha256"]==ref[2] and prior["engine"] in ENGINES
                and held["requested_query"]==query and held["requested_strategy"]==plan["strategy"],
                "different deferred request")
    if debt is not None:
        i=debt["index"]
        require(0<=i<n and debt["sha256"]==rows[i]["sha256"]
                and rows[i]["query"]==query and rows[i]["strategy"]==plan["strategy"]
                and page==1 and receipt["mode"]=="catch_up","wrong superseded plan")
    if page>1:
        parent=receipt["parent"]
        require(type(parent) is int and 0<=parent<n and rows[parent]["engine"]==engine
                and rows[parent]["effective_query"]==query and rows[parent].get("page",1)==page-1,
                "wrong pagination parent")


def _append_card(home,journal,records,path):
    """Finish a card saved just before a crash even if the planner has moved on."""
    rows=records["searches"]
    n=len(rows)
    payload=path.read_bytes()
    receipt=decode(payload)
    q=receipt["plan"]
    engine,query,page=receipt["engine"],receipt["effective_query"],receipt.get("page",1)
    require(q["completed"]==n and q["strategy"] in TERMS and q["started_at"]<=receipt["at"]
            and all(r["query"]!=q["query"] for r in rows),"card already occupied")
    if engine=="connected":
        packet=dict(strategy=q["strategy"],query=query,start=q["started_at"],at=receipt["at"],
                    results=[r["original"] for r in receipt["results"]])
        require(q["query"]==query and receipt["capture"]==fingerprint(packet),"changed connected card")
    else:
        require(engine in ENGINES and receipt["endpoint"]==endpoint(engine,query,page)
                and re.fullmatch("[0-9a-f]{64}",receipt["body_sha256"])
                and all((r.get("engine"),r.get("effective_query"),r.get("page",1))!=(engine,query,page)
                        for r in rows),"invalid or repeated physical request")
        _check_execution(home,receipt,rows,n)
    row=dict(query=q["query"],strategy=q["strategy"],start=q["started_at"],at=receipt["at"],
             elapsed_s=receipt["at"]-q["started_at"],count=len(receipt["results"]),
             engine=engine,effective_query=query,sha256=hashlib.sha256(payload).hexdigest())
    if engine=="connected":
        row["capture"]=receipt["capture"]
    else:
        row.update(page=page,parent=receipt.get("parent"),pattern=receipt.get("pattern"),mode=receipt.get("mode"))
    if "execution" in receipt:
        row["execution"]=receipt["execution"]
    rows.append(row)
    save(journal,records,replace=True)
    return dict(state="received",completed=len(rows),engine=engine,query=query,cards=row["count"])


def _search_turn(home, engine, rows, plan, prior, managed):
    """One selection, separate from the immutable planner request and catch-up queue."""
    native = [r for r in rows if r["engine"] == engine and r.get("mode") != "catch_up"]
    turn = len(native)
    requested = plan["query"]
    tag = plan["strategy"]
    metrics = _performance(home).get("per_search")
    guided = managed and metrics is not None
    if guided:
        def due(modes,base,first=False):
            return exploration.due(engine,rows,metrics,modes,base,first=first)
        if due(("planner","resume"),4,first=not turn or turn%4==0):
            held = deferred(rows)
            if held:
                i = held[0]
                old = rows[i]["execution"]
                if old["requested_query"] != requested or plan.get("extension")=="deferred":
                    ref = f"resume-{i}-{rows[i]['sha256']}"
                    return old["requested_query"],1,ref,"resume",old["requested_strategy"],None
            if requested not in prior:
                return requested,1,None,"planner",tag,None
        # Each auxiliary channel must justify continued spending on this
        # engine, even when one historical format once earned a publication.
        if due(("compact",),6,first=turn%6==1):
            short=compact(rows,engine,prior)
            if short:
                query,pattern=short
                source=rows[int(pattern.split("-")[1])]
                return query,1,pattern,"compact",source["strategy"],None
        if engine=="wiby" and due(("next_page",),8,first=turn%8==5):
            page=next_page(rows,home,earned_only=True) or explore_page(rows,metrics)
            if page:
                return page[0],page[1],None,"next_page",tag,None
        if due(("adjacent","earned_format"),8,first=turn%8==3):
            query=adjacent(home,engine,rows,prior)
            mode="adjacent" if query else "earned_format"
            query=query or productive(home,engine,prior)
            if query:
                strategy = "serial" if re.search(r"(?i)\bnew (?:links|sites)\b",query) else "directory"
                return query,1,None,mode,strategy,None
        trial = exploration.choose(home, engine, rows, prior, metrics)
        if trial:
            query, pattern, strategy, digest = trial
            return query, 1, pattern, "explore", strategy, digest
    elif (not rows or turn % 4 == 0) and requested not in prior:
        return requested, 1, None, "planner", tag, None

    # Preserve the unversioned/no-report adapter until measured feedback is available.
    if not guided and managed and turn % 4 == 1:
        short = compact(rows, engine, prior)
        if short:
            query, pattern = short
            source = rows[int(pattern.split("-")[1])]
            return query, 1, pattern, "compact", source["strategy"], None

    if not guided and engine == "wiby" and (turn % 4 == 2 or metrics is not None and turn % 8 == 5):
        page = next_page(rows, home, earned_only=True)
        if page:
            return page[0], page[1], None, "next_page", tag, None
    if not guided and turn % 4 in (1, 3):
        query = adjacent(home, engine, rows, prior) if turn % 4 == 3 else None
        mode = "adjacent" if query else "earned_format"
        query = query or productive(home, engine, prior)
        if query:
            strategy = "serial" if re.search(r"(?i)\bnew (?:links|sites)\b", query) else "directory"
            return query, 1, None, mode, strategy, None
    if not guided and engine == "wiby" and turn % 5 == 1:
        page = next_page(rows, home, tag)
        if page:
            return page[0], page[1], None, "next_page", tag, None
    query, pattern = focused(engine, rows, home, prior)
    if not query or query == requested:
        return requested, 1, pattern, "planner", tag, None
    strategy = "serial" if re.search(r"(?i)\bnew (?:links|sites)\b", query) else "directory"
    return query, 1, pattern, "topic", strategy, None


def _retry_after(header, now):
    """Delta seconds and an HTTP-date both impose a minimum wait."""
    value = str(header).strip()
    try:
        if value.isascii() and value.isdigit():
            return int(value)
        date = parsedate_to_datetime(value)
        return max(0, date.timestamp() - now) if date.tzinfo is not None else 0
    except (TypeError, ValueError, OverflowError, OSError):
        return 0


def intake(home, indexes, plan, fetch=call, clock=time.time):
    """Recover the completed card file before another request, even after power loss."""
    journal = indexes/"search-history.json"
    records = decode(journal.read_bytes()) if journal.exists() else {"searches":[]}
    rows = records["searches"]
    n = len(rows)
    path = home/"cards"/f"{n:04d}.json"
    if path.exists():
        return _append_card(home,journal,records,path)
    if plan.get("state")!="requested" or plan.get("completed")!=n:
        return dict(state="await_plan",completed=n)
    # The v1 planner uses history.query as a unique receipt key and a seen
    # set. Only put an original phrase there when it really ran. Low-level
    # unversioned callers retain their existing explicit request identities.
    managed=plan.get("schema")==SCHEMA
    backlog=outstanding(rows) if managed else []
    draining=managed and plan.get("extension")=="debt" and backlog
    require(plan["strategy"] in TERMS and 0<len(plan["query"])<=320
            and (draining or all(r["query"]!=plan["query"] for r in rows)),"duplicate or invalid plan")
    folder = home/"cards"
    folder.mkdir(exist_ok=True,parents=True)
    timer = home/"engines.json"
    limits = decode(timer.read_bytes()) if timer.exists() else {}
    now = clock()
    if not path.exists():
        month = time.strftime("%Y-%m",time.gmtime(now))
        ready = []
        for k,(_,delay) in ENGINES.items():
            x = limits.get(k,{})
            if now < x.get("next",0):
                continue
            if k=="mwmbl" and x.get("month")==month and x.get("count",0)>=900:
                continue
            ready.append(k)
        if not ready:
            return dict(state="cooldown",completed=n)
        engine = min(ready,key=lambda k:limits.get(k,{}).get("last",0))
        x = limits.get(engine,{})
        prior = set(r.get("effective_query") for r in rows if r.get("engine")==engine)
        # Back off a dry legacy queue without retiring its unpaid requests.
        debt=None
        advisory=None
        if backlog and (draining or (engine=="wiby" and exploration.due(
                engine,rows,_performance(home).get("per_search",{}),("catch_up",),5,first=True))):
            i=backlog[0]
            source=rows[i]
            next(bound_cards(home,indexes,i))  # authenticate the legacy request before spending
            debt=dict(index=i,sha256=source["sha256"])
            query=source["query"]
            require(source["strategy"] in TERMS and 0<len(query)<=320,"invalid outstanding request")
            page,pattern,mode,strategy=1,None,"catch_up",source["strategy"]
        else:
            query,page,pattern,mode,strategy,advisory=_search_turn(home,engine,rows,plan,prior,managed)
            if mode=="resume":
                next(bound_cards(home,indexes,int(pattern.split("-")[1])))
        parent=next((i for i,r in enumerate(rows) if page>1 and r["engine"]==engine
                     and r["effective_query"]==query and r.get("page",1)==page-1),None)
        require(page==1 or parent is not None,"missing previous result page")
        if any(r.get("engine")==engine and r.get("effective_query")==query
               and r.get("page",1)==page for r in rows):
            return dict(state="queries_exhausted",completed=n)
        if parent is not None:
            strategy=rows[parent]["strategy"]
            pattern=rows[parent].get("pattern")
        url=endpoint(engine,query,page)
        issued=dict(plan,started_at=now)
        if managed:
            # Existing consumers need a unique query key. A later page or
            # another engine can reuse the text, never the physical endpoint.
            key=query if page==1 and all(r["query"]!=query for r in rows) else url
            require(all(r["query"]!=key for r in rows),"duplicate endpoint key")
            issued.update(query=key,strategy=strategy)
        entry = dict(month=month,count=(x.get("count",0) if x.get("month")==month else 0)+1,
                     last=now,next=now+ENGINES[engine][1])
        if engine=="mwmbl":
            # Spread the remaining anonymous monthly allowance across UTC days.
            import calendar
            date=time.gmtime(now)
            end=calendar.timegm((date.tm_year,date.tm_mon,calendar.monthrange(
                date.tm_year,date.tm_mon)[1]+1,0,0,0))
            # Spend at most 30 of this month's remaining anonymous requests
            # exploring a newly proven format. Afterwards pace the rest.
            nfast=x.get("fast",0) if x.get("month")==month else 0
            if nfast<30 and productive(home,engine,prior) and plan.get("reason")=="independent_shortfall":
                entry["next"]=now+60
                nfast+=1
            else:
                entry["next"]=max(entry["next"],now+(end-now)/max(1,901-entry["count"]))
            entry["fast"]=nfast
        # Keep the exact request in the existing durable pacing state before
        # the HTTP call. An interrupted attempt has no result count and cannot
        # advance the planner. The next real card archives the failed attempts.
        attempt = dict(start=now, completed=n, requested_query=plan["query"],
                       requested_strategy=plan["strategy"], strategy=strategy,
                       effective_query=query, page=page, mode=mode, endpoint=url)
        pending = x.get("pending")
        previous = list(x.get("recent_failures", ()))
        if pending and pending["completed"] >= n:
            previous.append(dict(pending, outcome="unknown"))
        entry["pending"] = attempt
        if previous:
            entry["recent_failures"] = previous[-16:]
        limits[engine] = entry
        save(timer,limits,replace=True)
        try:
            raw,digest = fetch(engine,query) if page==1 else fetch(engine,query,page)
        except (OSError,ValueError,KeyError,TypeError) as exc:
            entry["failures"] = x.get("failures",0)+1
            backoff = min(86400,90*2**min(9,entry["failures"]))
            if getattr(exc,"code",0) in (403,429):
                backoff = max(backoff,3600)
            h = getattr(exc,"headers",{}) or {}
            failure_at=clock()
            backoff = max(backoff,_retry_after(h.get("Retry-After",""),failure_at))
            entry["next"] = max(entry["next"],failure_at+backoff)
            entry.pop("pending")
            previous.append(dict(attempt, outcome="failed", at=failure_at, error=type(exc).__name__,
                                 status=getattr(exc,"code",None), retry_at=entry["next"]))
            entry["recent_failures"] = previous[-16:]
            save(timer,limits,replace=True)
            return dict(state="retry",engine=engine,error=type(exc).__name__,completed=n,
                        requested_query=plan["query"],effective_query=query,page=page)
        at = clock()
        results = [dict(url=x.get("URL",x.get("url")),original=x) for x in raw]
        receipt = dict(plan=issued,at=at,engine=engine,effective_query=query,
                       endpoint=url,page=page,body_sha256=digest,results=results,
                       parent=parent,pattern=pattern,mode=mode)
        if managed:
            receipt.update(request=plan,execution=_execution(home,plan,engine,query,page,debt))
        if advisory:
            receipt["work_prior_sha256"]=advisory
        if previous:
            receipt["prior_attempts"] = previous[-16:]
        save(path,receipt)
        entry.pop("pending")
        entry.pop("recent_failures",None)
        save(timer,limits,replace=True)
    return _append_card(home,journal,records,path)


@lru_cache(maxsize=1)
def _read_history(path, revision):
    # The journal is replaced atomically. Keep only the most recent immutable
    # projection, and never cache the cards or bypass their digest checks.
    return decode(path.read_bytes())["searches"]


def bound_cards(home, indexes, start=0):
    history = indexes/"search-history.json"
    if not history.is_file():
        return
    stamp=history.stat()
    rows=_read_history(history,(stamp.st_ino,stamp.st_mtime_ns,stamp.st_size))
    # One immutable authority per scan, not one file read per receipt.
    # Recheck its digest on completion even while the journal is growing.
    scope=_scope(home)
    for i in range(start,len(rows)):
        row=rows[i]
        body = (home/"cards"/f"{i:04d}.json").read_bytes()
        require(hashlib.sha256(body).hexdigest()==row["sha256"],"changed search receipt")
        receipt = decode(body)
        q = receipt["plan"]
        _check_execution(home,receipt,rows,i,scope=scope)
        require(q["completed"]==i and q["strategy"]==row["strategy"] and q["query"]==row["query"]
                and q["started_at"]==row["start"] and receipt["at"]==row["at"]
                and receipt["engine"]==row["engine"] and receipt.get("pattern")==row.get("pattern")
                and receipt.get("mode")==row.get("mode") and receipt.get("parent")==row.get("parent")
                and receipt.get("execution")==row.get("execution")
                and receipt.get("page",1)==row.get("page",1)
                and len(receipt["results"])==row["count"] and receipt["effective_query"]==row["effective_query"],
                "changed card scope")
        yield i,row,receipt["results"]
    require(scope==_scope(home),"changed search authority during replay")


def import_cards(home,indexes,packets):
    """Attach supplemental provider cards, preserving actual search start and URL order."""
    journal = indexes/"search-history.json"
    require(journal.exists(),"missing search journal")
    records = decode(journal.read_bytes())
    seen = {r["query"]:r for r in records["searches"]}
    count = 0
    for packet in packets:
        query = packet["query"]
        sig = fingerprint(packet)
        require(packet["strategy"] in TERMS and len(query)<=320 and
                decode((home/"initial.json").read_bytes())["at"]<=packet["start"]<=packet["at"]<=time.time()
                and 1<=len(packet["results"])<=100,"invalid connected receipt")
        if query in seen:
            require(seen[query].get("capture")==sig,"query already used")
            continue
        n = len(records["searches"])
        plan = dict(completed=n,query=query,strategy=packet["strategy"],started_at=packet["start"])
        results = [dict(url=r["url"],original=r) for r in packet["results"]]
        receipt = dict(plan=plan,engine="connected",effective_query=query,at=packet["at"],
                       capture=sig,results=results)
        path = home/"cards"/f"{n:04d}.json"
        if path.exists():
            require(decode(path.read_bytes())==receipt,"occupied search position")
        else:
            save(path,receipt)
        row = dict(engine="connected",query=query,effective_query=query,strategy=plan["strategy"],
                   start=packet["start"],at=packet["at"],count=len(results),capture=sig,
                   elapsed_s=packet["at"]-packet["start"],sha256=hashlib.sha256(path.read_bytes()).hexdigest())
        records["searches"].append(row)
        seen[query]=row
        save(journal,records,replace=True)
        count+=1
    return count


def extend(plan,history):
    if plan["state"]!="queries_exhausted":
        return plan
    rows=history["searches"]
    seen={r["query"] for r in rows}|{r.get("effective_query") for r in rows}
    for i in deferred(rows):
        held=rows[i]["execution"]
        if held["requested_query"] not in seen:
            return dict(schema=SCHEMA,state="requested",query=held["requested_query"],completed=len(rows),
                        strategy=held["requested_strategy"],extension="deferred",reason="independent_shortfall")
    # An exhausted upstream vocabulary is not an instruction to spend all
    # remaining requests on old, unproductive debt.
    normalized={exploration.identity(q) for q in seen if q}
    for family,(tag,_) in exploration.FAMILIES.items():
        if family not in exploration.EDITORIAL:
            continue
        for query in exploration.variants(family):
            if exploration.identity(query) not in normalized:
                return dict(schema=SCHEMA,state="requested",query=query,completed=len(rows),strategy=tag,
                            extension="topic",reason="independent_shortfall")
    for pattern in PATTERNS:
        for subject in TOPICS:
            for year in YEARS:
                query = pattern.format(year=year,topic=subject)
                if query not in seen:
                    return dict(schema=SCHEMA,state="requested",query=query,completed=len(rows),strategy="directory",
                                extension="topic",reason="independent_shortfall")
    debt=outstanding(rows)
    if debt:
        row=rows[debt[0]]
        return dict(schema=SCHEMA,state="requested",query=row["query"],completed=len(rows),
                    strategy=row["strategy"],extension="debt",reason="independent_shortfall")
    return plan


def main():
    from ..locking import collector_lock
    if any(Path(k).exists() for k in ("PAUSE-directory","STOP-directory")):
        return
    HOME.mkdir(exist_ok=True,parents=True)
    with collector_lock(HOME/"search",wait=True):
        plan=decode((INDEX/"search-plan.json").read_bytes())
        if plan["state"]=="queries_exhausted":
            plan=extend(plan,decode((INDEX/"search-history.json").read_bytes()))
        print(json.dumps(intake(HOME,INDEX,plan)),flush=True)


if __name__=="__main__":
    main()
